#pragma once

#include <xiya/bus/bus_stream.h>
#include <xiya/json/template.hpp>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <optional>
#include <tuple>
#include <vector>

#include <memory>
#include <string>
#include <utility>

struct xbus_channel;

namespace xiya::bus {

class Result {
public:
    static Result success(std::string body = {});
    static Result failure(int code, std::string body = {});

    bool ok() const noexcept { return code_ == 0; }
    explicit operator bool() const noexcept { return ok(); }
    int code() const noexcept { return code_; }
    const std::string& body() const noexcept { return body_; }
    const char* message() const noexcept;

private:
    friend class Module; // 同进程异步回包可直接移交正文。
    Result(int code, std::string body) : code_(code), body_(std::move(body)) {}
    int code_ = 0;
    std::string body_;
};

struct ClientOptions {
    std::string socket_path; // 空 = XIYA_SOCKET, 再回落到 /tmp/xiya.sock
    std::string name = "client";
};

// 模块回调借用 StreamView，生命周期限于本次回调。读到 EOF 返回 0，失败抛出 error。
class StreamView {
public:
    StreamView(const StreamView&) = delete;
    StreamView& operator=(const StreamView&) = delete;
    std::size_t read(void* buf, std::size_t capacity, int timeout_ms = -1);
    void write(const void* data, std::size_t size, int timeout_ms = -1);
    void finish();
    void cancel() noexcept;
    // 查询取消或传输错误，不消费数据。对端正常半关闭仍返回 XBUS_OK。
    xbus_code error_code() const noexcept;

protected:
    explicit StreamView(xbus_stream* stream) : stream_(stream) {}
    ~StreamView() = default;
    xbus_stream* stream_;
    friend class Module;
};

class Stream final : public StreamView {
public:
    ~Stream();
    Stream(Stream&&) noexcept;
    Stream& operator=(Stream&&) noexcept;
    void close() noexcept;

private:
    explicit Stream(xbus_stream* stream) : StreamView(stream) {}
    friend class Client;
};

// 票只属于创建它的 Client，0 表示无父节点或前驱。
using Ticket = std::uint64_t;
struct AsyncOptions {
    int timeout_ms = 5000; // 负数表示无本地截止时间，仍继承父组截止时间。
    Ticket parent = 0;
    Ticket after = 0; // 可跨组，前驱成功后投递，失败传播错误，成环时拒绝提交。
    std::string operation_id{}; // 交给目标模块去重，固定使用帧路径。
};
struct AsyncCall {
    std::string module, op, body = "{}";
    AsyncOptions options{};
};
struct Progress {
    Ticket parent;
    std::size_t children, finished;
    bool sealed, ready;
};

// 绑定保留逻辑名称，路由撤销后按原名称重新发现目标。
class Endpoint {
    struct Binding;
    std::shared_ptr<Binding> binding_;
    explicit Endpoint(std::shared_ptr<Binding> b) : binding_(std::move(b)) {}
    friend class Client;
};

struct Completion {
    Ticket ticket;
    Result result;
};

class Client {
public:
    static constexpr int default_timeout_ms = 5000;

    Client();
    using Callback = std::function<void(Ticket, const Result&)>;
    explicit Client(ClientOptions options);
    Client(ClientOptions options, int retention_ms);
    ~Client();
    Client(Client&&) noexcept;
    Client& operator=(Client&&) noexcept;
    Client(const Client&) = delete;
    Client& operator=(const Client&) = delete;

    Result call(const std::string& module, const std::string& op,
                const std::string& body = "{}", int timeout_ms = default_timeout_ms,
                const std::string& operation_id = {});
    // 模板正文进入取件槽时保留模板编号，不重复解析 JSON。
    Result call(const std::string& module, const std::string& op,
                const json::JsonBody& body, int timeout_ms = default_timeout_ms,
                const std::string& operation_id = {});
    Result notify(const std::string& module, const std::string& op, const json::JsonBody& body);
    Stream stream(const std::string& module, const std::string& op,
                  const std::string& params = "{}", int timeout_ms = default_timeout_ms);
    Result notify(const std::string& module, const std::string& op,
                  const std::string& body = "{}");

    Endpoint bind(const std::string& module, const std::string& op) const;
    // 注册编译结果并预填首槽。字段参数仅在提交返回之前借用。
    Endpoint bind(const std::string& module, const std::string& op, const json::JsonTemplate& plan) const;
    template<class... Fields>
    Ticket submit_fields(const Endpoint& endpoint, const AsyncOptions& options, const Fields&... fields) {
        auto render = [&](const json::JsonTemplate& plan, json::JsonBody& body) {
            plan.build_into(body, fields...);
        };
        return submit_rendered(endpoint, options, false, &render, render_fn<decltype(render)>);
    }
    // 一个元组对应一张票。所有行使用同一模板和选项，整批填值成功后才进入调度。
    template<class... Fields>
    std::vector<Ticket> submit_fields_batch(const Endpoint& endpoint, const AsyncOptions& options,
                                            const std::vector<std::tuple<Fields...>>& rows) {
        using Rows = std::vector<std::tuple<Fields...>>;
        return submit_rows(endpoint, options, rows.size(), &rows,
            [](const void* ctx, std::size_t i, const json::JsonTemplate& plan, json::JsonBody& body) {
                std::apply([&](const auto&... fields) { plan.build_into(body, fields...); },
                           (*static_cast<const Rows*>(ctx))[i]);
            });
    }
    template<class... Fields>
    Result call_fields(const Endpoint& endpoint, int timeout_ms, const Fields&... fields) {
        auto render = [&](const json::JsonTemplate& plan, json::JsonBody& body) {
            plan.build_into(body, fields...);
        };
        return call_rendered(endpoint, timeout_ms, &render, render_fn<decltype(render)>);
    }
    Ticket submit(const Endpoint&, const std::string& body = "{}", AsyncOptions options = {});
    Ticket submit(const Endpoint&, const json::JsonBody& body, AsyncOptions options = {});
    Result call(const Endpoint&, const std::string& body = "{}", int timeout_ms = default_timeout_ms);
    Result call(const Endpoint&, const json::JsonBody& body, int timeout_ms = default_timeout_ms);
    // 领取当前完成队列的下一项。等待超时或关闭后队列已空时返回空值。
    std::optional<Completion> collect_next(int timeout_ms = -1);
    std::vector<Completion> drain_ready();
    Ticket submit(const std::string& module, const std::string& op,
                  const std::string& body = "{}", AsyncOptions options = {});
    Ticket submit(const std::string& module, const std::string& op,
                  const json::JsonBody& body, AsyncOptions options = {});
    std::vector<Ticket> submit_batch(const std::vector<AsyncCall>& calls);

    Ticket group(int timeout_ms = 5000, Ticket parent = 0);
    void seal(Ticket group);
    Progress progress(Ticket ticket) const;
    bool cancel(Ticket ticket);
    bool wait(Ticket ticket, int timeout_ms = -1) const;
    // wait_any 按输入次序选出已完成的票，等待超时返回 0。等待不会领取结果。
    Ticket wait_any(const std::vector<Ticket>& tickets, int timeout_ms = -1) const;
    bool wait_all(const std::vector<Ticket>& tickets, int timeout_ms = -1) const;
    // 成功时按输入顺序一次性领取。等待超时返回空数组，所有结果仍可领取。
    std::vector<Result> collect_batch(const std::vector<Ticket>& tickets, int timeout_ms = -1);
    std::optional<Result> try_collect(Ticket ticket);
    Result collect(Ticket ticket, int timeout_ms = -1);
    void on_complete(Ticket ticket, Callback callback);
    std::size_t pending() const;

    bool connected() const noexcept;
    void close() noexcept;
    xbus_channel* raw() const noexcept;

private:
    struct impl;
    std::shared_ptr<impl> state_;
    impl& runtime() const;
    using Render = void (*)(const void*, const json::JsonTemplate&, json::JsonBody&);
    template<class F>
    static void render_fn(const void* ctx, const json::JsonTemplate& plan, json::JsonBody& out) {
        (*static_cast<const F*>(ctx))(plan, out);
    }
    using RenderRow = void (*)(const void*, std::size_t, const json::JsonTemplate&, json::JsonBody&);
    std::vector<Ticket> submit_rows(const Endpoint&, const AsyncOptions&, std::size_t, const void*, RenderRow);
    Ticket submit_rendered(const Endpoint&, const AsyncOptions&, bool, const void*, Render);
    Result call_rendered(const Endpoint&, int, const void*, Render);
    Ticket submit_json(const std::string&, const std::string&, const json::JsonBody*,
                       const AsyncOptions&, bool, const Endpoint*, const void* = nullptr, Render = nullptr);
    Ticket submit_impl(const std::string&, const std::string&, const char*, std::size_t,
                       uint64_t, const AsyncOptions&, bool, const Endpoint* = nullptr);
};

// 兼容原有名称。同步调用和异步投递共用连接、取件表和请求关系树。
using AsyncClient = Client;

}  // namespace xiya::bus
