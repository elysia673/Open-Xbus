#pragma once

#include <xiya/bus/client.hpp>
#include <xiya/bus/bus_module.h>

#include <functional>
#include <memory>
#include <string>

namespace xiya::bus {

// 可移交给业务线程。每个请求只能回复一次，断线后的旧令牌不能写入新连接。
class DeferredReply {
public:
    DeferredReply() = default;
    xbus_code send(const Result& result) const noexcept;
    xbus_code send(const json::JsonBody& body, int code = 0) const noexcept;

private:
    struct Port;
    struct Ticket;
    std::shared_ptr<Ticket> ticket_;
    friend class Request;
    friend class Module;
};

class Request {
public:
    Request(const Request&) = delete;
    Request& operator=(const Request&) = delete;
    const char* source() const noexcept;
    const char* op() const noexcept;
    const char* body() const noexcept;
    const char* operation_id() const noexcept;
    unsigned timeout_ms() const noexcept;
    bool notification() const noexcept;
    // 仅 REQUEST 可调用一次。成功后业务方负责 send，普通 handler 返回值将被忽略。
    DeferredReply defer();
    // 在 on_native 中立即回复，返回值表示发送结果。与 defer 互斥。
    xbus_code reply(const json::JsonBody& body, int code = 0) noexcept;
    // 动态字段直接写进本模块的模板槽，编码失败时尚未取得回包权。
    template<class... Fields>
    xbus_code reply_fields(const json::JsonTemplate& plan, int code, const Fields&... fields) noexcept {
        auto encode = [&](json::JsonBody& body) { plan.build_into(body, fields...); };
        return render_reply(plan, code, &encode, [](const void* ctx, json::JsonBody& body) {
            (*static_cast<const decltype(encode)*>(ctx))(body);
        });
    }
    // 仅在回调期间借用，用于兼容已有 C handler。
    xbus_request* raw() const noexcept { return request_; }

private:
    xbus_code render_reply(const json::JsonTemplate&, int, const void*,
                           void (*)(const void*, json::JsonBody&)) noexcept;
    Request(xbus_request* request, const std::shared_ptr<DeferredReply::Port>& port)
        : request_(request), port_(port) {}
    xbus_request* request_;
    DeferredReply deferred_;
    // 控制线程在 worker 退出后才释放 port。只有 defer 需要延长其生命周期。
    const std::shared_ptr<DeferredReply::Port>& port_;
    friend class Module;
};

class Module {
public:
    using StreamHandler = std::function<int(Request&, StreamView&)>;
    using Handler = std::function<Result(Request&)>;
    using NativeHandler = std::function<int(Request&)>;
    enum class State { Stopped, Starting, Registered, Ready, Disconnected, Reconnecting, Stopping };

    // 本端点的业务回调统计。失败仅统计同步返回错误，延迟回复不重复计数。
    struct Activity {
        uint64_t calls = 0;
        uint64_t failures = 0;
        uint64_t active_streams = 0;
        uint64_t reconnects = 0;
    };
    Activity activity() const noexcept;

    // One queue per endpoint. An accepted task must run exactly once, with
    // an error instead of dispatch on expiry or cancellation. stop() drains
    // all accepted work before the channel and its borrowed state are released.
    struct Executor {
        using Task = std::function<void(int code, uint32_t remaining_ms)>;
        virtual ~Executor() = default;
        virtual void start() = 0;
        virtual int submit(Task task, uint32_t timeout_ms) = 0;
        virtual void stop() noexcept = 0;
    };

    struct Options {
        Options() {}
        std::shared_ptr<Executor> executor; // ordinary RPC and notifications only
        std::string socket_path; // 空 = XIYA_SOCKET，再回落到 /tmp/xiya.sock
        bool ready_gate = false;
        bool no_watch = false;
        std::string contract_json;
        std::string version; // 空 = state 返回 null
        unsigned reconnect_ms = 0; // 断线后自动重连间隔，0 表示由所有者再次 start()
        std::function<void()> on_start;    // 初始化资源，失败抛异常，重连不重复调用
        std::function<void()> on_reconnect; // 重新注册成功后、放行业务回调前更新连接资源
        std::function<void()> on_stopping; // 唤醒阻塞中的业务任务
        std::function<void()> on_stop;     // worker 和流回调退出后释放资源
        std::string probe_source; // 该客户端发起的探测 RPC 由宿主统计，不计入业务回调。
    };

    explicit Module(std::string name, Options options = {});
    ~Module();
    Module(Module&&) noexcept;
    Module& operator=(Module&&) noexcept;
    Module(const Module&) = delete;
    Module& operator=(const Module&) = delete;

    Module& on(const std::string& op, Handler handler);
    Module& on_native(const std::string& op, NativeHandler handler);
    Module& on_stream(const std::string& op, StreamHandler handler);
    // 首次启动完成握手并执行 on_start。Disconnected 时仅重新注册原有操作。
    void start();
    void ready();
    // 所有者调用时等待清理完成。业务 handler 内调用时在该 handler 返回后开始停止。
    void stop() noexcept;
    State state() const noexcept;
    bool running() const noexcept;
    uint32_t module_id() const noexcept;
    const std::string& name() const noexcept;
    // 借用句柄，不能跨 stop/重连持有或自行 close。
    xbus_channel* raw() const noexcept;

private:
    struct impl;
    std::shared_ptr<impl> impl_;
};

}  // namespace xiya::bus
