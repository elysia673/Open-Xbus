#pragma once

#include <xiya/bus/bus.hpp>
#include <xiya/bus/module.hpp>

#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <utility>

namespace xiya::bus {

// 一个本地总线服务。所有者串行 open/close，派生类销毁业务成员前须先 close。
// ModuleRunner 在进程入口负责这组调用，也可以在现有应用内独立使用。
class ModuleService {
public:
    using Endpoint = ::xiya::bus::Module;
    using Request = ::xiya::bus::Request;
    using State = Endpoint::State;

    ModuleService() = default;
    virtual ~ModuleService() {
        // 回调中销毁实例时，控制线程会晚于对象析构完成清理。
        std::lock_guard<std::recursive_mutex> lock(hooks_->mutex);
        hooks_->owner = nullptr;
    }
    ModuleService(const ModuleService&) = delete;
    ModuleService& operator=(const ModuleService&) = delete;

    virtual const char *name() const = 0;
    // 在 open 之前设置。空值表示所有请求均为业务请求。
    void set_probe_source(std::string source) { probe_source_ = std::move(source); }
    virtual void open(const char *socket_path) { open_bus(name(), socket_path); }
    virtual void close() noexcept {
        if (auto bus = endpoint()) bus->stop();
    }

    Endpoint::Activity activity() const noexcept {
        if (auto bus = endpoint()) return bus->activity();
        return {};
    }
    std::optional<State> endpoint_state() const noexcept {
        if (auto bus = endpoint()) return bus->state();
        return std::nullopt;
    }
    State state() const noexcept { return endpoint_state().value_or(State::Stopped); }
    bool valid() const noexcept {
        auto bus = endpoint();
        return bus && bus->running();
    }
    std::uint32_t module_id() const noexcept {
        auto bus = endpoint();
        return bus ? bus->module_id() : 0;
    }
    xbus_channel *handle() const noexcept {
        auto bus = endpoint();
        return bus ? bus->raw() : nullptr;
    }

protected:
    // 元数据在首次注册时提交。操作及其顺序由 on_bind 声明。
    virtual std::string module_version() const { return {}; }
    virtual std::string contract_json() const { return {}; }
    virtual void on_bind(Endpoint &) {}
    virtual void on_start(const std::string &) {}
    virtual void on_reconnect(const std::string &) {}
    virtual void on_stopping() noexcept {}
    virtual void on_stop() noexcept {}

    const std::string& probe_source() const noexcept { return probe_source_; }

    void set_executor(std::shared_ptr<Endpoint::Executor> executor) {
        executor_ = std::move(executor);
    }

    bool active() const noexcept { return state() != State::Stopped; }

    void open_bus(const char *address, const char *socket_path) {
        if (!address || !*address || !socket_path || !*socket_path)
            throw ::xiya::bus::error(XBUS_ERR_INVALID_ARG);
        auto bus = endpoint();
        if (bus && bus->state() != State::Stopped) {
            if (!bus->running()) bus->start();
            return;
        }
        Endpoint::Options opts;
        opts.executor = executor_;
        opts.probe_source = probe_source_;
        opts.socket_path = socket_path;
        opts.version = module_version();
        opts.contract_json = contract_json();
        opts.on_start = [h = hooks_, path = opts.socket_path] { h->call(&ModuleService::on_start, path); };
        opts.on_reconnect = [h = hooks_, path = opts.socket_path] { h->call(&ModuleService::on_reconnect, path); };
        opts.on_stopping = [h = hooks_] { h->call(&ModuleService::on_stopping); };
        opts.on_stop = [h = hooks_] { h->call(&ModuleService::on_stop); };
        bus = std::make_shared<Endpoint>(address, std::move(opts));
        on_bind(*bus);
        std::atomic_store(&endpoint_, bus);
        bus->start();
    }

private:
    // 钩子与析构串行，允许在钩子自身释放最后一个所有者。
    struct Hooks {
        explicit Hooks(ModuleService* module) : owner(module) {}
        std::recursive_mutex mutex;
        ModuleService* owner;
        template<class Fn, class... Args>
        void call(Fn fn, const Args&... args) {
            std::lock_guard<std::recursive_mutex> lock(mutex);
            if (owner) (owner->*fn)(args...);
        }
    };
    const std::shared_ptr<Hooks> hooks_ = std::make_shared<Hooks>(this);
    std::shared_ptr<Endpoint> endpoint() const noexcept { return std::atomic_load(&endpoint_); }
    std::shared_ptr<Endpoint> endpoint_;
    std::shared_ptr<Endpoint::Executor> executor_;
    std::string probe_source_;
};

} // namespace xiya::bus
