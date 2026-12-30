#include <xiya/bus/module.hpp>

#include <xiya/bus/bus.hpp>

#include "facade_common.h"
#include "json_cache.hpp"
#include "../bus_local.h"
#include <xiya/json/template.hpp>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <sys/socket.h>
#include <thread>
#include <utility>
#include <vector>

namespace xiya::bus {
namespace {

uint32_t verb_bit(const std::string& op) {
    static const std::pair<const char*, uint32_t> verbs[] = {
        {"open", XBUS_VERB_OPEN}, {"close", XBUS_VERB_CLOSE},
        {"read", XBUS_VERB_READ}, {"write", XBUS_VERB_WRITE},
        {"delete", XBUS_VERB_DELETE}, {"search", XBUS_VERB_SEARCH},
        {"start", XBUS_VERB_START}, {"stop", XBUS_VERB_STOP},
        {"update", XBUS_VERB_UPDATE}, {"list", XBUS_VERB_LIST},
        {"execute", XBUS_VERB_EXECUTE}, {"subscribe", XBUS_VERB_SUBSCRIBE},
        {"unsubscribe", XBUS_VERB_UNSUBSCRIBE},
    };
    const auto dot = op.find('.');
    if (dot == 0 || (dot != std::string::npos && dot + 1 == op.size())) return 0;
    const std::string verb_name = op.substr(0, dot);
    for (const auto& verb : verbs)
        if (verb_name == verb.first) return verb.second;
    return 0;
}

}  // namespace

struct DeferredReply::Port {
    std::atomic<xbus_channel*> channel{nullptr};
    std::atomic<unsigned> readers{0};
    template<class F> xbus_code send(F fn) noexcept {
        readers.fetch_add(1);
        auto* ch = channel.load();
        auto rc = ch ? fn(ch) : XBUS_ERR_CLOSED;
        readers.fetch_sub(1);
        return rc;
    }
};

struct DeferredReply::Ticket {
    std::shared_ptr<Port> port;
    uint64_t id;
    std::atomic<bool> sent{false};
};

xbus_code DeferredReply::send(const Result& result) const noexcept {
    if (!ticket_ || ticket_->sent.exchange(true)) return XBUS_ERR_INVALID_STATE;
    xbus_message reply{};
    reply.kind = XBUS_REPLY;
    reply.req_id = ticket_->id;
    reply.error_code = result.code();
    if (!result.body().empty()) {
        auto rc = xbus_message_set_body(&reply, result.body().c_str());
        if (rc != XBUS_OK) reply.error_code = rc;
    }
    auto& port = *ticket_->port;
    const auto rc = port.send([&](auto* ch) { return xbus_channel_write(ch, &reply); });
    xbus_message_free(&reply);
    return rc;
}

static xbus_code write_json_reply(xbus_channel* channel, uint64_t id, const json::JsonBody& body, int code) {
    xbus_message reply{};
    reply.kind = XBUS_REPLY;
    reply.req_id = id;
    reply.error_code = code;
    reply.body = const_cast<char*>(body.c_str());
    return xb_channel_write_json(channel, &reply, body.size());
}

static xbus_code send_json(xbus_channel* ch, uint64_t id, const json::JsonBody& body, int code) noexcept {
    auto loan = facade::json_cache(ch, xbus_channel_name(ch), body.plan(), nullptr);
    if (loan) {
        try { loan.body().copy_from(body); }
        catch (...) { loan.reset(); }
    }
    return write_json_reply(ch, id, loan ? loan.body() : body, code);
}

xbus_code Request::render_reply(const json::JsonTemplate& plan, int code, const void* ctx,
                                void (*encode)(const void*, json::JsonBody&)) noexcept {
    if (request_->kind != XBUS_REQUEST || request_->deferred) return XBUS_ERR_INVALID_STATE;
    auto* ch = request_->channel;
    auto loan = facade::json_cache(ch, xbus_channel_name(ch), plan.plan(), nullptr);
    json::JsonBody local(0);
    auto& body = loan ? loan.body() : local;
    try { encode(ctx, body); }
    catch (const std::invalid_argument&) { return XBUS_ERR_INVALID_ARG; }
    catch (const std::length_error&) { return XBUS_ERR_TOO_LARGE; }
    catch (...) { return XBUS_ERR_INTERNAL; }
    xbus_request_defer(request_);
    if (code) xbus_request_fail(request_, code);
    return write_json_reply(ch, request_->req_id, body, request_->error_code);
}

xbus_code DeferredReply::send(const json::JsonBody& body, int code) const noexcept {
    if (!body.size()) return XBUS_ERR_INVALID_ARG;
    if (!ticket_ || ticket_->sent.exchange(true)) return XBUS_ERR_INVALID_STATE;
    auto& port = *ticket_->port;
    return port.send([&](auto* ch) { return send_json(ch, ticket_->id, body, code); });
}

xbus_code Request::reply(const json::JsonBody& body, int code) noexcept {
    if (request_->kind != XBUS_REQUEST || request_->deferred) return XBUS_ERR_INVALID_STATE;
    if (!body.size()) return XBUS_ERR_INVALID_ARG;
    xbus_request_defer(request_); // 即使写失败，worker 也不能重发。
    if (code) xbus_request_fail(request_, code);
    return send_json(request_->channel, request_->req_id, body, request_->error_code);
}

DeferredReply Request::defer() {
    if (request_->kind != XBUS_REQUEST || request_->deferred) throw error(XBUS_ERR_INVALID_STATE);
    auto& reply = deferred_;
    reply.ticket_ = std::make_shared<DeferredReply::Ticket>();
    reply.ticket_->id = request_->req_id;
    reply.ticket_->port = port_;
    xbus_request_defer(request_);
    return reply;
}

const char* Request::source() const noexcept { return request_->src ? request_->src : ""; }
const char* Request::op() const noexcept { return request_->op ? request_->op : ""; }
const char* Request::body() const noexcept { return request_->body ? request_->body : ""; }
const char* Request::operation_id() const noexcept {
    return request_->operation_id ? request_->operation_id : "";
}
unsigned Request::timeout_ms() const noexcept { return request_->timeout_ms; }
bool Request::notification() const noexcept { return request_->kind == XBUS_NOTIFY; }

struct Module::impl {
    struct entry {
        std::string op;
        NativeHandler handler;
        StreamHandler stream;
        uint32_t verb;
    };

    impl(std::string n, Options opts) : name(std::move(n)), options(std::move(opts)) {}
    // 若最后一个外部所有者在回调中析构，控制线程持有最后一份引用，直到清理结束。
    ~impl() { if (controller.joinable()) controller.detach(); }

    std::string name;
    Options options;
    std::vector<entry> entries;
    std::mutex owner; // 仅外部 start/stop 串行化，回调不等待自己退出
    std::thread controller;
    std::mutex mutex;
    std::condition_variable changed;
    State phase = State::Stopped;
    std::atomic<uint64_t> calls{0}, failures{0}, active_streams{0}, reconnects{0};
    std::atomic<bool> stopping{false};
    bool lost = false, manual_retry = false, ready_sent = false;
    bool started = false;
    bool resources = false;
    xbus_code retry_error = XBUS_OK;
    std::exception_ptr failure;
    std::exception_ptr hook_error; // 仅控制线程访问，用于从 C 回调传回异常
    xbus_channel* channel = nullptr;
    std::shared_ptr<DeferredReply::Port> port;
    void request_stop() noexcept {
        std::lock_guard<std::mutex> lock(mutex);
        stopping = true;
        changed.notify_all();
    }

    struct scope;
    static thread_local scope* current;
    struct scope {
        scope* previous = current;
        impl* self;
        bool dispatching;
        bool stop_on_return = false;
        explicit scope(impl* p, bool dispatching = false) : self(p), dispatching(dispatching) { current = this; }
        ~scope() {
            current = previous;
            if (stop_on_return) self->request_stop();
        }
    };

    entry& declare(const std::string& op) {
        const auto bit = verb_bit(op);
        if (!bit || op.find('\0') != std::string::npos) throw error(XBUS_ERR_INVALID_ARG);
        if (phase != State::Stopped) throw error(XBUS_ERR_INVALID_STATE);
        for (auto& item : entries) if (item.op == op) return item;
        entries.push_back({op, {}, {}, bit});
        return entries.back();
    }

    // The channel worker reuses its frame and stack request as soon as invoke
    // returns. Keep the optional NULL fields intact for native handlers.
    struct QueuedRequest {
        xbus_request raw;
        std::string src, dst, op, body, operation_id, operation_source;
        explicit QueuedRequest(const xbus_request& input) : raw(input) {
            auto own = [](const char*& field, std::string& storage) {
                if (field) {
                    storage = field;
                    field = storage.c_str();
                }
            };
            own(raw.src, src);
            own(raw.dst, dst);
            own(raw.op, op);
            own(raw.body, body);
            own(raw.operation_id, operation_id);
            own(raw.operation_source, operation_source);
        }
    };

    int enqueue(xbus_request* raw, bool business) noexcept {
        if (stopping.load()) return XBUS_ERR_CLOSED;
        try {
            auto job = std::make_shared<QueuedRequest>(*raw);
            const int rc = options.executor->submit([this, job, business](int status, uint32_t remaining) {
                auto& r = job->raw;
                r.timeout_ms = remaining;
                if (!status) status = dispatch(&r, nullptr);
                if (r.error_code) status = r.error_code;
                if (business && status) failures.fetch_add(1, std::memory_order_relaxed);
                // Handler-managed defer()/reply() still owns its own reply.
                xbus_message reply{};
                reply.kind = XBUS_REPLY;
                reply.req_id = r.req_id;
                reply.error_code = status;
                reply.body = r.reply_body;
                if (r.kind == XBUS_REQUEST && !r.deferred)
                    (void)xbus_channel_write(r.channel, &reply);
                xbus_message_free(&reply);
            }, raw->timeout_ms);
            if (!rc && raw->kind == XBUS_REQUEST) xbus_request_defer(raw);
            return rc;
        } catch (...) { return XBUS_ERR_INTERNAL; }
    }

    static int invoke(xbus_request* raw, xbus_stream* stream) noexcept {
        auto* self = static_cast<impl*>(raw->user);
        const auto& source = self->options.probe_source;
        const bool business = stream || raw->kind != XBUS_REQUEST || source.empty() ||
                              !raw->src || source != raw->src;
        if (business) self->calls.fetch_add(1, std::memory_order_relaxed);
        if (stream) self->active_streams.fetch_add(1, std::memory_order_relaxed);
        const int rc = !stream && self->options.executor ? self->enqueue(raw, business) : self->dispatch(raw, stream);
        if (stream) self->active_streams.fetch_sub(1, std::memory_order_relaxed);
        if (business && (rc || raw->error_code)) self->failures.fetch_add(1, std::memory_order_relaxed);
        return rc;
    }

    int dispatch(xbus_request* raw, xbus_stream* stream) noexcept {
        if (stopping.load(std::memory_order_acquire)) return XBUS_ERR_CLOSED;
        scope active(this, true);
        Request request(raw, port);
        int failure_code = XBUS_ERR_INTERNAL;
        try {
            for (auto& item : entries) {
                if (item.op != request.op()) continue;
                if (!stream) return item.handler ? item.handler(request) : XBUS_ERR_NOT_SUPPORTED;
                if (!item.stream) return XBUS_ERR_NOT_SUPPORTED;
                StreamView view(stream);
                return item.stream(request, view);
            }
            return XBUS_ERR_NOT_SUPPORTED;
        } catch (const error& e) { failure_code = e.code(); }
        catch (...) {}
        // defer 后抛异常也要结束这次调用，已交给业务线程的副本不能再重复回复。
        if (raw->deferred) (void)request.deferred_.send(Result::failure(failure_code));
        return failure_code;
    }

    // C 层完成握手后同步调用，此时尚未放行任何业务回调。
    static void registered(void* user, xbus_channel* opened) noexcept {
        auto& self = *static_cast<impl*>(user);
        try {
            auto& hook = self.resources ? self.options.on_reconnect : self.options.on_start;
            self.resources = true;
            if (hook) hook();
            std::lock_guard<std::mutex> lock(self.mutex);
            if (self.stopping) throw error(XBUS_ERR_CLOSED);
            if (self.options.executor) self.options.executor->start();
        } catch (...) {
            self.hook_error = std::current_exception();
            xbus_channel_close(opened); // 通知 C 层中止 open，回收尚未放行的 worker
            return;
        }
        self.port->channel = opened;
    }

    static void disconnected(void* user) {
        auto& self = *static_cast<impl*>(user);
        std::lock_guard<std::mutex> lock(self.mutex);
        self.lost = true;
        if (self.phase == State::Registered || self.phase == State::Ready) {
            self.channel = nullptr;
            self.phase = State::Disconnected;
        }
        self.changed.notify_all();
    }

    static void safe_call(const std::function<void()>& fn) noexcept {
        if (fn) try { fn(); } catch (...) {} // 继续完成剩余清理
    }

    // 先中断在途写，再撤销本轮回复权。关闭期间不持状态锁，允许 worker 查询状态。
    void disconnect(xbus_channel* ch) noexcept {
        // No queued request may outlive this generation's channel or port.
        if (options.executor) options.executor->stop();
        if (!ch) return;
        const int fd = xbus_channel_fd(ch);
        if (fd >= 0) ::shutdown(fd, SHUT_RDWR);
        port->channel.store(nullptr);
        while (port->readers.load()) std::this_thread::yield();
        xbus_channel_close(ch);
        port.reset();
    }

    void run() noexcept {
        scope active(this);
        xbus_channel* ch = nullptr;
        std::exception_ptr startup_error;
        try {
            const auto path = facade::socket_path_or_default(options.socket_path);
            std::vector<const char*> ops;
            xbus_module mod = XBUS_MODULE_INIT;
            mod.name = name.c_str();
            mod.user = this;
            mod.handler = [](xbus_request* r) { return invoke(r, nullptr); };
            mod.on_disconnect = disconnected;
            mod.on_ready = registered;
            for (auto& item : entries) {
                mod.verbs |= item.verb;
                if (item.stream) mod.stream_handler = invoke;
                ops.push_back(item.op.c_str());
            }
            mod.ops = ops.data();
            mod.op_count = static_cast<int>(ops.size());
            mod.no_watch = options.no_watch;
            if (!options.version.empty()) mod.version = options.version.c_str();
            if (!options.contract_json.empty()) mod.contract_json = options.contract_json.c_str();

            std::unique_lock<std::mutex> lock(mutex);
            while (!stopping) {
                lost = false;
                mod.ready_gate = options.ready_gate && !ready_sent;
                lock.unlock();
                port = std::make_shared<DeferredReply::Port>();
                const auto rc = xbus_module_open(path.c_str(), &mod, &ch);
                lock.lock();
                if (hook_error) std::rethrow_exception(std::exchange(hook_error, nullptr));
                if (rc != XBUS_OK && !started) throw error(rc);
                retry_error = rc;
                if (rc == XBUS_OK) {
                    if (started) reconnects.fetch_add(1, std::memory_order_relaxed);
                    channel = ch;
                    phase = mod.ready_gate ? State::Registered : State::Ready;
                    started = true;
                    changed.notify_all();
                    changed.wait(lock, [&] { return stopping || lost; });
                    channel = nullptr;
                    if (stopping) break;
                    phase = State::Disconnected;
                    lock.unlock();
                    disconnect(ch);
                    ch = nullptr;
                    lock.lock();
                }
                phase = State::Disconnected;
                changed.notify_all();
                auto retry = [&] { return stopping || manual_retry; };
                if (options.reconnect_ms)
                    changed.wait_for(lock, std::chrono::milliseconds(options.reconnect_ms), retry);
                else
                    changed.wait(lock, retry);
                manual_retry = false;
                if (!stopping) phase = State::Reconnecting;
            }
        } catch (...) { startup_error = std::current_exception(); }
        {
            std::lock_guard<std::mutex> lock(mutex);
            phase = State::Stopping;
            channel = nullptr;
        }
        if (resources) safe_call(options.on_stopping);
        disconnect(ch);
        if (resources) safe_call(options.on_stop);
        std::lock_guard<std::mutex> lock(mutex);
        failure = startup_error;
        phase = State::Stopped;
        changed.notify_all();
    }
};

thread_local Module::impl::scope* Module::impl::current = nullptr;

Module::Module(std::string name, Options opts)
    : impl_(std::make_shared<impl>(std::move(name), std::move(opts))) {}
Module::~Module() { stop(); }
Module::Module(Module&&) noexcept = default;
Module& Module::operator=(Module&& other) noexcept {
    if (this != &other) {
        stop();
        impl_ = std::move(other.impl_);
    }
    return *this;
}

Module& Module::on(const std::string& op, Handler handler) {
    if (!handler) throw error(XBUS_ERR_INVALID_ARG);
    return on_native(op, [fn = std::move(handler)](Request& r) {
        auto result = fn(r);
        if (r.raw()->deferred) return 0;
        if (result.code()) xbus_request_fail(r.raw(), result.code());
        if (!result.body().empty()) {
            if (result.body().find('\0') != std::string::npos) {
                xbus_request_fail(r.raw(), XBUS_ERR_INVALID_ARG);
                return 0;
            }
            if (xb_hot_complete_cpp(r.raw(), result.body().c_str(), result.body().size(), &result.body_)) return 0;
            auto rc = xbus_request_set_body(r.raw(), result.body().c_str());
            if (rc != XBUS_OK) xbus_request_fail(r.raw(), rc);
        }
        return 0;
    });
}

Module& Module::on_native(const std::string& op, NativeHandler handler) {
    if (!impl_ || !handler) throw error(XBUS_ERR_INVALID_ARG);
    std::lock_guard<std::mutex> lock(impl_->mutex);
    impl_->declare(op).handler = std::move(handler);
    return *this;
}

Module& Module::on_stream(const std::string& op, StreamHandler handler) {
    if (!impl_ || !handler) throw error(XBUS_ERR_INVALID_ARG);
    std::lock_guard<std::mutex> lock(impl_->mutex);
    impl_->declare(op).stream = std::move(handler);
    return *this;
}

void Module::start() {
    auto self = impl_;
    if (!self || (impl::current && impl::current->self == self.get())) throw error(XBUS_ERR_INVALID_STATE);
    std::lock_guard<std::mutex> owner(self->owner);
    std::unique_lock<std::mutex> lock(self->mutex);
    if (self->phase == State::Disconnected && !self->stopping) {
        self->manual_retry = true;
        self->changed.notify_all();
        self->changed.wait(lock, [&] {
            return self->phase == State::Stopped ||
                   (!self->manual_retry && (self->channel || self->phase == State::Disconnected));
        });
        if (self->failure) std::rethrow_exception(self->failure);
        if (!self->channel) throw error(self->retry_error != XBUS_OK ? self->retry_error : XBUS_ERR_CLOSED);
        return;
    }
    if (self->phase != State::Stopped) throw error(XBUS_ERR_INVALID_STATE);
    if (self->entries.empty() || self->name.find('\0') != std::string::npos ||
        self->options.version.find('\0') != std::string::npos) throw error(XBUS_ERR_INVALID_ARG);
    if (self->controller.joinable()) self->controller.join();
    self->stopping = self->lost = self->manual_retry = self->ready_sent = self->started = false;
    self->resources = false;
    self->failure = nullptr;
    self->phase = State::Starting;
    try { self->controller = std::thread([self] { self->run(); }); }
    catch (...) { self->phase = State::Stopped; throw; }
    self->changed.wait(lock, [&] { return self->started || self->phase == State::Stopped; });
    if (self->failure) std::rethrow_exception(self->failure);
    if (!self->started) throw error(XBUS_ERR_CLOSED);
}

void Module::ready() {
    if (!impl_) throw error(XBUS_ERR_INVALID_STATE);
    std::lock_guard<std::mutex> lock(impl_->mutex);
    if (!impl_->channel || impl_->stopping) throw error(XBUS_ERR_INVALID_STATE);
    const auto rc = xbus_module_ready(impl_->channel);
    if (rc != XBUS_OK) throw error(rc);
    impl_->ready_sent = true;
    impl_->phase = State::Ready;
}

void Module::stop() noexcept {
    auto self = impl_;
    if (!self) return;
    const bool callback = impl::current && impl::current->self == self.get();
    // handler 可能正在析构业务对象。等它退栈后再唤醒控制线程，避免并发调用派生类钩子。
    // 控制线程自身的 on_start 等钩子仍须立即取消启动。
    if (callback && impl::current->dispatching) {
        impl::current->stop_on_return = true;
        return;
    }
    std::unique_lock<std::mutex> owner(self->owner, std::defer_lock);
    if (!callback) owner.lock();
    self->request_stop();
    if (!callback && self->controller.joinable()) self->controller.join();
}

Module::Activity Module::activity() const noexcept {
    if (!impl_) return {};
    return {impl_->calls.load(std::memory_order_relaxed), impl_->failures.load(std::memory_order_relaxed),
            impl_->active_streams.load(std::memory_order_relaxed), impl_->reconnects.load(std::memory_order_relaxed)};
}

Module::State Module::state() const noexcept {
    if (!impl_) return State::Stopped;
    std::lock_guard<std::mutex> lock(impl_->mutex);
    return impl_->phase;
}

bool Module::running() const noexcept {
    const auto s = state();
    return s == State::Registered || s == State::Ready;
}

uint32_t Module::module_id() const noexcept {
    if (!impl_) return 0;
    std::lock_guard<std::mutex> lock(impl_->mutex);
    return impl_->channel ? xbus_channel_module_id(impl_->channel) : 0;
}

const std::string& Module::name() const noexcept {
    static const std::string empty;
    return impl_ ? impl_->name : empty;
}

xbus_channel* Module::raw() const noexcept {
    if (!impl_) return nullptr;
    std::lock_guard<std::mutex> lock(impl_->mutex);
    return impl_->channel;
}

}  // namespace xiya::bus
