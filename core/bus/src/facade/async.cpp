#include <xiya/bus/async.hpp>
#include <xiya/bus/bus.hpp>
#include <xiya/json/template.hpp>
#include "facade_common.h"
#include "json_cache.hpp"
#include "../bus_local.h"
#include "../kernel/lease.hpp"
#include "../kernel/ticket_table.hpp"
#include "../kernel/dispatcher.hpp"
#include "../kernel/dependencies.hpp"
#include "../kernel/scheduler.hpp"
#include "../kernel/page_timers.hpp"
#include "../kernel/executor.hpp"

#include <algorithm>
#include <array>
#include <climits>
#include <string_view>
#include <atomic>
#include <cerrno>
#include <limits>
#include <cstring>
#include <fcntl.h>
#include <poll.h>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>

namespace xiya::bus {
namespace {
constexpr std::size_t body_limit = XBUS_ASSEMBLY_MAX;
using kernel::bit;
using kernel::index_of;
using kernel::page_size;
static_assert(std::atomic<uint64_t>::is_always_lock_free && std::atomic<void*>::is_always_lock_free);

using kernel::Sleeper;
thread_local bool dispatching_callback = false;

void validate(const std::string& module, const std::string& op, std::string_view body) {
    auto name_ok = [](const std::string& s, bool dot) {
        if (s.empty() || s.size() > 64) return false;
        for (unsigned char c : s) if (c <= 32 || c == 127 || (!dot && c == '.')) return false;
        return true;
    };
    if (!name_ok(module, false) || !name_ok(op, true) ||
        body.find('\0') != std::string_view::npos) throw error(XBUS_ERR_INVALID_ARG);
    if (body.size() > body_limit) throw error(XBUS_ERR_TOO_LARGE);
}
}

struct Endpoint::Binding {
    std::string module, op;
    std::atomic<uint64_t> address{0};
    std::atomic<unsigned> cache_slot{64};
    std::optional<json::JsonTemplate> plan;
    Binding(std::string m, std::string o) : module(std::move(m)), op(std::move(o)) {}
};

struct Client::impl : std::enable_shared_from_this<Client::impl> {
    struct Node;
    using Page = kernel::TicketPage<Node>;
    using Block = kernel::TicketBlock;
    // 取消、超时或提前领取都不能缩短模块对输入的借用期。
    struct Packet {
        kernel::LeaseCount leases;
        std::atomic<Ticket> completed{0};
        Page* page = nullptr;
        impl* owner = nullptr;
        std::string module, op, body, operation, output;
        facade::JsonLoan loan;
        const char* bytes() const { return loan ? loan.body().c_str() : body.c_str(); }
        std::size_t length() const { return loan ? loan.body().size() : body.size(); }
        int code = 0;
        long long at = 0;
        static void retain(void* ptr) {
            static_cast<Packet*>(ptr)->leases.retain();
        }
        static void release(void* ptr) {
            auto* p = static_cast<Packet*>(ptr);
            if (p->leases.release_last()) delete p;
        }
    };
    // 登记时就预留通知对象。完成队列的领取和用户回调各有自己的结果所有权。
    struct Notification {
        Ticket ticket = 0;
        Callback fn;
        Result result = Result::failure(XBUS_ERR_INTERNAL);
        Notification* next = nullptr;
    };
    struct Node {
        Page* page = nullptr;
        Ticket id = 0, parent = 0;
        uint64_t schema = 0;
        long long deadline = 0, expires = 0;
        unsigned origin = 0;
        std::size_t children = 0, finished = 0, remaining = 0;
        bool group = false, sealed = false, registered = false, sync = false;
        enum State { Blocked, Runnable, Local, Wire, Done } state = Blocked;
        int code = 0;
        std::string reply;
        std::unique_ptr<Notification> callback;
        std::shared_ptr<Endpoint::Binding> binding;
        std::unique_ptr<Packet, decltype(&Packet::release)> packet{nullptr, Packet::release};
        xb_bulk* bulk = nullptr;
        // 直接后继链与父子链独立。领取前已从所有依赖链摘除。
        Node *before = nullptr, *successors = nullptr, *next = nullptr, *prev = nullptr;
        Node *first_child = nullptr, *sibling = nullptr, *prior = nullptr;
        Node *older = nullptr, *newer = nullptr, *propagate = nullptr;
        Node *run_next = nullptr, *run_prev = nullptr;
        ~Node() { xb_bulk_release(bulk); }
        bool done() const { return state == Done; }
    };
    kernel::TicketTable<Node> tickets;
    kernel::PageTimers<Node> timers;
    Notification *notify_head = nullptr, *notify_tail = nullptr;
    std::size_t async_pending = 0;
    Node *oldest = nullptr, *latest = nullptr;
    kernel::RunnableQueue<Node> runnable;
    std::size_t outstanding = 0;
    ClientOptions options;
    std::array<char, 33> route_domain{};
    int retention;
    std::atomic<xbus_channel*> channel{nullptr};
    std::atomic<int> interrupt_fd{-1};
    std::atomic<unsigned> interrupters{0};
    std::atomic<bool> closed{false}, closing{false}, retired{false};
    std::atomic<bool> callbacks_due{false}, readable{false}, watching{false};
    std::atomic<int> poll_fd{-1};
    std::atomic<short> interest{0};
    long long write_due = 0;
    std::atomic<long long> due{INT64_MAX};
    alignas(64) std::atomic<Block*> arrivals{nullptr};
    // 0 表示批尾或独立回复已发布。批中结果可随时主动领取，后台最迟在下一毫秒检查。
    std::atomic<long long> publish_due{INT64_MAX};
    impl* callback_next = nullptr;
    std::shared_ptr<impl> callback_keep;
    bool more_input = false;
    kernel::Dispatcher<Node> dispatcher;
    kernel::SerialExecutor executor;
    // 连接共享事件循环。只有网络输入、定时器、异步回调和已睡眠的等待者需要唤醒它。
    struct Service {
        struct Watch {
            std::weak_ptr<impl> client;
            Watch* next = nullptr;
        };
        std::atomic<Watch*> incoming{nullptr};
        std::atomic<bool> stopping{false}, notified{false};
        int wake[2]{-1,-1};
        std::thread thread, callback_thread;
        Sleeper callback_event;
        std::atomic<impl*> callbacks{nullptr};
        void queue_callbacks(impl& client) noexcept {
            client.callback_keep = client.shared_from_this();
            client.callback_next = callbacks.load();
            while (!callbacks.compare_exchange_weak(client.callback_next, &client)) {}
            if (!client.callback_next) callback_event.wake();
        }
        void callback_loop() {
            for (;;) {
                callback_event.wait();
                auto* pending = callbacks.exchange(nullptr);
                while (pending) {
                    auto* next = pending->callback_next;
                    auto client = std::move(pending->callback_keep);
                    client->dispatch_callbacks();
                    pending = next;
                }
                if (stopping.load() && !callbacks.load()) return;
            }
        }
        Service() {
            if (!callback_event.valid()) throw error(XBUS_ERR_UNAVAILABLE);
            if (pipe(wake)) throw error(XBUS_ERR_UNAVAILABLE);
            try {
                for (int fd : wake)
                    if (fcntl(fd, F_SETFD, FD_CLOEXEC) || fcntl(fd, F_SETFL, O_NONBLOCK))
                        throw error(XBUS_ERR_UNAVAILABLE);
                callback_thread = std::thread([this] { callback_loop(); });
                thread = std::thread([this] { loop(); });
            } catch (...) {
                stopping.store(true);
                if (callback_thread.joinable()) { callback_event.wake(); callback_thread.join(); }
                ::close(wake[0]); ::close(wake[1]);
                throw;
            }
        }
        ~Service() {
            stopping.store(true);
            signal();
            thread.join();
            callback_event.wake();
            callback_thread.join();
            ::close(wake[0]); ::close(wake[1]);
            auto* item = incoming.exchange(nullptr);
            while (item) { auto* next = item->next; delete item; item = next; }
        }
        void add(const std::shared_ptr<impl>& client) {
            auto* item = new Watch{client};
            item->next = incoming.load();
            while (!incoming.compare_exchange_weak(item->next, item)) {}
            signal();
        }
        void signal() noexcept {
            if (notified.exchange(true)) return;
            ssize_t n;
            do { n = write(wake[1], "!", 1); } while (n < 0 && errno == EINTR);
        }
        void loop() {
            std::vector<std::weak_ptr<impl>> clients;
            std::vector<pollfd> fds;
            std::vector<std::shared_ptr<impl>> readers;
            while (!stopping.load()) {
                notified.store(false);
                if (stopping.load()) break;
                for (auto* p = incoming.exchange(nullptr); p;) {
                    auto* next = p->next;
                    clients.push_back(std::move(p->client));
                    delete p;
                    p = next;
                }
                long long until = INT64_MAX;
                fds.clear(); readers.clear();
                fds.push_back({wake[0], POLLIN, 0});
                for (auto it = clients.begin(); it != clients.end();) {
                    auto s = it->lock();
                    if (!s || s->retired.load()) {
                        if (it == clients.end() - 1) { clients.pop_back(); break; }
                        *it = std::move(clients.back());
                        clients.pop_back();
                        continue;
                    }
                    ++it;
                    auto next = s->due.load();
                    if (s->arrivals.load()) next = std::min(next, s->publish_due.load());
                    if (s->readable.load() || next <= xb_now_ms())
                        s->drive();
                    if (s->retired.load()) continue;
                    until = std::min(until, s->due.load());
                    if (s->arrivals.load()) until = std::min(until, s->publish_due.load());
                    int fd = s->poll_fd.load();
                    if (fd >= 0) {
                        readers.push_back(s);
                        fds.push_back({fd, s->interest.load(), 0});
                    }
                }
                if (notified.load() || stopping.load()) continue;
                int ms = until == INT64_MAX ? -1 :
                    int(std::clamp(until - xb_now_ms(), 0LL, static_cast<long long>(INT_MAX)));
                if (poll(fds.data(), fds.size(), ms) <= 0) continue;
                if (fds[0].revents) {
                    char bytes[128];
                    while (read(wake[0], bytes, sizeof bytes) > 0) {}
                }
                for (size_t k = 0; k < readers.size(); ++k)
                    if (fds[k+1].revents) readers[k]->readable.store(true);
            }
        }
    };
    static Service& service() {
        static Service shared;
        return shared;
    }
    Service& events;
    explicit impl(ClientOptions opts, int ttl)
        : options(std::move(opts)), retention(ttl), events(service()) {
        if (ttl < 1) throw error(XBUS_ERR_INVALID_ARG);
        options.socket_path = facade::socket_path_or_default(options.socket_path);
        xbus_channel* ch = nullptr;
        auto rc = xb_async_open(options.socket_path.c_str(), options.name.c_str(), &ch);
        if (rc != XBUS_OK) throw error(rc);
        std::memcpy(route_domain.data(), xb_channel_domain(ch), route_domain.size());
        channel.store(ch);
        interrupt_fd.store(xbus_channel_fd(ch));
    }
    ~impl() {
        if (auto* ch = channel.exchange(nullptr)) xbus_channel_close(ch);
    }

    template<class F> void invoke(F fn, int ms = 0, bool wait_on_close = false) {
        auto keep_alive = shared_from_this();
        executor.invoke(fn, ms, wait_on_close,
            [this](auto* local) { advance(local); },
            [this] { return arrivals.load() && !publish_due.load(); });
    }
    Node* find(Ticket t) noexcept { return tickets.find(t); }
    Node& at(Ticket t) {
        if (auto* n = find(t)) return *n;
        throw error(XBUS_ERR_INVALID_STATE);
    }
    void require_open() const {
        if (closing.load() || closed.load()) throw error(XBUS_ERR_CLOSED);
    }
    using Dependencies = kernel::Dependencies<Node>;
    using PlannedLinks = Dependencies::PlannedLinks;
    void check_links(const AsyncOptions& o, PlannedLinks* batch = nullptr) {
        if (!o.operation_id.empty() && (o.operation_id.find('\0') != std::string::npos ||
            !xb_operation_text_ok(o.operation_id.c_str()))) throw error(XBUS_ERR_INVALID_ARG);
        Dependencies::check(tickets, o, batch);
    }
    Node& prepare(std::string_view module, std::string_view op, std::string_view body,
                  uint64_t schema, const AsyncOptions& opts, unsigned origin, long long deadline,
                  bool sync, const Endpoint* bound, facade::JsonLoan* loan = nullptr) {
        // 计时堆每页最多一个位置。提交前一次性留出空间，发布后不再分配。
        if (tickets.needs_page()) timers.reserve_page(tickets.page_count());
        auto& n = tickets.acquire([&](Node& slot, Page* page) {
            if (schema) {
                if (!slot.packet || !slot.packet->leases.exclusive())
                    slot.packet.reset(new Packet);
                auto& p = *slot.packet;
                p.module.assign(module);
                p.op.assign(op);
                if (!loan || !*loan) p.body.assign(body);
                else p.body.clear();
                p.operation = opts.operation_id;
                p.owner = this;
                p.page = page;
                p.completed.store(0, std::memory_order_relaxed);
            }
        });
        if (loan && *loan) n.packet->loan = std::move(*loan);
        n.deadline = deadline;
        n.schema = schema;
        n.group = !schema;
        n.sync = sync;
        n.binding = bound ? bound->binding_ : nullptr;
        n.origin = origin;
        n.state = Node::Blocked;
        n.children = n.finished = 0;
        n.remaining = n.group ? 1 : 0;
        n.registered = n.sealed = false;
        n.code = 0;
        n.parent = 0;
        ++outstanding;
        if (!sync) ++async_pending;
        return n;
    }
    void release(Node& n) noexcept {
        timers.disarm(n);
        tickets.release(n);
        if (n.done()) {
            if (n.older) n.older->newer = n.newer; else oldest = n.newer;
            if (n.newer) n.newer->older = n.older; else latest = n.older;
            n.older = n.newer = nullptr;
        } else {
            --outstanding; // 批量准备失败，尚未建立依赖或投递。
            if (!n.sync) --async_pending;
        }
        // 清除 used 即还号。保留上一张票，下一次取号时推进本槽的代际。
        n.binding.reset();
        n.callback = nullptr;
        // 大请求不随空闲页长期驻留。worker 或发布者仍在使用时由最后一个引用归还。
        if (n.packet && (n.packet->loan || n.packet->body.capacity() > XBUS_MAX_MESSAGE))
            n.packet.reset();
        if (n.reply.capacity() > XBUS_MAX_MESSAGE) std::string{}.swap(n.reply);
        else n.reply.clear();
    }
    void attach(Node& n, const AsyncOptions& opts) noexcept {
        auto* before = find(opts.after);
        Dependencies::attach(n, find(opts.parent), before);
        timers.arm(n);
        if (n.before) return;
        if (before && before->code) finish(n, before->code);
        else if (!n.group) runnable.enqueue(n);
    }
    void finish(Node& root, int code, const char* data = nullptr, long long at_ms = 0) noexcept {
        if (root.done()) return;
        if (!at_ms) at_ms = xb_now_ms();
        if (data) {
            try { root.reply.assign(data); }
            catch (...) { code = XBUS_ERR_INTERNAL; root.reply.clear(); }
        }
        auto settle = [&](Node& n, int rc) {
            if (n.state == Node::Runnable) runnable.remove(n);
            dispatcher.completed(n);
            if (at_ms >= n.deadline) { rc = XBUS_ERR_TIMEOUT; n.reply.clear(); }
            xb_bulk_release(n.bulk);
            n.bulk = nullptr;
            // 取件只保留结果。若模块提前回包，其 Packet 引用继续持有缓存租约。
            if (n.packet && n.packet->loan) {
                if (n.packet->leases.exclusive()) n.packet->loan.reset();
                else n.packet.reset();
            }
            n.state = Node::Done;
            n.code = rc;
            n.expires = at_ms + retention;
            auto flag = bit(index_of(n.id));
            n.page->ready |= flag;
            if (n.sync) timers.disarm(n);
            else {
                --async_pending;
                timers.arm(n);
            }
            if (n.callback) {
                auto* item = n.callback.release();
                item->ticket = n.id;
                try { item->result = value(n); } catch (...) {}
                if (notify_tail) notify_tail->next = item; else notify_head = item;
                notify_tail = item;
                if (!callbacks_due.exchange(true)) events.queue_callbacks(*this);
            }
            --outstanding;
            n.older = latest;
            if (latest) latest->newer = &n; else oldest = &n;
            latest = &n;
        };
        Dependencies::propagate(tickets, root, code, settle,
            [this](Node& n) { runnable.enqueue(n); },
            [this](Node& n) { revoke(n); });
    }
    void revoke(Node& n) noexcept {
        auto* ch = channel.load();
        if (ch && !closing.load()) dispatcher.revoke(ch, n);
    }
    static void deposit(void* ctx, uint64_t t, int code, const char* data, void* movable, int more) noexcept {
        auto& p = *static_cast<Packet*>(ctx);
        p.at = xb_now_ms();
        p.code = code;
        p.output.clear();
        if (data) {
            auto* value = static_cast<std::string*>(movable);
            auto len = value ? value->size() : std::strlen(data);
            if (len > body_limit) p.code = XBUS_ERR_TOO_LARGE;
            else if (value) p.output.swap(*value);
            else try { p.output.assign(data, len); } catch (...) { p.code = XBUS_ERR_INTERNAL; }
        }
        auto* owner = p.owner;
        auto* page = p.page;
        // 先写取件号自己的结果，再发布页内位。模块仍持有发送时借出的引用。
        // 迟到的旧票至多触发一次空扫描，不能触碰已复用槽中的新 Packet。
        p.completed.store(t, std::memory_order_release);
        bool first = false;
        if (!page->posted.fetch_or(bit(index_of(t)), std::memory_order_acq_rel)) {
            auto* block = page->block;
            if (!block->dirty.fetch_or(page->flag, std::memory_order_acq_rel)) {
                auto* prior = owner->arrivals.load();
                do { block->next = prior; } while (!owner->arrivals.compare_exchange_weak(prior, block));
                first = !prior;
            }
        }
        // 同批可以跨页，多个模块也可同时写同一页。批尾无论是否首个置位都要发布。
        // 批首只安排一次兜底，避免后续 handler 阻塞、撤销或 defer 时漏掉已完成的票。
        if (more && !p.code) {
            if (!first) return;
            long long idle = INT64_MAX;
            owner->publish_due.compare_exchange_strong(idle, p.at + 1);
        } else if (!owner->publish_due.exchange(0) && !first) return;
        if (owner->watching.load()) owner->events.signal();
    }
    void drain() noexcept {
        if (!arrivals.load(std::memory_order_acquire)) return;
        // 先复位再摘链。并发到达的批尾要么被本轮摘走，要么保留下次唤醒。
        publish_due.store(INT64_MAX);
        for (auto* block = arrivals.exchange(nullptr); block;) {
            // 清位之后发布线程即可重新挂入同一块，必须先取走 next。
            auto* next = block->next;
            for (auto mask = block->dirty.exchange(0); mask; mask &= mask - 1) {
                auto& page = tickets.page(block->base + __builtin_ctzll(mask));
                auto bits = page.posted.exchange(0) & page.used & ~page.ready;
                for (; bits; bits &= bits - 1) {
                    auto& n = page.slots[__builtin_ctzll(bits)];
                    auto* p = n.packet.get();
                    if (n.state != Node::Local || !p ||
                        p->completed.load(std::memory_order_acquire) != n.id) continue;
                    n.reply.swap(p->output);
                    finish(n, p->code, nullptr, p->at);
                }
            }
            block = next;
        }
    }
    static Result consume(Node& n) {
        return n.code ? Result::failure(n.code, std::move(n.reply)) : Result::success(std::move(n.reply));
    }
    static Result value(const Node& n) {
        return n.code ? Result::failure(n.code, n.reply) : Result::success(n.reply);
    }
    static xb_submission submission(const Node& n) noexcept {
        auto* p = n.packet.get();
        return {n.id, n.schema, p->module.c_str(), p->op.c_str(), p->bytes(), p->length(),
                n.deadline, n.origin, 0, p->operation.empty() ? nullptr : p->operation.c_str(),
                p, Packet::retain, Packet::release, n.binding ? n.binding->address.load() : 0, n.sync};
    }
    // 每次从就绪队列中选择最多 64 张票，允许跨取件页。
    void flush() noexcept {
        auto* ch = channel.load();
        if (!ch) return;
        while (!runnable.empty() && !closing.load()) {
            xb_submission batch[page_size];
            Node* nodes[page_size];
            unsigned count = runnable.take(nodes, xb_now_ms(), [this](Node& n) {
                finish(n, XBUS_ERR_TIMEOUT);
            });
            for (unsigned i = 0; i < count; ++i) batch[i] = submission(*nodes[i]);
            if (!count) continue;
            dispatcher.send(ch, nodes, batch, count, deposit,
                [this](Node& n, int rc) { finish(n, rc); });
        }
    }
    void receive() noexcept {
        auto* ch = channel.load();
        if (!ch || !dispatcher.has_wire()) { more_input = false; return; }
        for (unsigned i = 0; i < page_size; ++i) {
            xbus_message m{};
            auto rc = xbus_channel_read(ch, &m, 0);
            more_input = rc == XBUS_OK;
            if (rc != XBUS_OK) {
                xbus_message_free(&m);
                if (rc != XBUS_ERR_TIMEOUT) shutdown();
                break;
            }
            auto* n = find(m.req_id);
            if (!n || n->state != Node::Wire) {
                if (m.kind == XBUS_STREAM_OPEN) dispatcher.reject(ch, m.req_id, XBUS_ERR_CLOSED);
            } else if (m.kind == XBUS_REPLY) {
                dispatcher.wire_reply();
                finish(*n, m.error_code, m.body);
            } else if (m.kind == XBUS_STREAM_ERROR || m.kind == XBUS_STREAM_CANCEL) {
                finish(*n, m.error_code ? m.error_code : XBUS_ERR_CLOSED);
            } else if (m.kind >= XBUS_STREAM_OPEN) {
                const char* data = nullptr;
                int code = 0;
                int err = xb_ticket_bulk(ch, &n->bulk, &m, n->deadline, &data, &code);
                if (err) {
                    xb_tx_discard(ch, n->id);
                    dispatcher.reject(ch, n->id, err);
                    finish(*n, err);
                } else if (data) {
                    dispatcher.wire_reply();
                    finish(*n, code, data);
                }
            }
            xbus_message_free(&m);
            if (!dispatcher.has_wire()) { more_input = false; break; }
        }
    }
    void expire(long long now) noexcept {
        timers.expire(now, [this](Node& n) { release(n); }, [this](Node& n) {
            revoke(n);
            finish(n, XBUS_ERR_TIMEOUT);
        });
    }
    void shutdown() noexcept {
        if (closed.load()) return;
        closing.store(true);
        interrupt_fd.store(-1);
        while (interrupters.load()) std::this_thread::yield();
        drain();
        for (std::size_t i = 0; i < tickets.page_count(); ++i) {
            auto& p = tickets.page(i);
            for (auto bits = p.used & ~p.ready; bits; bits &= bits - 1)
                finish(p.slots[__builtin_ctzll(bits)], XBUS_ERR_CLOSED);
        }
        poll_fd.store(-1);
        auto* ch = channel.exchange(nullptr);
        write_due = 0;
        if (ch) {
            xb_tx_discard(ch, 0);
            xb_cancel_local(ch, 0);
            xbus_channel_close(ch);
        }
        drain(); // close 已等待所有发布者退出，归还最后一批撤销通知的引用。
        more_input = false;
        closed.store(true);
        events.signal();
    }
    void schedule() noexcept {
        // 连接关闭后仍需回收未领取的公开结果。最后一张票失效时才移出事件循环。
        if (closed.load() && timers.empty()) retired.store(true);
        long long next = timers.next_deadline();
        bool observe = executor.has_waiters() || async_pending;
        next = executor.next_deadline(next);
        watching.store(observe);
        if (observe && arrivals.load()) next = std::min(next, publish_due.load());
        if (more_input || !runnable.empty()) next = 0;
        short mask = (dispatcher.has_wire() ? POLLIN : 0) | (write_due ? POLLOUT : 0);
        if (write_due) next = std::min(next, write_due);
        int fd = mask ? interrupt_fd.load() : -1;
        auto old_mask = interest.exchange(mask);
        auto old_fd = poll_fd.exchange(fd);
        auto old_due = due.exchange(next);
        if (old_mask != mask || old_fd != fd || next < old_due || !next) events.signal();
    }
    void drive() noexcept {
        executor.drive([this](auto* local) { advance(local); });
    }
    void advance(kernel::SerialExecutor::Command* local) noexcept {
        if (readable.exchange(false) || more_input) receive();
        drain();
        expire(xb_now_ms());
        executor.commands(local, closed);
        flush();
        if (auto* ch = channel.load()) {
            write_due = xb_tx_pump(ch);
            if (write_due < 0) shutdown();
        }
        if (arrivals.load() && !publish_due.load()) drain();
        executor.retry_waiters(closed);
        schedule();
    }
    // notify 保持同步写完才返回。只有调用方休眠，事件循环可继续服务其他连接。
    xbus_code notify(xbus_message& m, const json::JsonBody* body) {
        xbus_code receipt = XBUS_ERR_OPERATION_IN_PROGRESS;
        bool queued = false;
        invoke([&] {
            if (queued) return receipt != XBUS_ERR_OPERATION_IN_PROGRESS;
            auto* ch = channel.load();
            if (!ch || closing.load()) { receipt = XBUS_ERR_CLOSED; return true; }
            auto loan = body ? facade::json_cache(ch, m.dst, body->plan(), nullptr) : facade::JsonLoan{};
            if (loan) {
                try { loan.body().copy_from(*body); }
                catch (const std::bad_alloc&) { loan.reset(); }
            }
            xbus_message msg = m;
            if (loan) msg.body = const_cast<char*>(loan.body().c_str());
            auto rc = xb_tx_notify(ch, &msg, body ? body->size() : 0, &receipt);
            if (rc != XBUS_OK) { receipt = rc; return true; }
            queued = true;
            return false;
        }, -1);
        return receipt;
    }
    static bool collectible(const Node& n) noexcept { return n.done(); }
    void dispatch_callbacks() noexcept {
        for (;;) {
            std::unique_ptr<Notification> item;
            invoke([&] {
                if (!notify_head) callbacks_due.store(false);
                else {
                    item.reset(notify_head);
                    notify_head = item->next;
                    if (!notify_head) notify_tail = nullptr;
                }
                return true;
            });
            if (!item) break;
            dispatching_callback = true;
            try { item->fn(item->ticket, item->result); } catch (...) {}
            item.reset();
            dispatching_callback = false;
        }
    }
    void wait_callbacks() {
        if (!dispatching_callback && callbacks_due.load())
            invoke([&] { return !callbacks_due.load(); }, -1, true);
    }
    // 按页编译等待集合。重复唤醒时只看页掩码；其他取件者归还了槽，再核对完整票号。
    struct Selection {
        struct Mask {
            Page* page = nullptr;
            uint64_t bits = 0, revision = 0;
            bool changed() const { return revision != page->revision; }
            bool matches(bool any) const {
                const auto hits = page->ready & bits;
                return any ? hits != 0 : hits == bits;
            }
        };
        Mask local;
        std::vector<Mask> extra;

        Mask& mask_for(Page* page) {
            if (!local.page) local.page = page;
            if (page == local.page) return local;
            // 构造期间由 drive 独占。只缓存下标，其他等待者留下的提示须核对页地址。
            auto& i = page->selection_index;
            if (i >= extra.size() || extra[i].page != page) {
                i = extra.size();
                extra.push_back({page});
            }
            return extra[i];
        }

        void prepare(impl& s, const std::vector<Ticket>& ids) {
            if (ids.empty()) throw error(XBUS_ERR_INVALID_ARG);
            if (!local.page) {
                for (auto t : ids) {
                    auto* page = s.at(t).page;
                    auto& mask = mask_for(page);
                    auto flag = bit(index_of(t));
                    if (mask.bits & flag) throw error(XBUS_ERR_INVALID_ARG);
                    mask.bits |= flag;
                    mask.revision = page->revision;
                }
                return;
            }
            bool changed = local.changed();
            for (const auto& row : extra) changed |= row.changed();
            if (!changed) return;
            for (auto t : ids) s.at(t);
            local.revision = local.page->revision;
            for (auto& row : extra) row.revision = row.page->revision;
        }
        bool ready(impl& s, const std::vector<Ticket>& ids, bool any = false) {
            prepare(s, ids);
            if (local.matches(any) == any) return any;
            for (const auto& row : extra)
                if (row.matches(any) == any) return any;
            return !any;
        }
    };
};

Client::Client() : Client(ClientOptions{}) {}
Client::Client(ClientOptions options) : Client(std::move(options), 30000) {}
Client::Client(ClientOptions options, int ttl)
    : state_(std::make_shared<impl>(std::move(options), ttl)) {
    state_->events.add(state_);
}
Client::~Client() { close(); }
Client::Client(Client&&) noexcept = default;
Client& Client::operator=(Client&& other) noexcept {
    if (this != &other) { close(); state_ = std::move(other.state_); }
    return *this;
}
Client::impl& Client::runtime() const {
    if (!state_) throw error(XBUS_ERR_CLOSED);
    return *state_;
}
void Client::close() noexcept {
    auto s = state_;
    if (!s) return;
    if (s->closed.load()) {
        s->wait_callbacks();
        return;
    }
    s->closing.store(true);
    s->interrupters.fetch_add(1);
    int fd = s->interrupt_fd.load();
    if (fd >= 0) ::shutdown(fd, SHUT_RDWR);
    s->interrupters.fetch_sub(1);
    s->invoke([&] { s->shutdown(); return true; });
    s->wait_callbacks();
}
bool Client::connected() const noexcept {
    auto s = state_;
    if (!s || s->closing.load()) return false;
    bool ok = false;
    s->invoke([&] {
        auto* ch = s->channel.load();
        ok = ch && !xbus_channel_is_closed(ch);
        return true;
    });
    return ok;
}
xbus_channel* Client::raw() const noexcept {
    return state_ ? state_->channel.load() : nullptr;
}
Stream Client::stream(const std::string& module, const std::string& op,
                      const std::string& params, int timeout_ms) {
    auto& s = runtime();
    s.require_open();
    xbus_stream* stream = nullptr;
    auto rc = xbus_stream_open(s.options.socket_path.c_str(), s.options.name.c_str(),
                               module.c_str(), op.c_str(), params.c_str(), timeout_ms, &stream);
    if (rc != XBUS_OK) throw error(rc);
    return Stream(stream);
}
Endpoint Client::bind(const std::string& module, const std::string& op) const {
    runtime().require_open();
    validate(module, op, "{}");
    return Endpoint(std::make_shared<Endpoint::Binding>(module, op));
}
Endpoint Client::bind(const std::string& module, const std::string& op,
                      const json::JsonTemplate& plan) const {
    auto endpoint = bind(module, op);
    auto& b = *endpoint.binding_;
    b.plan.emplace(plan);
    auto& s = runtime();
    s.invoke([&] {
        s.require_open();
        facade::json_cache(s.channel.load(), module.c_str(), plan.plan(), &b.cache_slot, true);
        return true;
    });
    return endpoint;
}
Ticket Client::submit_rendered(const Endpoint& e, const AsyncOptions& options, bool sync,
                               const void* ctx, Render render) {
    if (!e.binding_ || !e.binding_->plan) throw error(XBUS_ERR_INVALID_ARG);
    return submit_json(e.binding_->module, e.binding_->op, nullptr, options, sync, &e, ctx, render);
}
Result Client::call_rendered(const Endpoint& e, int ms, const void* ctx, Render render) {
    try { return collect(submit_rendered(e, {ms}, true, ctx, render)); }
    catch (const error& err) { return Result::failure(err.code()); }
    catch (const std::invalid_argument&) { return Result::failure(XBUS_ERR_INVALID_ARG); }
    catch (const std::length_error&) { return Result::failure(XBUS_ERR_TOO_LARGE); }
}
std::vector<Ticket> Client::submit_rows(const Endpoint& endpoint, const AsyncOptions& opts,
                                        std::size_t count, const void* rows, RenderRow render) {
    auto& s = runtime();
    auto* binding = endpoint.binding_.get();
    if (!binding || !binding->plan) throw error(XBUS_ERR_INVALID_ARG);
    if (!opts.timeout_ms) throw error(XBUS_ERR_TIMEOUT);
    const auto deadline = opts.timeout_ms < 0 ? INT64_MAX : xb_now_ms() + opts.timeout_ms;
    const auto origin = xb_hot_origin(s.route_domain.data());
    const auto& plan = *binding->plan;
    std::vector<Ticket> ids;
    ids.reserve(count);
    s.invoke([&] {
        s.require_open();
        s.check_links(opts);
        json::JsonBody scratch(0);
        try {
            while (ids.size() < count) {
                const auto width = std::min<std::size_t>(page_size, count - ids.size());
                facade::JsonLoan loans[page_size];
                facade::json_cache_batch(s.channel.load(), binding->module.c_str(), plan.plan(),
                                         &binding->cache_slot, loans, width);
                for (std::size_t k = 0; k < width; ++k) {
                    auto& body = loans[k] ? loans[k].body() : scratch;
                    render(rows, ids.size(), plan, body);
                    if (body.size() > body_limit) throw error(XBUS_ERR_TOO_LARGE);
                    auto& n = s.prepare(binding->module, binding->op, body.view(), body.template_id(),
                                        opts, origin, deadline, false, &endpoint, &loans[k]);
                    ids.push_back(n.id);
                }
            }
        } catch (...) {
            // 未挂到依赖树和模块邮箱，整批原地还号。
            for (auto id : ids) s.release(s.at(id));
            throw;
        }
        for (auto id : ids) s.attach(s.at(id), opts);
        return true;
    });
    return ids;
}

Ticket Client::submit_json(const std::string& module, const std::string& op,
                           const json::JsonBody* source, const AsyncOptions& o, bool sync,
                           const Endpoint* bound, const void* ctx, Render render) {
    auto& s = runtime();
    if (!o.timeout_ms) throw error(XBUS_ERR_TIMEOUT);
    const auto deadline = o.timeout_ms < 0 ? INT64_MAX : xb_now_ms() + o.timeout_ms;
    if (source && (!source->template_id() || !source->size())) throw error(XBUS_ERR_INVALID_ARG);
    if (source) validate(module, op, source->view());
    auto* binding = bound ? bound->binding_.get() : nullptr;
    auto plan = source ? source->plan() : binding->plan->plan();
    const auto origin = xb_hot_origin(s.route_domain.data());
    Ticket id;
    s.invoke([&] {
        s.require_open();
        s.check_links(o);
        auto loan = facade::json_cache(s.channel.load(), module.c_str(), plan,
                                       binding ? &binding->cache_slot : nullptr);
        // 没有本机 Broker、缓存禁用或暂时占满时，使用请求自己的正文。
        json::JsonBody local(0);
        auto& body = loan ? loan.body() : local;
        if (render) render(ctx, *binding->plan, body);
        else if (loan) {
            try { body.copy_from(*source); }
            catch (const std::bad_alloc&) { loan.reset(); }
        }
        const auto& input = (loan || render) ? body : *source;
        if (input.size() > body_limit) throw error(XBUS_ERR_TOO_LARGE);
        auto& n = s.prepare(module, op, input.view(), input.template_id(), o, origin,
                            deadline, sync, bound, &loan);
        id = n.id;
        s.attach(n, o);
        return true;
    });
    return id;
}
Ticket Client::submit_impl(const std::string& module, const std::string& op,
                           const char* bytes, std::size_t size, uint64_t schema,
                           const AsyncOptions& o, bool sync, const Endpoint* bound) {
    auto& s = runtime();
    if (!o.timeout_ms) throw error(XBUS_ERR_TIMEOUT);
    long long deadline = o.timeout_ms < 0 ? INT64_MAX : xb_now_ms() + o.timeout_ms;
    if (!schema || !bytes) throw error(XBUS_ERR_INVALID_ARG);
    std::string_view body(bytes, size);
    validate(module, op, body);
    if (schema == UINT64_MAX && !xb_body_is_json(bytes)) throw error(XBUS_ERR_INVALID_ARG);
    auto origin = xb_hot_origin(s.route_domain.data());
    Ticket id;
    s.invoke([&] {
        s.require_open();
        s.check_links(o);
        auto& n = s.prepare(module, op, body, schema, o, origin, deadline, sync, bound);
        id = n.id;
        s.attach(n, o);
        return true;
    });
    return id;
}
Ticket Client::submit(const std::string& module, const std::string& op,
                      const std::string& body, AsyncOptions opts) {
    return submit_impl(module, op, body.c_str(), body.size(), UINT64_MAX, opts, false);
}
Ticket Client::submit(const std::string& module, const std::string& op,
                      const json::JsonBody& body, AsyncOptions opts) {
    return submit_json(module, op, &body, opts, false, nullptr);
}
Ticket Client::submit(const Endpoint& e, const std::string& body, AsyncOptions opts) {
    if (!e.binding_) throw error(XBUS_ERR_INVALID_ARG);
    return submit_impl(e.binding_->module, e.binding_->op, body.c_str(), body.size(),
                       UINT64_MAX, opts, false, &e);
}
Ticket Client::submit(const Endpoint& e, const json::JsonBody& body, AsyncOptions opts) {
    if (!e.binding_) throw error(XBUS_ERR_INVALID_ARG);
    return submit_json(e.binding_->module, e.binding_->op, &body, opts, false, &e);
}

std::vector<Ticket> Client::submit_batch(const std::vector<AsyncCall>& calls) {
    auto& s = runtime();
    auto start = xb_now_ms();
    auto origin = xb_hot_origin(s.route_domain.data());
    for (const auto& c : calls) {
        validate(c.module, c.op, c.body);
        if (!c.options.timeout_ms) throw error(XBUS_ERR_TIMEOUT);
        if (!xb_body_is_json(c.body.c_str()))
            throw error(XBUS_ERR_INVALID_ARG);
    }
    std::vector<Ticket> ids;
    ids.reserve(calls.size());
    std::vector<impl::Node*> nodes;
    nodes.reserve(calls.size());
    s.invoke([&] {
        s.require_open();
        impl::PlannedLinks planned;
        for (const auto& c : calls) s.check_links(c.options, &planned);
        try {
            for (const auto& c : calls) {
                auto& n = s.prepare(c.module, c.op, c.body, UINT64_MAX, c.options, origin,
                                    c.options.timeout_ms < 0 ? INT64_MAX : start + c.options.timeout_ms,
                                    false, nullptr);
                nodes.push_back(&n);
                ids.push_back(n.id);
            }
        } catch (...) {
            for (auto* n : nodes) s.release(*n);
            throw;
        }
        for (size_t k = 0; k < calls.size(); ++k) s.attach(*nodes[k], calls[k].options);
        return true;
    });
    return ids;
}

Ticket Client::group(int ms, Ticket parent) {
    if (!ms) throw error(XBUS_ERR_TIMEOUT);
    auto deadline = ms < 0 ? INT64_MAX : xb_now_ms() + ms;
    auto& s = runtime();
    Ticket id;
    AsyncOptions opts{ms, parent};
    s.invoke([&] {
        s.require_open();
        s.check_links(opts);
        auto& n = s.prepare({}, {}, {}, 0, opts, 0, deadline, false, nullptr);
        id = n.id;
        s.attach(n, opts);
        return true;
    });
    return id;
}
void Client::seal(Ticket t) {
    auto& s = runtime();
    s.invoke([&] {
        auto& n = s.at(t);
        if (impl::Dependencies::seal(n)) s.finish(n, n.code);
        return true;
    });
}
Progress Client::progress(Ticket t) const {
    auto& s = runtime();
    Progress result{};
    s.invoke([&] {
        auto& n = s.at(t);
        result = {n.parent, n.children, n.finished, n.sealed, n.done()};
        return true;
    });
    return result;
}
bool Client::cancel(Ticket t) {
    auto& s = runtime();
    bool cancelled = false;
    s.invoke([&] {
        s.drain();
        auto& n = s.at(t);
        if (!n.done()) {
            s.revoke(n);
            s.finish(n, XBUS_ERR_CANCELLED);
            cancelled = true;
        }
        return true;
    });
    return cancelled;
}
bool Client::wait(Ticket t, int ms) const {
    auto& s = runtime();
    bool ready = false;
    s.invoke([&] { return (ready = s.at(t).done()); }, ms);
    return ready;
}
Ticket Client::wait_any(const std::vector<Ticket>& ids, int ms) const {
    auto& s = runtime();
    Ticket first = 0;
    impl::Selection selected;
    s.invoke([&] {
        if (!selected.ready(s, ids, true)) return false;
        for (auto t : ids) if (s.at(t).done()) { first = t; return true; }
        return false;
    }, ms);
    return first;
}
bool Client::wait_all(const std::vector<Ticket>& ids, int ms) const {
    auto& s = runtime();
    impl::Selection selected;
    bool ready = false;
    s.invoke([&] {
        return (ready = selected.ready(s, ids));
    }, ms);
    return ready;
}
std::vector<Result> Client::collect_batch(const std::vector<Ticket>& ids, int ms) {
    auto& s = runtime();
    impl::Selection selected;
    std::vector<Result> replies;
    replies.reserve(ids.size());
    s.invoke([&] {
        if (!selected.ready(s, ids)) return false;
        for (auto t : ids) {
            auto& n = s.at(t);
            replies.push_back(s.consume(n));
            s.release(n);
        }
        return true;
    }, ms);
    return replies;
}
std::optional<Result> Client::try_collect(Ticket t) {
    auto& s = runtime();
    std::optional<Result> result;
    s.invoke([&] {
        auto& n = s.at(t);
        if (!s.collectible(n)) return false;
        result.emplace(s.consume(n));
        s.release(n);
        return true;
    });
    return result;
}
Result Client::collect(Ticket t, int ms) {
    auto& s = runtime();
    auto result = Result::failure(XBUS_ERR_TIMEOUT);
    s.invoke([&] {
        auto& n = s.at(t);
        if (!s.collectible(n)) return false;
        result = s.consume(n);
        s.release(n);
        return true;
    }, ms);
    return result;
}
std::optional<Completion> Client::collect_next(int ms) {
    auto& s = runtime();
    std::optional<Completion> result;
    s.invoke([&] {
        for (auto* n = s.oldest; n; n = n->newer) if (!n->sync && s.collectible(*n)) {
            result.emplace(Completion{n->id, s.consume(*n)});
            s.release(*n);
            return true;
        }
        return false;
    }, ms);
    return result;
}
std::vector<Completion> Client::drain_ready() {
    auto& s = runtime();
    std::vector<Completion> result;
    s.invoke([&] {
        size_t count = 0;
        for (auto* n = s.oldest; n; n = n->newer) if (!n->sync && s.collectible(*n)) ++count;
        result.reserve(count);
        for (auto* n = s.oldest; n;) {
            auto* next = n->newer;
            if (!n->sync && s.collectible(*n)) {
                result.push_back({n->id, s.consume(*n)});
                s.release(*n);
            }
            n = next;
        }
        return true;
    });
    return result;
}
void Client::on_complete(Ticket t, Callback callback) {
    if (!callback) throw error(XBUS_ERR_INVALID_ARG);
    auto& s = runtime();
    std::optional<Result> ready;
    s.invoke([&] {
        auto& n = s.at(t);
        if (n.registered) throw error(XBUS_ERR_INVALID_STATE);
        if (n.done()) ready.emplace(s.value(n));
        else {
            n.callback = std::make_unique<impl::Notification>();
            n.callback->fn = std::move(callback);
        }
        n.registered = true;
        return true;
    });
    if (ready) callback(t, *ready);
}
std::size_t Client::pending() const {
    auto& s = runtime();
    size_t count;
    s.invoke([&] { count = s.outstanding; return true; });
    return count;
}

Result Client::call(const std::string& module, const std::string& op, const std::string& body,
                    int ms, const std::string& operation) {
    try {
        return collect(submit_impl(module, op, body.c_str(), body.size(), UINT64_MAX,
                                   {ms, 0, 0, operation}, true));
    } catch (const error& e) { return Result::failure(e.code()); }
}
Result Client::call(const std::string& module, const std::string& op, const json::JsonBody& body,
                    int ms, const std::string& operation) {
    try {
        return collect(submit_json(module, op, &body, {ms, 0, 0, operation}, true, nullptr));
    } catch (const error& e) { return Result::failure(e.code()); }
}
Result Client::call(const Endpoint& e, const std::string& body, int ms) {
    if (!e.binding_) return Result::failure(XBUS_ERR_INVALID_ARG);
    try {
        return collect(submit_impl(e.binding_->module, e.binding_->op, body.c_str(), body.size(),
                                   UINT64_MAX, {ms}, true, &e));
    } catch (const error& err) { return Result::failure(err.code()); }
}
Result Client::call(const Endpoint& e, const json::JsonBody& body, int ms) {
    if (!e.binding_) return Result::failure(XBUS_ERR_INVALID_ARG);
    try {
        return collect(submit_json(e.binding_->module, e.binding_->op, &body, {ms}, true, &e));
    } catch (const error& err) { return Result::failure(err.code()); }
}
Result Client::notify(const std::string& module, const std::string& op, const std::string& body) {
    if (!state_) return Result::failure(XBUS_ERR_CLOSED);
    if (body.find('\0') != std::string::npos) return Result::failure(XBUS_ERR_INVALID_ARG);
    xbus_message m{};
    auto rc = xbus_message_notify(&m, module.c_str(), op.c_str(), body.c_str());
    if (rc == XBUS_OK) rc = state_->notify(m, nullptr);
    xbus_message_free(&m);
    return rc == XBUS_OK ? Result::success() : Result::failure(rc);
}
Result Client::notify(const std::string& module, const std::string& op, const json::JsonBody& body) {
    if (!state_) return Result::failure(XBUS_ERR_CLOSED);
    if (!body.template_id() || !body.size()) return Result::failure(XBUS_ERR_INVALID_ARG);
    xbus_message m{};
    m.kind = XBUS_NOTIFY;
    m.dst = const_cast<char*>(module.c_str());
    m.op = const_cast<char*>(op.c_str());
    m.body = const_cast<char*>(body.c_str());
    auto rc = state_->notify(m, &body);
    return rc == XBUS_OK ? Result::success() : Result::failure(rc);
}
} // namespace xiya::bus
