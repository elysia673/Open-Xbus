#include "kernel/dependencies.hpp"
#include "kernel/dispatcher.hpp"
#include "kernel/executor.hpp"
#include "kernel/page_timers.hpp"
#include "kernel/scheduler.hpp"
#include <cstdio>
#include <cstdlib>

using namespace xiya::bus;
#define CHECK(x) do { if (!(x)) { std::fprintf(stderr, "%d: %s\n", __LINE__, #x); std::abort(); } } while (0)

struct Node {
    enum State { Blocked, Runnable, Local, Wire, Done } state = Blocked;
    struct Binding { std::atomic<uint64_t> address{0}; };
    Binding* binding = nullptr;
    xb_bulk* bulk = nullptr;
    Ticket id = 0, parent = 0;
    kernel::TicketPage<Node>* page = nullptr;
    long long deadline = INT64_MAX, expires = 0;
    int code = 0;
    bool group = false, sealed = false;
    unsigned children = 0, remaining = 0, finished = 0;
    Node *run_next = nullptr, *run_prev = nullptr, *before = nullptr, *successors = nullptr;
    Node *prev = nullptr, *next = nullptr, *first_child = nullptr, *prior = nullptr;
    Node *sibling = nullptr, *propagate = nullptr;
    bool done() const noexcept { return state == Done; }
};

static void schedule() {
    kernel::RunnableQueue<Node> queue;
    Node a, b, c, d;
    a.deadline = 10;
    queue.enqueue(a);
    queue.enqueue(b);
    queue.enqueue(c);
    Node* batch[1];
    auto timeout = [&](Node& n) {
        CHECK(&n == &a && n.state == Node::Blocked);
        queue.remove(b);
        queue.enqueue(d);
    };
    CHECK(queue.take(batch, 10, timeout) == 1 && batch[0] == &c);
    CHECK(queue.take(batch, 10, timeout) == 1 && batch[0] == &d);
    CHECK(queue.empty());
}

static void deadlines() {
    kernel::TicketTable<Node> table;
    kernel::PageTimers<Node> timers;
    auto init = [](Node&, auto*) {};
    timers.reserve_page(0);
    auto& a = table.acquire(init);
    for (int i = 1; i < 64; ++i) table.acquire(init);
    timers.reserve_page(table.page_count());
    auto& b = table.acquire(init);
    a.deadline = 20;
    b.deadline = 10;
    timers.arm(a);
    timers.arm(b);
    CHECK(timers.next_deadline() == 10);
    unsigned timeouts = 0, releases = 0;
    auto release = [&](Node& n) { ++releases; table.release(n); };
    auto timeout = [&](Node& n) {
        CHECK(&n == &b);
        ++timeouts;
        n.state = Node::Done;
        n.expires = 30;
        timers.arm(n);
    };
    timers.expire(10, release, timeout);
    CHECK(timeouts == 1 && !releases && timers.next_deadline() == 20);
    timers.disarm(a);
    timers.expire(29, release, timeout);
    CHECK(timers.next_deadline() == 30 && !releases);
    timers.expire(30, release, timeout);
    CHECK(timers.empty() && releases == 1 && timeouts == 1);
}

static void dependencies() {
    using Links = kernel::Dependencies<Node>;
    kernel::TicketTable<Node> table;
    Node *first = nullptr, *last = nullptr;
    for (int i = 0; i < 4097; ++i) {
        auto& n = table.acquire([](Node&, auto*) {});
        Links::attach(n, nullptr, last);
        if (!first) first = &n;
        last = &n;
    }
    unsigned count = 0;
    auto settle = [&](Node& n, int rc) {
        CHECK(!n.done() && rc == XBUS_ERR_CANCELLED);
        ++count;
        n.state = Node::Done;
        n.code = rc;
    };
    auto unexpected = [](Node&) { CHECK(false); };
    Links::propagate(table, *first, XBUS_ERR_CANCELLED, settle, unexpected, unexpected);
    CHECK(count == 4097 && last->done() && !last->before && !first->successors);
    Links::propagate(table, *first, XBUS_ERR_CANCELLED, settle, unexpected, unexpected);
    CHECK(count == 4097);

    auto init = [](Node&, auto*) {};
    auto& group = table.acquire(init);
    group.group = true;
    group.remaining = 1;
    group.deadline = 100;
    auto& active = table.acquire(init);
    auto& blocked = table.acquire(init);
    active.state = Node::Wire;
    Links::attach(active, &group, nullptr);
    Links::attach(blocked, &group, &active);
    CHECK(!Links::seal(group) && group.remaining == 2 && blocked.deadline == 100);
    unsigned revoked = 0;
    auto revoke = [&](Node& n) {
        CHECK(!n.done() && (&n == &active || &n == &blocked));
        ++revoked;
    };
    Links::propagate(table, group, XBUS_ERR_CANCELLED, settle, unexpected, revoke);
    CHECK(revoked == 2 && count == 4100 && group.finished == 2 && !group.remaining);
    CHECK(!group.first_child && !active.successors && !blocked.before);
}

struct Transport {
    bool barrier = false;
    unsigned local_calls = 0, frames = 0, uploads = 0;
    int take_barrier(xbus_channel*) { return barrier; }
    void local(xbus_channel*, xb_submission* batch, unsigned, xb_publish_fn, void*) {
        ++local_calls;
        batch[0].local = 1;
        batch[0].route = 42;
    }
    int frame(xbus_channel*, const xb_submission* s) {
        ++frames;
        return s->length > 10 ? XBUS_ERR_TOO_LARGE : XBUS_OK;
    }
    int upload(xbus_channel*, const xb_submission* s, xb_bulk**) {
        CHECK(s->ticket == 3 && s->deadline == 200);
        ++uploads;
        return XBUS_OK;
    }
};

static void dispatch() {
    kernel::Dispatcher<Node> dispatcher;
    Node a, b, c, d;
    Node::Binding binding;
    a.binding = &binding;
    Node* nodes[] = {&a, &b, &c, &d};
    xb_submission batch[4]{};
    for (unsigned i = 0; i < 4; ++i) {
        batch[i].module = i == 3 ? "bus" : "module";
        batch[i].ticket = i + 1;
        batch[i].length = i < 2 ? 1 : 20;
        batch[i].deadline = 200;
    }
    auto finish = [&](Node& n, int rc) {
        CHECK(&n == &d && rc == XBUS_ERR_TOO_LARGE && !n.done());
        n.state = Node::Done;
    };
    Transport transport;
    auto send = [&](unsigned count) {
        dispatcher.send<decltype(finish), Transport&>(nullptr, nodes, batch, count, nullptr, finish, transport);
    };
    send(4);
    CHECK(a.state == Node::Local && binding.address == 42 && d.done());
    CHECK(b.state == Node::Wire && c.state == Node::Wire);
    CHECK(transport.frames == 3 && transport.uploads == 1);
    dispatcher.completed(b);
    CHECK(dispatcher.has_wire());
    dispatcher.completed(c);
    CHECK(!dispatcher.has_wire());
    transport.barrier = true;
    batch[0].local = 0;
    send(1);
    CHECK(a.state == Node::Wire && transport.local_calls == 1);
    dispatcher.completed(a);
    transport.barrier = false;
    send(1);
    CHECK(a.state == Node::Wire && transport.local_calls == 1);
    dispatcher.completed(a);
    dispatcher.wire_reply();
    send(1);
    CHECK(a.state == Node::Local && transport.local_calls == 2 && !dispatcher.has_wire());
}

static void execution() {
    kernel::SerialExecutor executor;
    std::atomic<bool> closed{false};
    auto round = [&](auto* local) {
        executor.commands(local, closed);
        executor.retry_waiters(closed);
    };
    unsigned completed = 0;
    std::thread workers[4];
    for (auto& worker : workers) worker = std::thread([&] {
        auto command = [&] { ++completed; return true; };
        for (int i = 0; i < 2000; ++i)
            executor.invoke(command, 0, false, round, [] { return false; });
    });
    for (auto& worker : workers) worker.join();
    CHECK(completed == 8000);
    unsigned attempts = 0;
    auto twice = [&] { return ++attempts == 2; };
    executor.invoke(twice, -1, false, round, [] { return false; });
    CHECK(attempts == 2 && !executor.has_waiters());

    // 在推进者登记好等待命令后再关闭，避免依靠延时猜测线程是否已入队。
    std::atomic<bool> parked{false};
    auto observe = [&](auto* local) {
        round(local);
        if (executor.has_waiters()) parked.store(true);
    };
    std::thread waiter([&] {
        auto pending = [] { return false; };
        executor.invoke(pending, -1, false, observe, [] { return false; });
    });
    while (!parked.load()) std::this_thread::yield();
    closed.store(true);
    executor.drive(observe);
    waiter.join();
    CHECK(!executor.has_waiters());
    attempts = 0;
    executor.invoke(twice, -1, true, round, [] { return false; });
    CHECK(attempts == 2 && !executor.has_waiters());
}

int main() {
    schedule();
    deadlines();
    dependencies();
    dispatch();
    execution();
}
