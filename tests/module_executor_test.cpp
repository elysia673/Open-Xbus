#include <xiya/biz/xiya/module_executor.hpp>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <string>
#include <stdexcept>
#include <thread>

namespace {
using namespace xiya::biz::xiya;
using namespace std::chrono_literals;

void check(bool ok, const char* reason) {
    if (!ok) throw std::runtime_error(reason);
}

template<class Predicate>
void await(Predicate predicate, const char* reason) {
    const auto end = std::chrono::steady_clock::now() + 2s;
    while (!predicate()) {
        check(std::chrono::steady_clock::now() < end, reason);
        std::this_thread::sleep_for(1ms);
    }
}

struct Gate {
    std::mutex mutex;
    std::condition_variable changed;
    bool released = false;
    std::atomic<unsigned> entered{0};
    bool block() {
        std::unique_lock<std::mutex> lock(mutex);
        ++entered;
        return changed.wait_for(lock, 4s, [&] { return released; });
    }
    void release() {
        std::lock_guard<std::mutex> lock(mutex);
        released = true;
        changed.notify_all();
    }
};

void fairness() {
    ModuleExecutor pool({1, 3});
    auto a = pool.make_queue({ModuleExecution::Mode::Shared, 1, 3});
    auto b = pool.make_queue({ModuleExecution::Mode::Shared, 1, 3});
    a->start();
    b->start();
    Gate gate;
    std::string order;
    check(!a->submit([&](int, uint32_t) { gate.block(); }, 0), "start first");
    await([&] { return gate.entered == 1; }, "worker unavailable");
    auto push = [&](auto& queue, char tag) {
        return queue->submit([&, tag](int code, uint32_t) { if (!code) order += tag; }, 0);
    };
    check(!push(a, '1') && !push(a, '2') && !push(b, 'b'), "fill pool");
    check(push(b, 'x') == XBUS_ERR_UNAVAILABLE, "pool overflow");
    gate.release();
    await([&] { return pool.stats().completed == 4; }, "pool did not drain");
    a->stop();
    b->stop();
    check(order == "b12" && pool.stats().rejected == 1, "fair scheduling or FIFO");
}
} // namespace

int main() { fairness(); }
