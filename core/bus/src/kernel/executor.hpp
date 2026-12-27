#pragma once

#include "../bus_local.h"
#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <exception>
#include <thread>
#ifdef __APPLE__
#include <dispatch/dispatch.h>
#else
#include <semaphore.h>
#endif

namespace xiya::bus::kernel {
// 每个调用线程只在真正需要休眠时使用自己的信号量。一个线程同时只等待一条命令。
struct Sleeper {
#ifdef __APPLE__
    dispatch_semaphore_t event = dispatch_semaphore_create(0);
    ~Sleeper() { if (event) dispatch_release(event); }
    bool valid() const { return event != nullptr; }
    void wake() { dispatch_semaphore_signal(event); }
    void wait() { dispatch_semaphore_wait(event, DISPATCH_TIME_FOREVER); }
#else
    sem_t event;
    bool initialized = sem_init(&event, 0, 0) == 0;
    ~Sleeper() { if (initialized) sem_destroy(&event); }
    bool valid() const { return initialized; }
    void wake() { sem_post(&event); }
    void wait() { while (sem_wait(&event) < 0 && errno == EINTR) {} }
#endif
};
inline thread_local Sleeper sleeper;

// 每个客户端同一时刻只有一个推进者。竞争者先发布命令，再增加待推进轮数。
// round 必须在退出前处理本轮命令，重试等待者并更新下一次唤醒时间。
class SerialExecutor {
public:
    struct Command {
        Command *next = nullptr;
        void* arg;
        bool (*apply)(void*);
        std::exception_ptr error;
        long long until;
        Sleeper* waiter;
        bool wait_on_close;
        std::atomic<unsigned> state{0};
    };

private:
    std::atomic<Command*> incoming{nullptr};
    Command* waiting = nullptr;
    std::atomic<unsigned> work{0};

    template<class Round>
    void run(Round& round, Command* local) noexcept {
        unsigned requests = 1;
        do {
            round(local);
            local = nullptr;
            requests = work.fetch_sub(requests) - requests;
        } while (requests);
    }

    void execute(Command* cmd, const std::atomic<bool>& closed) noexcept {
        try {
            if (!cmd->apply(cmd->arg) && (cmd->wait_on_close || !closed.load()) && xb_now_ms() < cmd->until) {
                cmd->next = waiting;
                waiting = cmd;
                return;
            }
        } catch (...) { cmd->error = std::current_exception(); }
        auto* waiter = cmd->waiter;
        if (cmd->state.exchange(2) == 1) waiter->wake();
    }

public:
    template<class Round>
    void drive(Round round) noexcept {
        if (!work.fetch_add(1)) run(round, nullptr);
    }

    // 调用者自己推进完成队列。并发进入时将工作合并给当前处理者，发布者从不等待用户回调。
    template<class F, class Round, class Ready>
    void invoke(F& fn, int ms, bool wait_on_close, Round round, Ready ready) {
        using Clock = std::chrono::steady_clock;
        Command cmd;
        cmd.arg = &fn;
        cmd.apply = [](void* f) { return (*static_cast<F*>(f))(); };
        cmd.until = ms < 0 ? INT64_MAX : ms ? xb_now_ms() + ms : 0;
        cmd.waiter = &sleeper;
        cmd.wait_on_close = wait_on_close;
        unsigned idle = 0;
        if (work.compare_exchange_strong(idle, 1)) {
            // 无竞争时直接交给本轮处理，避免先挂命令栈再立即取回。
            run(round, &cmd);
        } else {
            cmd.next = incoming.load();
            while (!incoming.compare_exchange_weak(cmd.next, &cmd)) {}
            drive(round);
        }
        if (cmd.state.load(std::memory_order_acquire) != 2) {
            auto end = Clock::now() + std::chrono::microseconds(20);
            while (cmd.state.load() != 2 && Clock::now() < end) {
                if (ready()) drive(round);
            }
            unsigned spinning = 0;
            if (sleeper.valid()) {
                if (cmd.state.compare_exchange_strong(spinning, 1)) sleeper.wait();
            } else while (cmd.state.load() != 2) std::this_thread::yield();
        }
        if (cmd.error) std::rethrow_exception(cmd.error);
    }

    // 以下接口只由本轮推进者调用。执行完成后命令所在的调用栈可能立即退出。
    void commands(Command* local, const std::atomic<bool>& closed) noexcept {
        if (local) execute(local, closed);
        if (!incoming.load()) return;
        Command* fifo = nullptr;
        for (auto* p = incoming.exchange(nullptr); p;) {
            auto* next = p->next;
            p->next = fifo;
            fifo = p;
            p = next;
        }
        while (fifo) {
            auto* cmd = fifo;
            fifo = cmd->next;
            execute(cmd, closed);
        }
    }

    void retry_waiters(const std::atomic<bool>& closed) noexcept {
        auto* list = waiting;
        waiting = nullptr;
        while (list) {
            auto* cmd = list;
            list = cmd->next;
            execute(cmd, closed);
        }
    }

    bool has_waiters() const noexcept { return waiting != nullptr; }
    long long next_deadline(long long next) const noexcept {
        for (auto* w = waiting; w; w = w->next) next = std::min(next, w->until);
        return next;
    }
};
} // namespace xiya::bus::kernel
