#include <xiya/biz/xiya/module_executor.hpp>

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <list>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <vector>

namespace xiya::biz::xiya {
using Clock = std::chrono::steady_clock;

struct ModuleExecutor::Pool {
    explicit Pool(Options opts) : options(opts) {}
    const Options options;
    std::mutex mutex;
    std::condition_variable ready;
    std::list<Lane*> lanes; // 仅包含已启动的队列。摘除及在途计数都受 mutex 保护。
    Stats totals;
    bool closing = false;
    std::vector<std::thread> threads;

    void run();
    void shutdown() noexcept {
        {
            std::lock_guard<std::mutex> lock(mutex);
            closing = true;
        }
        ready.notify_all();
        for (auto& t : threads) t.join();
    }
};

struct ModuleExecutor::Lane final : Queue {
    struct Job {
        Task task;
        uint32_t timeout;
        Clock::time_point deadline;
    };
    Lane(std::shared_ptr<Pool> p, ModuleExecution limits) : pool(std::move(p)), limits(limits) {}
    ~Lane() override { stop(); }

    std::shared_ptr<Pool> pool;
    const ModuleExecution limits;
    std::deque<Job> pending;
    std::condition_variable drained;
    Stats counters;
    bool accepting = false;

    Stats stats() const override {
        std::lock_guard<std::mutex> lock(pool->mutex);
        return counters;
    }

    void start() override {
        std::lock_guard<std::mutex> lock(pool->mutex);
        if (accepting || pool->closing) throw std::logic_error("invalid module executor state");
        pool->lanes.push_back(this);
        accepting = true;
    }

    int submit(Task task, uint32_t timeout_ms) override {
        if (!task) return XBUS_ERR_INVALID_ARG;
        const auto deadline = timeout_ms && timeout_ms != XB_TIMEOUT_INFINITE
            ? Clock::now() + std::chrono::milliseconds(timeout_ms) : Clock::time_point::max();
        {
            std::lock_guard<std::mutex> lock(pool->mutex);
            if (!accepting || pool->closing) return XBUS_ERR_CLOSED;
            if (counters.queued >= limits.queue_capacity ||
                pool->totals.queued >= pool->options.queue_capacity) {
                ++counters.rejected;
                ++pool->totals.rejected;
                return XBUS_ERR_UNAVAILABLE;
            }
            pending.push_back({std::move(task), timeout_ms, deadline});
            ++counters.queued;
            ++pool->totals.queued;
        }
        pool->ready.notify_one();
        return XBUS_OK;
    }

    // 由端点控制线程串行启停。取消回包和业务回调均不持有池锁。
    void stop() noexcept override {
        std::unique_lock<std::mutex> lock(pool->mutex);
        if (!accepting) return;
        accepting = false;
        pool->lanes.remove(this);
        pool->totals.queued -= counters.queued;
        pool->totals.cancelled += counters.queued;
        counters.cancelled += counters.queued;
        counters.queued = 0;
        lock.unlock();
        for (auto& job : pending) {
            try { job.task(XBUS_ERR_CLOSED, 0); } catch (...) {}
        }
        pending.clear();
        lock.lock();
        drained.wait(lock, [&] { return counters.active == 0; });
    }
};

void ModuleExecutor::Pool::run() {
    std::unique_lock<std::mutex> lock(mutex);
    for (;;) {
        // 从上次选中模块的下一个队列开始。满并发的队列不占用工作线程。
        auto it = std::find_if(lanes.begin(), lanes.end(), [](const Lane* lane) {
            return lane->counters.queued && lane->counters.active < lane->limits.concurrency;
        });
        if (it == lanes.end()) {
            if (closing) return;
            ready.wait(lock);
            continue;
        }
        auto& lane = **it;
        lanes.splice(lanes.end(), lanes, it);
        auto job = std::move(lane.pending.front());
        lane.pending.pop_front();
        --lane.counters.queued;
        --totals.queued;
        ++lane.counters.active;
        ++totals.active;
        lock.unlock();

        const auto now = Clock::now();
        const bool expired = now >= job.deadline;
        if (expired) job.timeout = 0;
        else if (job.deadline != Clock::time_point::max())
            job.timeout = static_cast<uint32_t>(std::chrono::ceil<std::chrono::milliseconds>(job.deadline - now).count());
        try { job.task(expired ? XBUS_ERR_TIMEOUT : XBUS_OK, job.timeout); } catch (...) {}
        job.task = {}; // 先释放捕获的业务对象，再允许卸载。

        lock.lock();
        if (expired) {
            ++lane.counters.expired;
            ++totals.expired;
        } else {
            ++lane.counters.completed;
            ++totals.completed;
        }
        --totals.active;
        if (!--lane.counters.active) lane.drained.notify_all();
    }
}

ModuleExecutor::ModuleExecutor(Options options) : pool_(std::make_shared<Pool>(options)) {
    if (!options.workers || options.workers > max_workers ||
        !options.queue_capacity || options.queue_capacity > max_queue)
        throw std::invalid_argument("invalid manager.executor limits");
    try {
        for (unsigned i = 0; i < options.workers; ++i)
            pool_->threads.emplace_back(&Pool::run, pool_.get());
    } catch (...) {
        pool_->shutdown();
        throw;
    }
}

ModuleExecutor::~ModuleExecutor() { pool_->shutdown(); }

ModuleExecutor::Options ModuleExecutor::options() const noexcept { return pool_->options; }

ModuleExecutor::Stats ModuleExecutor::stats() const {
    std::lock_guard<std::mutex> lock(pool_->mutex);
    return pool_->totals;
}

std::shared_ptr<ModuleExecutor::Queue> ModuleExecutor::make_queue(const ModuleExecution& execution) {
    if (!execution.shared() || !execution.concurrency || execution.concurrency > pool_->options.workers ||
        !execution.queue_capacity || execution.queue_capacity > max_queue)
        throw std::invalid_argument("invalid shared module execution limits");
    return std::make_shared<Lane>(pool_, execution);
}
} // namespace xiya::biz::xiya
