#pragma once

#include <xiya/json/template.hpp>
#include <atomic>
#include <limits>

namespace xiya::json {

// 单生产者、单消费者。一个队列对应一个固定模板，所有槽位预先保留最大正文空间。
// 队列满时返回 false，调用者决定何时重试。消费回调不可重入或保留借用的正文。
class JsonQueue final {
public:
    JsonQueue(const JsonTemplate& plan, std::size_t capacity) : plan_(plan) {
        if (!capacity || capacity >= slots_.max_size() ||
            capacity >= std::numeric_limits<std::size_t>::max() / plan_.max_bytes())
            throw std::invalid_argument("invalid JSON queue capacity");
        slots_.reserve(capacity + 1);
        for (std::size_t n = 0; n <= capacity; ++n) slots_.emplace_back(plan_.max_bytes());
    }

    template<class... Args>
    bool try_push(const Args&... args) {
        const auto tail = tail_.load(std::memory_order_relaxed);
        const auto next = advance(tail);
        if (next == head_.load(std::memory_order_acquire)) return false;
        plan_.build_into(slots_[tail], args...);
        tail_.store(next, std::memory_order_release);
        return true;
    }

    // 回调抛出异常时不释放槽位。涉及外部副作用的回调应自行处理错误和重试。
    template<class Consumer>
    bool try_consume(Consumer&& consume) {
        const auto head = head_.load(std::memory_order_relaxed);
        if (head == tail_.load(std::memory_order_acquire)) return false;
        std::forward<Consumer>(consume)(std::as_const(slots_[head]));
        head_.store(advance(head), std::memory_order_release);
        return true;
    }

private:
    std::size_t advance(std::size_t i) const noexcept { return ++i == slots_.size() ? 0 : i; }

    const JsonTemplate plan_;
    std::vector<JsonBody> slots_;
    alignas(64) std::atomic<std::size_t> head_{0};
    alignas(64) std::atomic<std::size_t> tail_{0};
};

} // namespace xiya::json
