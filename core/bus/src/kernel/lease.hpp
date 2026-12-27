#pragma once

#include <atomic>

namespace xiya::bus::kernel {
// 持有者只可从已有有效引用派生借用。检查独占时，所有者已停止发放新借用。
// 引用归零的线程负责销毁对象，取件票的取消或复用不会缩短借用期。
class LeaseCount {
    std::atomic<unsigned> refs_{1};

public:
    void retain() noexcept { refs_.fetch_add(1, std::memory_order_relaxed); }
    bool exclusive() const noexcept { return refs_.load(std::memory_order_acquire) == 1; }
    [[nodiscard]] bool release_last() noexcept {
        return refs_.fetch_sub(1, std::memory_order_acq_rel) == 1;
    }
};
} // namespace xiya::bus::kernel
