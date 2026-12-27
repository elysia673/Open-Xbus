#pragma once

#include "../bus_local.h"
#include <xiya/json/template.hpp>
#include <atomic>
#include <memory>

namespace xiya::bus::facade {

// 槽只存正文，不持有连接或请求树。脱离当前布局后，最后一个使用者负责释放。
struct JsonSlot {
    explicit JsonSlot(const json::JsonPlan& plan) : body(0) { body.prefill(plan); }
    std::atomic<bool> busy{false};
    json::JsonBody body;
};

class JsonLoan {
public:
    JsonLoan() = default;
    explicit JsonLoan(std::shared_ptr<JsonSlot> slot) : slot_(std::move(slot)) {}
    JsonLoan(JsonLoan&&) noexcept = default;
    JsonLoan& operator=(JsonLoan&& other) noexcept {
        if (this != &other) {
            reset();
            slot_ = std::move(other.slot_);
        }
        return *this;
    }
    ~JsonLoan() { reset(); }
    void reset() noexcept {
        if (slot_) {
            slot_->busy.store(false, std::memory_order_release);
            slot_.reset();
        }
    }
    explicit operator bool() const noexcept { return bool(slot_); }
    json::JsonBody& body() const noexcept { return slot_->body; }
private:
    std::shared_ptr<JsonSlot> slot_;
};

// 整批共用一份布局快照。out 指向 count 个空租约，未命中的位置留空。
void json_cache_batch(xbus_channel*, const char* module, const json::JsonPlan&,
                      std::atomic<unsigned>* hint, JsonLoan* out, std::size_t count) noexcept;

// hint 只提示位号，必须在本 Broker 当前布局中重新匹配名称及模板。
JsonLoan json_cache(xbus_channel* channel, const char* module, const json::JsonPlan& plan,
                    std::atomic<unsigned>* hint, bool warm_only = false) noexcept;

} // namespace xiya::bus::facade
