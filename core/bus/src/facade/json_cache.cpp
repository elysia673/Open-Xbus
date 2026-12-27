#include "json_cache.hpp"

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdint>
#include <map>
#include <vector>

namespace xiya::bus::facade {
namespace {
constexpr unsigned bits = 64;
constexpr long long sample_ms = 1000;

struct Meter {
    std::atomic<uint64_t> calls{0}, misses{0};
    std::atomic<std::size_t> peak{0};
    void record_peak(std::size_t n) noexcept {
        auto old = peak.load(std::memory_order_relaxed);
        while (old < n && !peak.compare_exchange_weak(old, n, std::memory_order_relaxed)) {}
    }
};
using Storage = std::vector<std::shared_ptr<JsonSlot>>;
struct Family {
    json::JsonPlan plan;
    std::shared_ptr<Meter> meter = std::make_shared<Meter>();
    // [begin, end) 是逻辑区间。只有前 resident 个槽已经在全池共用的目录中驻留。
    std::size_t first = 0, resident = 0;
    std::size_t begin = 0, end = 0, demand = 1;
    uint64_t sampled = 0;
    double heat = 1;

    void borrow(const Storage& storage, JsonLoan* out, std::size_t count) const noexcept {
        auto& m = *meter;
        const auto turn = m.calls.fetch_add(count, std::memory_order_relaxed);
        // 一个轮转起点，一圈内每槽最多探测一次。批量借满后不再为每条未命中重复扫描。
        std::size_t index = resident ? turn % resident : 0;
        std::size_t tried = 0, taken = 0;
        while (tried < resident && taken < count) {
            auto& slot = storage[first + index];
            bool idle = false;
            if (slot->busy.compare_exchange_strong(idle, true, std::memory_order_acquire))
                out[taken++] = JsonLoan(slot);
            if (++index == resident) index = 0;
            ++tried;
        }
        if (taken < count) m.misses.fetch_add(count - taken, std::memory_order_relaxed);
        m.record_peak(tried + (count - taken));
    }
};

struct Station {
    std::string name;
    uint32_t mid = 0;
    std::shared_ptr<std::atomic<bool>> live;
    std::size_t begin = 0, end = 0;
    double heat = 0;
    std::map<uint64_t, Family> families;
};
struct Layout {
    uint64_t mask = 0, generation = 0;
    std::array<Station, bits> stations;
    Storage storage;
    Layout* retired = nullptr;
};

// 先保证能覆盖的冷项各有一槽，再按近期调用量分配余量。预算不足时优先热项。
// 余数按小数部分由大到小归还，半开区间之和精确等于预算。
struct Share {
    double weight;
    std::size_t count = 0;
    long double fraction = 0;
};
void divide(std::vector<Share>& items, std::size_t budget) {
    if (items.empty()) return;
    const std::size_t base = budget >= items.size() ? 1 : 0;
    budget -= base * items.size();
    long double total = 0;
    for (auto& x : items) total += x.weight;
    auto left = budget;
    std::vector<std::size_t> order;
    order.reserve(items.size());
    for (std::size_t i = 0; i < items.size(); ++i) {
        auto& x = items[i];
        const auto exact = total ? budget * static_cast<long double>(x.weight) / total :
                                   static_cast<long double>(budget) / items.size();
        auto whole = exact >= static_cast<long double>(left) ? left : std::size_t(exact);
        left -= whole;
        x.count = base + whole;
        x.fraction = exact - whole;
        order.push_back(i);
    }
    std::stable_sort(order.begin(), order.end(), [&](auto a, auto b) {
        return items[a].fraction > items[b].fraction;
    });
    for (std::size_t i = 0; i < left; ++i) ++items[order[i % order.size()]].count;
}

struct Pool {
    xb_json_pool hooks{};
    std::atomic<Layout*> current{nullptr};
    std::atomic<std::size_t> readers{0};
    std::atomic<uint64_t> valid{0};
    Layout* retired = nullptr;
    long long last = 0;

    ~Pool() {
        delete current.load();
        reclaim();
    }
    void reclaim() noexcept {
        if (readers.load()) return;
        while (retired) {
            auto* old = retired;
            retired = old->retired;
            delete old;
        }
    }
    // 只有 Broker 控制面能修改布局。读者在离开读区前取走槽的独立引用。
    struct Read {
        Pool& pool;
        explicit Read(Pool& p) : pool(p) { pool.readers.fetch_add(1); }
        ~Read() { pool.readers.fetch_sub(1); }
    };
    bool lookup(const char* name, const json::JsonPlan& plan, std::atomic<unsigned>* hint,
                JsonLoan* out, std::size_t count) noexcept {
        Read guard(*this);
        auto* table = current.load();
        if (!table) return false;
        auto mask = table->mask & valid.load();
        unsigned preferred = hint ? hint->load(std::memory_order_relaxed) : bits;
        while (mask) {
            unsigned i = preferred < bits && (mask & (UINT64_C(1) << preferred)) ?
                preferred : unsigned(__builtin_ctzll(mask));
            mask &= ~(UINT64_C(1) << i);
            const auto& station = table->stations[i];
            if (!station.live->load() || station.name != name) continue;
            auto it = station.families.find(plan->id);
            if (it == station.families.end() || it->second.plan != plan) return false;
            if (hint) hint->store(i, std::memory_order_relaxed);
            if (count) it->second.borrow(table->storage, out, count);
            return true;
        }
        return false;
    }

    std::unique_ptr<Layout> draft() {
        auto* old = current.load();
        auto table = std::make_unique<Layout>();
        if (old) {
            table->generation = old->generation;
            table->mask = old->mask & valid.load();
            for (auto m = table->mask; m; m &= m - 1) {
                unsigned i = __builtin_ctzll(m);
                table->stations[i] = old->stations[i];
            }
        }
        return table;
    }
    void publish(std::unique_ptr<Layout> table, std::size_t budget) {
        const auto* previous = current.load();
        std::vector<Share> modules;
        for (auto m = table->mask; m; m &= m - 1) {
            auto& s = table->stations[__builtin_ctzll(m)];
            s.heat = 0;
            for (auto& pair : s.families) s.heat += pair.second.heat;
            modules.push_back({s.heat});
        }
        divide(modules, budget);
        std::size_t pos = 0, k = 0;
        for (auto m = table->mask; m; m &= m - 1) {
            auto& s = table->stations[__builtin_ctzll(m)];
            s.begin = pos;
            s.end = pos + modules[k++].count;
            std::vector<Share> plans;
            for (auto& pair : s.families) plans.push_back({pair.second.heat});
            divide(plans, s.end - s.begin);
            std::size_t j = 0;
            for (auto& pair : s.families) {
                auto& f = pair.second;
                f.begin = pos;
                pos += plans[j++].count;
                f.end = pos;
                // 逻辑区间可以很大。首次只创建一个实例，之后依据并发压力和使用频率增减。
                auto target = std::min(f.end - f.begin, f.demand);
                auto first = table->storage.size();
                // 只重排目录，借用中的正文既不移动也不转交给其他模板。
                auto keep = std::min(target, f.resident);
                for (std::size_t idx = 0; idx < keep; ++idx)
                    table->storage.push_back(previous->storage[f.first + idx]);
                for (std::size_t idx = keep; idx < target; ++idx)
                    table->storage.push_back(std::make_shared<JsonSlot>(f.plan));
                f.first = first;
                f.resident = target;
            }
        }
        ++table->generation;
        auto mask = table->mask;
        auto* old = current.exchange(table.release());
        valid.store(mask);
        if (old) { old->retired = retired; retired = old; }
        reclaim();
    }
    void bind(unsigned i, uint32_t mid, const char* name, const json::JsonPlan& plan,
              std::size_t budget) {
        auto flag = UINT64_C(1) << i;
        if (valid.load() & flag) {
            auto& s = current.load()->stations[i];
            if (s.mid == mid && s.families.count(plan->id)) return;
        }
        auto table = draft();
        auto& s = table->stations[i];
        if (s.mid != mid) s = Station{};
        if (!s.live) s.live = std::make_shared<std::atomic<bool>>(true);
        s.mid = mid;
        s.name = name;
        s.families[plan->id].plan = plan;
        table->mask |= flag;
        publish(std::move(table), budget);
        if (!last) last = xb_now_ms();
    }
    void withdraw(unsigned i) noexcept {
        const auto flag = UINT64_C(1) << i;
        if (valid.fetch_and(~flag) & flag)
            current.load()->stations[i].live->store(false);
        // 旧布局中的槽可能仍在处理器手中。失效位立即生效，下一次维护回收布局。
    }
    void update(std::size_t budget, long long now, bool force) {
        reclaim();
        auto* old = current.load();
        if (!old || (!old->mask && !force)) return;
        const auto elapsed = now - last;
        const bool sample = elapsed >= sample_ms;
        if (!force && !sample && old->mask == valid.load()) return;
        auto table = draft();
        if (!budget) {
            table = std::make_unique<Layout>();
            table->generation = old->generation;
        } else if (sample) {
            const double decay = std::exp2(-double(elapsed) / sample_ms);
            for (auto m = table->mask; m; m &= m - 1) {
                auto i = __builtin_ctzll(m);
                auto& station = table->stations[i];
                for (auto it = station.families.begin(); it != station.families.end();) {
                    auto& f = it->second;
                    auto calls = f.meter->calls.load(std::memory_order_relaxed);
                    auto recent = calls - f.sampled;
                    f.sampled = calls;
                    auto peak = f.meter->peak.exchange(0, std::memory_order_relaxed);
                    f.heat = f.heat * decay + double(recent) * sample_ms / elapsed;
                    if (!recent && !peak && f.heat < 1.0 / 64) {
                        it = station.families.erase(it);
                        continue;
                    }
                    // 同时考虑占用探测深度和近期调用频率，冷却后只保留首槽。
                    f.demand = recent ? std::max(peak + 1, std::size_t(std::sqrt(f.heat)) + 1) : 1;
                    ++it;
                }
                if (station.families.empty()) table->mask &= ~(UINT64_C(1) << i);
            }
        }
        publish(std::move(table), budget);
        if (sample) last = now;
    }
    void stats(unsigned i, xbus_json_cache_stats& out) const {
        auto* table = current.load();
        if (!table || !(valid.load() & (UINT64_C(1) << i))) return;
        auto& s = table->stations[i];
        if (s.mid != out.mid) return;
        out.begin = s.begin;
        out.end = s.end;
        out.heat = s.heat;
        out.templates = s.families.size();
        out.generation = table->generation;
        for (auto& pair : s.families) {
            auto& f = pair.second;
            out.prepared += f.resident;
            for (std::size_t idx = 0; idx < f.resident; ++idx)
                out.busy += table->storage[f.first + idx]->busy.load();
            out.misses += f.meter->misses.load();
            out.uses += f.meter->calls.load();
        }
        out.hits = out.uses - out.misses;
    }
};

struct Borrow {
    std::atomic<unsigned>* hint;
    JsonLoan* out;
    std::size_t count;
};

// C 回调边界不传播异常。新布局分配失败时继续使用现有快照。
xb_json_pool* create_pool() noexcept {
    try {
        auto* p = new Pool;
        p->hooks = {
            p,
            [](void* x) { delete static_cast<Pool*>(x); },
            [](void* x, unsigned i, uint32_t mid, const char* name, const void* plan, std::size_t n) {
                try {
                    static_cast<Pool*>(x)->bind(i, mid, name, *static_cast<const json::JsonPlan*>(plan), n);
                    return 1;
                } catch (...) { return 0; }
            },
            [](void* x, unsigned i) { static_cast<Pool*>(x)->withdraw(i); },
            [](void* x, std::size_t n, long long now, int force) {
                try { static_cast<Pool*>(x)->update(n, now, force); return 1; }
                catch (...) { return 0; }
            },
            [](void* x, unsigned i, xbus_json_cache_stats* out) { static_cast<Pool*>(x)->stats(i, *out); },
            [](void* x, const char* name, const void* plan, void* out) -> int {
                auto& request = *static_cast<Borrow*>(out);
                return static_cast<Pool*>(x)->lookup(name, *static_cast<const json::JsonPlan*>(plan),
                    request.hint, request.out, request.count);
            }
        };
        return &p->hooks;
    } catch (...) { return nullptr; }
}
} // namespace

void json_cache_batch(xbus_channel* channel, const char* module, const json::JsonPlan& plan,
                      std::atomic<unsigned>* hint, JsonLoan* out, std::size_t count) noexcept {
    if (!plan) return;
    Borrow request{hint, out, count};
    const xb_json_query query{module, &plan, create_pool, &request};
    xb_json_pool_borrow(channel, &query);
}

JsonLoan json_cache(xbus_channel* channel, const char* module, const json::JsonPlan& plan,
                    std::atomic<unsigned>* hint, bool warm_only) noexcept {
    JsonLoan loan;
    json_cache_batch(channel, module, plan, hint, &loan, warm_only ? 0 : 1);
    return loan;
}
} // namespace xiya::bus::facade
