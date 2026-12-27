#pragma once

#include <xiya/bus/bus.hpp>
#include <xiya/bus/client.hpp>
#include <algorithm>
#include <array>
#include <atomic>
#include <cstdint>
#include <memory>
#include <vector>

namespace xiya::bus::kernel {
constexpr unsigned page_size = 64;
constexpr auto bit(unsigned i) { return UINT64_C(1) << i; }
constexpr unsigned index_of(Ticket t) { return t & (page_size - 1); }

// 最高位保留给总线内部。接着 3 位标记页号宽度，最低 6 位始终是槽号。
// 页号每档增加 6 位，第一页不占页号位。扩页不会改变已发出票的布局。
constexpr unsigned tier_count = 8;
constexpr unsigned tier_shift = 60;
constexpr unsigned page_bits(unsigned tier) { return 6 * tier; }
constexpr Ticket page_address(uint64_t number) {
    unsigned tier = 0;
    while (number >= bit(page_bits(tier))) {
        if (++tier == tier_count) throw error(XBUS_ERR_UNAVAILABLE);
    }
    return (Ticket(tier) << tier_shift) | (number << 6);
}
constexpr uint64_t page_of(Ticket t) {
    unsigned tier = (t >> tier_shift) & (tier_count - 1);
    return (t >> 6) & (bit(page_bits(tier)) - 1);
}
static_assert(page_address(0) == 0 && page_address(1) >> tier_shift == 1);
static_assert(page_address(63) >> tier_shift == 1 && page_address(64) >> tier_shift == 2);
static_assert(page_of(page_address(bit(42) - 1) | (bit(12) - 1) << 48 | 63) == bit(42) - 1);

// 同一档内每个 Client 独占一段代际。不同页、槽可以同时使用同一个代际。
// 只有本客户端某槽用尽整段时才向进程领取下一段，不跨客户端逐票争用计数器。
inline std::array<std::atomic<uint64_t>, tier_count> issued{};
struct Generations {
    uint64_t first = 0, last = 0;

    void refill(unsigned tier) {
        const auto limit = bit(tier_shift - 6 - page_bits(tier)) - 1;
        const auto chunk = bit(2 * (tier_count - 1 - tier));
        auto& counter = issued[tier];
        auto old = counter.load(std::memory_order_relaxed);
        uint64_t end;
        do {
            if (old == limit) throw error(XBUS_ERR_UNAVAILABLE); // 禁止代际回绕复用旧票
            end = std::min(old + chunk, limit);
        } while (!counter.compare_exchange_weak(old, end, std::memory_order_relaxed));
        first = old + 1;
        last = end;
    }

    uint64_t next(unsigned tier, uint64_t previous) {
        if (previous == last) refill(tier);
        return std::max(first, previous + 1);
    }
};

// 每个块索引 64 页。只有空块首次亮灯时才需要挂入待处理块表。
// 页和块的地址在通道关闭、所有发布者退出之前保持不变。
struct alignas(64) TicketBlock {
    std::atomic<uint64_t> dirty{0};
    TicketBlock* next = nullptr;
    std::size_t base = 0;
};
template<class Node>
struct TicketPage {
    std::array<Node, page_size> slots;
    Ticket address = 0;
    std::size_t selection_index = 0; // 仅在单次等待集合构造中作提示
    uint64_t used = 0, ready = 0, armed = 0, revision = 0;
    TicketPage* next_free = nullptr;
    std::size_t timer = SIZE_MAX;
    long long due = INT64_MAX;
    alignas(64) std::atomic<uint64_t> posted{0};
    TicketBlock* block = nullptr;
    uint64_t flag = 0;
};

// Client 的单一推进者管理取件槽。并发发布者只持稳定的页指针，不能修改空闲链。
// Node 持有 id 和 page，业务状态、超时、回调及正文借用仍由 Client 管理。
template<class Node>
class TicketTable {
    using Page = TicketPage<Node>;
    using Block = TicketBlock;
    std::vector<std::unique_ptr<Block>> blocks;
    // 页按需增长，页地址在连接生存期内不变。票号低位索引页内槽，高位区分代际。
    std::vector<std::unique_ptr<Page>> pages;
    Page* free_pages = nullptr;
    std::array<Generations, tier_count> generations{};

    void grow() {
        const auto i = pages.size();
        const auto address = page_address(i);
        if (blocks.size() == i / page_size) {
            auto block = std::make_unique<Block>();
            block->base = i;
            blocks.push_back(std::move(block));
        }
        auto page = std::make_unique<Page>();
        page->address = address;
        page->block = blocks[i / page_size].get();
        page->flag = bit(i % page_size);
        pages.push_back(std::move(page));
        free_pages = pages.back().get();
    }

public:
    TicketTable() = default;
    TicketTable(const TicketTable&) = delete;
    TicketTable& operator=(const TicketTable&) = delete;

    bool needs_page() const noexcept { return !free_pages; }
    std::size_t page_count() const noexcept { return pages.size(); }
    Page& page(std::size_t i) noexcept { return *pages[i]; }

    // 初始化失败时不占用槽，也不把未发布的票暴露给查找者。init 不可重入。
    template<class Init>
    Node& acquire(Init init) {
        if (!free_pages) grow();
        Page* page = free_pages;
        unsigned i = __builtin_ctzll(~page->used);
        auto& n = page->slots[i];
        init(n, page);
        const unsigned tier = page->address >> tier_shift;
        const unsigned shift = 6 + page_bits(tier);
        const auto previous = (n.id & (bit(tier_shift) - 1)) >> shift;
        const auto generation = generations[tier].next(tier, previous);
        n.page = page;
        n.id = page->address | (generation << shift) | i;
        page->used |= bit(i);
        if (page->used == UINT64_MAX) free_pages = page->next_free;
        return n;
    }

    Node* find(Ticket t) noexcept {
        if (!t) return nullptr;
        const auto number = page_of(t);
        if (number >= pages.size()) return nullptr;
        auto& page = *pages[number];
        const auto i = index_of(t);
        auto& n = page.slots[i];
        return (page.used & bit(i)) && n.id == t ? &n : nullptr;
    }

    // 保留已发票号作为下一次分配的代际下界，revision 让等待集合重新校验。
    void release(Node& n) noexcept {
        auto mask = ~bit(index_of(n.id));
        if (n.page->used == UINT64_MAX) {
            n.page->next_free = free_pages;
            free_pages = n.page;
        }
        ++n.page->revision;
        n.page->used &= mask;
        n.page->ready &= mask;
    }
};
} // namespace xiya::bus::kernel
