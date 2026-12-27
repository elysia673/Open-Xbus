#include "kernel/ticket_table.hpp"
#include <cstdio>
#include <cstdlib>

using namespace xiya::bus;
#define CHECK(x) do { if (!(x)) { std::fprintf(stderr, "%d: %s\n", __LINE__, #x); std::abort(); } } while (0)

struct Entry {
    Ticket id = 0;
    kernel::TicketPage<Entry>* page = nullptr;
};

int main() {
    kernel::TicketTable<Entry> table, other;
    auto init = [](Entry&, auto*) {};
    std::vector<Entry*> nodes;
    // 第 4097 张票横跨 64 页和两个块。扩容不能移动发布者已持有的页。
    for (unsigned i = 0; i < 4097; ++i) {
        auto& n = table.acquire(init);
        CHECK(kernel::page_of(n.id) == i / 64 && kernel::index_of(n.id) == i % 64);
        nodes.push_back(&n);
    }
    CHECK(table.page_count() == 65 && table.page(0).block == table.page(63).block);
    CHECK(table.page(63).block != table.page(64).block && table.page(64).block->base == 64);
    for (auto* n : nodes) CHECK(table.find(n->id) == n);
    auto& foreign = other.acquire(init);
    CHECK(!table.find(foreign.id) && !other.find(nodes[0]->id));
    auto& old = *nodes[63];
    auto stale = old.id;
    old.page->ready |= kernel::bit(63);
    table.release(old);
    CHECK(!table.find(stale) && !old.page->ready && old.page->revision == 1);
    try {
        table.acquire([](Entry&, auto*) { throw std::bad_alloc(); });
        CHECK(false);
    } catch (const std::bad_alloc&) {}
    CHECK(!table.find(stale) && old.page->revision == 1);
    auto& next = table.acquire(init);
    CHECK(&next == &old && next.id != stale && !table.find(stale));
    CHECK(table.find(next.id) == &next && !table.find(next.id | kernel::bit(63)));
    for (auto* n : nodes) table.release(*n);
    for (std::size_t i = 0; i < table.page_count(); ++i)
        CHECK(!table.page(i).used && !table.page(i).ready);
    other.release(foreign);
}
