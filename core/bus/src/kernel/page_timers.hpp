#pragma once

#include "ticket_table.hpp"

namespace xiya::bus::kernel {
template<class Node>
class PageTimers {
    using Page = TicketPage<Node>;
    std::vector<Page*> timers;

    // 一个节点最多一个计时器。换成保留期或撤销时原位调整，无须扫描历史峰值页。
    static long long time_of(const Node& n) noexcept {
        return n.done() ? n.expires : n.deadline;
    }
    // 每页一个最早唤醒时间。取件或转入保留期允许旧时间提前唤醒一次，
    // 只有到期才重算该页，正常提交、点亮和取件都不需要逐票调整堆。
    void adjust_timer(std::size_t i) noexcept {
        auto* item = timers[i];
        while (i && timers[(i - 1) / 2]->due > item->due) {
            auto parent = (i - 1) / 2;
            timers[i] = timers[parent];
            timers[i]->timer = i;
            i = parent;
        }
        while (2 * i + 1 < timers.size()) {
            auto child = 2 * i + 1;
            if (child + 1 < timers.size() && timers[child+1]->due < timers[child]->due) ++child;
            if (timers[child]->due >= item->due) break;
            timers[i] = timers[child];
            timers[i]->timer = i;
            i = child;
        }
        timers[i] = item;
        item->timer = i;
    }
    void unschedule(Page& page) noexcept {
        auto i = page.timer;
        if (i == SIZE_MAX) return;
        page.timer = SIZE_MAX;
        page.due = INT64_MAX;
        timers[i] = timers.back();
        timers.pop_back();
        if (i < timers.size()) adjust_timer(i);
    }
public:
    bool empty() const noexcept { return timers.empty(); }
    long long next_deadline() const noexcept { return timers.empty() ? INT64_MAX : timers.front()->due; }

    void reserve_page(std::size_t current) {
        if (timers.capacity() <= current) timers.reserve(std::max(current + 1, timers.capacity() * 2));
    }

    void disarm(Node& n) noexcept {
        auto& page = *n.page;
        page.armed &= ~bit(index_of(n.id));
        if (!page.armed) unschedule(page);
    }
    void arm(Node& n) noexcept {
        auto& page = *n.page;
        page.armed |= bit(index_of(n.id));
        auto when = time_of(n);
        if (page.timer == SIZE_MAX) {
            page.timer = timers.size();
            timers.push_back(&page); // 只在扩页时预留堆空间
        } else if (when >= page.due) return;
        page.due = when;
        adjust_timer(page.timer);
    }

    template<class Release, class Timeout>
    void expire(long long now, Release release, Timeout timeout) noexcept {
        while (!timers.empty() && timers.front()->due <= now) {
            auto& page = *timers.front();
            unschedule(page);
            auto mask = page.armed;
            page.armed = 0;
            for (; mask; mask &= mask - 1) {
                auto& n = page.slots[__builtin_ctzll(mask)];
                if (time_of(n) > now) arm(n);
                else if (n.done()) release(n);
                else timeout(n);
            }
        }
    }
};
} // namespace xiya::bus::kernel
