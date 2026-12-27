#pragma once

#include <cstddef>

namespace xiya::bus::kernel {
// 单推进者维护侵入式 FIFO。任意排队中的票可以直接摘除，调度不分配内存。
template<class Node>
class RunnableQueue {
    Node *run_head = nullptr, *run_tail = nullptr;

public:
    bool empty() const noexcept { return !run_head; }

    void enqueue(Node& n) noexcept {
        n.state = Node::Runnable;
        n.run_prev = run_tail;
        if (run_tail) run_tail->run_next = &n;
        else run_head = &n;
        run_tail = &n;
    }
    void remove(Node& n) noexcept {
        if (n.run_prev) n.run_prev->run_next = n.run_next; else run_head = n.run_next;
        if (n.run_next) n.run_next->run_prev = n.run_prev; else run_tail = n.run_prev;
        n.run_prev = n.run_next = nullptr;
    }

    // 先摘除当前节点。超时处理可能同时完成其他节点或唤醒后继。
    template<std::size_t N, class Timeout>
    unsigned take(Node* (&nodes)[N], long long now, Timeout timeout) noexcept {
        unsigned count = 0;
        while (run_head && count < N) {
            auto& n = *run_head;
            remove(n);
            n.state = Node::Blocked;
            if (n.deadline <= now) {
                timeout(n);
                continue;
            }
            nodes[count++] = &n;
        }
        return count;
    }
};
} // namespace xiya::bus::kernel
