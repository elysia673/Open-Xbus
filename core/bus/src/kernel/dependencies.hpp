#pragma once

#include "ticket_table.hpp"
#include <unordered_map>
#include <unordered_set>

namespace xiya::bus::kernel {
// 两套侵入式链分别跟踪 parent 与 after。所有写操作由同一个客户端推进者执行。
template<class Node>
class Dependencies {
    using Table = TicketTable<Node>;
    static void unlink_after(Node& n) noexcept {
        if (!n.before) return;
        if (n.prev) n.prev->next = n.next; else n.before->successors = n.next;
        if (n.next) n.next->prev = n.prev;
        n.before = n.prev = n.next = nullptr;
    }

public:
    using PlannedLinks = std::unordered_multimap<Node*, Node*>;

    static void check(Table& tickets, const AsyncOptions& o, PlannedLinks* batch = nullptr) {
        auto at = [&](Ticket t) -> Node& {
            if (auto* n = tickets.find(t)) return *n;
            throw error(XBUS_ERR_INVALID_STATE);
        };
        if (o.parent) {
            auto& group = at(o.parent);
            if (!group.group || group.sealed || group.done()) throw error(XBUS_ERR_INVALID_STATE);
        }
        if (!o.after) return;
        Node& predecessor = at(o.after);
        if (!o.parent || predecessor.done() || predecessor.parent == o.parent) return;
        // 组等待子节点，子节点等待前驱。只要前驱能沿等待关系回到本组，就会形成环。
        // 同批中先声明的边也必须参与判断，此处还没有修改任何正式节点。
        auto* parent = tickets.find(o.parent);
        std::vector<Node*> stack{&predecessor};
        std::unordered_set<Node*> visited;
        while (!stack.empty()) {
            auto* n = stack.back();
            stack.pop_back();
            if (n == parent) throw error(XBUS_ERR_INVALID_ARG);
            if (n->done() || !visited.insert(n).second) continue;
            if (n->before) stack.push_back(n->before);
            for (auto* child = n->first_child; child; child = child->sibling)
                stack.push_back(child);
            if (batch) {
                auto range = batch->equal_range(n);
                for (auto it = range.first; it != range.second; ++it) stack.push_back(it->second);
            }
        }
        if (batch) batch->emplace(parent, &predecessor);
    }

    static bool seal(Node& n) {
        if (!n.group || n.sealed || n.done()) throw error(XBUS_ERR_INVALID_STATE);
        n.sealed = true;
        return !--n.remaining;
    }

    static void attach(Node& n, Node* parent, Node* before) noexcept {
        if (parent) {
            n.parent = parent->id;
            n.deadline = std::min(n.deadline, parent->deadline);
            n.sibling = parent->first_child;
            if (n.sibling) n.sibling->prior = &n;
            parent->first_child = &n;
            ++parent->children;
            ++parent->remaining;
        }
        if (before && !before->done()) {
            n.before = before;
            n.next = before->successors;
            if (n.next) n.next->prev = &n;
            before->successors = &n;
        }
    }

    // 使用节点自身串联待传播队列。settle 负责设置终态和实际错误码，直到传播完毕都不能还槽。
    template<class Settle, class Enqueue, class Revoke>
    static void propagate(Table& tickets, Node& root, int code, Settle settle,
                          Enqueue enqueue, Revoke revoke) noexcept {
        if (root.done()) return;
        Node* first = nullptr;
        Node* last = nullptr;
        auto complete = [&](Node& n, int rc) {
            if (n.done()) return;
            settle(n, rc);
            if (last) last->propagate = &n; else first = &n;
            last = &n;
        };
        complete(root, code);
        if (!root.parent && !root.before && !root.successors && !root.first_child) return;
        while (first) {
            Node& n = *first;
            unlink_after(n);
            if (auto* parent = tickets.find(n.parent)) {
                if (n.prior) n.prior->sibling = n.sibling; else parent->first_child = n.sibling;
                if (n.sibling) n.sibling->prior = n.prior;
                n.sibling = n.prior = nullptr;
                ++parent->finished;
                if (!parent->code && n.code) parent->code = n.code;
                if (!--parent->remaining && !parent->done()) complete(*parent, parent->code);
            }
            while (auto* child = n.successors) {
                unlink_after(*child);
                if (n.code) complete(*child, n.code);
                else enqueue(*child);
            }
            // 主动终止未完成的组时，所有在途子请求也必须撤销。
            for (auto* child = n.first_child; child; child = child->sibling) {
                if (child->done()) continue;
                revoke(*child);
                complete(*child, n.code);
            }
            first = n.propagate;
            n.propagate = nullptr;
        }
    }
};
} // namespace xiya::bus::kernel
