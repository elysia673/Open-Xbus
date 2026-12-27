#pragma once

#include "../bus_local.h"
#include <cstddef>
#include <cstring>

namespace xiya::bus::kernel {
// 传输入口由编译期类型提供，测试可用同一套分发逻辑注入部分命中和背压。
struct ChannelTransport {
    static constexpr auto take_barrier = xb_take_wire_barrier;
    static constexpr auto local = xb_submit_local;
    static constexpr auto frame = xb_submit_frame;
    static constexpr auto upload = xb_ticket_upload;
};

template<class Node>
class Dispatcher {
    std::size_t wired = 0;
    bool barrier = false;

public:
    bool has_wire() const noexcept { return wired != 0; }
    void wire_reply() noexcept { barrier = false; }
    void completed(const Node& n) noexcept {
        if (n.state == Node::Wire) --wired;
    }

    static void reject(xbus_channel* ch, uint64_t id, int code) noexcept {
        xbus_message m{};
        m.kind = XBUS_STREAM_ERROR;
        m.req_id = id;
        m.error_code = code;
        (void)xb_tx_part(ch, &m, 0);
    }
    static void revoke(xbus_channel* ch, Node& n) noexcept {
        if (n.state == Node::Local) xb_cancel_local(ch, n.id);
        if (n.state == Node::Wire) {
            xb_tx_discard(ch, n.id);
            if (n.bulk) reject(ch, n.id, XBUS_ERR_CANCELLED);
            xb_cancel_frame(ch, n.id);
        }
    }

    // 仅尚未直投的请求允许尝试帧路径。大正文回退沿用同一张票和原始截止时间。
    template<class Finish, class Transport = ChannelTransport>
    void send(xbus_channel* ch, Node* const* nodes, xb_submission* batch, unsigned count,
              xb_publish_fn publish, Finish finish, Transport transport = {}) noexcept {
        if (transport.take_barrier(ch)) barrier = true;
        if (!barrier) transport.local(ch, batch, count, publish, nullptr);
        for (unsigned k = 0; k < count; ++k) {
            auto& n = *nodes[k];
            auto& s = batch[k];
            if (s.local) {
                n.state = Node::Local;
                if (n.binding) n.binding->address.store(s.route);
                continue;
            }
            auto rc = transport.frame(ch, &s);
            if (rc == XBUS_ERR_TOO_LARGE && std::strcmp(s.module, "bus") != 0)
                rc = transport.upload(ch, &s, &n.bulk);
            if (rc != XBUS_OK) finish(n, rc);
            else {
                n.state = Node::Wire;
                ++wired;
            }
        }
    }
};
} // namespace xiya::bus::kernel
