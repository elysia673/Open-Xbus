#include "connection.h"
#include "../frame_internal.h"
#include <assert.h>

/* 只在目标连接的 owner 持 qlock 时运行。以非普通 RPC 为屏障。
 * 每次只固定一个写向量，未选中的来源按下一轮顺序放回，余额随队首保留。
 * 所有节点仍在原预算内，不为来源分配常驻队列。 */
typedef struct {
    xb_out_item *head, *tail;
    unsigned credit;
} lane;

/* 统一以权重倍数计量字节，控制帧的额外额度不会转送给同一来源的普通帧。 */
static unsigned cost(const xb_out_item *it, unsigned scale) {
    return (unsigned)it->len * (scale / it->weight);
}

void xb_fair_schedule(xb_conn *c) {
    enum { HASH_SIZE = 2 * XB_OUT_MAX_MSGS };
    _Static_assert(!(HASH_SIZE & (HASH_SIZE - 1)), "power of two");
    unsigned short map[HASH_SIZE] = {0};
    lane lanes[XB_OUT_MAX_MSGS];
    xb_out_item *rest = c->qhead;
    uint32_t sequence = rest->sequence;
    unsigned count = 0;
    assert(!c->write_off && c->policy.fair_quantum_bytes);
    while (rest && rest->source) {
        xb_out_item *it = rest;
        rest = it->next;
        it->next = NULL;
        unsigned slot = it->source & (HASH_SIZE - 1);
        while (map[slot] && lanes[map[slot] - 1].head->source != it->source)
            slot = (slot + 1) & (HASH_SIZE - 1);
        if (!map[slot]) {
            assert(count < XB_OUT_MAX_MSGS);
            lanes[count] = (lane){it, it, it->credit};
            map[slot] = ++count;
        } else {
            lane *l = &lanes[map[slot] - 1];
            l->tail->next = it;
            l->tail = it;
        }
    }

    xb_out_item **link = &c->qhead, *tail = NULL;
    unsigned scale = c->policy.control_weight ? c->policy.control_weight : 1;
    unsigned active = count, pos = 0, selected = 0;
    while (active && selected < 16) {
        lane *l = &lanes[pos];
        if (l->head) {
            /* 上次在第 16 帧被截断时可能仍有足够余额，不重复发放。 */
            if (l->credit < cost(l->head, scale))
                l->credit += c->policy.fair_quantum_bytes * scale;
            while (l->head && l->credit >= cost(l->head, scale) && selected < 16) {
                xb_out_item *it = l->head;
                l->credit -= cost(it, scale);
                l->head = it->next;
                if (!l->head) --active;
                /* 已固定的向量即使 EAGAIN 或短写也不再改序。 */
                it->source = 0;
                xb_frame_resequence((uint8_t *)it->data, sequence++);
                *link = tail = it;
                link = &it->next;
                ++selected;
            }
        }
        pos = (pos + 1) % count;
    }
    for (unsigned i = 0; i < count; ++i) {
        lane *l = &lanes[(pos + i) % count];
        if (!l->head) continue;
        l->head->credit = l->credit;
        for (xb_out_item *it = l->head; it; it = it->next) it->sequence = sequence++;
        *link = l->head;
        tail = l->tail;
        link = &tail->next;
    }
    *link = rest;
    if (!rest) c->qtail = tail;
}
