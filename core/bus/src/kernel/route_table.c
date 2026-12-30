#include "connection.h"
#include "wire_internal.h"
#include <assert.h>
#include <string.h>

_Static_assert(XB_MODULES_MAX == 64, "MID slot must fit one word");

static unsigned address_of(uint32_t mid) {
    return (mid - 1u) & 63u;
}

uint32_t xb_routes_issue(xb_route_table *routes) {
    if (routes->occupied == UINT64_MAX) return 0;
    unsigned slot = __builtin_ctzll(~routes->occupied);
    uint32_t gen = routes->generations[slot];
    routes->generations[slot] = (gen + 1) % 0x3ffffffu;
    return (gen << 6) + slot + 1u;
}

void xb_routes_publish(xb_route_table *routes, xb_conn *c) {
    unsigned slot = address_of(c->mid);
    assert(c->mid && !routes->addresses[slot]);
    routes->addresses[slot] = c;
    routes->occupied |= UINT64_C(1) << slot;
    if (c->ready) routes->ready |= UINT64_C(1) << slot;
}

void xb_routes_remove(xb_route_table *routes, const xb_conn *c) {
    unsigned slot = address_of(c->mid);
    assert(routes->addresses[slot] == c);
    routes->addresses[slot] = NULL;
    routes->occupied &= ~(UINT64_C(1) << slot);
    routes->ready &= ~(UINT64_C(1) << slot);
}

xb_conn *xb_routes_find(const xb_route_table *routes, uint32_t mid) {
    if (!mid) return NULL;
    unsigned slot = address_of(mid);
    if (!(routes->occupied & (UINT64_C(1) << slot))) return NULL;
    xb_conn *c = routes->addresses[slot];
    return c->mid == mid ? c : NULL;
}

/* method_id -> op 名 (0/越界 = NULL); id 从 1 起, 顺序即声明顺序 */
static const char *op_by_id(const xb_conn *m, uint32_t id) {
    if (m == NULL || id == 0 || id > (uint32_t)m->op_count) return NULL;
    return m->ops[id - 1];
}

static uint32_t id_by_op(const xb_conn *m, const char *op) {
    int i;
    if (m == NULL || op == NULL) return 0;
    for (i = 0; i < m->op_count; ++i) {
        if (strcmp(m->ops[i], op) == 0) return (uint32_t)(i + 1);
    }
    return 0;
}

void xb_routes_ready(xb_route_table *routes, xb_conn *c) {
    c->ready = 1;
    if (c->mid && xb_routes_find(routes, c->mid) == c)
        routes->ready |= UINT64_C(1) << address_of(c->mid);
}

/* 在分片内可安全访问目标和动态注册的 op。借用的字符串仅用于本次同步编码，
 * 出站项拥有帧内容。目标线程独自处理短写、超时和 fd 关闭。 */
xbus_code xb_route_resolve(const xb_module_table *table, xbus_message *msg, int state_query,
                           xb_conn **out, uint32_t *method) {
    *method = 0;
    xb_conn *target = msg->dst_id ? xb_routes_find(&table->routes, msg->dst_id)
                                  : xb_modules_find(table, msg->dst ? msg->dst : "");
    *out = target; /* 失败时仍可按数值地址记录模块名。 */
    if (!target) return XBUS_ERR_NO_TARGET;
    if (!(table->routes.ready & (UINT64_C(1) << address_of(target->mid)))) return XBUS_ERR_NOT_READY;
    if (state_query) return XBUS_OK;
    if (msg->method_id) {
        const char *op = op_by_id(target, msg->method_id);
        if (!op) return XBUS_ERR_NOT_SUPPORTED;
        if (msg->op && msg->op[0] && strcmp(msg->op, op)) return XBUS_ERR_PROTOCOL;
        msg->op = target->ops[msg->method_id - 1];
        *method = msg->method_id;
    } else if (target->op_count) {
        *method = id_by_op(target, msg->op);
        if (!*method) return XBUS_ERR_NOT_SUPPORTED;
    }
    if (!(target->verbs & xb_verb_bit(msg->op))) return XBUS_ERR_NOT_SUPPORTED;
    return XBUS_OK;
}
