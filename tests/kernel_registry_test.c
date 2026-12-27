#include "bus_internal.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define CHECK(x) do { if (!(x)) { fprintf(stderr, "%d: %s\n", __LINE__, #x); abort(); } } while (0)

static void connections(void) {
    xb_connection_table table = {0};
    static xb_conn a, b, c;
    xb_conn *out[3];
    xb_connections_add(&table, &a);
    xb_connections_add(&table, &b);
    xb_connections_add(&table, &c);
    xb_connections_remove(&table, &b);
    CHECK(table.count == 2 && table.entries[1] == &c && c.conn_slot == 1 && !table.entries[2]);
    xb_connections_remove(&table, &c);
    CHECK(table.count == 1 && !table.entries[1]);
    xb_connections_add(&table, &b);
    CHECK(xb_connections_drain(&table, out) == 2 && out[0] == &a && out[1] == &b);
    CHECK(!table.count && !table.entries[0] && !table.entries[1]);
}

static void publish(xb_module_table *t, xb_conn *c, const char *name) {
    xb_registration reg;
    CHECK(xb_modules_prepare(t, name, 1, &reg) == XBUS_OK);
    CHECK(!xb_modules_find(t, name) && !xb_routes_find(&t->routes, reg.mid));
    xb_copy_name(c->name, name);
    c->opened = 1;
    c->mid = reg.mid;
    c->verbs = xb_verb_bit("read");
    c->op_count = 1;
    xb_copy_name(c->ops[0], "read");
    xb_modules_publish(t, &reg, c);
    CHECK(xb_modules_find(t, name) == c && xb_routes_find(&t->routes, reg.mid) == c);
}

static void routes(void) {
    xb_module_table table = {0};
    xb_registration reg;
    static xb_conn old, current, rest[XB_MODULES_MAX - 1];
    /* 模拟握手 ACK 入队失败。预分配的 MID 不可见，也不能发给下一次握手。 */
    CHECK(xb_modules_prepare(&table, "test", 1, &reg) == XBUS_OK);
    uint32_t aborted = reg.mid;
    CHECK(aborted && !table.count && !table.routes.occupied);
    publish(&table, &old, "test");
    CHECK(old.mid != aborted && !xb_routes_find(&table.routes, aborted));
    CHECK(xb_modules_prepare(&table, "test", 0, &reg) == XBUS_ERR_NAME_TAKEN);
    CHECK(xb_modules_prepare(&table, "test", 1, &reg) == XBUS_ERR_NAME_TAKEN);
    xb_routes_ready(&table.routes, &old);
    CHECK(xb_modules_remove(&table, &old));
    CHECK(!table.routes.occupied && !table.routes.ready);
    publish(&table, &current, "test");
    CHECK(current.mid != old.mid && (current.mid & 63u) == (old.mid & 63u));
    CHECK(!xb_modules_remove(&table, &old));
    xb_routes_ready(&table.routes, &old);
    CHECK(!table.routes.ready);
    xb_conn *target;
    uint32_t method;
    xbus_message msg = {.dst = "test", .dst_id = old.mid, .method_id = 1};
    CHECK(xb_route_resolve(&table, &msg, 0, &target, &method) == XBUS_ERR_NO_TARGET);
    CHECK(!target && !method);
    msg.dst_id = current.mid;
    CHECK(xb_route_resolve(&table, &msg, 0, &target, &method) == XBUS_ERR_NOT_READY);
    CHECK(target == &current);
    xb_routes_ready(&table.routes, &current);
    CHECK(xb_route_resolve(&table, &msg, 0, &target, &method) == XBUS_OK);
    CHECK(target == &current && method == 1 && !strcmp(msg.op, "read"));
    msg.op = "write";
    CHECK(xb_route_resolve(&table, &msg, 0, &target, &method) == XBUS_ERR_PROTOCOL);
    msg.dst_id = msg.method_id = 0;
    CHECK(xb_route_resolve(&table, &msg, 0, &target, &method) == XBUS_ERR_NOT_SUPPORTED);
    msg.op = "read";
    CHECK(xb_route_resolve(&table, &msg, 0, &target, &method) == XBUS_OK && method == 1);

    for (unsigned i = 0; i < XB_MODULES_MAX - 1; ++i) {
        char name[24];
        snprintf(name, sizeof name, "module%u", i);
        publish(&table, &rest[i], name);
    }
    CHECK(table.routes.occupied == UINT64_MAX);
    CHECK(xb_modules_prepare(&table, "extra", 1, &reg) == XBUS_ERR_UNAVAILABLE);
    CHECK(xb_modules_prepare(&table, "extra", 0, &reg) == XBUS_OK && !reg.mid);
    CHECK(xb_modules_remove(&table, &current) && table.entries[0] == &rest[0]);
    for (unsigned i = 0; i < XB_MODULES_MAX - 1; ++i) CHECK(xb_modules_remove(&table, &rest[i]));
    CHECK(!table.count && !table.routes.occupied && !table.routes.ready);
}

static void reactor_queue(void) {
    xb_ready_queue ready = {0};
    xb_reactor_inbox inbox = {0};
    static xb_conn a, b, c;
    CHECK(atomic_is_lock_free(&inbox.head) && atomic_is_lock_free(&a.inbox_events));
    xb_inbox_collect(&inbox, &ready, 1);
    CHECK(xb_inbox_post(&inbox, &a, XB_IO_READ));
    CHECK(!xb_inbox_post(&inbox, &a, XB_IO_WRITE));
    CHECK(!xb_inbox_post(&inbox, &b, XB_IO_READ));
    CHECK(!xb_inbox_post(&inbox, &c, XB_IO_WRITE));
    xb_inbox_cancel(&inbox, &ready, &b);
    CHECK(!b.inbox_events && ready.head == &a && ready.tail == &c);
    xb_inbox_collect(&inbox, &ready, 1);
    CHECK(!atomic_load(&inbox.head) && xb_ready_take(&ready) == &a);
    CHECK(a.events == (XB_IO_READ | XB_IO_WRITE));
    // 当前连接处理期间追加事件，只合并标志，不能再次排入队尾。
    xb_ready_add(&ready, &a, XB_IO_ABORT);
    CHECK((a.events & XB_IO_ABORT) && xb_ready_take(&ready) == &c);
    CHECK(!xb_ready_take(&ready) && !ready.tail);
    a.events = c.events = 0;
    xb_inbox_collect(&inbox, &ready, 1);
    CHECK(xb_inbox_post(&inbox, &c, XB_IO_READ));
    xb_inbox_cancel(&inbox, &ready, &c);
    xb_inbox_collect(&inbox, &ready, 0);
    CHECK(!atomic_load(&inbox.head) && !ready.head && !c.inbox_events);
}

static void wheel_edges(void) {
    xb_timer_wheel wheel = {.tick = 10};
    xb_pending slots[2] = {0};
    unsigned head;
    slots[0].expire_at = 1101;
    slots[1].expire_at = 1200;
    xb_wheel_arm(&wheel, slots, &slots[0]);
    xb_wheel_arm(&wheel, slots, &slots[1]);
    CHECK(slots[0].prev == 2 && slots[1].next == 1);
    slots[1].expire_at = INT64_MAX;
    xb_wheel_arm(&wheel, slots, &slots[1]);
    CHECK(!slots[1].bucket && !slots[0].prev);
    CHECK(xb_wheel_next(&wheel, 1199, &head) && !head);
    CHECK(!xb_wheel_next(&wheel, 1199, &head));
    CHECK(xb_wheel_next(&wheel, 1200, &head) && head == 1);
    xb_wheel_remove(&wheel, slots, &slots[0]);
    slots[0].expire_at = INT64_MAX - 1;
    xb_wheel_arm(&wheel, slots, &slots[0]);
    CHECK(slots[0].bucket == (INT64_MAX / XB_WHEEL_TICK_MS + 1) % XB_WHEEL_BUCKETS + 1);
    unsigned scanned = 0, hits = 0;
    while (xb_wheel_next(&wheel, INT64_MAX, &head)) {
        CHECK(++scanned <= XB_WHEEL_BUCKETS);
        if (head) ++hits;
    }
    CHECK(scanned == XB_WHEEL_BUCKETS && hits == 1);
}

int main(void) {
    reactor_queue();
    wheel_edges();
    connections();
    routes();
    return 0;
}
