/* owner、单分片借用和注册表维护并发修改普通数据，检查互斥与发布。 */
#include "bus_internal.h"
#include <stdio.h>
#include <stdlib.h>

#define CHECK(x) do { if (!(x)) { fprintf(stderr, "%d: %s\n", __LINE__, #x); abort(); } } while (0)
enum { SHARDS = 2, ROUNDS = 20000 };
static unsigned count[SHARDS];
static atomic_uint ready;

static void *owner(void *arg) {
    xb_reactor *r = arg;
    CHECK(xb_owner_try_enter(&r->access));
    atomic_fetch_add(&ready, 1);
    /* 确保维护者碰到在途 owner。若暂停返回过早，以下写入不会被看到。 */
    while (!atomic_load(&r->access.paused)) sched_yield();
    ++count[r->index];
    xb_owner_leave(&r->access);
    for (unsigned i = 0; i < ROUNDS; ++i) {
        while (!xb_owner_try_enter(&r->access)) sched_yield();
        ++count[r->index];
        xb_owner_leave(&r->access);
    }
    return NULL;
}

static void *borrow(void *arg) {
    xb_reactor *r = arg;
    for (unsigned i = 0; i < ROUNDS; ++i) {
        xb_route_enter(r);
        ++count[r->index];
        xb_route_leave(r);
    }
    return NULL;
}

int main(void) {
    xbus_broker *b = xbus_broker_create();
    CHECK(b && xbus_broker_set_reactors(b, SHARDS) == XBUS_OK);
    xb_reactor *r = b->reactors;
    /* 外部线程即使统计归入 0 号，也必须暂停它。其余分片仍能工作。 */
    xb_route_enter(r);
    CHECK(!xb_owner_try_enter(&r[0].access));
    CHECK(!atomic_load(&r[0].access.active));
    CHECK(xb_owner_try_enter(&r[1].access));
    xb_owner_leave(&r[1].access);
    xb_route_leave(r);

    pthread_t owners[SHARDS], borrowers[SHARDS];
    for (unsigned i = 0; i < SHARDS; ++i)
        CHECK(!pthread_create(&owners[i], NULL, owner, &r[i]));
    while (atomic_load(&ready) < SHARDS) sched_yield();
    registry_lock(b);
    for (unsigned i = 0; i < SHARDS; ++i) CHECK(count[i] == 1);
    registry_unlock(b);
    for (unsigned i = 0; i < SHARDS; ++i)
        CHECK(!pthread_create(&borrowers[i], NULL, borrow, &r[i]));
    for (unsigned n = 0; n < ROUNDS; ++n) {
        registry_lock(b);
        for (unsigned i = 0; i < SHARDS; ++i) ++count[i];
        registry_unlock(b);
    }
    for (unsigned i = 0; i < SHARDS; ++i) {
        CHECK(!pthread_join(owners[i], NULL));
        CHECK(!pthread_join(borrowers[i], NULL));
        CHECK(count[i] == 1 + 3 * ROUNDS);
    }
    xbus_broker_destroy(b);
    return 0;
}
