#include "bus_internal.h"
#include <stdio.h>
#include <stdlib.h>

#define CHECK(x) do { if (!(x)) { fprintf(stderr, "line %d: %s\n", __LINE__, #x); abort(); } } while (0)

int main(void) {
    xb_reactor r = {.index = 3};
    r.pending = calloc(XB_PENDING_CAP, sizeof *r.pending);
    CHECK(r.pending);
    xb_pending_init(&r, XB_PENDING_CAP);
    for (unsigned i = 0; i < r.slots.capacity; ++i) {
        xb_pending *p = xb_pending_put(&r, NULL, i, NULL, XB_TIMEOUT_INFINITE);
        CHECK(p == r.pending + i && xb_ticket_owner(p->key) == 3);
        CHECK(xb_pending_get(&r, p->key) == p && !p->bucket);
        CHECK(!xb_pending_get(&r, p->key ^ (UINT64_C(1) << 16)));
    }
    CHECK(!r.slots.free.root && r.slots.live == r.slots.capacity && !xb_pending_put(&r, NULL, 0, NULL, 500));
    for (unsigned i = 0; i < r.slots.capacity; i += 63) {
        uint64_t old = r.pending[i].key;
        xb_pending_del(&r, old);
        xb_pending *p = xb_pending_put(&r, NULL, 0, NULL, 1);
        CHECK(p == r.pending + i && p->key != old && !xb_pending_get(&r, old));
        xb_pending_del(&r, old);
        CHECK(p->used && p->bucket && !r.slots.free.root && r.slots.live == r.slots.capacity);
    }
    long long now = r.wheel.tick * XB_WHEEL_TICK_MS;
    r.pending[0].expire_at = now + 60001;
    xb_pending_arm(&r, r.pending);
    xb_pending_expire(&r, now + 60000);
    CHECK(r.pending[0].used && !r.pending[63].used && r.pending[1].used);
    xb_pending_expire(&r, now + 60100);
    CHECK(!r.pending[0].used);
    for (size_t i = r.slots.capacity; i; --i) xb_pending_del(&r, r.pending[i - 1].key);
    CHECK(!r.slots.live && r.slots.free.root && xb_bitmap_contains(&r.slots.free, 0));
    for (unsigned i = 0; i < XB_WHEEL_BUCKETS; ++i) CHECK(!r.wheel.heads[i]);
    free(r.pending);
    return 0;
}
