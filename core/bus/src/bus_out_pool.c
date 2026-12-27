#include "bus_internal.h"

#include <stdlib.h>

/* 优先复用能装下请求的最小对象, 避免大对象长期占据小帧路径。 */
xb_out_item *xb_out_pool_take_locked(xb_conn *c, size_t len) {
    xb_out_item **best = NULL;
    xb_out_item **link = &c->out_free;
    while (*link != NULL) {
        xb_out_item *it = *link;
        if (it->capacity >= len &&
            (best == NULL || it->capacity < (*best)->capacity))
            best = link;
        link = &it->next;
    }
    if (best != NULL) {
        xb_out_item *it = *best;
        *best = it->next;
        it->next = NULL;
        c->out_free_count--;
        c->out_free_bytes -= it->capacity;
        c->out_pool_reuses++;
        c->out_pool_idle_since = c->out_free != NULL ? xb_now_ms() : 0;
        return it;
    }

    if (len > SIZE_MAX - sizeof(xb_out_item)) return NULL;
    xb_out_item *it = (xb_out_item *)malloc(sizeof(*it) + len);
    if (it != NULL) {
        it->capacity = len;
        c->out_pool_allocations++;
    }
    return it;
}

void xb_out_pool_recycle_locked(xb_conn *c, xb_out_item *it) {
    if (it == NULL) return;
    const long long now = xb_now_ms();
    const int cache = it->capacity <= XB_OUT_POOL_MAX_ITEM_BYTES &&
                      c->out_free_count < XB_OUT_POOL_MAX_ITEMS &&
                      it->capacity <= XB_OUT_POOL_MAX_BYTES - c->out_free_bytes;
    if (cache) {
        it->next = c->out_free;
        c->out_free = it;
        c->out_free_count++;
        c->out_free_bytes += it->capacity;
        c->out_pool_idle_since = now;
        return;
    }
    c->out_pool_frees++;
    free(it);
    c->out_pool_idle_since = c->out_free != NULL ? now : 0;
}

void xb_out_pool_trim_locked(xb_conn *c, long long now) {
    if (c->out_free == NULL || c->out_pool_idle_since <= 0 ||
        now < c->out_pool_idle_since ||
        now - c->out_pool_idle_since < (long long)XB_OUT_POOL_IDLE_MS)
        return;
    xb_out_pool_clear(c);
}

void xb_out_pool_clear(xb_conn *c) {
    while (c->out_free != NULL) {
        xb_out_item *next = c->out_free->next;
        c->out_pool_frees++;
        free(c->out_free);
        c->out_free = next;
    }
    c->out_free_count = 0;
    c->out_free_bytes = 0;
    c->out_pool_idle_since = 0;
}
