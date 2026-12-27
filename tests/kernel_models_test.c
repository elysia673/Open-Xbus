/* 不启动 Broker，直接覆盖分片数据结构、预算及跨线程发布协议。 */
#include "kernel/budget.h"
#include "kernel/slot_table.h"
#include "kernel/spsc.h"
#include <limits.h>
#include <sched.h>
#include <stdio.h>
#include <stdlib.h>

#define CHECK(x) do { if (!(x)) { fprintf(stderr, "%d: %s\n", __LINE__, #x); abort(); } } while (0)

static void bitmap_boundaries(void) {
    static const unsigned sizes[] = {0, 1, 63, 64, 65, 4095, 4096, 4097, 21845, 21846, 65535, 65536};
    xb_bitmap bits;
    for (unsigned i = 0; i < sizeof sizes / sizeof *sizes; ++i) {
        unsigned count = sizes[i];
        xb_bitmap_init(&bits, count);
        for (unsigned j = 0; j < count; ++j) {
            CHECK(xb_bitmap_contains(&bits, j));
            CHECK(xb_bitmap_take(&bits) == (int)j);
            CHECK(!xb_bitmap_contains(&bits, j));
        }
        CHECK(xb_bitmap_take(&bits) == -1);
        /* 跨字及分组的乱序归还，同一个位置重复置位仍只能领取一次。 */
        for (unsigned j = count; j; --j) {
            if ((j - 1) % 63) continue;
            xb_bitmap_set(&bits, j - 1);
            xb_bitmap_set(&bits, j - 1);
        }
        for (unsigned j = 0; j < count; j += 63) CHECK(xb_bitmap_take(&bits) == (int)j);
        CHECK(xb_bitmap_take(&bits) == -1);
    }
}

static void ticket_layout(void) {
    xb_slot_table t;
    xb_slots_init(&t, 1);
    CHECK(!xb_slots_take(&t, XB_SLOT_OWNERS) && !t.live);
    t.generation = XB_SLOT_GENERATION_MASK - 1;
    uint64_t last = xb_slots_take(&t, 15);
    CHECK(last == UINT64_C(0x7fffffffffff0000) && xb_ticket_owner(last) == 15);
    CHECK(!xb_slots_take(&t, 15) && t.live == 1);
    xb_slots_release(&t, xb_ticket_slot(last));
    uint64_t next = xb_slots_take(&t, 15);
    CHECK(next == UINT64_C(0x1f0000) && xb_ticket_slot(next) == 0);
    xb_slots_release(&t, xb_ticket_slot(next));
    CHECK(t.live == 0);
}

static void independent_budgets(void) {
    xb_budget a, b;
    CHECK(xb_budget_init(&a, SIZE_MAX) != 0);
    CHECK(!xb_budget_init(&a, 101) && !xb_budget_init(&b, 5));
    xb_budget_repartition(&a, 3);
    CHECK(xb_budget_reserve(&a, 1, 99));
    CHECK(!xb_budget_reserve(&a, 0, 3) && xb_budget_used(&a) == 99);
    CHECK(xb_budget_reserve(&b, 0, 5) && !xb_budget_reserve(&b, 0, 1));
    xb_budget_repartition(&a, 2);
    CHECK(xb_budget_reserve(&a, 0, 2) && xb_budget_used(&a) == 101);
    xb_budget_release(&a, 1, 2);
    xb_budget_release(&a, 0, 99);
    CHECK(!xb_budget_used(&a) && xb_budget_used(&b) == 5);
    xb_budget_release(&b, 0, 5);
    xb_budget_destroy(&a);
    xb_budget_destroy(&b);
}

enum { CAP = 8, MESSAGES = 100000 };
typedef struct {
    xb_spsc cursor;
    uint64_t data[CAP];
} queue;

static void *produce(void *arg) {
    queue *q = arg;
    for (unsigned i = 0; i < MESSAGES; ++i) {
        unsigned pos;
        while (!xb_spsc_reserve(&q->cursor, CAP, &pos)) sched_yield();
        q->data[pos % CAP] = UINT64_C(0x1234567800000000) + i;
        xb_spsc_publish(&q->cursor, pos);
    }
    return NULL;
}

static void completion_queue(void) {
    queue q;
    xb_spsc_init(&q.cursor);
    /* 在计数器边界验证未发布数据不可读、未归还的整批不可复写。 */
    atomic_store(&q.cursor.head, UINT_MAX - 3);
    atomic_store(&q.cursor.tail, UINT_MAX - 3);
    unsigned pos, begin;
    for (unsigned i = 0; i < CAP; ++i) {
        CHECK(xb_spsc_reserve(&q.cursor, CAP, &pos));
        CHECK(xb_spsc_batch(&q.cursor, &begin) == pos);
        xb_spsc_publish(&q.cursor, pos);
    }
    unsigned end = xb_spsc_batch(&q.cursor, &begin);
    CHECK(end == 4 && end - begin == CAP && !xb_spsc_reserve(&q.cursor, CAP, &pos));
    xb_spsc_release(&q.cursor, end);

    pthread_t writer;
    CHECK(!pthread_create(&writer, NULL, produce, &q));
    unsigned received = 0;
    while (received < MESSAGES) {
        end = xb_spsc_batch(&q.cursor, &begin);
        if (begin == end) { sched_yield(); continue; }
        CHECK(end - begin <= CAP);
        for (; begin != end; ++begin) {
            CHECK(q.data[begin % CAP] == UINT64_C(0x1234567800000000) + received);
            ++received;
        }
        xb_spsc_release(&q.cursor, end);
    }
    CHECK(!pthread_join(writer, NULL));
    end = xb_spsc_batch(&q.cursor, &begin);
    CHECK(end == begin && received == MESSAGES);
}

int main(void) {
    bitmap_boundaries();
    ticket_layout();
    independent_budgets();
    completion_queue();
    return 0;
}
