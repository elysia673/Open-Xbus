#ifndef XIYA_KERNEL_SLOT_TABLE_H
#define XIYA_KERNEL_SLOT_TABLE_H

#include "bitmap.h"
#include <assert.h>

/* 只管理分片的槽位和身份。完整 key 由调用方的稳定记录持有，不再建第二份索引。
 * 位 63 留给直投，62..20 为代际，19..16 为 owner，15..0 为槽号。 */
enum { XB_SLOT_OWNERS = 16 };
#define XB_SLOT_GENERATION_MASK ((UINT64_C(1) << 43) - 1)
typedef struct {
    unsigned capacity, live;
    uint64_t generation;
    xb_bitmap free;
} xb_slot_table;

static inline unsigned xb_ticket_owner(uint64_t id) { return (unsigned)(id >> 16) & 15u; }
static inline uint16_t xb_ticket_slot(uint64_t id) { return (uint16_t)id; }

/* 只允许在没有活跃票和外部引用的初始化阶段调用。 */
static inline void xb_slots_init(xb_slot_table *table, unsigned capacity) {
    table->capacity = capacity <= XB_BITMAP_CAPACITY ? capacity : 0;
    table->live = 0;
    table->generation = 0;
    xb_bitmap_init(&table->free, table->capacity);
}

static inline uint64_t xb_slots_take(xb_slot_table *table, unsigned owner) {
    if (owner >= XB_SLOT_OWNERS) return 0;
    int slot = xb_bitmap_take(&table->free);
    if (slot < 0) return 0;
    table->generation = (table->generation + 1) & XB_SLOT_GENERATION_MASK;
    if (!table->generation) ++table->generation;
    ++table->live;
    return (table->generation << 20) | ((uint64_t)owner << 16) | (unsigned)slot;
}

/* 只归还已经校验完整身份并摘除全部关联的活跃记录，不能用外部票号直接还槽。 */
static inline void xb_slots_release(xb_slot_table *table, uint16_t slot) {
    assert(table->live && slot < table->capacity);
    assert(!xb_bitmap_contains(&table->free, slot));
    --table->live;
    xb_bitmap_set(&table->free, slot);
}

#endif
