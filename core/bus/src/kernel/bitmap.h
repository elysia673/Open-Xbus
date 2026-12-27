#ifndef XIYA_KERNEL_BITMAP_H
#define XIYA_KERNEL_BITMAP_H

#include <stdint.h>

/* 固定三级，1 表示子树中至少有一个成员。调用方独占，或持有同一把锁。
 * 只存集合，不存对象地址、票号或锁。索引上限与 16 位槽号一致。 */
enum { XB_BITMAP_CAPACITY = 65536 };
typedef struct {
    uint64_t root, groups[16], leaves[1024];
} xb_bitmap;

static inline uint64_t xb_low_bits(unsigned count) {
    return count >= 64 ? UINT64_MAX : (UINT64_C(1) << count) - 1;
}

/* 将集合初始化为 [0, count)，最后一个不完整的字不暴露尾部槽位。 */
static inline void xb_bitmap_init(xb_bitmap *map, unsigned count) {
    *map = (xb_bitmap){0};
    if (count > XB_BITMAP_CAPACITY) return;
    unsigned words = (count + 63) / 64;
    for (unsigned i = 0; i < words; ++i)
        map->leaves[i] = xb_low_bits(count - i * 64);
    unsigned groups = (words + 63) / 64;
    for (unsigned i = 0; i < groups; ++i)
        map->groups[i] = xb_low_bits(words - i * 64);
    map->root = xb_low_bits(groups);
}

static inline int xb_bitmap_contains(const xb_bitmap *map, uint16_t slot) {
    return (map->leaves[slot >> 6] >> (slot & 63)) & 1u;
}

static inline void xb_bitmap_set(xb_bitmap *map, uint16_t slot) {
    unsigned leaf = slot >> 6, group = leaf >> 6;
    map->leaves[leaf] |= UINT64_C(1) << (slot & 63);
    map->groups[group] |= UINT64_C(1) << (leaf & 63);
    map->root |= UINT64_C(1) << group;
}

/* 返回最小成员，空集返回 -1。仅在最后一位清空时向上更新。 */
static inline int xb_bitmap_take(xb_bitmap *map) {
    if (!map->root) return -1;
    unsigned g = __builtin_ctzll(map->root);
    unsigned l = g * 64 + __builtin_ctzll(map->groups[g]);
    unsigned slot = l * 64 + __builtin_ctzll(map->leaves[l]);
    if (!(map->leaves[l] &= map->leaves[l] - 1) && !(map->groups[g] &= map->groups[g] - 1))
        map->root &= map->root - 1;
    return (int)slot;
}

#endif
