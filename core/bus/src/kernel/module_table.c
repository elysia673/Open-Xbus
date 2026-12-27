#include "../bus_internal.h"
#include <assert.h>
#include <string.h>

#define XB_MODULE_NAME_MASK (XB_MODULE_NAME_CAP - 1u)
_Static_assert((XB_MODULE_NAME_CAP & XB_MODULE_NAME_MASK) == 0, "module index must be power of two");

static size_t module_home(const char *name) {
    uint32_t hash = 2166136261u; /* FNV-1a 32 */
    for (const unsigned char *p = (const unsigned char *)name; *p; ++p)
        hash = (hash ^ *p) * 16777619u;
    return hash & XB_MODULE_NAME_MASK;
}

/* 线性探测到同名模块或首个空槽。容量是模块上限的两倍，必有空槽。 */
static size_t module_slot(const xb_module_table *table, const char *name) {
    size_t i = module_home(name);
    while (table->by_name[i] && strcmp(table->by_name[i]->name, name) != 0)
        i = (i + 1) & XB_MODULE_NAME_MASK;
    return i;
}

xb_conn *xb_modules_find(const xb_module_table *table, const char *name) {
    return table->by_name[module_slot(table, name)];
}

int xb_modules_remove(xb_module_table *table, const xb_conn *c) {
    if (!c->opened) return 0;
    size_t hole = module_slot(table, c->name);
    if (table->by_name[hole] != c) return 0; /* 同名客户端不能摘掉模块 */

    /* 只回移探测路径经过空洞的项。按环形距离比较，跨表尾也不截断探测链。 */
    for (size_t i = (hole + 1) & XB_MODULE_NAME_MASK; table->by_name[i];
         i = (i + 1) & XB_MODULE_NAME_MASK) {
        size_t home = module_home(table->by_name[i]->name);
        if (((hole - home) & XB_MODULE_NAME_MASK) < ((i - home) & XB_MODULE_NAME_MASK)) {
            table->by_name[hole] = table->by_name[i];
            hole = i;
        }
    }
    table->by_name[hole] = NULL;
    xb_routes_remove(&table->routes, c);
    for (int i = 0; i < table->count; ++i) {
        if (table->entries[i] != c) continue;
        for (int j = i + 1; j < table->count; ++j) table->entries[j - 1] = table->entries[j];
        table->entries[--table->count] = NULL;
        break;
    }
    return 1;
}

xbus_code xb_modules_prepare(xb_module_table *table, const char *name, int as_module, xb_registration *reg) {
    reg->name_slot = module_slot(table, name);
    reg->mid = 0;
    if (table->by_name[reg->name_slot]) return XBUS_ERR_NAME_TAKEN;
    if (!as_module) return XBUS_OK;
    if (table->count >= XB_MODULES_MAX) return XBUS_ERR_UNAVAILABLE;
    reg->mid = xb_routes_issue(&table->routes);
    return reg->mid ? XBUS_OK : XBUS_ERR_UNAVAILABLE;
}

void xb_modules_publish(xb_module_table *table, const xb_registration *reg, xb_conn *c) {
    assert(c->mid && c->mid == reg->mid && !table->by_name[reg->name_slot]);
    xb_routes_publish(&table->routes, c);
    table->by_name[reg->name_slot] = c;
    table->entries[table->count++] = c;
}
