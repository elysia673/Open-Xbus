#ifndef XIYA_KERNEL_REGISTRY_H
#define XIYA_KERNEL_REGISTRY_H

#include <xiya/bus/bus.h>
#include <stddef.h>
#include <stdint.h>

#ifndef XB_CONNS_MAX
#define XB_CONNS_MAX 1024
#endif
#define XB_MODULES_MAX 64
#define XB_MODULE_NAME_CAP (2u * XB_MODULES_MAX)

/* 表只借用连接。增删、遍历和停机摘取均由 Broker 的 lock 串行化。 */
struct xb_conn;
typedef struct {
    uint64_t next_id;
    struct xb_conn *entries[XB_CONNS_MAX];
    int count;
} xb_connection_table;

int xb_connections_full(const xb_connection_table *table);
void xb_connections_add(xb_connection_table *table, struct xb_conn *c);
void xb_connections_remove(xb_connection_table *table, struct xb_conn *c);
int xb_connections_drain(xb_connection_table *table, struct xb_conn **out);

/* 名称、注册顺序、数字地址在同一临界区发布和撤销。写方持注册锁并暂停全部分片，
 * 读方持注册锁或已进入任一分片。热路径的边缓存由 bus_hot.c 独立管理。 */
typedef struct {
    struct xb_conn *addresses[XB_MODULES_MAX];
    uint32_t generations[XB_MODULES_MAX];
    uint64_t occupied, ready;
} xb_route_table;

typedef struct {
    struct xb_conn *entries[XB_MODULES_MAX];
    struct xb_conn *by_name[XB_MODULE_NAME_CAP];
    xb_route_table routes;
    int count;
} xb_module_table;

/* prepare 和 publish 之间不得释放注册锁。握手失败可放弃本次分配，不回退代际。 */
typedef struct {
    size_t name_slot;
    uint32_t mid;
} xb_registration;

xbus_code xb_modules_prepare(xb_module_table *table, const char *name, int as_module, xb_registration *reg);
void xb_modules_publish(xb_module_table *table, const xb_registration *reg, struct xb_conn *c);
int xb_modules_remove(xb_module_table *table, const struct xb_conn *c);
struct xb_conn *xb_modules_find(const xb_module_table *table, const char *name);

/* 仅模块表在注册临界区内发号、发布和撤销数字路由。 */
uint32_t xb_routes_issue(xb_route_table *routes);
void xb_routes_publish(xb_route_table *routes, struct xb_conn *c);
void xb_routes_remove(xb_route_table *routes, const struct xb_conn *c);
struct xb_conn *xb_routes_find(const xb_route_table *table, uint32_t mid);
void xb_routes_ready(xb_route_table *table, struct xb_conn *c);
xbus_code xb_route_resolve(const xb_module_table *table, xbus_message *msg, int state_query,
                           struct xb_conn **out, uint32_t *method);

#endif
