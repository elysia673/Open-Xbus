#ifndef XIYA_KERNEL_DIRECT_H
#define XIYA_KERNEL_DIRECT_H

#include "connection.h"
#include "../bus_local.h"
#include "cJSON.h"

/* 注册表锁 -> 本地路径锁。回调、等待和网络 I/O 均不持注册表锁。 */
/* Unix 握手时协商的单向共享请求区。模块只拿到只读描述符。 */
#define XB_RING_CAP 64u
#define XB_SHM_SLOTS XB_RING_CAP
#define XB_RING_WAKE 0x58425233u
#define XB_RING_TAG (UINT64_C(3) << 62)
#define XB_ALL_SLOTS (XB_SHM_SLOTS + XB_RING_CAP)
#define XB_SHM_BYTES 16384u
#define XB_RPC_CANCEL 0x58424331u
#define XB_SHM_CONFIRM 0x58425331u
struct xb_shm;
void xb_instance_id(char out[33]);
const char *xb_shm_group(void);
struct xb_shm *xb_shm_create(int *readonly_fd);
struct xb_shm *xb_shm_receive(int fd);
void xb_shm_free(struct xb_shm *area);
size_t xb_shm_size(void);
typedef struct { uint64_t ticket; uint32_t count; int32_t code; } xb_ring_event;
int xb_ring_send(int fd, const xb_ring_event *event);
void xb_ring_open(xb_conn *c);
int xb_shm_return_valid(int fd);
xbus_code xb_shm_snapshot(int fd, unsigned slot, uint64_t ticket, char *copy, size_t *len);
void xb_hot_count_reply(xb_conn *c);
void xb_shm_write(struct xb_shm *, unsigned slot, uint64_t gid, const char *body, size_t len);
xbus_code xb_shm_read(struct xb_shm *, unsigned slot, xbus_message *m);
void xb_hot_activate(xb_conn *c);
xbus_code xb_conn_ring_wake(xb_conn *, uint64_t first, unsigned count);
void xb_ring_write(struct xb_shm *, uint64_t id, const char *src, const xb_submission *);
xbus_code xb_ring_read(struct xb_shm *, uint64_t id, const char *dst, xbus_message *, long long *);
void xb_ring_reply(xb_conn *, const xbus_message *, unsigned);
void xb_hot_free_inbox(xb_conn *);
unsigned xb_hot_share(xb_pending *p, uint32_t method, uint32_t schema, const xbus_message *m,
                      size_t len, long long deadline);
void xb_hot_return(xb_pending *p);
xbus_code xb_conn_send_slot(xb_conn *c, xbus_message *m, long long deadline, unsigned slot);
struct xb_hot *xb_hot_create(xbus_broker *b);
void xb_hot_destroy(struct xb_hot *hot);
void xb_hot_bind(xb_conn *c, const cJSON *hello);
void xb_hot_refresh(xb_conn *c, int publish);
void xb_hot_unbind(xb_conn *c);
int xb_hot_inflight(const xb_conn *c);
void xb_hot_maintain(xbus_broker *b, long long now);
size_t xb_cache_snapshot(const xbus_broker *, xbus_json_cache_stats *, size_t cap, size_t *budget);
#define XB_HOT_TICKET (UINT64_C(1) << 63)
unsigned xb_hot_pending(const xbus_broker *b);

#endif
