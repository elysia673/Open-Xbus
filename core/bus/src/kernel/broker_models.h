#ifndef XIYA_KERNEL_BROKER_MODELS_H
#define XIYA_KERNEL_BROKER_MODELS_H

/* Broker 内部模型间的调用边界。连接与分片由 connection.h 和 reactor.h 定义。 */
#include "registry.h"
#include "message.h"
#include "transaction.h"

typedef struct xb_conn xb_conn;
typedef struct xb_reactor xb_reactor;

void xb_session_open(xbus_broker *b, xb_conn *c, const char *line);
int xb_session_ping(xbus_broker *b, xb_conn *c, const xbus_message *msg, uint32_t control);
int xb_session_expired_locked(const xb_conn *c, long long now);

/* 仅在 ACK 入队后提交。带 locked 的注册方法要求调用者已暂停全部分片。 */
void xb_registry_commit_locked(xbus_broker *b, xb_conn *c, const xb_registration *registration);
void xb_registry_update(xbus_broker *b, xb_conn *c, const xbus_message *msg, const xbus_frame_view *view);
void xb_registry_ready(xbus_broker *b, xb_conn *c);
int xb_registry_detach_locked(xbus_broker *b, xb_conn *c);

/* watch 推送和订阅快照共享注册表锁，避免增量事件抢在快照之前。 */
void xb_watch_emit_locked(xbus_broker *b, const char *event, const xb_conn *mod);
void xb_observe_bus(xbus_broker *b, xb_conn *c, const xbus_message *msg);
xbus_code xb_observe_state(xb_reactor *r, xb_conn *caller, xb_conn *target, uint64_t id);

typedef enum {
    XB_ROUTE_REQUEST, XB_ROUTE_NOTIFY, XB_ROUTE_REPLY, XB_ROUTE_SYSTEM, XB_ROUTE_STATE,
    XB_ROUTE_STREAM, XB_ROUTE_RING, XB_ROUTE_REJECT
} xb_route_kind;
xb_route_kind xb_route_classify(const xb_conn *c, const xbus_message *m, int *error);
void xb_route_message(xbus_broker *b, xb_conn *c, const xbus_message *msg, long long deadline,
                      const xb_field_view *body, uint32_t schema);

void xb_flow_route(xbus_broker *b, xb_conn *c, xbus_message *m);
xbus_code xb_flow_bind(xb_pending *p, const xbus_message *open, int reply);
void xb_stream_route_fail(const xb_pending *p, xb_conn *except, int code);
void xb_stream_unbind(xb_pending *p);

/* 分片访问期间目标连接有效，投递方在退出前取得出站数据的所有权。 */
void xb_drain_completions(xb_reactor *r);
xbus_code xb_forward_to(xb_conn *from, xb_conn *to, xbus_message *msg, long long deadline,
                        const xb_field_view *body);
xbus_code xb_deliver_request(xb_pending *p, xbus_message *msg, const xb_field_view *body,
                             long long deadline, uint32_t schema, uint32_t method);
xbus_code xb_deliver_stream(xb_conn *from, xb_conn *to, xbus_message *msg);
void xb_route_reply(xbus_broker *b, xb_conn *c, xbus_message msg, const xb_field_view *body, uint32_t slot);

/* 仅在所有 Reactor 线程退出后清理。 */
void xb_lifecycle_cleanup(xbus_broker *b);

#endif
