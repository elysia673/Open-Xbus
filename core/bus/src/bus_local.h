/* 仅供进程内网关、Join 与总线共用，不安装为 SDK 接口。 */
#pragma once
#include <xiya/bus/bus.h>

#ifdef __cplusplus
extern "C" {
#endif
void xb_udp_send_reply(int fd, const char *data, size_t len, const struct sockaddr *peer, size_t peer_len);

/* Dispatchers own the meters. Broker borrows them under access_health_lock
 * until hook removal, so late workers never dereference a stopped broker. */
typedef struct xb_protocol_meter xb_protocol_meter;
typedef struct xb_protocol_stats {
    uint64_t requests, failed, timed_out, stream_opens, queued, rejected;
} xb_protocol_stats;
xb_protocol_meter *xb_meter_create(const char *name);
void xb_meter_attach(xbus_broker *, xb_protocol_meter *);
void xb_meter_free(xb_protocol_meter *);
void xb_meter_record(xb_protocol_meter *, int code, int stream);
void xb_meter_queue(xb_protocol_meter *, uint64_t depth, uint64_t rejected);
xb_protocol_stats xb_meter_snapshot(const xb_protocol_meter *);

/* 网关在队列或名额变化时发布数值快照。Broker 不持有网关对象或回调。 */
typedef struct xb_http_health {
    uint64_t workers, busy_workers, stream_workers;
    uint64_t queued, max_queued, queue_peak, queue_rejected;
    uint64_t subscriptions, max_subscriptions, subscriptions_rejected;
    uint64_t transfers, max_transfers, transfers_rejected;
    uint64_t stream_dispatch_failures, stream_open_failures, served;
} xb_http_health;
void xb_publish_http_health(xbus_broker *b, const void *owner, const xb_http_health *snapshot);

/* 仅由 C++ SDK 借用 JsonBody 的完整只读正文。len=0 保留普通 C 发送校验。
 * 不向公开消息添加可写的校验标记，视图不跨越本次同步发送。 */
xbus_code xb_channel_call_json(xbus_channel *ch, xbus_message *req, int timeout_ms,
                               xbus_message *reply, size_t generated_len, uint64_t template_id);
xbus_code xb_channel_write_json(xbus_channel *ch, xbus_message *msg, size_t generated_len);

/* C Broker 持有池并串行发布控制面变更。无 C++ 客户端时不创建池或引入 C++ 依赖。 */
typedef struct xb_json_pool {
    void *state;
    void (*destroy)(void *);
    int (*bind)(void *, unsigned, uint32_t, const char *, const void *, size_t);
    void (*withdraw)(void *, unsigned);
    int (*update)(void *, size_t, long long, int);
    void (*stats)(void *, unsigned, xbus_json_cache_stats *);
    int (*lookup)(void *, const char *, const void *, void *);
} xb_json_pool;
/* 只允许同步借槽。pool 的地址不离开通道操作，结果自行持有槽的引用。 */
typedef struct xb_json_query {
    const char *name;
    const void *plan;
    xb_json_pool *(*create)(void);
    void *out;
} xb_json_query;
void xb_json_pool_borrow(xbus_channel *, const xb_json_query *);

/* 批量接口只给独占通道的 SDK 使用。publish 仅登记完成位，不能执行用户回调。 */
/* movable 仅在 C++ 直接完成时指向可移动的 std::string，调用结束后失效。
 * more 只表示该 worker 的本批还有任务，不能假定后面一定有人回包。 */
typedef void (*xb_publish_fn)(void *, uint64_t, int, const char *, void *movable, int more);
int xb_hot_complete_cpp(xbus_request *, const char *body, size_t len, void *movable);
typedef struct xb_submission {
    uint64_t ticket, schema;
    const char *module, *op, *body;
    size_t length;
    long long deadline;
    uint32_t origin;
    int local;
    const char *operation_id;
    /* 一份引用归发送线程，排入本地队列时再借一份至 handler 返回。 */
    void *storage;
    void (*retain)(void *);
    void (*release)(void *);
    /* SDK 绑定不可变的模块名和操作名后缓存。完整代际失效时重新解析。 */
    uint64_t route;
    int synchronous;
} xb_submission;
struct xb_bulk;
void xb_bulk_release(struct xb_bulk *);
int xb_ticket_bulk(xbus_channel *, struct xb_bulk **, const xbus_message *, long long,
                   const char **, int *);
xbus_code xb_ticket_upload(xbus_channel *, const xb_submission *, struct xb_bulk **);
int xb_take_wire_barrier(xbus_channel *);
long long xb_now_ms(void);
int xb_operation_text_ok(const char *);
int xb_body_is_json(const char *);
const char *xb_channel_domain(const xbus_channel *);
uint32_t xb_hot_origin(const char *domain);
/* publish 为空时 context 是本票的同步等待对象。异步回包优先传入每项的 storage，
 * 持有引用直到回包和 handler 均已结束。 */
void xb_submit_local(xbus_channel *, xb_submission *, unsigned, xb_publish_fn, void *);
void xb_stream_reject(xbus_channel *, uint64_t, int);
void xb_cancel_local(xbus_channel *, uint64_t ticket);
xbus_code xb_async_open(const char *, const char *, xbus_channel **);
long long xb_tx_pump(xbus_channel *);
void xb_tx_discard(xbus_channel *, uint64_t ticket);
xbus_code xb_tx_notify(xbus_channel *, xbus_message *, size_t, xbus_code *receipt);
xbus_code xb_tx_part(xbus_channel *, xbus_message *, long long deadline);
void xb_cancel_frame(xbus_channel *, uint64_t ticket);
xbus_code xb_submit_frame(xbus_channel *, const xb_submission *);

/* 只读终态错误，不消耗流数据。 */
xbus_code xb_stream_error(xbus_stream *s);
/* 网关单读者/单写者使用。暂时没有数据或额度时返回 OK，ready 为 0。
 * 单独标记就绪状态，避免混淆模块返回的 TIMEOUT 和 NOT_READY。 */
xbus_code xb_stream_try_read(xbus_stream *s, void *buf, size_t capacity, size_t *n, int timeout_ms, int *ready);
xbus_code xb_stream_try_write(xbus_stream *s, const void *bytes, size_t len, int timeout_ms, int *ready);
xbus_code xb_stream_finish_timed(xbus_stream *s, int timeout_ms);
xbus_code xb_proxy_open(const char *path, const xbus_module *module, xbus_channel **out);
xbus_code xb_client_reopen(const char *path, const char *name, int remaining_ms, xbus_channel **out);
#ifdef __cplusplus
}
#endif
