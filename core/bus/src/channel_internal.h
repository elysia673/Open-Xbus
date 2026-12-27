#pragma once
#include "bus_internal.h"

struct xbus_channel {
    /* 会合表只在握手阶段使用。握手完成后 hot 不变，local_conn 与边位图受 hot 锁保护。 */
    struct xb_offer_slot *offer_slot;
    char rendezvous[33], route_domain[33];
    struct xb_hot *hot;
    xb_conn *local_conn;
    int hot_wake[2], offer_module;
    struct xb_shm *shared;
    int shared_peer, return_peer, cancel_peer;
    struct xb_shm *returns;
    _Atomic uint64_t return_ticket[XB_ALL_SLOTS];
    atomic_uchar return_hint[XB_SHM_SLOTS]; /* 仅加速定位，是否占用仍由完整票号决定 */
    uint64_t ring_next;
    unsigned ring_remaining;
    /* Broker 在安装和撤销时更新，位号只在固定路由代际后有效。 */
    _Atomic uint64_t route_mask;
    atomic_uint deliveries;
    struct xb_sync_wait *sync_cache; /* 只有独占读者可取放，超时后与迟到的发布者分离 */
    uint64_t sync_ticket;
    struct xb_batch *batch; /* 仅模块所有，断连后存活至 worker 退出。 */
    atomic_int wire_barrier;
    unsigned hot_batch;
    int ring_fd;

    // 连接标识
    int fd;
    char name[XB_NAME_MAX + 1];
    // 64k 缓冲区
    xb_reader reader;

    // 普通帧写者交接和单读者标记
    pthread_mutex_t wlock; /* 只协调竞争时的休眠和唤醒，writing 保证帧不交错 */
    pthread_cond_t writable;
    atomic_uint write_waiters;
    atomic_int writing;
    struct xb_tx *tx_head, *tx_tail;
    size_t tx_bytes;
    atomic_bool reading;

    // 生命周期控制
    pthread_mutex_t life_mtx;
    atomic_uint active_ops; /* 最高位封闭新引用，其余位为在途操作。 */
    atomic_int closed; /* 跨线程: close 线程写, worker/读写线程看 */
    atomic_int destroyed; /* close 幂等: 二次 close (如 C++ 包装析构) 直接返回,
                           * 否则会对已销毁的互斥量加锁 (UB, 实测挂死) */
    atomic_int opening;        /* xbus_module_open 尚未跑完 on_ready 后的收尾: 期间 close 延迟 */
    atomic_int close_requested; /* opening 期间有人请求过 close: 收尾时由 open 路径执行真 teardown */

    // 握手完成后切到二进制帧
    int framed;
    int proto_ver; /* 握手协商出的版本; 出站帧头携带 */
    uint32_t peer_feat; /* 对端 capability 位 (ack feat); 老 broker 无此字段 = 0 */

    /* 应用层心跳 (仅模块侧且协商成功时非 0)。全部只由 worker 线程读写 —— PING 由
     * worker 循环发出, 所以 handler 卡死时心跳自然停发, broker 的租约据此判死。
     * 换成独立心跳线程反而会把"应用线程卡死"这个要检测的故障掩盖掉。 */
    int hb_interval_ms;
    int hb_lease_ms;
    long long last_ping_ms;
    /* 最近一次"反向通路 (broker -> 模块) 确实活着"的时刻。任何入站帧都算证明 ——
     * 请求本身就是从 broker 过来的, 不必只认 PONG。服务完一个请求也算: handler 期间
     * worker 阻塞, 基线不可能被刷新, 返回后不重置就会把自己误判成对端死 (假在线)。 */
    long long hb_last_alive_ms;

    // 模块侧
    int forward_only;  /* MQTT 代理转发去重键，只有最终业务模块缓存结果。 */
    int is_module;     /* 模块侧句柄 (有 worker) */
    int worker_started;
    pthread_t worker;
    // 回调
    xbus_module_handler handler;
    void *user;
    void (*on_disconnect)(void *user);
    atomic_int disconnect_fired; /* on_disconnect 最多调用一次 */
    /* worker 因对端断开而退出 (非本端主动 close) 时置位, 一次性、不清零。
     * on_disconnect 是一次性回调, 可能在调用方把句柄登记进自己的状态之前就触发
     * (事件就此丢失, 调用方会永久以为还连着); 有了可查询状态, 调用方能在登记之后
     * 补一次判定, 不必依赖回调时序。客户端句柄没有 worker, 恒为 0 —— 客户端侧的
     * 断连由 read/write/call 的返回码 (CLOSED/PROTOCOL/UNAVAILABLE) 同步体现。 */
    atomic_int peer_gone;

    // 准备状态
    atomic_int in_on_ready; /* on_ready 在放行 worker 之前跑: 其间 register 会等不到 ack */
    pthread_mutex_t ready_mtx;
    pthread_cond_t ready_cond;
    int ready;

    // 客户端请求号
    uint64_t next_req;

    // 数值化寻址 / 序号
    uint32_t self_mid; /* 模块连接: broker 分配的模块 ID (握手 ack 里给); 客户端为 0 */
    uint32_t seq_out;  /* 出站帧单调序号, 2^32 回绕 (独占写者分配, 与帧头 u32 对齐) */

    // REGISTER 等待: worker 读到 REGISTER_ACK 后填结果并唤醒注册调用方
    pthread_mutex_t reg_mtx;
    pthread_cond_t reg_cond;
    uint64_t reg_wait_id;
    int reg_done;
    int reg_err;

    /* F-07: 目标模块实例内的业务去重表; 延迟回复线程与 worker 共用。 */
    xb_operation_cache operations;

    pthread_mutex_t stream_lock;
    pthread_cond_t stream_done;
    struct xb_bulk *bulk;
    xbus_stream *streams;
    unsigned stream_count;
    int (*stream_handler)(xbus_request *, xbus_stream *);
};

xbus_code xb_client_open_until(const char *, const char *, long long, xbus_channel **);
xbus_code xb_channel_send(xbus_channel *, xbus_message *, long long);
/* 独占读侧，非空 chunk 的借用期截止到下一次读取或释放读锁。 */
xbus_code xb_channel_recv(xbus_channel *, xbus_message *, int, long long *, const uint8_t **chunk);
xbus_code xb_stream_upload(xbus_channel *, xbus_message *, long long, xbus_message *);
xbus_code xb_stream_download(xbus_channel *, xbus_message *, long long);
xbus_code xb_stream_reply(xbus_channel *, xbus_message *);
xbus_code xb_ticket_open_bulk(xbus_channel *, const xb_submission *);
int xb_bulk_receive(xb_conn *, struct xb_bulk **, const xbus_message *, const char **, int *);
void xb_stream_reject(xbus_channel *, uint64_t, int);
int xb_stream_dispatch(xbus_channel *, xbus_message *, long long *, const uint8_t *chunk);
void xb_stream_expire(xbus_channel *, long long);
void xb_stream_shutdown(xbus_channel *);
int xb_stream_is_worker(xbus_channel *);

void xb_hot_worker(xbus_channel *ch);
void xb_hot_offer(xbus_channel *ch, int module);
void xb_hot_finish(xbus_channel *ch);
void xb_hot_disconnect(xbus_channel *ch);
void xb_hot_close(xbus_channel *ch);
void xb_hot_pool_borrow(xbus_channel *, const xb_json_query *); /* 调用者持有 active_ops */
int xb_hot_dispatch(xbus_channel *ch);
int xb_hot_call(xbus_channel *ch, xbus_message *req, xbus_message *reply, size_t len,
                uint64_t schema, long long deadline, xbus_code *rc);
int xb_hot_reply(xbus_channel *ch, const xbus_message *msg, size_t len, xbus_code *rc);
