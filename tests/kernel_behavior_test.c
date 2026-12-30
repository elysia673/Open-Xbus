#include "bus_internal.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#define CHECK(x) do { if (!(x)) { fprintf(stderr, "%d: %s\n", __LINE__, #x); abort(); } } while (0)

static void flow(void) {
    xb_stream_route s = {.automatic = 1, .remaining = 5, .ended = 2};
    xbus_message window = {.kind = XBUS_STREAM_WINDOW, .stream_value = 5};
    xbus_message data = {.kind = XBUS_STREAM_DATA, .chunk_len = 5};
    xbus_message end = {.kind = XBUS_STREAM_END};
    CHECK(xb_flow_step(&s, 0, &window) == XB_FLOW_IGNORE);
    CHECK(xb_flow_step(&s, 0, &data) == XB_FLOW_INVALID);
    CHECK(xb_flow_step(&s, 1, &window) == XB_FLOW_FORWARD);
    CHECK(xb_flow_step(&s, 0, &end) == XB_FLOW_INVALID);
    window.stream_value = XBUS_STREAM_WINDOW_BYTES;
    CHECK(xb_flow_step(&s, 1, &window) == XB_FLOW_INVALID && s.credit[0] == 5);
    CHECK(xb_flow_step(&s, 0, &data) == XB_FLOW_FORWARD);
    CHECK(!s.credit[0] && !s.remaining && s.next[0] == 1);
    CHECK(xb_flow_step(&s, 0, &data) == XB_FLOW_INVALID);
    end.stream_value = 1;
    CHECK(xb_flow_step(&s, 0, &end) == XB_FLOW_WAIT_REPLY);
    s = (xb_stream_route){0};
    end.stream_value = 0;
    CHECK(xb_flow_step(&s, 1, &end) == XB_FLOW_FORWARD);
    CHECK(xb_flow_step(&s, 1, &end) == XB_FLOW_INVALID);
    CHECK(xb_flow_step(&s, 0, &end) == XB_FLOW_FINISH);
}

static void routing(void) {
    xb_conn c = {0};
    int error;
    xbus_message m = {.kind = XBUS_REQUEST, .dst = "motor", .op = "state"};
    CHECK(xb_route_classify(&c, &m, &error) == XB_ROUTE_STATE);
    m.method_id = 1;
    CHECK(xb_route_classify(&c, &m, &error) == XB_ROUTE_REQUEST);
    m.dst = "bus";
    CHECK(xb_route_classify(&c, &m, &error) == XB_ROUTE_SYSTEM);
    m.kind = XBUS_STREAM_OPEN;
    CHECK(xb_route_classify(&c, &m, &error) == XB_ROUTE_REJECT && error == XBUS_ERR_NOT_SUPPORTED);
    c.feat = c.peer_feat = XBUS_FEAT_STREAM;
    CHECK(xb_route_classify(&c, &m, &error) == XB_ROUTE_REJECT);
    m.dst = "motor";
    CHECK(xb_route_classify(&c, &m, &error) == XB_ROUTE_REQUEST);
    c.mid = 1;
    CHECK(xb_route_classify(&c, &m, &error) == XB_ROUTE_STREAM);
    m.kind = XBUS_REPLY;
    CHECK(xb_route_classify(&c, &m, &error) == XB_ROUTE_REPLY);
    m.kind = XBUS_NOTIFY;
    CHECK(xb_route_classify(&c, &m, &error) == XB_ROUTE_NOTIFY);
}

/* 测试线程独占 Broker，握手和入队均使用正式路径，无后台消费者。 */
static xb_conn *connect_peer(xbus_broker *b, int *peer) {
    int fd[2], n = b->connections.count;
    CHECK(!socketpair(AF_UNIX, SOCK_STREAM, 0, fd));
    xb_broker_add_conn(b, fd[1], XB_TRANSPORT_UNIX);
    CHECK(b->connections.count == n + 1);
    *peer = fd[0];
    return b->connections.entries[n];
}

static void query(xb_conn *c, char *op, char *body, int code, const char *field) {
    xbus_message req = {.kind = XBUS_REQUEST, .op = op, .body = body, .req_id = 17};
    xb_observe_bus(c->broker, c, &req);
    xbus_message reply;
    xbus_message_init(&reply);
    CHECK(c->qtail && xb_frame_decode_message((const uint8_t *)c->qtail->data, c->qtail->len,
                                             &reply, NULL) == XBUS_OK);
    CHECK(reply.kind == XBUS_REPLY && reply.req_id == 17 && reply.error_code == code);
    CHECK(!field || (reply.body && strstr(reply.body, field)));
    xbus_message_free(&reply);
}

static void registration(void) {
    int peers[3];
    xbus_broker *b = xbus_broker_create();
    CHECK(b);
    xb_conn *mod = connect_peer(b, &peers[0]);
    xb_conn *bad = connect_peer(b, &peers[1]);
    xb_conn *watch = connect_peer(b, &peers[2]);
    xb_session_open(b, watch, "{\"xbus\":1,\"feat\":32,\"role\":\"client\",\"name\":\"viewer\"}");
    CHECK(watch->opened && watch->framed && watch->qcount == 1);
    xbus_message sub = {.kind = XBUS_REQUEST, .op = "subscribe", .req_id = 7};
    xb_observe_bus(b, watch, &sub);
    CHECK(watch->watching && watch->qcount == 2);
    const char *hello = "{\"xbus\":1,\"feat\":160,\"role\":\"module\",\"name\":\"sensor\","
                        "\"ready\":false,\"verbs\":[\"read\"],\"ops\":[\"read\"]}";
    bad->closing = 1;
    xb_session_open(b, bad, hello);
    CHECK(!bad->opened && !b->modules.count && !b->watch_gen);
    xbus_module_policy policy = {.max_queue_bytes = 1, .disable_stream = 1};
    CHECK(!xbus_broker_set_module_policy(b, "sensor", &policy));
    xb_session_open(b, mod, hello);
    CHECK(!(mod->feat & XBUS_FEAT_STREAM) && mod->policy.max_queue_bytes == 1);
    CHECK(!xbus_broker_set_module_policy(b, "sensor", NULL));
    CHECK(mod->policy.max_queue_bytes == 1 && !mod->data_qbytes);
    CHECK(mod->opened && !mod->ready && mod->qcount == 1 && mod->heartbeat_interval_ms);
    CHECK(b->modules.count == 1 && b->watch_gen == 1 && watch->qcount == 3);
    xb_registry_ready(b, mod);
    CHECK(mod->ready && b->watch_gen == 2 && watch->qcount == 4);
    CHECK(xb_routes_find(&b->modules.routes, mod->mid) == mod);
    xbus_broker_stats stats;
    CHECK(xbus_broker_stats_get(b, &stats) == XBUS_OK && stats.modules == 1);
    /* 配额小于数据帧时，握手 ACK 仍可入队，业务转发失败后必须退回所有索引。 */
    xbus_message request = {.kind = XBUS_REQUEST, .req_id = 10, .dst = "sensor", .op = "read", .body = "{}"};
    xb_field_view body = {(const uint8_t *)request.body, 2};
    xb_route_message(b, watch, &request, 0, &body, 0);
    CHECK(!mod->inflight[0].count && !b->reactors[0].slots.live && !mod->data_qbytes);
    CHECK(!watch->inflight[0].caller_head && b->reactors[0].stats.rejected == 1);
    xbus_message update = {.kind = XBUS_REGISTER, .req_id = 8};
    uint8_t buf[16];
    size_t used = 0;
    CHECK(xbus_frame_tlv_append(buf, sizeof buf, &used, XB_FIELD_OPS, "", 0) == XBUS_FRAME_OK);
    xbus_frame_view view = {.payload = buf, .payload_len = used};
    mod->closing = 1;
    xb_registry_update(b, mod, &update, &view);
    CHECK(mod->op_count == 1 && b->watch_gen == 2);
    xb_conn_cleanup(b, mod);
    CHECK(!b->modules.count && !b->modules.routes.ready && b->watch_gen == 3 && watch->qcount == 6);
    query(watch, "list", NULL, XBUS_OK, "modules");
    query(watch, "read", "{\"target\":\"health\"}", XBUS_OK, "\"rejected\":1");
    query(watch, "read", "{\"target\":\"stats\"}", XBUS_OK, "\"p99_us\":0");
    query(watch, "read", "{\"target\":\"stats\"}", XBUS_OK, "pending");
    query(watch, "read", "{\"target\":\"health\"}", XBUS_OK, "ready");
    query(watch, "read", "{\"target\":\"module\",\"name\":\"sensor\"}", XBUS_ERR_NO_TARGET, NULL);
    query(watch, "read", "{}", XBUS_ERR_INVALID_ARG, NULL);
    query(watch, "unknown", NULL, XBUS_ERR_NOT_SUPPORTED, NULL);
    query(watch, "unsubscribe", NULL, XBUS_OK, NULL);
    CHECK(!watch->watching);
    xb_lifecycle_cleanup(b);
    xb_lifecycle_cleanup(b);
    CHECK(!b->reactor_count && !b->connections.count && atomic_load(&b->cleaned));
    CHECK(xbus_broker_set_reactors(b, 1) == XBUS_ERR_INVALID_STATE);
    xbus_broker_destroy(b);
    for (int i = 0; i < 3; ++i) close(peers[i]);
}

static void transactions(void) {
    xbus_broker *b = xbus_broker_create();
    CHECK(b && xbus_broker_set_reactors(b, 2) == XBUS_OK);
    int peers[4];
    xb_conn *a = connect_peer(b, &peers[0]), *z = connect_peer(b, &peers[1]);
    xb_conn *t = connect_peer(b, &peers[2]), *u = connect_peer(b, &peers[3]);
    xb_session_open(b, a, "{\"xbus\":1,\"feat\":32,\"name\":\"a\",\"role\":\"client\",\"rpc_cancel\":true}");
    CHECK(a->async_routes);
    xb_reactor *r = &b->reactors[1], *other = &b->reactors[0];
    t->heartbeat_interval_ms = t->lease_timeout_ms = 10;
    atomic_store(&t->last_seen_ms, 1);
    registry_lock(b);
    CHECK(xb_session_expired_locked(t, 11));
    /* 同桶冲突、跨区借槽、两端分别交错摘链。 */
    xb_pending *first = xb_pending_put(r, a, 63, t, 100);
    xb_pending *middle = xb_pending_put(r, a, 127, t, 100);
    xb_pending *last = xb_pending_put(r, a, 191, t, 100);
    CHECK(first && middle && last && !xb_session_expired_locked(t, 11));
    CHECK(xb_pending_put(other, a, 64, u, 100));
    CHECK(xb_pending_put(r, a, 9, a, 100));
    uint64_t old = middle->key;
    registry_unlock(b);
    xb_transaction_cancel(a, 127);
    xb_transaction_cancel(a, 127);
    registry_lock(b);
    CHECK(!xb_pending_get(r, old) && first->used && last->used && t->inflight[1].count == 2);
    xb_pending *keep = xb_pending_put(r, z, 127, u, XB_TIMEOUT_INFINITE);
    CHECK(keep && keep->key != old);
    xb_pending_del(r, old);
    CHECK(keep->used);
    xb_transactions_disconnect(r, a);
    xb_transactions_disconnect(other, a);
    CHECK(!a->inflight[1].active_buckets && !a->inflight[0].active_buckets);
    CHECK(!a->inflight[1].count && !t->inflight[1].count && xb_session_expired_locked(t, 11));
    CHECK(r->slots.live == 1 && !other->slots.live && keep->caller == z);
    CHECK(xb_pending_put(r, z, 5, t, 100));
    CHECK(xb_pending_put(r, z, 6, t, 100));
    z->opened = z->framed = 1;
    z->proto_ver = XBUS_PROTOCOL_VERSION;
    xb_transactions_disconnect(r, t);
    CHECK(z->qcount == 2 && r->slots.live == 1 && keep->used);
    xb_transactions_disconnect(r, z);
    CHECK(!r->slots.live && !z->inflight[1].caller_head && !u->inflight[1].count);
    registry_unlock(b);
    xbus_broker_destroy(b);
    for (int i = 0; i < 4; ++i) close(peers[i]);
}

int main(void) {
    flow();
    routing();
    registration();
    transactions();
    return 0;
}
