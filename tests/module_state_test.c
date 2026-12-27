/* 真实 Broker 与模块线程。只替换建连，代理通过独立客户端模拟 join 的下游 RPC。 */
#include "bus_internal.h"
#include "bus_local.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#define CHECK(expr) do { if (!(expr)) { \
    fprintf(stderr, "line %d: %s\n", __LINE__, #expr); exit(1); \
} } while (0)

static int peers[5];
static size_t next_peer;
static atomic_int blocked, released, calls, forwarded;

xbus_code test_connect_pair(const char *path, int *out, long long deadline) {
    (void)path;
    (void)deadline;
    CHECK(next_peer < sizeof(peers) / sizeof(peers[0]));
    *out = peers[next_peer++];
    return XBUS_OK;
}

static void *serve(void *broker) {
    xbus_broker_serve(broker);
    return NULL;
}

static int business(xbus_request *r) {
    atomic_fetch_add(&calls, 1);
    if (r->kind == XBUS_NOTIFY) {
        CHECK(!strcmp(r->op, "read"));
        atomic_store(&blocked, 1);
        while (!atomic_load(&released)) usleep(1000);
        return 0;
    }
    return xbus_request_set_body(r, "{\"business\":true}");
}

static int stream_handler(xbus_request *r, xbus_stream *s) {
    (void)r;
    (void)s;
    CHECK(0 && "state must never start a business stream");
    return 0;
}

static xbus_message rpc(xbus_channel *cli, const char *dst, uint32_t mid, const char *op,
                        uint32_t method, int expected) {
    xbus_message req = {0}, rep = {0};
    CHECK(xbus_message_request(&req, dst, op, "{}") == XBUS_OK);
    if (mid) {
        free(req.dst);
        req.dst = NULL;
        req.dst_id = mid;
    }
    req.method_id = method;
    CHECK(xbus_channel_call(cli, &req, 2000, &rep) == XBUS_OK);
    CHECK(rep.error_code == expected);
    xbus_message_free(&req);
    return rep;
}

static int relay(xbus_request *r) {
    CHECK(!strcmp(r->op, "state"));
    atomic_fetch_add(&forwarded, 1);
    xbus_message rep = rpc(r->user, "device", 0, r->op, 0, XBUS_OK);
    int rc = xbus_request_set_body(r, rep.body);
    xbus_message_free(&rep);
    return rc;
}

static void expect_state(xbus_channel *cli, const char *dst, uint32_t mid, uint32_t verbs,
                         const char *const *ops, int n) {
    xbus_message rep = rpc(cli, dst, mid, "state", 0, XBUS_OK);
    if (mid) CHECK(rep.src_id == mid);
    cJSON *root = rep.body ? xb_json_parse(rep.body) : NULL;
    CHECK(root);
    const cJSON *name = cJSON_GetObjectItemCaseSensitive(root, "name");
    const cJSON *version = cJSON_GetObjectItemCaseSensitive(root, "version");
    const cJSON *bits = cJSON_GetObjectItemCaseSensitive(root, "verbs");
    const cJSON *table = cJSON_GetObjectItemCaseSensitive(root, "ops");
    CHECK(cJSON_IsString(name) && !strcmp(name->valuestring, "device"));
    CHECK(cJSON_IsString(version) && !strcmp(version->valuestring, "v1\"beta"));
    CHECK(cJSON_IsNumber(bits) && bits->valuedouble == verbs);
    CHECK(cJSON_IsArray(table) && cJSON_GetArraySize(table) == n);
    for (int i = 0; i < n; ++i) {
        const cJSON *item = cJSON_GetArrayItem(table, i);
        CHECK(cJSON_IsString(item) && !strcmp(item->valuestring, ops[i]));
    }
    cJSON_Delete(root);
    xbus_message_free(&rep);
}

int main(int argc, char **argv) {
    xbus_broker *b = xbus_broker_create();
    CHECK(b);
    if (argc > 1) CHECK(xbus_broker_set_reactors(b, atoi(argv[1])) == XBUS_OK);
    for (size_t i = 0; i < sizeof(peers) / sizeof(peers[0]); ++i) {
        int pair[2];
        CHECK(!socketpair(AF_UNIX, SOCK_STREAM, 0, pair));
        peers[i] = pair[0];
        CHECK(!xb_set_nonblock(pair[0]));
        xb_set_nosigpipe(pair[0]);
        xb_broker_add_conn(b, pair[1], XB_TRANSPORT_UNIX);
    }
    atomic_store(&b->running, 1);
    pthread_t loop;
    CHECK(!pthread_create(&loop, NULL, serve, b));
    xbus_channel *cli, *device, *proxy, *downstream;
    CHECK(!xbus_client_open("pair", "cli", &cli));
    CHECK(xbus_channel_peer_features(cli) & XBUS_FEAT_MODULE_STATE);
    xbus_module m = XBUS_MODULE_INIT;
    m.name = "device";
    m.version = "v1\"beta";
    m.handler = business;
    m.stream_handler = stream_handler;
    m.no_watch = 1;
    m.ready_gate = 1;
    CHECK(!xbus_module_open("pair", &m, &device));
    const uint32_t mid = xbus_channel_module_id(device);
    CHECK(mid);
    xbus_message rep = rpc(cli, "device", 0, "state", 0, XBUS_ERR_NOT_READY);
    xbus_message_free(&rep);
    CHECK(!xbus_module_ready(device));
    /* 同一连接上的 REGISTER_ACK 也确认 READY 已处理。 */
    CHECK(!xbus_channel_register(device, 0, NULL, 0, 1000));
    expect_state(cli, "device", mid, 0, NULL, 0);
    rep = rpc(cli, "device", 0, "state.any", 0, XBUS_ERR_NOT_SUPPORTED);
    xbus_message_free(&rep);
    xbus_stream *stream = NULL;
    CHECK(xbus_stream_open("pair", "sc", "device", "state", "{}", 1000, &stream)
          == XBUS_ERR_NOT_SUPPORTED);
    CHECK(!stream && !atomic_load(&calls));

    CHECK(!xbus_client_open("pair", "downstream", &downstream));
    xbus_module p = XBUS_MODULE_INIT;
    p.name = "proxy";
    p.handler = relay;
    p.user = downstream;
    CHECK(!xb_proxy_open("pair", &p, &proxy));
    expect_state(cli, "proxy", 0, 0, NULL, 0);
    CHECK(atomic_load(&forwarded) == 1);

    char names[XB_OPS_MAX][24];
    const char *ops[XB_OPS_MAX];
    for (int i = 0; i < XB_OPS_MAX; ++i) {
        snprintf(names[i], sizeof(names[i]), "read.item%d", i);
        ops[i] = names[i];
    }
    CHECK(!xbus_channel_register(device, XBUS_VERB_READ, ops, XB_OPS_MAX, 1000));
    expect_state(cli, "device", 0, XBUS_VERB_READ, ops, XB_OPS_MAX);
    rep = rpc(cli, "device", mid, "state", 1, XBUS_ERR_PROTOCOL);
    xbus_message_free(&rep);
    rep = rpc(cli, "device", mid, ops[XB_OPS_MAX - 1], XB_OPS_MAX, XBUS_OK);
    xbus_message_free(&rep);
    const char *reserved[] = {"state"};
    CHECK(xbus_channel_register(device, XBUS_VERB_ALL, reserved, 1, 1000) == XBUS_ERR_INVALID_ARG);
    /* 仅改 verbs 且与原表冲突时，Broker 拒绝注册，state 仍须保持原表。 */
    CHECK(xbus_channel_register(device, XBUS_VERB_WRITE, NULL, 0, 1000) == XBUS_ERR_INVALID_ARG);
    expect_state(cli, "device", 0, XBUS_VERB_READ, ops, XB_OPS_MAX);
    CHECK(!xbus_channel_register(device, XBUS_VERB_READ, ops, 0, 1000));
    expect_state(cli, "device", 0, XBUS_VERB_READ, NULL, 0);
    rep = rpc(cli, "device", 0, "read", 0, XBUS_OK);
    xbus_message_free(&rep);

    /* 阻塞模块 worker，REGISTER 已到 Broker 但 ACK 无人读取。 */
    xbus_message note = {0};
    CHECK(!xbus_message_notify(&note, "device", "state", "{}"));
    CHECK(!xbus_channel_write(cli, &note));
    xbus_message_free(&note);
    CHECK(!xbus_message_notify(&note, "device", "read", "{}"));
    CHECK(!xbus_channel_write(cli, &note));
    xbus_message_free(&note);
    for (int i = 0; i < 1000 && !atomic_load(&blocked); ++i) usleep(1000);
    CHECK(atomic_load(&blocked) && atomic_load(&calls) == 3);
    const char *write_ops[] = {"write"};
    CHECK(xbus_channel_register(device, XBUS_VERB_WRITE, write_ops, 1, 100) == XBUS_ERR_TIMEOUT);
    expect_state(cli, "device", 0, XBUS_VERB_WRITE, write_ops, 1);
    atomic_store(&released, 1);
    rep = rpc(cli, "device", 0, "write", 0, XBUS_OK);
    xbus_message_free(&rep);
    CHECK(!xbus_channel_register(device, XBUS_VERB_ALL, NULL, 0, 1000));
    expect_state(cli, "proxy", 0, XBUS_VERB_ALL, write_ops, 1);

    xbus_channel_close(proxy);
    xbus_channel_close(downstream);
    xbus_channel_close(device);
    xbus_channel_close(cli);
    xbus_broker_stop(b);
    pthread_join(loop, NULL);
    xbus_broker_destroy(b);
    return 0;
}
