/* 真实 Broker，两路 Trace 分别读取。慢订阅不得拖累投递或另一读者。 */
#include <xiya/bus/bus.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

void prepare_stream_gateway(xbus_broker *b);
#define CHECK(x) do { if (!(x)) { fprintf(stderr, "%d: %s\n", __LINE__, #x); abort(); } } while (0)

static void *serve(void *b) {
    xbus_broker_serve(b);
    return NULL;
}

static int handler(xbus_request *r) {
    return xbus_request_set_body(r, r->body);
}

static void call(xbus_channel *client, uint32_t mid, const char *name) {
    xbus_message req = {0}, rep = {0};
    CHECK(xbus_message_request(&req, "service", name, "{\"id\":42}") == XBUS_OK);
    if (mid) {
        free(req.dst);
        free(req.op);
        req.dst = req.op = NULL;
        req.dst_id = mid;
        req.method_id = 1;
    }
    CHECK(xbus_channel_call(client, &req, 2000, &rep) == XBUS_OK);
    CHECK(rep.error_code == XBUS_OK && rep.body && !strcmp(rep.body, req.body));
    xbus_message_free(&req);
    xbus_message_free(&rep);
}

static void pair(xbus_trace *t, uint32_t mid, const char *op, int body) {
    xbus_trace_event e;
    CHECK(xbus_trace_next(t, &e));
    CHECK(e.kind == XBUS_REQUEST && e.method_id == 1 && e.target_mid == mid);
    CHECK(!strcmp(e.module, "service") && !strcmp(e.caller, "client") && !strcmp(e.op, op));
    CHECK(e.size == 9 && e.body_size == (body ? 9 : 0));
    CHECK(!strcmp(e.body, body ? "{\"id\":42}" : ""));
    uint64_t gid = e.route_id, id = e.req_id;
    CHECK(gid && xbus_trace_next(t, &e));
    CHECK(e.kind == XBUS_REPLY && e.route_id == gid && e.req_id == id && !e.code);
    CHECK(!strcmp(e.body, body ? "{\"id\":42}" : ""));
}

int main(void) {
    xbus_broker *b = xbus_broker_create();
    CHECK(b);
    prepare_stream_gateway(b);
    pthread_t loop;
    CHECK(!pthread_create(&loop, NULL, serve, b));
    const char *names[] = {"service"};
    xbus_trace_options opt = {names, 1, 0};
    xbus_trace *slow, *fast, *other;
    CHECK(xbus_trace_subscribe(b, &opt, &slow) == XBUS_OK);
    const char *ops[] = {"read.old"};
    xbus_module mod = {.name = "service", .handler = handler, .verbs = XBUS_VERB_READ,
                       .ops = ops, .op_count = 1};
    xbus_channel *srv, *cli;
    CHECK(xbus_module_open("pair", &mod, &srv) == XBUS_OK);
    CHECK(xbus_client_open("pair", "client", &cli) == XBUS_OK);
    uint32_t mid = xbus_channel_module_id(srv);
    CHECK(mid);
    opt.max_body_bytes = 9;
    CHECK(xbus_trace_subscribe(b, &opt, &fast) == XBUS_OK);
    call(cli, mid, ops[0]);
    ops[0] = "read.new";
    CHECK(xbus_channel_register(srv, mod.verbs, ops, 1, 2000) == XBUS_OK);
    call(cli, 0, ops[0]);
    pair(fast, mid, "read.old", 1);
    pair(fast, mid, "read.new", 1);
    for (int i = 0; i < XBUS_TRACE_CAPACITY; ++i) {
        call(cli, mid, ops[0]);
        pair(fast, mid, "read.new", 1);
    }
    CHECK(!xbus_trace_dropped(fast));
    CHECK(xbus_trace_dropped(slow) == XBUS_TRACE_CAPACITY + 4);
    xbus_trace_stop(slow);
    /* 复用慢订阅的槽位，必须重新匹配现有连接。 */
    names[0] = "different";
    CHECK(xbus_trace_subscribe(b, &opt, &other) == XBUS_OK);
    call(cli, mid, ops[0]);
    xbus_trace_stop(fast);
    call(cli, mid, ops[0]);
    xbus_channel_close(cli);
    xbus_channel_close(srv);
    xbus_trace_stop(other);
    xbus_broker_stop(b);
    pthread_join(loop, NULL);
    xbus_broker_destroy(b);
    /* 停止后排空，不得引用已销毁的注册表、连接或新版本的 op。 */
    pair(fast, mid, "read.new", 1);
    pair(slow, mid, "read.old", 0);
    for (int i = 1; i < XBUS_TRACE_CAPACITY / 2; ++i) pair(slow, mid, "read.new", 0);
    xbus_trace_event e;
    CHECK(!xbus_trace_next(other, &e) && !xbus_trace_next(fast, &e) && !xbus_trace_next(slow, &e));
    xbus_trace_destroy(other);
    xbus_trace_destroy(fast);
    xbus_trace_destroy(slow);
    return 0;
}
