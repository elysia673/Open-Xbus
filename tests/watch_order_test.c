#include "xiya/bus/bus.h"
#include "bus_internal.h"

#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#define SOCK "/tmp/xbus_watch_order_test.sock"

static pthread_mutex_t gate_lock = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t gate_cond = PTHREAD_COND_INITIALIZER;
static int pause_reply;
static int reply_paused;

xbus_code watch_test_xb_conn_send_message(xb_conn *c, xbus_message *m) {
    int pause = 0;
    if (m->kind == XBUS_REPLY && c->watching) {
        pthread_mutex_lock(&gate_lock);
        pause = pause_reply;
        if (pause) {
            reply_paused = 1;
            pthread_cond_broadcast(&gate_cond);
            while (pause_reply) pthread_cond_wait(&gate_cond, &gate_lock);
        }
        pthread_mutex_unlock(&gate_lock);
    }
    return xb_conn_send_message(c, m);
}

static int echo_handler(xbus_request *r) {
    xbus_request_set_body(r, "{\"ok\":1}");
    return 0;
}

static void *broker_th(void *a) {
    xbus_broker_serve((xbus_broker *)a);
    return NULL;
}

static int wait_flag(int *flag, int timeout_ms) {
    struct timespec deadline;
    int timed_out = 0;
    clock_gettime(CLOCK_REALTIME, &deadline);
    deadline.tv_sec += timeout_ms / 1000;
    deadline.tv_nsec += (long)(timeout_ms % 1000) * 1000000L;
    if (deadline.tv_nsec >= 1000000000L) {
        deadline.tv_sec++;
        deadline.tv_nsec -= 1000000000L;
    }
    pthread_mutex_lock(&gate_lock);
    while (!*flag && !timed_out)
        timed_out = pthread_cond_timedwait(&gate_cond, &gate_lock, &deadline) != 0;
    int seen = *flag;
    pthread_mutex_unlock(&gate_lock);
    return seen;
}

struct call_ctx {
    xbus_channel *watcher;
    xbus_code rc;
};

static void *subscribe_th(void *a) {
    struct call_ctx *ctx = (struct call_ctx *)a;
    xbus_message req, rep;
    xbus_message_init(&req);
    xbus_message_init(&rep);
    xbus_message_request(&req, "bus", "subscribe", "{}");
    ctx->rc = xbus_channel_call(ctx->watcher, &req, 3000, &rep);
    xbus_message_free(&req);
    xbus_message_free(&rep);
    return NULL;
}

struct module_ctx {
    xbus_code rc;
    xbus_channel *channel;
};

static void *module_th(void *a) {
    struct module_ctx *ctx = (struct module_ctx *)a;
    xbus_module mod;
    memset(&mod, 0, sizeof(mod));
    mod.name = "sensor";
    mod.handler = echo_handler;
    ctx->rc = xbus_module_open(SOCK, &mod, &ctx->channel);
    return NULL;
}

int main(void) {
    xbus_broker *b = NULL;
    xbus_channel *watcher = NULL;
    pthread_t bt, call_tid, module_tid;
    struct call_ctx call = {0};
    struct module_ctx module = {0};
    xbus_message msg;
    char *body = NULL;
    int bad = 0;

    b = xbus_broker_create();
    if (!b) return 1;
#ifdef XB_WATCH_PAIR
    extern void lifecycle_prepare(xbus_broker *);
    if (xbus_broker_set_reactors(b, 2) != XBUS_OK) return 1;
    lifecycle_prepare(b);
#else
    unlink(SOCK);
    if (xbus_broker_listen(b, SOCK) != XBUS_OK) return 1;
#endif
    pthread_create(&bt, NULL, broker_th, b);
    usleep(100 * 1000);
    if (xbus_client_open(SOCK, "watcher", &watcher) != XBUS_OK) return 1;

    pthread_mutex_lock(&gate_lock);
    pause_reply = 1;
    pthread_mutex_unlock(&gate_lock);
    call.watcher = watcher;
    pthread_create(&call_tid, NULL, subscribe_th, &call);
    if (!wait_flag(&reply_paused, 2000)) {
        printf("[watch-order] FAIL snapshot reply did not reach send seam\n");
        return 1;
    }

    pthread_create(&module_tid, NULL, module_th, &module);
    /* 快照回复在 b->lock 内暂停, 注册线程会阻塞在同一把锁上, 因此 NOTIFY 不可能先于回复。
     * 这里只给它时间抵达锁, 制造"注册与 subscribe 并发"的窗口, 再放行回复。 */
    usleep(200 * 1000);
    pthread_mutex_lock(&gate_lock);
    pause_reply = 0;
    pthread_cond_broadcast(&gate_cond);
    pthread_mutex_unlock(&gate_lock);
    pthread_join(module_tid, NULL);
    pthread_join(call_tid, NULL);

    if (call.rc != XBUS_OK || module.rc != XBUS_OK) {
        printf("[watch-order] FAIL subscribe=%d module=%d\n", call.rc, module.rc);
        ++bad;
    }
    xbus_message_init(&msg);
    if (xbus_channel_read(watcher, &msg, 2000) == XBUS_OK && msg.kind == XBUS_NOTIFY &&
        msg.body != NULL) {
        body = strdup(msg.body);
    }
    xbus_message_free(&msg);
    if (body == NULL || strstr(body, "\"register\"") == NULL ||
        strstr(body, "sensor") == NULL) {
        printf("[watch-order] FAIL concurrent register NOTIFY lost: %s\n",
               body ? body : "(null)");
        ++bad;
    } else {
        printf("[watch-order] ok   concurrent register NOTIFY retained\n");
    }
    free(body);

    if (module.rc == XBUS_OK) xbus_channel_close(module.channel);
    xbus_channel_close(watcher);
    xbus_broker_stop(b);
    pthread_join(bt, NULL);
    xbus_broker_destroy(b);
#ifdef XB_WATCH_PAIR
    extern void lifecycle_cleanup(void);
    lifecycle_cleanup();
#endif
    printf("[watch-order] %s (%d bad)\n", bad == 0 ? "ALL PASS" : "FAILED", bad);
    return bad == 0 ? 0 : 1;
}
