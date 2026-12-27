/* 多生产者共享连接。每个事件位携带独立的递增序号，检查漏唤醒、合并和节点复用。 */
#include "bus_internal.h"
#include <errno.h>
#include <fcntl.h>
#include <poll.h>
#include <sched.h>
#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>

#define CHECK(x) do { if (!(x)) { fprintf(stderr, "%d: %s\n", __LINE__, #x); abort(); } } while (0)
enum { SENDERS = 4, CONNECTIONS = 16, ROUNDS = 1024 };
static xb_reactor_inbox inbox[SENDERS];
static xb_conn connections[CONNECTIONS], closing;
static int wake_fd[2];

typedef struct {
    unsigned bit, lane;
    unsigned payload[CONNECTIONS];
    atomic_uint ack[CONNECTIONS];
} producer;
static producer senders[SENDERS];

static void *send_events(void *arg) {
    producer *s = arg;
    for (unsigned round = 1; round <= ROUNDS; ++round) {
        for (unsigned i = 0; i < CONNECTIONS; ++i) {
            while (atomic_load_explicit(&s->ack[i], memory_order_acquire) != round - 1)
                sched_yield();
            /* 故意用普通存储。接收方必须通过发布事件看到对应的值。 */
            s->payload[i] = round;
            if (xb_inbox_post(&inbox[s->lane], &connections[i], s->bit))
                CHECK(write(wake_fd[1], "w", 1) == 1 || errno == EAGAIN);
        }
    }
    return NULL;
}

static void exercise(unsigned lanes) {
    xb_ready_queue ready = {0};
    pthread_t threads[SENDERS];
    CHECK(!pipe(wake_fd));
    CHECK(fcntl(wake_fd[1], F_SETFL, O_NONBLOCK) == 0);
    for (unsigned i = 0; i < lanes; ++i) xb_inbox_collect(&inbox[i], &ready, 1);
    for (unsigned j = 0; j < SENDERS; ++j) {
        senders[j].bit = 1u << j;
        senders[j].lane = j % lanes;
        for (unsigned i = 0; i < CONNECTIONS; ++i) atomic_store(&senders[j].ack[i], 0);
        CHECK(!pthread_create(&threads[j], NULL, send_events, &senders[j]));
    }

    unsigned received = 0, batches = 0;
    while (received < SENDERS * CONNECTIONS * ROUNDS) {
        if (++batches % 17 == 0) {
            xb_inbox_post(&inbox[batches % lanes], &closing, XB_IO_ABORT);
            for (unsigned i = 0; i < lanes; ++i) xb_inbox_cancel(&inbox[i], &ready, &closing);
            CHECK(!atomic_load(&closing.inbox_events));
        }
        for (unsigned i = 0; i < lanes; ++i) xb_inbox_collect(&inbox[i], &ready, 1);
        if (!ready.head) {
            struct pollfd wake = {.fd = wake_fd[0], .events = POLLIN};
            CHECK(poll(&wake, 1, 2000) == 1);
            char buffer[256];
            CHECK(read(wake.fd, buffer, sizeof(buffer)) > 0);
            for (unsigned i = 0; i < lanes; ++i) xb_inbox_collect(&inbox[i], &ready, 0);
        }
        xb_conn *c;
        while ((c = xb_ready_take(&ready))) {
            CHECK(c != &closing && c->events);
            size_t i = c - connections;
            CHECK(i < CONNECTIONS);
            unsigned events = c->events;
            c->events = 0;
            for (unsigned j = 0; j < SENDERS; ++j) {
                producer *s = &senders[j];
                if (!(events & s->bit)) continue;
                unsigned next = atomic_load_explicit(&s->ack[i], memory_order_relaxed) + 1;
                CHECK(s->payload[i] == next && next <= ROUNDS);
                atomic_store_explicit(&s->ack[i], next, memory_order_release);
                ++received;
            }
        }
    }
    for (unsigned j = 0; j < SENDERS; ++j) {
        CHECK(!pthread_join(threads[j], NULL));
        for (unsigned i = 0; i < CONNECTIONS; ++i) CHECK(atomic_load(&senders[j].ack[i]) == ROUNDS);
    }
    for (unsigned i = 0; i < lanes; ++i) xb_inbox_collect(&inbox[i], &ready, 0);
    CHECK(!ready.head);
    for (unsigned i = 0; i < lanes; ++i) CHECK(!atomic_load(&inbox[i].head));
    close(wake_fd[0]);
    close(wake_fd[1]);
}

int main(void) {
    exercise(1);       /* 外部线程共用同一个入口 */
    exercise(SENDERS); /* 多个来源分开发布，连接事件仍需合并 */
    return 0;
}
