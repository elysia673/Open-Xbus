/* 通过管道向接入线程交付 socketpair，覆盖运行时分配、分片满载及跨线程回包。 */
#include "bus_internal.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>
#ifdef __APPLE__
#include <libproc.h>
#elif defined(__linux__)
#include <dirent.h>
#endif

#define CHECK(x) do { if (!(x)) { fprintf(stderr, "%d: %s\n", __LINE__, #x); exit(1); } } while (0)

static int admission[2];

int test_accept_pair(int fd, struct sockaddr *addr, socklen_t *len) {
    (void)addr;
    (void)len;
    int peer;
    return read(fd, &peer, sizeof(peer)) == sizeof(peer) ? peer : -1;
}

static void *serve(void *arg) {
    xbus_broker_serve(arg);
    return NULL;
}

static void connect_peer(xb_reader *r, const char *role, const char *name) {
    int pair[2];
    CHECK(!socketpair(AF_UNIX, SOCK_STREAM, 0, pair));
    CHECK(write(admission[1], &pair[1], sizeof(int)) == sizeof(int));
    memset(r, 0, sizeof(*r));
    r->fd = pair[0];
    xb_set_nosigpipe(r->fd);
    CHECK(!xb_set_nonblock(r->fd));
    char line[200], *ack;
    int n = snprintf(line, sizeof(line),
                     "{\"xbus\":1,\"feat\":32,\"role\":\"%s\",\"name\":\"%s\",\"verbs\":[\"read\"]}",
                     role, name);
    CHECK(xb_send_line_dl(r->fd, line, (size_t)n, 1000) == XBUS_OK);
    CHECK(xb_reader_read(r, &ack, 1000) == XBUS_OK && strstr(ack, "\"ok\":true"));
}

static void send_msg(xb_reader *r, int kind, uint64_t id) {
    xbus_message m = {.kind = kind, .req_id = id, .body = "{}"};
    if (kind == XBUS_REQUEST) {
        m.op = "read";
        m.dst = "device";
    }
    uint8_t frame[256];
    size_t len;
    CHECK(xb_frame_encode_message(&m, frame, sizeof(frame), &len) == XBUS_OK);
    CHECK(xb_send_frame_dl(r->fd, frame, len, 1000) == XBUS_OK);
}

static uint64_t receive(xb_reader *r, int kind, int error) {
    const uint8_t *frame;
    size_t len;
    xbus_message m = {0};
    CHECK(xb_reader_read_frame(r, &frame, &len, 2000) == XBUS_OK);
    CHECK(xb_frame_decode_message(frame, len, &m, NULL) == XBUS_OK);
    CHECK(m.kind == kind && m.error_code == error);
    uint64_t id = m.req_id;
    xbus_message_free(&m);
    return id;
}

static void check_inflight(xbus_broker *b, unsigned expected) {
    registry_lock(b);
    CHECK(b->modules.count == 1);
    xb_conn *target = b->modules.entries[0];
    for (unsigned i = 0; i < b->reactor_count; ++i) {
        CHECK((uintptr_t)&target->inflight[i] % XB_CACHE_LINE == 0);
        CHECK(target->inflight[i].count == expected);
    }
    registry_unlock(b);
}

#ifdef __linux__
static int entries(const char *path) {
    DIR *dir = opendir(path);
    if (!dir) return -1;
    int n = 0;
    struct dirent *entry;
    while ((entry = readdir(dir))) if (entry->d_name[0] != '.') ++n;
    closedir(dir);
    return n;
}
#endif

static void sample(xbus_broker *b, unsigned round) {
    long long rss = -1;
    int fds = -1, threads = -1;
#ifdef __APPLE__
    struct proc_taskinfo task;
    if (proc_pidinfo(getpid(), PROC_PIDTASKINFO, 0, &task, sizeof task) == sizeof task) {
        rss = task.pti_resident_size;
        threads = task.pti_threadnum;
    }
    struct proc_fdinfo files[512];
    fds = proc_pidinfo(getpid(), PROC_PIDLISTFDS, 0, files, sizeof files) / (int)sizeof files[0];
#elif defined(__linux__)
    FILE *fp = fopen("/proc/self/statm", "r");
    if (fp) {
        if (fscanf(fp, "%*s %lld", &rss) == 1) rss *= sysconf(_SC_PAGESIZE);
        fclose(fp);
    }
    fds = entries("/proc/self/fd") - 1;
    threads = entries("/proc/self/task");
#endif
    xbus_broker_stats stats;
    CHECK(!xbus_broker_stats_get(b, &stats) && !stats.pending && stats.modules == 1);
    printf("%u,%lld,%d,%d,%llu,%zu\n", round, rss, fds, threads,
           (unsigned long long)stats.pending, xb_out_backlog_bytes(b));
    fflush(stdout);
}

static void test_policy(xbus_broker *b, xb_reader *mod, xb_reader *a, xb_reader *z, int seconds) {
    xbus_module_policy policy = {.max_pending = 1, .reactor_plus_one = 3, .disable_stream = 1};
    CHECK(xbus_broker_set_module_policy(b, "device", &policy) == XBUS_OK);
    puts("round,rss_bytes,fds,threads,pending,backlog_bytes");
    long long start = xb_now_ms(), report = start + 10000;
    unsigned n = 0;
    sample(b, n);
    do {
        send_msg(a, XBUS_REQUEST, 800);
        uint64_t old = receive(mod, XBUS_REQUEST, 0);
        close(mod->fd);
        CHECK(receive(a, XBUS_REPLY, XBUS_ERR_UNAVAILABLE) == 800);
        connect_peer(mod, "module", "device");
        send_msg(a, XBUS_REQUEST, 801);
        uint64_t key = receive(mod, XBUS_REQUEST, 0);
        CHECK(key != old && xb_ticket_owner(key) == 2);
        send_msg(z, XBUS_REQUEST, 802);
        CHECK(receive(z, XBUS_REPLY, XBUS_ERR_UNAVAILABLE) == 802);
        send_msg(mod, XBUS_REPLY, old);
        send_msg(mod, XBUS_REPLY, key);
        send_msg(mod, XBUS_REPLY, key);
        CHECK(receive(a, XBUS_REPLY, 0) == 801);
        ++n;
        if (xb_now_ms() >= report) {
            sample(b, n);
            report += 10000;
        }
    } while (n < 12 || xb_now_ms() - start < 1000LL * seconds);
    sample(b, n);
    CHECK(xbus_broker_set_module_policy(b, "device", NULL) == XBUS_OK);
}

int main(int argc, char **argv) {
    int seconds = argc == 3 ? atoi(argv[2]) : 0;
    CHECK(seconds >= 0 && seconds <= 604800);
    xbus_broker *b = xbus_broker_create();
    CHECK(b && xbus_broker_set_reactors(b, 3) == XBUS_OK);
    if (argc > 1) CHECK(xbus_broker_set_scheduler(b, XBUS_LEAST_CONNECTIONS) == XBUS_OK);
    size_t total = 0;
    for (unsigned i = 0; i < 3; ++i) {
        total += b->reactors[i].slots.capacity;
        xb_pending_init(&b->reactors[i], 3); /* 缩小分片，强制跨区借槽与逆序回收。 */
    }
    CHECK(total == XB_PENDING_CAP);
    CHECK(!pipe(admission) && !xb_set_nonblock(admission[0]));
    CHECK(!xb_reactor_listen(b, admission[0]));
    atomic_store(&b->listen_fd, admission[0]);
    atomic_store(&b->running, 1);
    pthread_t loop;
    CHECK(!pthread_create(&loop, NULL, serve, b));
    static xb_reader mod, a, z;
    connect_peer(&mod, "module", "device");
    connect_peer(&a, "client", "first");
    connect_peer(&z, "client", "second");
    CHECK(xbus_broker_set_reactors(b, 1) == XBUS_ERR_INVALID_STATE);

    /* 所有请求来自同一分片。填满全部九个槽，再逆序释放，检查原请求 ID。 */
    for (int round = 0; round < 32; ++round) {
        uint64_t gids[9];
        for (int i = 0; i < 9; ++i) send_msg(&a, XBUS_REQUEST, 100 + i);
        for (int i = 0; i < 9; ++i) gids[i] = receive(&mod, XBUS_REQUEST, 0);
        xbus_broker_stats stats;
        CHECK(!xbus_broker_stats_get(b, &stats) && stats.pending == 9);
        check_inflight(b, 3);
        send_msg(&z, XBUS_REQUEST, 777);
        CHECK(receive(&z, XBUS_REPLY, XBUS_ERR_UNAVAILABLE) == 777);
        for (int i = 8; i >= 0; --i) send_msg(&mod, XBUS_REPLY, gids[i]);
        for (int i = 8; i >= 0; --i) CHECK(receive(&a, XBUS_REPLY, 0) == 100u + i);
        CHECK(!xbus_broker_stats_get(b, &stats) && !stats.pending);
        check_inflight(b, 0);
    }

    /* 不同分片可同时使用相同的客户端 ID。断开目标时两边都应收到失败。 */
    send_msg(&a, XBUS_REQUEST, 88);
    send_msg(&z, XBUS_REQUEST, 88);
    uint64_t first = receive(&mod, XBUS_REQUEST, 0);
    CHECK(receive(&mod, XBUS_REQUEST, 0) != first);
    close(mod.fd);
    CHECK(receive(&a, XBUS_REPLY, XBUS_ERR_UNAVAILABLE) == 88);
    CHECK(receive(&z, XBUS_REPLY, XBUS_ERR_UNAVAILABLE) == 88);
    connect_peer(&mod, "module", "device");
    send_msg(&z, XBUS_REQUEST, 89);
    send_msg(&mod, XBUS_REPLY, receive(&mod, XBUS_REQUEST, 0));
    CHECK(receive(&z, XBUS_REPLY, 0) == 89);
    /* 首个模块在分片 0，两个调用方在 1 和 2。请求统计归执行线程，和 pending 落点无关。 */
    CHECK(atomic_load(&b->counters[1].requests) == 32 * 9 + 1);
    CHECK(atomic_load(&b->counters[2].requests) == 32 + 2);
    if (argc > 1) test_policy(b, &mod, &a, &z, seconds);
    xbus_broker_stop(b);
    pthread_join(loop, NULL);
    CHECK(!xb_out_backlog_bytes(b) && !b->connections.count);
    xbus_broker_stats final;
    CHECK(!xbus_broker_stats_get(b, &final));
    if (argc == 1) {
        CHECK(final.requests == 32 * 10 + 3 && final.replies == 32 * 9 + 1);
        CHECK(final.errors == 32 + 2 && !final.drops);
    } else CHECK(final.drops >= 23);
    CHECK(!final.pending);
    close(mod.fd);
    close(a.fd);
    close(z.fd);
    close(admission[1]);
    xbus_broker_destroy(b);
    return 0;
}
