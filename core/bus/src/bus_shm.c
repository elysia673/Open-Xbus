/* 请求区由 Broker 独写，回包区由模块独写。每个模块连接独占一块匿名映射，绝不按模块名重开。 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "bus_internal.h"

#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <unistd.h>
#ifdef __linux__
#include <sys/syscall.h>
#endif

typedef struct {
    _Atomic uint64_t ticket;
    uint32_t len;
    char body[XB_SHM_BYTES];
} shared_request;

typedef struct {
    int64_t deadline;
    char src[XB_NAME_MAX + 1], op[XB_NAME_MAX + 1];
} ring_meta;

typedef struct {
    shared_request requests[XB_ALL_SLOTS];
    ring_meta meta[XB_RING_CAP];
} shm_layout;

/* 只有本端创建的写区映射到地址空间。读端独立持有 fd，包含可截断文件的 Darwin。 */
struct xb_shm {
    shm_layout *writer;
    int reader;
};

size_t xb_shm_size(void) { return sizeof(shm_layout); }

static char group[33];
static pthread_once_t once = PTHREAD_ONCE_INIT;
void xb_instance_id(char out[33]) {
    out[0] = 0;
    unsigned char buf[16];
    int fd = open("/dev/urandom", O_RDONLY | O_CLOEXEC);
    if (fd < 0) return;
    ssize_t n = read(fd, buf, sizeof buf);
    close(fd);
    if (n != sizeof buf) return;
    for (size_t i = 0; i < sizeof buf; ++i) snprintf(out + 2*i, 3, "%02x", buf[i]);
}

static void init_group(void) { xb_instance_id(group); }

/* 只用于关联同一进程的 module/client，不能作为鉴权或来源身份。 */
const char *xb_shm_group(void) {
    pthread_once(&once, init_group);
    return group;
}

/* 分配和尺寸固定都要在发布 fd 之前完成。不能只依靠 ftruncate 的稀疏页，
 * 否则 tmpfs 空间不足时首次写入可能触发 SIGBUS。 */
static int backing(int *ro) {
    int fd = -1;
#if defined(__linux__) && defined(SYS_memfd_create) && defined(F_ADD_SEALS)
    fd = (int)syscall(SYS_memfd_create, "xbus-rpc", MFD_CLOEXEC | MFD_ALLOW_SEALING);
    if (fd < 0) return -1;
    if (posix_fallocate(fd, 0, sizeof(shm_layout)) ||
        fcntl(fd, F_ADD_SEALS, F_SEAL_GROW | F_SEAL_SHRINK | F_SEAL_SEAL)) {
        close(fd);
        return -1;
    }
    char path[64];
    snprintf(path, sizeof path, "/proc/self/fd/%d", fd);
    *ro = open(path, O_RDONLY | O_CLOEXEC);
#elif defined(__APPLE__)
    /* Darwin 的 POSIX shm 描述符不能可靠地经 SCM_RIGHTS 传递。
     * 立即解除临时文件名，只保留打开的句柄。 */
    char path[1024];
    const char *tmp = getenv("TMPDIR");
    int n = snprintf(path, sizeof path, "%s/xbus-rpc.XXXXXX", tmp && *tmp ? tmp : "/tmp");
    if (n <= 0 || (size_t)n >= sizeof path) return -1;
    fd = mkostemp(path, O_CLOEXEC);
    if (fd < 0) return -1;
    *ro = open(path, O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
    struct stat a, b;
    if (unlink(path) || *ro < 0 || fstat(fd, &a) || fstat(*ro, &b) ||
        a.st_dev != b.st_dev || a.st_ino != b.st_ino || a.st_nlink) goto fail;
    static const char zero[4096];
    for (size_t off = 0; off < sizeof(shm_layout);) {
        size_t len = sizeof(shm_layout) - off;
        if (len > sizeof zero) len = sizeof zero;
        ssize_t wrote = write(fd, zero, len);
        if (wrote <= 0) goto fail;
        off += (size_t)wrote;
    }
#endif
    if (*ro >= 0) return fd;
#ifdef __APPLE__
fail:
#endif
    if (*ro >= 0) close(*ro);
    *ro = -1;
    if (fd >= 0) close(fd);
    return -1;
}

struct xb_shm *xb_shm_create(int *ro) {
    *ro = -1;
    if (ATOMIC_LLONG_LOCK_FREE != 2) return NULL;
    int fd = backing(ro);
    if (fd < 0) return NULL;
    shm_layout *data = mmap(NULL, sizeof *data, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    close(fd);
    struct xb_shm *area = data != MAP_FAILED ? malloc(sizeof *area) : NULL;
    if (!area) {
        if (data != MAP_FAILED) munmap(data, sizeof *data);
        close(*ro);
        *ro = -1;
        return NULL;
    }
    for (unsigned i = 0; i < XB_ALL_SLOTS; ++i) atomic_init(&data->requests[i].ticket, 0);
    *area = (struct xb_shm){.writer = data, .reader = -1};
    return area;
}

/* 请求与回包的只读 fd 走同一个入口。Linux 上必须确认大小已封定。 */
static int valid_reader(int fd) {
    struct stat st;
    int flags = fd < 0 ? -1 : fcntl(fd, F_GETFL);
    if (flags < 0 || (flags & O_ACCMODE) != O_RDONLY || fstat(fd, &st) ||
        !S_ISREG(st.st_mode) || st.st_nlink || st.st_size != (off_t)sizeof(shm_layout))
        return 0;
#if defined(__linux__)
#if defined(F_GET_SEALS) && defined(F_SEAL_SHRINK) && defined(F_SEAL_GROW)
    const int required = F_SEAL_SHRINK | F_SEAL_GROW;
    int seals = fcntl(fd, F_GET_SEALS);
    if (seals < 0 || (seals & required) != required) return 0;
#else
    return 0;
#endif
#endif
    return 1;
}

int xb_shm_return_valid(int fd) { return valid_reader(fd); }

struct xb_shm *xb_shm_receive(int fd) {
    if (fd < 0) return NULL;
    int reader = fcntl(fd, F_DUPFD_CLOEXEC, 0);
    if (reader < 0) return NULL;
    struct xb_shm *area = valid_reader(reader) ? malloc(sizeof *area) : NULL;
    if (!area) { close(reader); return NULL; }
    *area = (struct xb_shm){.reader = reader};
    return area;
}

void xb_shm_free(struct xb_shm *area) {
    if (!area) return;
    if (area->writer) munmap(area->writer, sizeof(shm_layout));
    if (area->reader >= 0) close(area->reader);
    free(area);
}

int xb_ring_send(int fd, const xb_ring_event *event) {
    int flags = MSG_DONTWAIT;
#ifdef MSG_NOSIGNAL
    flags |= MSG_NOSIGNAL;
#endif
    ssize_t n;
    do { n = send(fd, event, sizeof *event, flags); } while (n < 0 && errno == EINTR);
    return n == sizeof *event;
}

/* 同一连接的 gid 不复用。先作废旧票，再写本次内容，最后发布。 */
void xb_shm_write(struct xb_shm *map, unsigned slot, uint64_t gid, const char *body, size_t len) {
    if (!map || !map->writer || !slot || slot > XB_ALL_SLOTS || !gid || !body ||
        !len || len > XB_SHM_BYTES) return;
    shared_request *p = &map->writer->requests[slot - 1];
    atomic_store_explicit(&p->ticket, 0, memory_order_relaxed);
    atomic_thread_fence(memory_order_seq_cst);
    memcpy(p->body, body, len);
    p->len = (uint32_t)len;
    atomic_store_explicit(&p->ticket, gid, memory_order_release);
}

/* 不借用对端的文件页。首尾两次读取票号，元数据和正文都必须落在同一次发布中。
 * 读端遇到截断、短读或非法 JSON 时，缓存内容不会交给调用方。 */
static int snapshot_read(int fd, void *buf, size_t size, off_t offset) {
    ssize_t n;
    do { n = pread(fd, buf, size, offset); } while (n < 0 && errno == EINTR);
    return n >= 0 && (size_t)n == size;
}

static xbus_code snapshot(int fd, unsigned slot, uint64_t ticket, ring_meta *meta,
                          char *buffer, char **owned, size_t *len) {
    if (fd < 0 || !ticket || !slot || slot > XB_ALL_SLOTS || (meta && slot <= XB_SHM_SLOTS))
        return XBUS_ERR_PROTOCOL;
    off_t base = (off_t)((slot - 1) * sizeof(shared_request));
    struct { uint64_t ticket; uint32_t len; } header;
    _Static_assert(offsetof(shared_request, len) == sizeof(uint64_t), "shared ticket width");
    if (!snapshot_read(fd, &header, sizeof header, base)) return XBUS_ERR_PROTOCOL;
    if (header.ticket != ticket) return XBUS_ERR_TIMEOUT;
    if (!header.len || header.len > XB_SHM_BYTES) return XBUS_ERR_PROTOCOL;
    if (meta) {
        off_t off = (off_t)(offsetof(shm_layout, meta) + (slot - XB_SHM_SLOTS - 1) * sizeof *meta);
        if (!snapshot_read(fd, meta, sizeof *meta, off)) return XBUS_ERR_PROTOCOL;
    }
    char *copy = owned ? malloc((size_t)header.len + 1) : buffer;
    if (!copy) return XBUS_ERR_INTERNAL;
    uint64_t end_ticket;
    xbus_code rc = XBUS_OK;
    if (!snapshot_read(fd, copy, header.len, base + offsetof(shared_request, body)) ||
        !snapshot_read(fd, &end_ticket, sizeof end_ticket, base)) rc = XBUS_ERR_PROTOCOL;
    else if (end_ticket != ticket) rc = XBUS_ERR_TIMEOUT;
    else {
        copy[header.len] = 0;
        if (memchr(copy, 0, header.len) || !xb_body_is_json(copy)) rc = XBUS_ERR_PROTOCOL;
    }
    if (rc != XBUS_OK) {
        if (owned) free(copy);
        return rc;
    }
    if (owned) *owned = copy;
    if (len) *len = header.len;
    return XBUS_OK;
}

xbus_code xb_shm_snapshot(int fd, unsigned slot, uint64_t ticket, char *copy, size_t *len) {
    if (!copy || !len) return XBUS_ERR_PROTOCOL;
    *len = 0;
    xbus_code rc = snapshot(fd, slot, ticket, NULL, copy, NULL, len);
    return rc == XBUS_ERR_TIMEOUT ? XBUS_ERR_PROTOCOL : rc;
}

xbus_code xb_shm_read(struct xb_shm *map, unsigned slot, xbus_message *m) {
    if (!map || !m || slot > XB_SHM_SLOTS || m->kind != XBUS_REQUEST || m->body || m->operation_id ||
        m->operation_source || !m->timeout_ms)
        return XBUS_ERR_PROTOCOL;
    return snapshot(map->reader, slot, m->req_id, NULL, NULL, &m->body, NULL);
}

/* 记录号低六位为环下标，整批发布后再通知消费者。 */
void xb_ring_write(struct xb_shm *map, uint64_t id, const char *src, const xb_submission *s) {
    if (!map || !map->writer || !s || !s->body || !s->length || s->length > XB_SHM_BYTES ||
        !xb_name_fits(src) || !xb_name_fits(s->op)) return;
    unsigned i = id & (XB_RING_CAP - 1);
    shared_request *p = &map->writer->requests[XB_SHM_SLOTS + i];
    ring_meta *meta = &map->writer->meta[i];
    atomic_store_explicit(&p->ticket, 0, memory_order_relaxed);
    atomic_thread_fence(memory_order_seq_cst);
    meta->deadline = s->deadline;
    xb_copy_name(meta->src, src);
    xb_copy_name(meta->op, s->op);
    memcpy(p->body, s->body, s->length);
    p->len = (uint32_t)s->length;
    atomic_store_explicit(&p->ticket, id, memory_order_release);
}

xbus_code xb_ring_read(struct xb_shm *map, uint64_t id, const char *dst,
                       xbus_message *out, long long *deadline) {
    if (!map || !out || !dst || (id & XB_RING_TAG) != XB_RING_TAG) return XBUS_ERR_PROTOCOL;
    unsigned i = id & (XB_RING_CAP - 1);
    ring_meta meta;
    xbus_message m = {.kind = XBUS_REQUEST, .req_id = id};
    xbus_code rc = snapshot(map->reader, XB_SHM_SLOTS + i + 1, id, &meta, NULL, &m.body, NULL);
    if (rc != XBUS_OK) return rc;
    long long now = xb_now_ms(), end = meta.deadline;
    if (end <= now) {
        xbus_message_free(&m);
        return XBUS_ERR_TIMEOUT;
    }
    if ((end != INT64_MAX && end - now > INT32_MAX) ||
        !xb_name_fits(meta.src) || !xb_name_fits(meta.op)) {
        xbus_message_free(&m);
        return XBUS_ERR_PROTOCOL;
    }
    m.src = strndup(meta.src, XB_NAME_MAX);
    m.dst = strdup(dst);
    m.op = strndup(meta.op, XB_NAME_MAX);
    if (!m.src || !m.dst || !m.op) {
        xbus_message_free(&m);
        return XBUS_ERR_INTERNAL;
    }
    m.timeout_ms = end == INT64_MAX ? XB_TIMEOUT_INFINITE : (uint32_t)(end - now);
    if (deadline) *deadline = end == INT64_MAX ? 0 : end;
    *out = m;
    return XBUS_OK;
}
