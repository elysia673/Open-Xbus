/* 独立核对只读描述符、短生命周期和旧通知，不依赖 worker 调度时序。 */
#include "bus_internal.h"

#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <unistd.h>

#define CHECK(x) do { if (!(x)) { fprintf(stderr, "line %d: %s\n", __LINE__, #x); abort(); } } while (0)

int main(void) {
    int fd = -1;
    struct xb_shm *writer = xb_shm_create(&fd);
    CHECK(writer && fd >= 0);
    CHECK((fcntl(fd, F_GETFL) & O_ACCMODE) == O_RDONLY);
    CHECK(mmap(NULL, xb_shm_size(), PROT_WRITE, MAP_SHARED, fd, 0) == MAP_FAILED);
    struct xb_shm *reader = xb_shm_receive(fd);
    CHECK(xb_shm_return_valid(fd));
    char snapshot[XB_SHM_BYTES + 1];
    size_t len = 0;
    xb_shm_write(writer, 2, 7, "[7]", 3);
    CHECK(xb_shm_snapshot(fd, 2, 7, snapshot, &len) == XBUS_OK && len == 3 && !strcmp(snapshot, "[7]"));
    CHECK(xb_shm_snapshot(fd, 2, 8, snapshot, &len) == XBUS_ERR_PROTOCOL);
    xb_shm_write(writer, 2, 8, "bad", 3);
    CHECK(xb_shm_snapshot(fd, 2, 8, snapshot, &len) == XBUS_ERR_PROTOCOL);
    close(fd);
    CHECK(reader && !xb_shm_receive(-1));
    int bad = open("/dev/null", O_RDONLY);
    CHECK(bad >= 0 && !xb_shm_receive(bad));
    close(bad);

    xbus_message m = {.kind = XBUS_REQUEST, .req_id = 11, .timeout_ms = 500};
    CHECK(xb_shm_read(reader, 0, &m) == XBUS_ERR_PROTOCOL);
    CHECK(xb_shm_read(reader, XB_SHM_SLOTS + 1, &m) == XBUS_ERR_PROTOCOL);
    xb_shm_write(writer, 1, 11, "[1]", 3);
    xb_shm_write(writer, 1, 12, "[2]", 3);
    CHECK(xb_shm_read(reader, 1, &m) == XBUS_ERR_TIMEOUT && !m.body);
    m.req_id = 12;
    CHECK(xb_shm_read(reader, 1, &m) == XBUS_OK && !strcmp(m.body, "[2]"));
    xb_shm_write(writer, 1, 13, "[3]", 3);
    xb_submission item = {.op = "read", .body = "true", .length = 4, .deadline = xb_now_ms() + 2000};
    uint64_t old = XB_RING_TAG | 63, current = old + 128;
    xb_ring_write(writer, old, "a", &item);
    xb_ring_write(writer, current, "b", &item);
    xbus_message copy = {0};
    long long deadline = 0;
    CHECK(xb_ring_read(reader, old, "sensor", &copy, NULL) == XBUS_ERR_TIMEOUT && !copy.body);
    CHECK(xb_ring_read(reader, current, "sensor", &copy, &deadline) == XBUS_OK);
    CHECK(deadline == item.deadline && !strcmp(copy.src, "b") && !strcmp(copy.op, "read"));
    CHECK(copy.req_id == current && !strcmp(copy.body, "true"));
    xbus_message_free(&copy);
    item.body = "oops";
    xb_ring_write(writer, current + 1, "b", &item);
    CHECK(xb_ring_read(reader, current + 1, "sensor", &copy, NULL) == XBUS_ERR_PROTOCOL && !copy.body);
    item.body = "true"; /* 只验证过期，不沿用上一条非法正文。 */
    item.deadline = xb_now_ms() - 1;
    xb_ring_write(writer, current + 2, "b", &item);
    CHECK(xb_ring_read(reader, current + 2, "sensor", &copy, NULL) == XBUS_ERR_TIMEOUT && !copy.body);
    xb_shm_free(writer);
    xb_shm_free(reader);
    CHECK(!strcmp(m.body, "[2]"));
    xbus_message_free(&m);
    return 0;
}
