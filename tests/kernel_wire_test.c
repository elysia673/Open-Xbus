#include "bus_internal.h"
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#define CHECK(x) do { if (!(x)) { fprintf(stderr, "%d: %s\n", __LINE__, #x); abort(); } } while (0)

static size_t request(uint8_t *buf, size_t cap) {
    xbus_message m;
    xbus_message_init(&m);
    CHECK(xbus_message_request(&m, "motor", "rotate.to", "{\"angle\":15}") == XBUS_OK);
    CHECK(xbus_message_set_body(&m, m.body) == XBUS_OK);
    CHECK(xbus_message_set_operation(&m, "id", "origin") == XBUS_OK);
    CHECK(xbus_message_set_operation(&m, m.operation_source, m.operation_id) == XBUS_OK);
    CHECK(!strcmp(m.operation_id, "origin") && !strcmp(m.operation_source, "id"));
    CHECK(xbus_message_notify(&m, m.dst, m.op, m.body) == XBUS_OK);
    CHECK(!m.operation_id && !m.operation_source);
    CHECK(xbus_message_request(&m, m.dst, m.op, m.body) == XBUS_OK);
    CHECK(xbus_message_set_body(&m, "{") == XBUS_ERR_INVALID_ARG);
    CHECK(!strcmp(m.body, "{\"angle\":15}"));
    m.req_id = 42;
    size_t len;
    CHECK(xb_frame_encode_message(&m, buf, cap, &len) == XBUS_OK);
    xbus_message_free(&m);
    return len;
}

static void boundaries(void) {
    uint8_t buf[512];
    size_t len = request(buf, sizeof buf), size;
    for (size_t i = 0; i < len; ++i)
        CHECK(xb_parse_frame(buf, i, &size) == XB_PARSE_MORE && !size);
    CHECK(xb_parse_frame(buf, len, &size) == XB_PARSE_READY && size == len);
    CHECK(xb_parse_line("ok", 2, &size) == XB_PARSE_MORE && !size);
    CHECK(xb_parse_line("ok\nX", 4, &size) == XB_PARSE_READY && size == 3);
    CHECK(xb_parse_frame((const uint8_t *)"j", 1, &size) == XB_PARSE_INVALID);
    xb_indexed_frame frame;
    CHECK(xb_frame_index(buf, len, &frame) == XBUS_FRAME_OK);
    xbus_message owned, view;
    char scratch[128];
    xbus_message_init(&owned);
    CHECK(xb_frame_unpack(&frame, &owned, NULL) == XBUS_OK);
    CHECK(xb_message_borrow(&frame, &view, NULL, scratch, 7) == XBUS_ERR_INTERNAL);
    CHECK(!view.dst && !view.body);
    CHECK(xb_message_borrow(&frame, &view, NULL, scratch, sizeof scratch) == XBUS_OK);
    CHECK(view.dst == scratch && !strcmp(view.op, owned.op) && !strcmp(view.body, owned.body));
    memset(scratch, 0, sizeof scratch);
    /* 后续 TLV 长度损坏，已收集的字段也必须丢弃。 */
    size_t body = (size_t)(frame.fields[XB_FIELD_BODY - XB_FIELD_SRC].data - buf);
    buf[body - 2] = buf[body - 1] = 0xff;
    CHECK(xb_frame_index(buf, len, &frame) == XBUS_FRAME_ERR_PAYLOAD);
    CHECK(!frame.fields[XB_FIELD_DST - XB_FIELD_SRC].data);
    buf[6] = buf[7] = 0;
    CHECK(xb_parse_frame(buf, len, &size) == XB_PARSE_INVALID && !size);
    memset(buf, 0, sizeof buf);
    CHECK(!strcmp(owned.dst, "motor") && !strcmp(owned.body, "{\"angle\":15}"));
    xbus_message_free(&owned);
}

static void binary_chunk(void) {
    char bytes[] = {'a', 0, 'b'};
    xbus_message data = {.kind = XBUS_STREAM_DATA, .req_id = 8, .body = bytes, .chunk_len = sizeof bytes};
    uint8_t buf[128];
    size_t len;
    CHECK(xb_frame_encode_message(&data, buf, sizeof buf, &len) == XBUS_OK);
    xb_indexed_frame frame;
    CHECK(xb_frame_index(buf, len, &frame) == XBUS_FRAME_OK);
    xbus_message view;
    char scratch[1];
    CHECK(xb_message_borrow(&frame, &view, NULL, scratch, sizeof scratch) == XBUS_OK);
    CHECK((const uint8_t *)view.body == frame.fields[XB_FIELD_BODY - XB_FIELD_SRC].data);
    CHECK(view.chunk_len == sizeof bytes && !memcmp(view.body, bytes, sizeof bytes));
}

static void fragments(void) {
    int sockets[2];
    CHECK(!socketpair(AF_UNIX, SOCK_STREAM, 0, sockets));
    xb_reader r = {.fd = sockets[1]};
    uint8_t buf[512];
    size_t len = request(buf, sizeof buf), size;
    const uint8_t *frame;
    char *line;
    memcpy(r.buf, "{}\n", 3);
    memcpy(r.buf + 3, buf, 7);
    r.len = 10;
    CHECK(xb_reader_read(&r, &line, 0) == XBUS_OK && !strcmp(line, "{}"));
    CHECK(xb_reader_read_frame(&r, &frame, &size, 0) == XBUS_ERR_TIMEOUT);
    CHECK(!frame && !size && r.frame_ts && r.len == 7 && !r.used);
    CHECK(xb_send_frame(sockets[0], buf + 7, len - 7) == XBUS_OK);
    CHECK(xb_send_frame(sockets[0], buf, len) == XBUS_OK);
    CHECK(xb_reader_read_frame(&r, &frame, &size, 1000) == XBUS_OK);
    CHECK(size == len && !memcmp(frame, buf, len));
    CHECK(xb_reader_read_frame(&r, &frame, &size, 1000) == XBUS_OK);
    CHECK(size == len && !memcmp(frame, buf, len) && !r.len);
    /* 已收齐的帧优先交付，只有半帧会触发致命超时。 */
    memcpy(r.buf, buf, len);
    r.len = len;
    r.frame_ts = xb_now_ms() - XB_FRAME_DEADLINE_MS - 1;
    CHECK(xb_reader_read_frame(&r, &frame, &size, 0) == XBUS_OK && !r.frame_ts);
    r.len = 1;
    /* 半帧预算在 poll 中到期，首次返回也必须通知调用方断开。 */
    r.frame_ts = xb_now_ms() - XB_FRAME_DEADLINE_MS + 20;
    CHECK(xb_reader_read_frame(&r, &frame, &size, 1000) == XBUS_ERR_PROTOCOL && !r.len);
    close(sockets[0]);
    close(sockets[1]);
}

static void backpressure(void) {
    int fd[2], pipefd[2];
    CHECK(!socketpair(AF_UNIX, SOCK_STREAM, 0, fd));
    CHECK(!pipe(pipefd));
    CHECK(!xb_set_nonblock(fd[0]));
    int capacity = 4096;
    CHECK(!setsockopt(fd[0], SOL_SOCKET, SO_SNDBUF, &capacity, sizeof capacity));
    static char data[256 * 1024];
    size_t written = 0;
    for (;;) {
        xb_write_result result = xb_transport_write(fd[0], data, sizeof data);
        if (result.status == XB_WRITE_BLOCKED) break;
        CHECK(result.status == XB_WRITE_PROGRESS && result.bytes && result.bytes < sizeof data);
        written += result.bytes;
    }
    CHECK(written);
    /* 阻塞时保留描述符，写入成功后再发相同字节不能附送第二次。 */
    int pass = pipefd[0], event = 0;
    char text[] = "ack\n";
    struct iovec vec[2] = {{text, 2}, {text + 2, 2}};
    xb_write_result result = xb_transport_writev(fd[0], vec, 2, &pass, &event);
    CHECK(result.status == XB_WRITE_BLOCKED && !result.bytes && pass == pipefd[0]);
    while (written) {
        ssize_t n = read(fd[1], data, written > sizeof data ? sizeof data : written);
        CHECK(n > 0);
        written -= (size_t)n;
    }
    result = xb_transport_writev(fd[0], vec, 2, &pass, &event);
    CHECK(result.status == XB_WRITE_PROGRESS && result.bytes == 4 && pass == -1);
    xb_reader r = {.fd = fd[1], .accept_fd = 1};
    char *line;
    CHECK(xb_reader_read(&r, &line, 1000) == XBUS_OK && !strcmp(line, "ack"));
    CHECK(r.received_plus_one && !r.event_plus_one);
    int received = r.received_plus_one - 1;
    CHECK(fcntl(received, F_GETFD) == FD_CLOEXEC);
    CHECK(write(pipefd[1], "x", 1) == 1 && read(received, data, 1) == 1 && data[0] == 'x');
    close(received);
    close(pipefd[1]);
    r.received_plus_one = 0;
    result = xb_transport_writev(fd[0], vec, 2, &pass, &event);
    CHECK(result.status == XB_WRITE_PROGRESS && result.bytes == 4);
    CHECK(xb_reader_read(&r, &line, 1000) == XBUS_OK && !strcmp(line, "ack"));
    CHECK(!r.received_plus_one);
    close(fd[0]);
    CHECK(xb_reader_read(&r, &line, 1000) == XBUS_ERR_CLOSED);
    close(fd[1]);
}

int main(void) {
    boundaries();
    binary_chunk();
    fragments();
    backpressure();
    return 0;
}
