/* 本地双向字节流。帧边界不属于业务 API。 */
#ifndef XIYA_BUS_STREAM_H
#define XIYA_BUS_STREAM_H
#include <xiya/bus/bus_defs.h>
#include <xiya/bus/bus_error.h>
#include <stddef.h>
#ifdef __cplusplus
extern "C" {
#endif

#define XBUS_STREAM_CHUNK (32u * 1024u)
#define XBUS_STREAM_WINDOW_BYTES (256u * 1024u)
#define XBUS_ASSEMBLY_MAX (16u * 1024u * 1024u)

/* 打开独立的客户端连接。params 是一帧内的 JSON 元数据。timeout_ms 为建流预算，
 * 正数为毫秒，负数允许等待，0 非法。流建立后可同时使用一个读者和一个写者。 */
xbus_code xbus_stream_open(const char *socket_path, const char *name, const char *dst,
                           const char *op, const char *params, int timeout_ms,
                           xbus_stream **out);
/* 成功且 *received == 0 表示对端正常结束发送。超时不消耗数据。 */
xbus_code xbus_stream_read(xbus_stream *stream, void *buf, size_t capacity,
                           size_t *received, int timeout_ms);
/* 成功时发送整个缓冲区。超时或发送失败会终止流，不能重发部分数据。 */
xbus_code xbus_stream_write(xbus_stream *stream, const void *data, size_t size, int timeout_ms);
/* 半关闭本端发送方向，仍可接收。cancel 可从另一个线程唤醒读写者。 */
xbus_code xbus_stream_finish(xbus_stream *stream);
void xbus_stream_cancel(xbus_stream *stream);
/* 仅客户端调用。在读写者退出后释放句柄，未完成的流会被取消。 */
void xbus_stream_close(xbus_stream *stream);
#ifdef __cplusplus
}
#endif
#endif
