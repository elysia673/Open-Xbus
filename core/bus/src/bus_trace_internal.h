#ifndef XIYA_BUS_TRACE_INTERNAL_H
#define XIYA_BUS_TRACE_INTERNAL_H
#include "bus_internal.h"
#include <string.h>

#ifdef XBUS_ENABLE_TRACE
/* 除入站时预算已耗尽外，调用点已进入对应分片。 */
void xb_trace_bind(xbus_broker *b, xb_conn *c);
void xb_trace_expired(xb_conn *c, const xbus_message *msg, size_t size);
void xb_trace_request(xb_reactor *r, xb_conn *caller, xb_conn *target, const xbus_message *msg,
                      uint64_t id, uint32_t method, size_t size, int code, int local_state);
void xb_trace_emit(xb_reactor *r, xb_conn *caller, xb_conn *target, const char *dst,
                   int kind, uint64_t id, uint64_t gid, uint32_t method, const char *op,
                   int code, int generated, const char *body, size_t size);

void xb_trace_local(xbus_broker *, const char *, const char *, uint32_t, uint32_t,
                    int, uint64_t, uint64_t, const char *, int, int, const char *);
#define XB_TRACE_INIT(b) do { \
    atomic_init(&(b)->traces, NULL); \
    atomic_init(&(b)->trace_readers, 0); \
    for (unsigned k = 0; k < XBUS_TRACE_MAX_READERS; ++k) \
        atomic_init(&(b)->local_traces[k], NULL); \
} while (0)
#define XB_TRACE_LOCAL(b, ...) do { if (XB_TRACE_ACTIVE(b)) xb_trace_local(b, __VA_ARGS__); } while (0)
#define XB_TRACE_ACTIVE(b) (atomic_load_explicit(&(b)->traces, memory_order_relaxed) != NULL)
#define XB_TRACE_IF(r, target, action) do { \
    if (XB_TRACE_ACTIVE((r)->broker) && (!(target) || (target)->trace_mask)) { action; } \
} while (0)
#define XB_TRACE_BIND(b, c) do { if (XB_TRACE_ACTIVE(b)) xb_trace_bind(b, c); } while (0)
#define XB_TRACE_EXPIRED(c, m, n) do { \
    if (XB_TRACE_ACTIVE((c)->broker)) xb_trace_expired(c, m, n); \
} while (0)
#define XB_TRACE_REQUEST(r, c, t, m, id, op, n, rc, state) \
    XB_TRACE_IF(r, t, xb_trace_request(r, c, t, m, id, op, n, rc, state))
#define XB_TRACE_NOTIFY(r, c, t, m, opid, n, rc) \
    XB_TRACE_IF(r, t, xb_trace_emit(r, c, t, (m)->dst, XBUS_NOTIFY, (m)->req_id, 0, \
        opid, (m)->op, rc, 0, (m)->body, n))
#define XB_TRACE_REPLY(r, p, m, n, rc) \
    XB_TRACE_IF(r, (p)->target, xb_trace_emit(r, (p)->caller, (p)->target, NULL, XBUS_REPLY, \
        (p)->caller_id, (p)->key, 0, NULL, (rc) ? (int)(rc) : (m)->error_code, 0, (m)->body, n))
#define XB_TRACE_END(r, p, rc) do { \
    if ((r)->broker && XB_TRACE_ACTIVE((r)->broker) && !(p)->stream && (p)->caller && (p)->target && (p)->target->trace_mask) \
        xb_trace_emit(r, (p)->caller, (p)->target, NULL, XBUS_REPLY, (p)->caller_id, \
                      (p)->key, 0, NULL, rc, 1, NULL, 0); \
} while (0)
#define XB_TRACE_STATE_REQUEST(r, c, t, m, n) \
    XB_TRACE_IF(r, t, xb_trace_emit(r, c, t, NULL, XBUS_REQUEST, (m)->req_id, 0, \
        0, "state", 0, 0, (m)->body, n))
#define XB_TRACE_STATE_REPLY(r, c, t, m, rc) \
    XB_TRACE_IF(r, t, if (!(rc)) xb_trace_emit(r, c, t, NULL, XBUS_REPLY, (m)->req_id, \
        0, 0, "state", 0, 1, (m)->body, strlen((m)->body)))
#else
#define XB_TRACE_LOCAL(...) ((void)0)
#define XB_TRACE_INIT(...) ((void)0)
#define XB_TRACE_BIND(...) ((void)0)
#define XB_TRACE_EXPIRED(...) ((void)0)
#define XB_TRACE_REQUEST(...) ((void)0)
#define XB_TRACE_NOTIFY(...) ((void)0)
#define XB_TRACE_REPLY(...) ((void)0)
#define XB_TRACE_END(...) ((void)0)
#define XB_TRACE_STATE_REQUEST(...) ((void)0)
#define XB_TRACE_STATE_REPLY(r, ...) ((void)sizeof(r))
#endif
#endif
