/* xiya/bus/bus_error.h — 错误系统（唯一错误来源）
 *
 * 所有 API 只返回 xbus_code 枚举 (0=成功, 负数=错误); 文案/JSON-RPC/HTTP 码全由
 * xbus_code_table 查表派生, 不传错误结构体。错误分类 xbus_code_kind 供调用方定策略
 * (true/false/abort 三分)。本头自包含, 可单独 include。
 */
#ifndef XIYA_BUS_ERROR_H
#define XIYA_BUS_ERROR_H

#include <stddef.h>

#ifdef __cplusplus
extern "C" {
#endif

/* ---------- 错误码 ---------- */
typedef enum xbus_code {
    XBUS_OK = 0,
    XBUS_ERR_INVALID_ARG = -1,
    XBUS_ERR_NO_TARGET = -2,
    XBUS_ERR_TIMEOUT = -3,
    XBUS_ERR_CLOSED = -4,
    XBUS_ERR_UNAVAILABLE = -5,
    XBUS_ERR_TOO_LARGE = -6,
    XBUS_ERR_VERSION = -7, /* 握手版本不匹配 */
    XBUS_ERR_NAME_TAKEN = -8,
    XBUS_ERR_INVALID_STATE = -9,
    XBUS_ERR_PROTOCOL = -10,
    XBUS_ERR_NOT_SUPPORTED = -11, /* 模块不提供该能力 (固定 verb 接口里的未实现项) */
    XBUS_ERR_PERM = -12,          /* 权限不足 (设置系统时间/硬件访问需要 root 等) */
    XBUS_ERR_NOT_READY = -13,     /* 模块已注册但未就绪 (READY_GATE opt-in, 等 READY 帧) */
    XBUS_ERR_OPERATION_IN_PROGRESS = -14, /* 相同 operation_id 的原操作尚未完成 */
    XBUS_ERR_OPERATION_CONFLICT = -15,    /* 相同去重键对应了不同 payload */
    XBUS_ERR_CANCELLED = -16, /* 调用方撤销取件 */
    XBUS_ERR_INTERNAL = -100,
    XBUS_ERR_FATAL = -101 /* 不变量/不可恢复: 建议终止或重启进程 */
} xbus_code;

/* 错误码信息 */
typedef struct xbus_code_info {
    xbus_code code;
    int rpc;
    int http;
    const char *text;
} xbus_code_info;

extern const xbus_code_info xbus_code_table[];
extern const size_t xbus_code_table_count;

/* 返回错误文案 (查不到返回 "未知错误") */
const char *xbus_code_text(int code);
/* 返回对应的 JSON-RPC 错误码 (查不到原样返回 code) */
int xbus_code_rpc(int code);
/* 返回对应的 HTTP 状态码 (查不到返回 500) */
int xbus_code_http(int code);
/* RPC 码 → 总线错误码 (查不到原样返回 rpc) */
int xbus_code_from_rpc(int rpc);

/* 错误分类: 调用方按分类决定策略 (true / false / abort 三分) */
typedef enum xbus_code_kind {
    XBUS_KIND_OK = 0,       /* true: 成功 */
    XBUS_KIND_REJECTED = 1, /* false: 输入/协议/业务拒绝 (程序错误), 不重试 */
    XBUS_KIND_ABORT = 2     /* abort: 系统/资源/内部/不可恢复 (非程序错误), 不再区分可恢复性 */
} xbus_code_kind;
/* 根据错误码返回对应的分类 */
xbus_code_kind xbus_code_kind_of(int code);

#ifdef __cplusplus
} /* extern "C" */
#endif

#endif /* XIYA_BUS_ERROR_H */
