/* core/bus/src/bus_error.c — 错误码枚举 + 解析表 (唯一错误来源) */
#include "bus_internal.h"

#include <string.h>

const xbus_code_info xbus_code_table[] = {
    {XBUS_OK, 0, 200, "ok"},
    {XBUS_ERR_INVALID_ARG, -32602, 400, "参数非法"},
    {XBUS_ERR_NO_TARGET, -32601, 404, "目标模块/op 不存在"},
    {XBUS_ERR_TIMEOUT, -32004, 504, "超时"},
    {XBUS_ERR_CLOSED, -32005, 503, "已关闭/对端断开"},
    {XBUS_ERR_UNAVAILABLE, -32006, 503, "总线不可用"},
    {XBUS_ERR_TOO_LARGE, -32003, 413, "消息超过大小限制"},
    {XBUS_ERR_VERSION, -32002, 400, "协议版本不匹配"},
    {XBUS_ERR_NAME_TAKEN, -32001, 409, "服务名已被占用"},
    {XBUS_ERR_INVALID_STATE, -32007, 409, "状态不对"},
    {XBUS_ERR_PROTOCOL, -32600, 400, "报文格式错误 (帧/信封)"},
    {XBUS_ERR_NOT_SUPPORTED, -32008, 501, "能力不支持"},
    {XBUS_ERR_PERM, -32010, 403, "权限不足"},
    {XBUS_ERR_NOT_READY, -32011, 503, "模块未就绪"},
    {XBUS_ERR_OPERATION_IN_PROGRESS, -32012, 409, "相同操作仍在执行"},
    {XBUS_ERR_OPERATION_CONFLICT, -32013, 409, "operation_id 与请求内容冲突"},
    {XBUS_ERR_CANCELLED, -32014, 409, "调用已取消"},
    {XBUS_ERR_INTERNAL, -32603, 500, "总线内部错误"},
    {XBUS_ERR_FATAL, -32009, 500, "不可恢复的内部错误"},
};

const size_t xbus_code_table_count = sizeof(xbus_code_table) / sizeof(xbus_code_table[0]);

static const xbus_code_info *find_code(int code) {
    size_t i;
    for (i = 0; i < xbus_code_table_count; ++i) {
        if (xbus_code_table[i].code == code) return &xbus_code_table[i];
    }
    return NULL;
}

const char *xbus_code_text(int code) {
    const xbus_code_info *info = find_code(code);
    return info ? info->text : "未知错误";
}

int xbus_code_rpc(int code) {
    const xbus_code_info *info = find_code(code);
    return info ? info->rpc : code; /* 业务码原样透传 */
}

int xbus_code_http(int code) {
    const xbus_code_info *info = find_code(code);
    return info ? info->http : 500;
}

int xbus_code_from_rpc(int rpc) {
    size_t i;
    if (rpc == 0) return XBUS_OK;
    for (i = 0; i < xbus_code_table_count; ++i) {
        if (xbus_code_table[i].rpc == rpc && xbus_code_table[i].code != XBUS_OK) {
            return xbus_code_table[i].code;
        }
    }
    return rpc; /* 不认识的当业务码原样保留 */
}

xbus_code_kind xbus_code_kind_of(int code) {
    switch (code) {
        case XBUS_OK: return XBUS_KIND_OK;
        case XBUS_ERR_INVALID_ARG:
        case XBUS_ERR_NO_TARGET:
        case XBUS_ERR_NAME_TAKEN:
        case XBUS_ERR_INVALID_STATE:
        case XBUS_ERR_NOT_SUPPORTED:
        case XBUS_ERR_PROTOCOL:
        case XBUS_ERR_TOO_LARGE:
        case XBUS_ERR_VERSION:
        case XBUS_ERR_NOT_READY:
        case XBUS_ERR_CANCELLED:
        case XBUS_ERR_PERM:
        case XBUS_ERR_OPERATION_IN_PROGRESS:
        case XBUS_ERR_OPERATION_CONFLICT:
            return XBUS_KIND_REJECTED; /* 拒绝/权限不足/去重冲突: 不自动重做副作用 */
        case XBUS_ERR_TIMEOUT:
        case XBUS_ERR_CLOSED:
        case XBUS_ERR_UNAVAILABLE:
        case XBUS_ERR_INTERNAL:
        case XBUS_ERR_FATAL:
            return XBUS_KIND_ABORT; /* 系统/资源/内部/不可恢复: 非程序错误, 不再区分可恢复性 */
        default:
            return XBUS_KIND_REJECTED; /* 业务码默认: 输入/业务拒绝 */
    }
}

unsigned xbus_abi_version(void) { return XBUS_ABI_VERSION; }

const char *xbus_kind_name(int kind) {
    switch (kind) {
        case XBUS_REQUEST: return "request";
        case XBUS_REPLY: return "reply";
        case XBUS_NOTIFY: return "notify";
        case XBUS_REGISTER: return "register";
        case XBUS_REGISTER_ACK: return "register_ack";
        case XBUS_PING: return "ping";
        case XBUS_PONG: return "pong";
        case XBUS_STREAM_OPEN: return "stream_open";
        case XBUS_STREAM_DATA: return "stream_data";
        case XBUS_STREAM_WINDOW: return "stream_window";
        case XBUS_STREAM_END: return "stream_end";
        case XBUS_STREAM_CANCEL: return "stream_cancel";
        case XBUS_STREAM_ERROR: return "stream_error";

        default: return "?";
    }
}
