/* 握手错误行、JSON 标识和模块契约。 */
#include "bus_internal.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

xbus_code xb_ops_validate(const char *const *ops, int n) {
    int i;
    int j;
    if (n < 0 || n > XB_OPS_MAX) return XBUS_ERR_INVALID_ARG;
    if (n > 0 && ops == NULL) return XBUS_ERR_INVALID_ARG;
    for (i = 0; i < n; ++i) {
        if (!xb_op_name_ok(ops != NULL ? ops[i] : NULL)) return XBUS_ERR_INVALID_ARG;
        for (j = 0; j < i; ++j) {
            /* 重复 op 会让 method_id 歧义 (id_by_op 只回第一个) */
            if (strcmp(ops[j], ops[i]) == 0) return XBUS_ERR_INVALID_ARG;
        }
    }
    return XBUS_OK;
}

uint32_t xb_verb_bit(const char *name) {
#define VERB(s) {s, sizeof(s) - 1}
    static const struct { const char *name; size_t len; } verbs[] = {
        VERB("open"), VERB("close"), VERB("read"), VERB("write"), VERB("delete"),
        VERB("search"), VERB("start"), VERB("stop"), VERB("update"), VERB("list"),
        VERB("execute"), VERB("subscribe"), VERB("unsubscribe")
    };
#undef VERB
    _Static_assert(sizeof(verbs) / sizeof(verbs[0]) == XBUS_VERB_ALL_BITS, "verb count");
    const char *dot;
    size_t len;
    if (name == NULL) return 0;
    dot = strchr(name, '.');
    len = dot != NULL ? (size_t)(dot - name) : strlen(name);
    if (len == 0 || (dot != NULL && dot[1] == '\0')) return 0;
    for (size_t i = 0; i < XBUS_VERB_ALL_BITS; ++i) {
        if (verbs[i].len == len && memcmp(name, verbs[i].name, len) == 0) return 1u << i;
    }
    return 0;
}

xbus_code xb_module_contract_validate(uint32_t verbs, const char *const *ops, int n) {
    int i;
    xbus_code rc;
    if ((verbs & ~XBUS_VERB_ALL) != 0) return XBUS_ERR_INVALID_ARG;
    if ((rc = xb_ops_validate(ops, n)) != XBUS_OK) return rc;
    for (i = 0; i < n; ++i) {
        uint32_t bit = xb_verb_bit(ops[i]);
        if (bit == 0 || (verbs & bit) == 0) return XBUS_ERR_INVALID_ARG;
    }
    return XBUS_OK;
}

xbus_code xb_module_version_validate(const char *version) {
    if (!version) return XBUS_OK;
    const size_t length = strlen(version);
    if (length > XBUS_MODULE_VERSION_MAX) return XBUS_ERR_INVALID_ARG;
    for (const unsigned char *p = (const unsigned char *)version; *p; ++p)
        if (*p <= 0x20 || *p == 0x7f) return XBUS_ERR_INVALID_ARG;
    return XBUS_OK;
}

xbus_code xb_contract_validate(const char *json) {
    cJSON *root;
    if (json == NULL) return XBUS_OK;
    if (json[0] == '\0' || strlen(json) > XBUS_CONTRACT_MAX) return XBUS_ERR_INVALID_ARG;
    /* Contracts are later inserted with raw_trusted. Accept only one complete JSON object:
     * cJSON_Parse alone accepts an object prefix followed by attacker-controlled bytes. */
    root = cJSON_ParseWithOpts(json, NULL, 1);
    if (root == NULL || !cJSON_IsObject(root)) {
        cJSON_Delete(root);
        return XBUS_ERR_INVALID_ARG;
    }
    cJSON_Delete(root);
    return XBUS_OK;
}

int xb_json_id(const cJSON *item, uint64_t *out) {
    double d;
    if (!cJSON_IsNumber(item)) return 0;
    d = item->valuedouble;
    if (!(d >= 0.0)) return 0;               /* 负数; NaN 的比较恒为假, 一并挡掉 */
    if (d > 9007199254740992.0) return 0;    /* 2^53: 再大 double 就表示不了每个整数 */
    if (d != (double)(uint64_t)d) return 0;  /* 小数 */
    if (out != NULL) *out = (uint64_t)d;
    return 1;
}

/* ============ JSON-RPC 错误行 (仅 broker 握手前 / 帧解码失败时回) ============
 * 完整的 JSON-RPC request/reply codec 已删除: 内部协议是二进制帧, JSON 只在握手
 * 与框外 C++ 接入层的信封里出现。 */

static char *print_free(cJSON *item) {
    char *text;
    if (!item) return NULL;
    text = cJSON_PrintUnformatted(item);
    cJSON_Delete(item);
    return text;
}

static cJSON *make_object(void) {
    cJSON *obj = cJSON_CreateObject();
    if (!obj) return NULL;
    cJSON_AddStringToObject(obj, "jsonrpc", "2.0");
    return obj;
}

char *xb_rpc_error_line(uint64_t id, int has_id, int code) {
    cJSON *obj = make_object();
    cJSON *err;
    if (!obj) return NULL;
    if (has_id) {
        cJSON_AddNumberToObject(obj, "id", (double)id);
    } else {
        cJSON_AddItemToObject(obj, "id", cJSON_CreateNull());
    }
    err = cJSON_CreateObject();
    if (!err) {
        cJSON_Delete(obj);
        return NULL;
    }
    cJSON_AddNumberToObject(err, "code", (double)xbus_code_rpc(code));
    cJSON_AddStringToObject(err, "message", xbus_code_text(code));
    cJSON_AddItemToObject(obj, "error", err);
    return print_free(obj);
}
