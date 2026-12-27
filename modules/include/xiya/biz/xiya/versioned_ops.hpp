#pragma once
#include <xiya/bus/bus.h>
#include <cJSON.h>
#include <cstddef>
#include <cstdint>
#include <cstring>

namespace xiya::biz::xiya {

    // 缺 v 时仅 default_version!=0 才默认；显式 v 必须是非 0 uint16 整数。
    inline bool read_body_version(const cJSON* root, std::uint16_t* out,
                                  std::uint16_t default_version = 0) {
        if (out == nullptr || root == nullptr || !cJSON_IsObject(root)) return false;
        const cJSON* v = cJSON_GetObjectItemCaseSensitive(root, "v");
        if (v == nullptr) {
            if (default_version == 0) return false;
            *out = default_version;
            return true;
        }
        const double raw = cJSON_IsNumber(v) ? v->valuedouble : -1.0;
        const bool ok = raw >= 1.0 && raw <= 65535.0 &&
                        raw == static_cast<double>(static_cast<std::uint16_t>(raw));
        if (ok) *out = static_cast<std::uint16_t>(raw);
        return ok;
    }

    inline bool read_body_version(const char* body, std::uint16_t* out,
                                  std::uint16_t default_version = 0) {
        if (out == nullptr) return false;
        cJSON* root = (body != nullptr && body[0] != '\0') ? cJSON_Parse(body) : nullptr;
        const bool ok = read_body_version(root, out, default_version);
        cJSON_Delete(root);
        return ok;
    }

    // (op, version) -> handler；ops 表仍只有 op 名
    struct versioned_handler {
        const char* op;
        std::uint16_t version;
        int (*fn)(xbus_request*);
    };

    inline int dispatch_versioned(xbus_request* r, const versioned_handler* table, std::size_t count) {
        if (r == nullptr) return XBUS_ERR_INVALID_ARG;
        if (table == nullptr && count > 0) return XBUS_ERR_INVALID_ARG;
        /* NOTIFY 无回复通道, 不进版本化 (request/reply) handler —— 有意设计。 */
        if (r->kind == XBUS_NOTIFY) return 0;

        std::uint16_t version = 0;
        if (!read_body_version(r->body, &version)) {   // 缺 v / v 非法 / body 非对象
            xbus_request_fail(r, XBUS_ERR_INVALID_ARG);
            return 0;
        }
        for (std::size_t i = 0; i < count; ++i) {
            if (table[i].op != nullptr && r->op != nullptr &&
                std::strcmp(table[i].op, r->op) == 0 && table[i].version == version) {
                return table[i].fn(r);                 // 命中版本
            }
        }
        xbus_request_fail(r, XBUS_ERR_NOT_SUPPORTED);  // 版本没注册
        return 0;
    }

}  // namespace xiya::biz::xiya