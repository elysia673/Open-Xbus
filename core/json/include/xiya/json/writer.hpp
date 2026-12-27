#pragma once

#include <xiya/json/writer.h>

#include <cstddef>
#include <cstdlib>
#include <memory>
#include <optional>
#include <string>

namespace xiya::json {

class Writer {
public:
    explicit Writer(std::size_t max_bytes = XJSON_DEFAULT_MAX_BYTES)
        : writer_(xjson_writer_create(max_bytes == 0 ? XJSON_DEFAULT_MAX_BYTES : max_bytes)),
          code_(XJSON_OK),
          finished_(false) {
        if (writer_ == nullptr) {
            code_ = max_bytes >= 1u && max_bytes <= 7u ? XJSON_ERR_ARG : XJSON_ERR_NOMEM;
        }
    }

    ~Writer() { xjson_writer_destroy(writer_); }

    Writer(const Writer &) = delete;
    Writer &operator=(const Writer &) = delete;

    bool ok() const noexcept { return code_ == XJSON_OK; }
    xjson_code code() const noexcept { return code_; }

    Writer &object_begin() { return mutate(xjson_object_begin(writer_)); }
    Writer &object_end() { return mutate(xjson_object_end(writer_)); }
    Writer &array_begin() { return mutate(xjson_array_begin(writer_)); }
    Writer &array_end() { return mutate(xjson_array_end(writer_)); }

    Writer &field_object_begin(const char *key) {
        return mutate(xjson_key_object_begin(writer_, key));
    }
    Writer &field_array_begin(const char *key) {
        return mutate(xjson_key_array_begin(writer_, key));
    }

    Writer &string(const char *value) { return mutate(xjson_string(writer_, value)); }
    Writer &int64(int64_t value) { return mutate(xjson_int64(writer_, value)); }
    Writer &boolean(bool value) { return mutate(xjson_bool(writer_, value ? 1 : 0)); }
    Writer &null() { return mutate(xjson_null(writer_)); }
    Writer &raw_trusted(const char *json) {
        return mutate(xjson_raw_trusted(writer_, json));
    }

    Writer &field_string(const char *key, const char *value) {
        return mutate(xjson_key_string(writer_, key, value));
    }
    Writer &field_int64(const char *key, int64_t value) {
        return mutate(xjson_key_int64(writer_, key, value));
    }
    Writer &field_bool(const char *key, bool value) {
        return mutate(xjson_key_bool(writer_, key, value ? 1 : 0));
    }
    Writer &field_null(const char *key) {
        return mutate(xjson_key_null(writer_, key));
    }
    Writer &field_raw_trusted(const char *key, const char *json) {
        return mutate(xjson_key_raw_trusted(writer_, key, json));
    }

    std::optional<std::string> finish() {
        if (finished_) {
            code_ = XJSON_ERR_STATE;
            return std::nullopt;
        }
        finished_ = true;
        if (writer_ == nullptr) return std::nullopt;

        char *raw = nullptr;
        const xjson_code rc = xjson_writer_finish(writer_, &raw);
        writer_ = nullptr;
        if (rc != XJSON_OK) {
            code_ = rc;
            return std::nullopt;
        }

        std::unique_ptr<char, decltype(&std::free)> guard(raw, &std::free);
        return std::string(raw);
    }

private:
    Writer &mutate(xjson_code rc) noexcept {
        if (finished_) {
            code_ = XJSON_ERR_STATE;
            return *this;
        }
        if (code_ == XJSON_OK && rc != XJSON_OK) code_ = rc;
        return *this;
    }

    xjson_writer *writer_;
    xjson_code code_;
    bool finished_;
};

} // namespace xiya::json
