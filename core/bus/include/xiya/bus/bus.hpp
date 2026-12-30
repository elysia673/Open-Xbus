// core/bus/include/xiya/bus/bus.hpp — 总线 C++ RAII 便利层 (header-only)
//
// 数据面动词: write / read / call / notify (返回 int 错误码, 不抛异常)。
// 生命周期: open 工厂 (失败抛 error), close/reset (noexcept)。
// 固定 verb 便利: start/stop/del/update 就是 call + 对应 op。
//
// 线程约束: 同一 channel 不得并发 call/read; 单读者语义。
#pragma once

#include <xiya/bus/bus.h>

#include <stdexcept>
#include <string>

namespace xiya::bus {

class error : public std::runtime_error {
public:
    explicit error(int code)
        : std::runtime_error(xbus_code_text(code)), code_(code) {}
    error(int code, const std::string& context)
        : std::runtime_error(context + " (" + xbus_code_text(code) + ")"), code_(code) {}
    int code() const noexcept { return code_; }

private:
    int code_;
};

class channel {
public:
    static constexpr int default_timeout_ms = 5000;

    channel() noexcept = default;
    ~channel() { reset(); }

    channel(channel&& other) noexcept : ch_(other.ch_) { other.ch_ = nullptr; }
    channel& operator=(channel&& other) noexcept {
        if (this != &other) {
            reset();
            ch_ = other.ch_;
            other.ch_ = nullptr;
        }
        return *this;
    }
    channel(const channel&) = delete;
    channel& operator=(const channel&) = delete;

    static channel open(const char* socket_path, const char* name) {
        xbus_channel* ch = nullptr;
        xbus_code rc = xbus_client_open(socket_path, name, &ch);
        if (rc != XBUS_OK) throw error(rc);
        return channel(ch);
    }

    bool valid() const noexcept { return ch_ != nullptr; }
    bool is_closed() const noexcept {
        return ch_ == nullptr || xbus_channel_is_closed(ch_) != 0;
    }
    void close() noexcept { reset(); }
    int fd() const noexcept { return ch_ ? xbus_channel_fd(ch_) : -1; }
    const char* name() const noexcept { return ch_ ? xbus_channel_name(ch_) : ""; }
    xbus_channel* handle() const noexcept { return ch_; }

    xbus_channel* release() noexcept {
        xbus_channel* ch = ch_;
        ch_ = nullptr;
        return ch;
    }

    void reset() noexcept {
        if (ch_ != nullptr) {
            xbus_channel_close(ch_);
            ch_ = nullptr;
        }
    }

    // ---- 数据面: 返回 int 错误码, XBUS_OK = 成功 ----

    int call(const char* dst, const char* op, const std::string& body,
             std::string* reply_body, int timeout_ms) {
        xbus_message req, rep;
        int rc;
        if (reply_body != nullptr) reply_body->clear();
        if (ch_ == nullptr) return XBUS_ERR_CLOSED;
        xbus_message_init(&req);
        xbus_message_init(&rep);
        rc = xbus_message_request(&req, dst, op, body.empty() ? "{}" : body.c_str());
        if (rc == XBUS_OK) {
            rc = xbus_channel_call(ch_, &req, timeout_ms, &rep);
            if (rc == XBUS_OK && rep.error_code != 0) rc = rep.error_code;
        }
        if (rc == XBUS_OK && reply_body != nullptr) {
            *reply_body = rep.body != nullptr ? rep.body : "";
        }
        xbus_message_free(&req);
        xbus_message_free(&rep);
        return rc;
    }

    int call(const char* dst, const char* op, int timeout_ms = default_timeout_ms) {
        return call(dst, op, "{}", nullptr, timeout_ms);
    }
    int call(const char* dst, const char* op, std::string* reply_body,
             int timeout_ms = default_timeout_ms) {
        return call(dst, op, "{}", reply_body, timeout_ms);
    }

    int write(const char* dst, const std::string& body, std::string* reply_body = nullptr,
              int timeout_ms = default_timeout_ms) {
        return call(dst, "write", body, reply_body, timeout_ms);
    }
    int read(const char* dst, const std::string& body, std::string* reply_body = nullptr,
             int timeout_ms = default_timeout_ms) {
        return call(dst, "read", body, reply_body, timeout_ms);
    }
    int del(const char* dst, const std::string& body, std::string* reply_body = nullptr,
            int timeout_ms = default_timeout_ms) {
        return call(dst, "delete", body, reply_body, timeout_ms);
    }
    int update(const char* dst, const std::string& body, std::string* reply_body = nullptr,
               int timeout_ms = default_timeout_ms) {
        return call(dst, "update", body, reply_body, timeout_ms);
    }

    int notify(const char* dst, const char* op, const std::string& body = "{}") {
        xbus_message req;
        int rc;
        if (ch_ == nullptr) return XBUS_ERR_CLOSED;
        xbus_message_init(&req);
        rc = xbus_message_notify(&req, dst, op, body.empty() ? "{}" : body.c_str());
        if (rc == XBUS_OK) rc = xbus_channel_write(ch_, &req);
        xbus_message_free(&req);
        return rc;
    }

    int start(const char* dst, std::string* reply_body = nullptr,
              int timeout_ms = default_timeout_ms) {
        return call(dst, "start", "{}", reply_body, timeout_ms);
    }
    int stop(const char* dst, std::string* reply_body = nullptr,
             int timeout_ms = default_timeout_ms) {
        return call(dst, "stop", "{}", reply_body, timeout_ms);
    }

private:
    explicit channel(xbus_channel* ch) noexcept : ch_(ch) {}
    xbus_channel* ch_ = nullptr;
};

}  // namespace xiya::bus