#include <xiya/bus/client.hpp>

#include <xiya/bus/bus.hpp>

#include "../bus_local.h"

namespace xiya::bus {

Result Result::success(std::string body) { return Result(0, std::move(body)); }
Result Result::failure(int code, std::string body) { return Result(code, std::move(body)); }
const char* Result::message() const noexcept { return xbus_code_text(code_); }

std::size_t StreamView::read(void* buf, std::size_t capacity, int timeout_ms) {
    std::size_t n = 0;
    const auto rc = xbus_stream_read(stream_, buf, capacity, &n, timeout_ms);
    if (rc != XBUS_OK) throw error(rc);
    return n;
}

void StreamView::write(const void* data, std::size_t size, int timeout_ms) {
    const auto rc = xbus_stream_write(stream_, data, size, timeout_ms);
    if (rc != XBUS_OK) throw error(rc);
}

void StreamView::finish() {
    const auto rc = xbus_stream_finish(stream_);
    if (rc != XBUS_OK) throw error(rc);
}

xbus_code StreamView::error_code() const noexcept { return xb_stream_error(stream_); }
void StreamView::cancel() noexcept { xbus_stream_cancel(stream_); }
Stream::~Stream() { close(); }
Stream::Stream(Stream&& other) noexcept : StreamView(std::exchange(other.stream_, nullptr)) {}
Stream& Stream::operator=(Stream&& other) noexcept {
    if (this != &other) {
        close();
        stream_ = std::exchange(other.stream_, nullptr);
    }
    return *this;
}
void Stream::close() noexcept { xbus_stream_close(std::exchange(stream_, nullptr)); }

}  // namespace xiya::bus
