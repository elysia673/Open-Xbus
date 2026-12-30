#pragma once

#include <charconv>
#include <limits>
#include <string_view>
#include <system_error>

namespace xiya::biz::xiya::option {

// Only assign on success. The caller decides whether to reject or use a default.
template<class T>
bool integer(std::string_view text, T& out, T min = 0, T max = std::numeric_limits<T>::max()) {
    if (text.empty()) return false;
    T value{};
    const auto end = text.data() + text.size();
    const auto parsed = std::from_chars(text.data(), end, value);
    if (parsed.ec != std::errc{} || parsed.ptr != end || value < min || value > max) return false;
    out = value;
    return true;
}

inline bool boolean(std::string_view text, bool& out) {
    if (text != "true" && text != "false") return false;
    out = text == "true";
    return true;
}

} // namespace xiya::biz::xiya::option
