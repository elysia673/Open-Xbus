#pragma once

#include <cstdlib>
#include <string>

namespace xiya::bus::facade {

inline std::string socket_path_or_default(const std::string& configured) {
    if (!configured.empty()) return configured;
    const char* env = std::getenv("XIYA_SOCKET");
    return env != nullptr && env[0] != '\0' ? env : "/tmp/xiya.sock";
}

}  // namespace xiya::bus::facade
