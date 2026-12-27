#pragma once

#include <cJSON.h>
#include <sys/utsname.h>

#include <cstdint>
#include <iosfwd>
#include <string>

namespace xiya::biz::xiya::device_info_detail {

struct usage_stats {
    std::uint64_t used;
    std::uint64_t total;
};

std::string os_release_name(std::istream& input);
bool add_info(cJSON* root, const utsname& system, const std::string& os_version,
              const usage_stats& memory, const usage_stats& disk);

}  // namespace xiya::biz::xiya::device_info_detail
