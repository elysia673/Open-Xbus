// 用固定样本验证 Linux 响应格式，无需 /proc 或网络。
#include "device_info.hpp"

#include <cstdio>
#include <cstring>
#include <sstream>

int main() {
    using namespace xiya::biz::xiya::device_info_detail;
    int failures = 0;
    auto check = [&](bool ok, const char* label) {
        if (!ok) {
            std::fprintf(stderr, "FAIL: %s\n", label);
            ++failures;
        }
    };
    std::istringstream pretty("NAME=Debian\nPRETTY_NAME=\"Debian GNU/Linux 12 (bookworm)\"\n");
    std::istringstream fallback("PRETTY_NAME=\"\"\nVERSION_ID='24.04'\nNAME=Ubuntu\n");
    std::istringstream missing("# no distribution name\nID=test\n");
    check(os_release_name(pretty) == "Debian GNU/Linux 12 (bookworm)", "PRETTY_NAME");
    check(os_release_name(fallback) == "Ubuntu 24.04", "NAME + VERSION_ID");
    check(os_release_name(missing).empty(), "missing distribution");

    struct utsname system {};
    if (uname(&system) != 0) return 1;
    constexpr std::uint64_t mib = 1024 * 1024, gib = 1024 * mib;
    auto verify = [&](usage_stats memory, usage_stats disk, const char* mem_text, const char* disk_text) {
        cJSON* root = cJSON_CreateObject();
        if (!root || !add_info(root, system, "Ubuntu 24.04", memory, disk)) {
            check(false, "add_info");
            cJSON_Delete(root);
            return;
        }
        auto expect = [&](const char* key, const char* expected) {
            const char* value = cJSON_GetStringValue(cJSON_GetObjectItemCaseSensitive(root, key));
            check(value && std::strcmp(value, expected) == 0, key);
        };
        expect("hostname", system.nodename);
        expect("os_version", "Ubuntu 24.04");
        expect("kernel_version", system.release);
        expect("architecture", system.machine);
        expect("memory_display", mem_text);
        expect("disk_display", disk_text);
        check(cJSON_GetNumberValue(cJSON_GetObjectItemCaseSensitive(root, "memory_used_bytes")) ==
                  static_cast<double>(memory.used), "memory_used_bytes");
        check(cJSON_GetNumberValue(cJSON_GetObjectItemCaseSensitive(root, "disk_percent")) ==
                  100.0 * disk.used / disk.total, "unrounded disk_percent");
        cJSON_Delete(root);
    };
    verify({1536 * mib, 4 * gib}, {10 * gib, 30 * gib},
           "1.50 GiB / 4.00 GiB (37.5%)", "10.00 GiB / 30.00 GiB (33.3%)");
    verify({0, 512 * mib}, {1024 * gib, 1024 * gib},
           "0 B / 512.00 MiB (0.0%)", "1.00 TiB / 1.00 TiB (100.0%)");
    return failures == 0 ? 0 : 1;
}
