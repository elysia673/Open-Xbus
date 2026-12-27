// modules/discovery.cpp — 局域网发现协议实现（无总线依赖）
#include <xiya/biz/xiya/discovery.hpp>
#include <xiya/json/writer.hpp>

#include <arpa/inet.h>
#include <cJSON.h>
#include <ifaddrs.h>
#include <net/if.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstring>
#include <functional>
#include <limits>
#include <mutex>
#include <random>
#include <set>
#include <stdexcept>
#include <thread>
#include <vector>

namespace xiya::biz::xiya::discovery {
namespace {

constexpr std::size_t kMaxJson = 64 * 1024;
constexpr std::size_t kMaxTrackedSources = 1024;

std::string new_request_id() {
    static thread_local std::mt19937_64 rng{std::random_device{}()};
    return std::to_string(rng());
}

struct ipv4_network {
    std::uint32_t address;
    std::uint32_t mask;
};

struct interface_network {
    ipv4_network subnet;
    std::uint32_t unicast;
    std::uint32_t broadcast;
    bool loopback;
};

bool parse_cidr(const std::string& text, ipv4_network* out) {
    const auto slash = text.find('/');
    if (slash == std::string::npos || slash == 0 || slash + 1 == text.size()) return false;
    std::uint32_t prefix = 0;
    for (std::size_t i = slash + 1; i < text.size(); ++i) {
        const char c = text[i];
        if (c < '0' || c > '9') return false;
        prefix = prefix * 10 + static_cast<unsigned>(c - '0');
        if (prefix > 32) return false;
    }
    struct in_addr addr;
    if (inet_pton(AF_INET, text.substr(0, slash).c_str(), &addr) != 1) return false;
    const auto mask = prefix == 0 ? 0u : std::numeric_limits<std::uint32_t>::max() << (32 - prefix);
    *out = {ntohl(addr.s_addr) & mask, mask};
    return true;
}

bool in_network(std::uint32_t source, const ipv4_network& network) {
    return (source & network.mask) == network.address;
}

std::vector<interface_network> local_interface_networks() {
    struct ifaddrs* list = nullptr;
    std::vector<interface_network> out;
    if (getifaddrs(&list) != 0) return out;
    for (auto* it = list; it != nullptr; it = it->ifa_next) {
        if (it->ifa_addr == nullptr || it->ifa_addr->sa_family != AF_INET ||
            it->ifa_netmask == nullptr) continue;
        const auto* addr = reinterpret_cast<const struct sockaddr_in*>(it->ifa_addr);
        const auto* netmask = reinterpret_cast<const struct sockaddr_in*>(it->ifa_netmask);
        const auto address = ntohl(addr->sin_addr.s_addr);
        const auto mask = ntohl(netmask->sin_addr.s_addr);
        std::uint32_t broadcast = 0xffffffffu;
#if defined(__APPLE__)
        const auto* bcast = reinterpret_cast<const struct sockaddr_in*>(it->ifa_dstaddr);
#else
        const auto* bcast = reinterpret_cast<const struct sockaddr_in*>(it->ifa_ifu.ifu_broadaddr);
#endif
        if ((it->ifa_flags & IFF_BROADCAST) != 0 && bcast != nullptr) {
            broadcast = ntohl(bcast->sin_addr.s_addr);
        }
        out.push_back({{address & mask, mask}, address, broadcast, (address & 0xff000000u) == 0x7f000000u});
    }
    freeifaddrs(list);
    return out;
}

bool packet_destination(const msghdr& message, std::uint32_t* destination) {
    msghdr mutable_message = message;
    for (auto* cmsg = CMSG_FIRSTHDR(&mutable_message); cmsg != nullptr;
         cmsg = CMSG_NXTHDR(&mutable_message, cmsg)) {
        if (cmsg->cmsg_level != IPPROTO_IP) continue;
#if defined(__linux__)
        if (cmsg->cmsg_type == IP_PKTINFO && cmsg->cmsg_len >= CMSG_LEN(sizeof(in_pktinfo))) {
            const auto* info = reinterpret_cast<const in_pktinfo*>(CMSG_DATA(cmsg));
            *destination = ntohl(info->ipi_addr.s_addr);
            return true;
        }
#elif defined(IP_RECVDSTADDR)
        if (cmsg->cmsg_type == IP_RECVDSTADDR && cmsg->cmsg_len >= CMSG_LEN(sizeof(in_addr))) {
            const auto* addr = reinterpret_cast<const in_addr*>(CMSG_DATA(cmsg));
            *destination = ntohl(addr->s_addr);
            return true;
        }
#endif
    }
    return false;
}

class rate_limiter {
public:
    rate_limiter() { reset_locked(std::chrono::steady_clock::now()); }

    bool configure(rate_limit_config config) noexcept {
        if (config.source_burst == 0 || config.total_burst == 0 ||
            config.max_tracked_sources == 0 || config.max_tracked_sources > kMaxTrackedSources) {
            return false;
        }
        std::lock_guard<std::mutex> lock(mutex_);
        config_ = config;
        reset_locked(std::chrono::steady_clock::now());
        return true;
    }

    bool allow(std::uint32_t source) {
        std::lock_guard<std::mutex> lock(mutex_);
        const auto now = std::chrono::steady_clock::now();
        source_bucket* bucket = nullptr;
        for (std::size_t i = 0; i < config_.max_tracked_sources; ++i) {
            if (sources_[i].source == source) {
                bucket = &sources_[i];
                break;
            }
            if (sources_[i].source == 0 && bucket == nullptr) bucket = &sources_[i];
        }
        if (bucket == nullptr) {
            bucket = &sources_[0];
            for (std::size_t i = 1; i < config_.max_tracked_sources; ++i) {
                if (sources_[i].last_used < bucket->last_used) bucket = &sources_[i];
            }
            *bucket = source_bucket{};
        }
        bucket->source = source;
        bucket->last_used = ++use_sequence_;
        if (bucket->tokens == 0 && bucket->updated == time_point{}) {
            bucket->tokens = config_.source_burst;
        } else {
            bucket->tokens = refill(bucket->tokens, config_.source_burst,
                                    config_.source_refill_per_second, bucket->updated, now);
        }
        bucket->updated = now;
        if (bucket->tokens < 1.0) return false;
        bucket->tokens -= 1.0;

        total_tokens_ = refill(total_tokens_, config_.total_burst,
                               config_.total_refill_per_second, total_updated_, now);
        total_updated_ = now;
        if (total_tokens_ < 1.0) return false;
        total_tokens_ -= 1.0;
        return true;
    }

private:
    using time_point = std::chrono::steady_clock::time_point;
    struct source_bucket {
        std::uint32_t source{0};
        double tokens{0};
        time_point updated{};
        std::uint64_t last_used{0};
    };

    static double refill(double tokens, std::uint32_t capacity, std::uint32_t per_second,
                         time_point previous, time_point now) noexcept {
        const auto elapsed = std::chrono::duration<double>(now - previous).count();
        if (elapsed <= 0 || per_second == 0) return std::min(tokens, static_cast<double>(capacity));
        return std::min(static_cast<double>(capacity), tokens + elapsed * per_second);
    }

    void reset_locked(time_point now) noexcept {
        sources_.fill(source_bucket{});
        use_sequence_ = 0;
        total_tokens_ = config_.total_burst;
        total_updated_ = now;
    }

    std::mutex mutex_;
    rate_limit_config config_;
    std::array<source_bucket, kMaxTrackedSources> sources_{};
    std::uint64_t use_sequence_{0};
    double total_tokens_{0};
    time_point total_updated_{};
};

std::mutex& codec_mutex() {
    static std::mutex m;
    return m;
}

bool fail(std::string* error, const char* msg) {
    if (error != nullptr) *error = msg;
    return false;
}

std::string print_item(cJSON* item) {
    if (item == nullptr) return {};
    char* text = cJSON_PrintUnformatted(item);
    if (text == nullptr) return {};
    std::string out(text);
    cJSON_free(text);
    return out;
}

bool only_fields(const cJSON* obj, const char* const* allowed, std::size_t n, std::string* error) {
    const cJSON* child;
    cJSON_ArrayForEach(child, obj) {
        bool ok = false;
        for (std::size_t i = 0; i < n; ++i) {
            if (child->string != nullptr && std::strcmp(child->string, allowed[i]) == 0) {
                ok = true;
                break;
            }
        }
        if (!ok) {
            if (error != nullptr) *error = std::string("unknown field: ") + (child->string != nullptr ? child->string : "?");
            return false;
        }
    }
    return true;
}

/* discovery UDP 信封的合法 op: search (广播/前缀筛选) 与 read (单播取详情)。
 * 旧的 systeminfo 已收敛为 read, 不再识别。 */
bool valid_op(const std::string& op) {
    return op == "search" || op == "read";
}

std::vector<std::string> json_strings(const cJSON* array) {
    std::vector<std::string> out;
    const cJSON* item;
    if (!cJSON_IsArray(array)) return out;
    cJSON_ArrayForEach(item, array) {
        if (cJSON_IsString(item)) out.emplace_back(item->valuestring);
    }
    return out;
}

void add_strings(cJSON* obj, const char* name, const std::vector<std::string>& values) {
    cJSON* array = cJSON_AddArrayToObject(obj, name);
    for (const std::string& v : values) cJSON_AddItemToArray(array, cJSON_CreateString(v.c_str()));
}

/* 设备信息对象 (信封里的 data 部分)。encode_response 与 encode_info 共用,
 * 保证 UDP discovery 与总线模块编出的是同一份字段。 */
cJSON* info_object(const device_info& info) {
    cJSON* data = cJSON_CreateObject();
    if (data == nullptr) return nullptr;
    cJSON_AddStringToObject(data, "device", info.device.c_str());
    cJSON_AddStringToObject(data, "version", info.version.c_str());
    cJSON_AddNumberToObject(data, "port", info.port);
    add_strings(data, "ips", info.ips);
    add_strings(data, "modules", info.modules);
    add_strings(data, "capabilities", info.capabilities);
    return data;
}

std::vector<std::string> broadcast_addresses(const std::string& nic) {
    struct ifaddrs* list = nullptr;
    std::set<std::string> addrs;
    struct ifaddrs* it;

    if (getifaddrs(&list) != 0) return {"255.255.255.255"};
    for (it = list; it != nullptr; it = it->ifa_next) {
        const struct sockaddr_in* bcast;
        char ip[INET_ADDRSTRLEN];
        if (it->ifa_addr == nullptr || it->ifa_addr->sa_family != AF_INET) continue;
        if (!nic.empty() && (it->ifa_name == nullptr || nic != it->ifa_name)) continue;
        if ((it->ifa_flags & IFF_BROADCAST) == 0) continue;
#if defined(__APPLE__)
        bcast = reinterpret_cast<const struct sockaddr_in*>(it->ifa_dstaddr);
#else
        bcast = reinterpret_cast<const struct sockaddr_in*>(it->ifa_ifu.ifu_broadaddr);
#endif
        if (bcast == nullptr || bcast->sin_addr.s_addr == INADDR_ANY) continue;
        if (inet_ntop(AF_INET, &bcast->sin_addr, ip, sizeof(ip)) == nullptr) continue;
        addrs.insert(ip);
    }
    freeifaddrs(list);
    if (addrs.empty() && nic.empty()) addrs.insert("255.255.255.255");
    return std::vector<std::string>(addrs.begin(), addrs.end());
}

int send_request(int fd, const std::string& body, const std::string& ip, std::uint16_t port) {
    struct sockaddr_in to;
    std::memset(&to, 0, sizeof(to));
    to.sin_family = AF_INET;
    to.sin_port = htons(port);
    if (inet_pton(AF_INET, ip.c_str(), &to.sin_addr) != 1) return -1;
    return sendto(fd, body.data(), body.size(), 0,
                  reinterpret_cast<struct sockaddr*>(&to), sizeof(to)) < 0 ? -1 : 0;
}

}  // namespace

std::vector<std::string> local_ipv4_addresses() {
    struct ifaddrs* list = nullptr;
    std::vector<std::string> out;
    struct ifaddrs* it;

    if (getifaddrs(&list) != 0) return out;
    for (it = list; it != nullptr; it = it->ifa_next) {
        const struct sockaddr_in* addr;
        char ip[INET_ADDRSTRLEN];
        if (it->ifa_addr == nullptr || it->ifa_addr->sa_family != AF_INET) continue;
        if ((it->ifa_flags & IFF_UP) == 0) continue;
        addr = reinterpret_cast<const struct sockaddr_in*>(it->ifa_addr);
        if (addr->sin_addr.s_addr == INADDR_ANY) continue;
        if (inet_ntop(AF_INET, &addr->sin_addr, ip, sizeof(ip)) == nullptr) continue;
        out.emplace_back(ip);
    }
    freeifaddrs(list);
    return out;
}

bool device_matches(const std::string& configured, const std::string& requested) {
    if (requested.empty()) return true;
    return configured.size() >= requested.size() &&
           configured.compare(0, requested.size(), requested) == 0;
}

namespace {
std::string encode_request_impl(const std::string& op, const std::string& device,
                                const std::string& request_id) {
    std::string text;
    if (!valid_op(op)) return {};
    std::lock_guard<std::mutex> lock(codec_mutex());
    cJSON* root = cJSON_CreateObject();
    if (root == nullptr) return {};
    cJSON_AddStringToObject(root, "op", op.c_str());
    cJSON_AddStringToObject(root, "device", device.c_str());
    if (!request_id.empty()) cJSON_AddStringToObject(root, "request_id", request_id.c_str());
    text = print_item(root);
    cJSON_Delete(root);
    return text.size() > kMaxJson ? std::string() : text;
}
}

std::string encode_request(const std::string& op, const std::string& device) {
    return encode_request_impl(op, device, "");
}

namespace {
bool decode_request_impl(std::string_view input, std::string* op, std::string* device,
                         std::string* error, std::string* request_id) {
    static const char* const allowed[] = {"op", "device", "request_id"};
    cJSON* root;
    cJSON* op_item;
    cJSON* device_item;
    const cJSON* request_id_item;

    if (op == nullptr || device == nullptr) return fail(error, "out is null");
    if (input.empty() || input.size() > kMaxJson) return fail(error, "request too large or empty");
    if (request_id != nullptr) request_id->clear();
    std::lock_guard<std::mutex> lock(codec_mutex());
    root = cJSON_ParseWithLength(input.data(), input.size());
    if (root == nullptr) return fail(error, "invalid json");
    if (!cJSON_IsObject(root)) { cJSON_Delete(root); return fail(error, "request must be object"); }
    if (!only_fields(root, allowed, 3, error)) { cJSON_Delete(root); return false; }
    op_item = cJSON_GetObjectItemCaseSensitive(root, "op");
    device_item = cJSON_GetObjectItemCaseSensitive(root, "device");
    request_id_item = cJSON_GetObjectItemCaseSensitive(root, "request_id");
    if (!cJSON_IsString(op_item) || !valid_op(op_item->valuestring)) {
        cJSON_Delete(root);
        return fail(error, "op missing or invalid");
    }
    if (device_item != nullptr && !cJSON_IsString(device_item)) {
        cJSON_Delete(root);
        return fail(error, "device must be string");
    }
    if (request_id_item != nullptr &&
        (!cJSON_IsString(request_id_item) || request_id_item->valuestring[0] == '\0')) {
        cJSON_Delete(root);
        return fail(error, "request_id must be a non-empty string");
    }
    *op = op_item->valuestring;
    *device = device_item != nullptr ? device_item->valuestring : "";
    if (request_id != nullptr && request_id_item != nullptr)
        *request_id = request_id_item->valuestring;
    cJSON_Delete(root);
    return true;
}
}

bool decode_request(std::string_view input, std::string* op, std::string* device, std::string* error) {
    return decode_request_impl(input, op, device, error, nullptr);
}

namespace {
std::string encode_response_impl(const device_info& info, const std::string& request_id) {
    std::string text;
    std::lock_guard<std::mutex> lock(codec_mutex());
    cJSON* root = cJSON_CreateObject();
    cJSON* data = info_object(info);
    if (root == nullptr || data == nullptr) {
        cJSON_Delete(root);
        cJSON_Delete(data);
        return {};
    }
    cJSON_AddBoolToObject(root, "status", true);
    cJSON_AddNumberToObject(root, "code", 0);
    if (!request_id.empty()) cJSON_AddStringToObject(root, "request_id", request_id.c_str());
    cJSON_AddItemToObject(root, "data", data);
    text = print_item(root);
    cJSON_Delete(root);
    return text.size() > kMaxJson ? std::string() : text;
}
}

std::string encode_response(const device_info& info) {
    return encode_response_impl(info, "");
}

std::string encode_info(const device_info& info) {
    std::string text;
    std::lock_guard<std::mutex> lock(codec_mutex());
    cJSON* data = info_object(info);
    if (data == nullptr) return {};
    text = print_item(data);
    cJSON_Delete(data);
    return text.size() > kMaxJson ? std::string() : text;
}

namespace {
std::string encode_error_impl(int code, const std::string& reason, const std::string& request_id) {
    std::string text;
    std::lock_guard<std::mutex> lock(codec_mutex());
    cJSON* root = cJSON_CreateObject();
    cJSON* data = cJSON_CreateObject();
    if (root == nullptr || data == nullptr) {
        cJSON_Delete(root);
        cJSON_Delete(data);
        return {};
    }
    cJSON_AddStringToObject(data, "reason", reason.c_str());
    cJSON_AddBoolToObject(root, "status", false);
    cJSON_AddNumberToObject(root, "code", code);
    if (!request_id.empty()) cJSON_AddStringToObject(root, "request_id", request_id.c_str());
    cJSON_AddItemToObject(root, "data", data);
    text = print_item(root);
    cJSON_Delete(root);
    return text.size() > kMaxJson ? std::string() : text;
}
}

std::string encode_error(int code, const std::string& reason) {
    return encode_error_impl(code, reason, "");
}

namespace {
bool decode_response_impl(std::string_view input, device_info* info, int* code, std::string* error,
                          std::string* request_id) {
    static const char* const allowed[] = {"status", "code", "data", "request_id"};
    cJSON* root;
    cJSON* status;
    cJSON* code_item;
    cJSON* data;
    const cJSON* request_id_item;

    if (info == nullptr || code == nullptr) return fail(error, "out is null");
    if (input.empty() || input.size() > kMaxJson) return fail(error, "response too large or empty");
    if (request_id != nullptr) request_id->clear();
    std::lock_guard<std::mutex> lock(codec_mutex());
    root = cJSON_ParseWithLength(input.data(), input.size());
    if (root == nullptr) return fail(error, "invalid json");
    if (!cJSON_IsObject(root)) { cJSON_Delete(root); return fail(error, "response must be object"); }
    if (!only_fields(root, allowed, 4, error)) { cJSON_Delete(root); return false; }
    status = cJSON_GetObjectItemCaseSensitive(root, "status");
    code_item = cJSON_GetObjectItemCaseSensitive(root, "code");
    data = cJSON_GetObjectItemCaseSensitive(root, "data");
    request_id_item = cJSON_GetObjectItemCaseSensitive(root, "request_id");
    if (!cJSON_IsBool(status) || !cJSON_IsNumber(code_item)) {
        cJSON_Delete(root);
        return fail(error, "status/code missing");
    }
    if (request_id_item != nullptr &&
        (!cJSON_IsString(request_id_item) || request_id_item->valuestring[0] == '\0')) {
        cJSON_Delete(root);
        return fail(error, "request_id must be a non-empty string");
    }
    if (request_id != nullptr && request_id_item != nullptr)
        *request_id = request_id_item->valuestring;
    *code = code_item->valueint;
    if (!cJSON_IsTrue(status)) {
        std::string reason = "discovery error";
        if (cJSON_IsObject(data)) {
            const cJSON* r = cJSON_GetObjectItemCaseSensitive(data, "reason");
            if (cJSON_IsString(r)) reason = r->valuestring;
        }
        cJSON_Delete(root);
        return fail(error, reason.c_str());
    }
    /* data 只做宽松解码: 允许任意额外字段 (device 文件内容原样直出);
     * 已知字段存在就提取, 缺失用默认值。 */
    if (!cJSON_IsObject(data)) {
        cJSON_Delete(root);
        return fail(error, "data missing");
    }
    {
        const cJSON* device = cJSON_GetObjectItemCaseSensitive(data, "device");
        const cJSON* version = cJSON_GetObjectItemCaseSensitive(data, "version");
        const cJSON* port = cJSON_GetObjectItemCaseSensitive(data, "port");
        info->device = cJSON_IsString(device) ? device->valuestring : "";
        info->version = cJSON_IsString(version) ? version->valuestring : "";
        if (port == nullptr) {
            info->port = 0;
        } else {
            if (!cJSON_IsNumber(port)) {
                cJSON_Delete(root);
                return fail(error, "port must be an integer within 0..65535");
            }
            const double value = port->valuedouble;
            if (!(value >= 0.0 && value <= 65535.0) ||
                value != static_cast<double>(static_cast<int>(value))) {
                cJSON_Delete(root);
                return fail(error, "port must be an integer within 0..65535");
            }
            info->port = static_cast<std::uint16_t>(static_cast<int>(value));
        }
        info->ips = json_strings(cJSON_GetObjectItemCaseSensitive(data, "ips"));
        info->modules = json_strings(cJSON_GetObjectItemCaseSensitive(data, "modules"));
        info->capabilities = json_strings(cJSON_GetObjectItemCaseSensitive(data, "capabilities"));
    }
    cJSON_Delete(root);
    return true;
}
}

bool decode_response(std::string_view input, device_info* info, int* code, std::string* error) {
    return decode_response_impl(input, info, code, error, nullptr);
}

// ---------------- client ----------------

search_client::search_client(int timeout_ms) : timeout_ms_(timeout_ms) {}

std::vector<reply> search_client::search(const std::string& device_prefix) {
    const std::string body = encode_request("search", device_prefix);
    std::vector<reply> replies;
    std::vector<std::pair<std::string, std::set<std::string>>> seen; /* key -> 已见 IP 集合 */
    const std::vector<std::string> targets = broadcast_addresses(nic_);
    if (targets.empty()) throw std::runtime_error("discovery: nic not found or no broadcast");
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms_);
    int fd = socket(AF_INET, SOCK_DGRAM, 0);
    int one = 1;
    struct sockaddr_in local;

    if (fd < 0) throw std::runtime_error("discovery: socket failed");
    (void)setsockopt(fd, SOL_SOCKET, SO_BROADCAST, &one, sizeof(one));
    std::memset(&local, 0, sizeof(local));
    local.sin_family = AF_INET;
    local.sin_addr.s_addr = htonl(INADDR_ANY);
    if (bind(fd, reinterpret_cast<struct sockaddr*>(&local), sizeof(local)) != 0) {
        close(fd);
        throw std::runtime_error("discovery: bind failed");
    }
    int sent = 0;
    for (const std::string& target : targets) {
        if (send_request(fd, body, target, port_) == 0) ++sent;
    }
    if (sent == 0) { /* 全部广播失败时返回空列表会被误读成"网段里没有设备" */
        close(fd);
        throw std::runtime_error("discovery: all broadcasts failed");
    }

    for (;;) {
        struct pollfd pfd;
        struct sockaddr_in from;
        socklen_t fromlen = sizeof(from);
        char buf[65536];
        ssize_t n;
        char ip[INET_ADDRSTRLEN] = "?";
        const auto left = std::chrono::duration_cast<std::chrono::milliseconds>(
                              deadline - std::chrono::steady_clock::now()).count();
        if (left <= 0) break;
        pfd.fd = fd;
        pfd.events = POLLIN;
        pfd.revents = 0;
        if (poll(&pfd, 1, static_cast<int>(left)) <= 0) break;
        n = recvfrom(fd, buf, sizeof(buf) - 1, 0,
                     reinterpret_cast<struct sockaddr*>(&from), &fromlen);
        if (n <= 0) continue;
        if (inet_ntop(AF_INET, &from.sin_addr, ip, sizeof(ip)) == nullptr) continue;
        {
            device_info info;
            int code = 0;
            std::string err;
            if (!decode_response(std::string_view(buf, static_cast<std::size_t>(n)), &info, &code, &err)) continue;
            /* 同一设备多网卡会从多个源 IP 回复, 是真重复; 两台同名设备是两台机器, 不能并。
             * 判重只看载荷 ips 集合是否相交: 多网卡/同机重复宣告的 ips 必相交;
             * 不同主机不相交 (源 IP 在同机双进程场景下相同, 不可用作判据) */
            {
                const std::string key = info.device + "|" + std::to_string(info.port);
                bool dup = false;
                for (auto& kv : seen) {
                    if (kv.first != key) continue;
                    for (const std::string& a : info.ips) {
                        if (kv.second.count(a) != 0) {
                            dup = true;
                            break;
                        }
                    }
                    if (dup) break;
                }
                if (dup) continue;
                seen.emplace_back(key,
                                  std::set<std::string>(info.ips.begin(), info.ips.end()));
            }
            reply r;
            r.from = ip;
            r.info = info;
            replies.push_back(r);
        }
    }
    close(fd);
    return replies;
}

device_info search_client::systeminfo(const std::string& ip, const std::string& device_prefix) {
    /* C++ 方法名保留; wire 上的 op 是封闭词表 verb "read" (旧 systeminfo 已废) */
    const std::string request_id = new_request_id();
    const std::string body = encode_request_impl("read", device_prefix, request_id);
    struct in_addr expected_address;
    if (inet_pton(AF_INET, ip.c_str(), &expected_address) != 1)
        throw std::runtime_error("discovery: invalid read address");
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms_);
    int fd = socket(AF_INET, SOCK_DGRAM, 0);
    struct sockaddr_in local;

    if (fd < 0) throw std::runtime_error("discovery: socket failed");
    std::memset(&local, 0, sizeof(local));
    local.sin_family = AF_INET;
    local.sin_addr.s_addr = htonl(INADDR_ANY);
    if (bind(fd, reinterpret_cast<struct sockaddr*>(&local), sizeof(local)) != 0) {
        close(fd);
        throw std::runtime_error("discovery: bind failed");
    }
    if (send_request(fd, body, ip, port_) != 0) {
        close(fd);
        throw std::runtime_error("discovery: send failed");
    }
    for (;;) {
        struct pollfd pfd;
        struct sockaddr_in from;
        socklen_t fromlen = sizeof(from);
        char buf[65536];
        ssize_t n;
        const auto left = std::chrono::duration_cast<std::chrono::milliseconds>(
                              deadline - std::chrono::steady_clock::now()).count();
        if (left <= 0) break;
        pfd.fd = fd;
        pfd.events = POLLIN;
        pfd.revents = 0;
        if (poll(&pfd, 1, static_cast<int>(left)) <= 0) break;
        n = recvfrom(fd, buf, sizeof(buf) - 1, 0,
                     reinterpret_cast<struct sockaddr*>(&from), &fromlen);
        if (n <= 0) continue;
        if (fromlen != sizeof(from) || from.sin_family != AF_INET ||
            from.sin_port != htons(port_) || from.sin_addr.s_addr != expected_address.s_addr) continue;
        {
            device_info info;
            int code = 0;
            std::string err;
            std::string response_id;
            if (decode_response_impl(std::string_view(buf, static_cast<std::size_t>(n)),
                                     &info, &code, &err, &response_id) && response_id == request_id) {
                close(fd);
                return info;
            }
        }
    }
    close(fd);
    throw std::runtime_error("discovery: no read reply");
}

bool query_json(const query& q, std::string* json, std::string* error) {
    if (json == nullptr) return false;
    json->clear();
    try {
        search_client client(q.timeout_ms);
        client.set_port(q.port);
        if (!q.nic.empty()) client.set_nic(q.nic);

        if (q.op == "search") {
            const std::vector<reply> found = client.search(q.device);
            if (found.empty()) {
                if (error != nullptr) *error = "no device matched";
                return false;
            }
            std::lock_guard<std::mutex> lock(codec_mutex());
            std::string out;
            for (const reply& r : found) {
                cJSON* obj = cJSON_CreateObject();
                if (obj == nullptr) continue;
                cJSON_AddStringToObject(obj, "device", r.info.device.c_str());
                cJSON_AddStringToObject(obj, "address", r.from.c_str());
                cJSON_AddNumberToObject(obj, "port", r.info.port);
                char* text = cJSON_PrintUnformatted(obj);
                cJSON_Delete(obj);
                if (text != nullptr) {
                    out += text;
                    out += '\n';
                    cJSON_free(text);
                }
            }
            *json = std::move(out);
            return true;
        }
        if (q.op == "read") {
            const device_info info = client.systeminfo(q.address, q.device);
            std::lock_guard<std::mutex> lock(codec_mutex());
            cJSON* obj = cJSON_CreateObject();
            if (obj == nullptr) {
                if (error != nullptr) *error = "out of memory";
                return false;
            }
            cJSON_AddStringToObject(obj, "device", info.device.c_str());
            cJSON_AddStringToObject(obj, "address", q.address.c_str());
            cJSON_AddNumberToObject(obj, "port", info.port);
            cJSON_AddStringToObject(obj, "version", info.version.c_str());
            add_strings(obj, "ips", info.ips);
            add_strings(obj, "modules", info.modules);
            add_strings(obj, "capabilities", info.capabilities);
            char* text = cJSON_PrintUnformatted(obj);
            cJSON_Delete(obj);
            if (text == nullptr) {
                if (error != nullptr) *error = "encode failed";
                return false;
            }
            *json = text;
            cJSON_free(text);
            return true;
        }
        if (error != nullptr) *error = "unsupported op";
        return false;
    } catch (const std::exception& e) {
        if (error != nullptr) *error = e.what();
        return false;
    }
}

// ---------------- server ----------------

struct discovery_server::impl {
    device_info info;
    std::uint16_t port;
    int fd{-1};
    std::atomic<bool> running{false};
    std::thread thread;
    std::mutex provider_mtx;
    std::function<device_info()> provider; /* 服务端线程应答前调用; 空 = 静态快照 */
    std::function<std::string()> raw_provider; /* 原样 JSON 数据源; 优先于 provider */
    rate_limiter limiter;
    std::mutex source_mtx;
    std::vector<interface_network> local_networks;
    std::vector<ipv4_network> configured_networks;

    bool source_allowed(std::uint32_t source, std::uint32_t destination) {
        std::lock_guard<std::mutex> lock(source_mtx);
        if (!configured_networks.empty()) {
            return std::any_of(configured_networks.begin(), configured_networks.end(),
                               [source](const ipv4_network& network) {
                                   return in_network(source, network);
                               });
        }
        // 回环别名同属 lo0；仅允许请求目的地址本身作为源，避免跨别名/网卡反射。
        if ((destination & 0xff000000u) == 0x7f000000u) return source == destination;
        for (const auto& network : local_networks) {
            if (network.loopback) continue;
            // 端口转发后的单播目的地是网卡 IP。掩码只用于校验来源网段。
            if ((destination == network.unicast || destination == network.broadcast ||
                 destination == 0xffffffffu) && in_network(source, network.subnet)) {
                return true;
            }
        }
        return false;
    }
};

discovery_server::discovery_server(device_info info, std::uint16_t udp_port)
    : impl_(new impl()) {
    impl_->info = std::move(info);
    impl_->port = udp_port;
    if (impl_->info.ips.empty()) impl_->info.ips = local_ipv4_addresses();
}

discovery_server::~discovery_server() {
    stop();
    delete impl_;
}

bool discovery_server::start() {
    struct sockaddr_in addr;
    socklen_t len = sizeof(addr);
    int fd;
    int one = 1;

    if (impl_->running.load()) return true; /* 幂等: 二次 start 不得 assign 到 joinable thread */
    fd = socket(AF_INET, SOCK_DGRAM, 0);
    if (fd < 0) return false;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
#if defined(__linux__)
    if (setsockopt(fd, IPPROTO_IP, IP_PKTINFO, &one, sizeof(one)) != 0) {
        close(fd);
        return false;
    }
#elif defined(IP_RECVDSTADDR)
    if (setsockopt(fd, IPPROTO_IP, IP_RECVDSTADDR, &one, sizeof(one)) != 0) {
        close(fd);
        return false;
    }
#else
    close(fd);
    return false; // 无目的地址辅助信息时 fail-closed，不能安全限制反射
#endif
    std::memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = htons(impl_->port);
    if (bind(fd, reinterpret_cast<struct sockaddr*>(&addr), sizeof(addr)) != 0) {
        close(fd);
        return false;
    }
    if (getsockname(fd, reinterpret_cast<struct sockaddr*>(&addr), &len) == 0) {
        impl_->port = ntohs(addr.sin_port);
    }
    try {
        std::lock_guard<std::mutex> lock(impl_->source_mtx);
        impl_->local_networks = local_interface_networks();
    } catch (...) {
        close(fd);
        return false;
    }
    impl_->fd = fd;
    impl_->running.store(true);
    impl_->thread = std::thread([this] {
        char buf[65536];
        struct sockaddr_in from;
        socklen_t fromlen = sizeof(from);
        struct pollfd pfd;
        alignas(cmsghdr) std::array<char, 128> control{};
        while (impl_->running.load()) {
            pfd.fd = impl_->fd;
            pfd.events = POLLIN;
            pfd.revents = 0;
            if (poll(&pfd, 1, 100) <= 0) continue;
            fromlen = sizeof(from);
            iovec iov{buf, sizeof(buf) - 1};
            msghdr message{};
            message.msg_name = &from;
            message.msg_namelen = fromlen;
            message.msg_iov = &iov;
            message.msg_iovlen = 1;
            message.msg_control = control.data();
            message.msg_controllen = control.size();
            ssize_t n = recvmsg(impl_->fd, &message, 0);
            std::uint32_t destination = 0;
            if (n <= 0 || !packet_destination(message, &destination)) continue;
            const auto source = ntohl(from.sin_addr.s_addr);
            if (!impl_->source_allowed(source, destination) || !impl_->limiter.allow(source)) continue;
            {
                std::string op, device, err, request_id;
                std::string response;
                if (!decode_request_impl(std::string_view(buf, static_cast<std::size_t>(n)),
                                         &op, &device, &err, &request_id)) {
                    response = encode_error_impl(-1, err, request_id);
                } else {
                    /* provider 在锁外调用 (实现方可能拿自己的锁), 锁内只拷函数对象 */
                    std::function<device_info()> fn;
                    std::function<std::string()> raw_fn;
                    {
                        std::lock_guard<std::mutex> g(impl_->provider_mtx);
                        fn = impl_->provider;
                        raw_fn = impl_->raw_provider;
                    }
                    if (raw_fn != nullptr) {
                        /* 整份 JSON 直出: data 原样使用 provider 文本, 不补/不重排字段;
                         * 只用可选的 "device" 字段做前缀过滤 (没有 = 匹配所有)。 */
                        const std::string raw = raw_fn();
                        bool valid = false;
                        bool matched = false;
                        if (raw.find('\0') == std::string::npos) {
                            std::lock_guard<std::mutex> g(codec_mutex());
                            cJSON* root = cJSON_ParseWithOpts(raw.c_str(), nullptr, 1);
                            if (root != nullptr && cJSON_IsObject(root)) {
                                valid = true;
                                const cJSON* d = cJSON_GetObjectItemCaseSensitive(root, "device");
                                if (cJSON_IsString(d) && d->valuestring != nullptr) {
                                    matched = device_matches(d->valuestring, device);
                                } else {
                                    matched = true;
                                }
                            }
                            cJSON_Delete(root);
                        }
                        if (!valid) {
                            response = encode_error_impl(-1, "device data is not a JSON object", request_id);
                        } else if (matched) {
                            ::xiya::json::Writer w(kMaxJson + 1u);
                            w.object_begin()
                                .field_bool("status", true)
                                .field_int64("code", 0);
                            if (!request_id.empty()) w.field_string("request_id", request_id.c_str());
                            w.field_raw_trusted("data", raw.c_str()).object_end();
                            const auto out = w.finish();
                            if (out && out->size() <= kMaxJson) {
                                response = std::move(*out);
                            } else {
                                response = encode_error_impl(
                                    -1,
                                    w.code() == XJSON_ERR_LIMIT ? "device data too large"
                                                                : "device data encoding failed",
                                    request_id);
                            }
                        }
                    } else {
                        const device_info live = fn != nullptr ? fn() : impl_->info;
                        if (device_matches(live.device, device))
                            response = encode_response_impl(live, request_id);
                    }
                }
                if (!response.empty()) {
                    sendto(impl_->fd, response.data(), response.size(), 0,
                           reinterpret_cast<struct sockaddr*>(&from), fromlen);
                }
            }
        }
    });
    return true;
}

std::uint16_t discovery_server::port() const noexcept {
    return impl_ != nullptr ? impl_->port : 0;
}

bool discovery_server::set_rate_limit(rate_limit_config config) noexcept {
    return impl_ != nullptr && impl_->limiter.configure(config);
}

bool discovery_server::set_source_networks(const std::vector<std::string>& cidr_networks) {
    if (impl_ == nullptr) return false;
    try {
        std::vector<ipv4_network> parsed;
        parsed.reserve(cidr_networks.size());
        for (const auto& text : cidr_networks) {
            ipv4_network network{};
            if (!parse_cidr(text, &network)) return false;
            parsed.push_back(network);
        }
        std::lock_guard<std::mutex> lock(impl_->source_mtx);
        impl_->configured_networks = std::move(parsed);
        return true;
    } catch (...) {
        return false;
    }
}

void discovery_server::set_info_provider(std::function<device_info()> provider) {
    if (impl_ == nullptr) return;
    std::lock_guard<std::mutex> g(impl_->provider_mtx);
    impl_->provider = std::move(provider);
}

void discovery_server::set_raw_info_provider(std::function<std::string()> provider) {
    if (impl_ == nullptr) return;
    std::lock_guard<std::mutex> g(impl_->provider_mtx);
    impl_->raw_provider = std::move(provider);
}

void discovery_server::stop() {
    if (impl_ == nullptr) return;
    impl_->running.store(false);
    if (impl_->thread.joinable()) impl_->thread.join();
    if (impl_->fd >= 0) {
        close(impl_->fd);
        impl_->fd = -1;
    }
}

}  // namespace xiya::biz::xiya::discovery
