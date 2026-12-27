#include <xiya/biz/xiya/device.hpp>
#include "device_info.hpp"

#include <xiya/bus/bus.hpp>
#include <xiya/biz/xiya/versioned_ops.hpp>

#include <cJSON.h>

#include <cctype>
#include <fstream>
#include <iomanip>
#include <iterator>
#include <limits>
#include <locale>
#include <mutex>
#include <sstream>
#include <utility>
#include <sys/statvfs.h>

namespace xiya::biz::xiya {
namespace {

constexpr std::size_t kMaxDeviceFileBytes = 60 * 1024;

discovery::device_info make_info(const Device::config& cfg) {
    discovery::device_info info;
    info.device = cfg.device;
    info.version = cfg.version;
    info.port = cfg.http_port;
    info.modules = cfg.modules;
    info.capabilities = cfg.capabilities;
    info.ips = discovery::local_ipv4_addresses();
    return info;
}

/* 总线封闭 ops 表: 顺序即 method_id (read=1, execute.info=2)。
 * read 等价旧的 systeminfo/info/read (同一个 on_info); 旧名不再识别。
 * 版本只走 body.v; 同一 op 的多个版本不膨胀 ops 表。 */
const char* const kDeviceOps[] = {"read", "execute.info"};

using device_info_detail::usage_stats;

bool scale_pages(std::uint64_t pages, std::uint64_t page_bytes, std::uint64_t* out) {
    if (out == nullptr || (pages != 0 && page_bytes > std::numeric_limits<std::uint64_t>::max() / pages))
        return false;
    *out = pages * page_bytes;
    return true;
}

#if defined(__linux__)
bool memory_usage(usage_stats* out) {
    std::ifstream input("/proc/meminfo");
    std::uint64_t total_kb = 0;
    std::uint64_t available_kb = 0;
    bool have_total = false;
    bool have_available = false;
    std::string line;
    while (std::getline(input, line)) {
        std::istringstream fields(line);
        std::string key;
        std::string unit;
        std::uint64_t value = 0;
        if (!(fields >> key >> value >> unit)) continue;
        if (key == "MemTotal:") {
            total_kb = value;
            have_total = unit == "kB";
        } else if (key == "MemAvailable:") {
            available_kb = value;
            have_available = unit == "kB";
        }
        if (have_total && have_available) break;
    }
    if (!have_total || !have_available || total_kb == 0 || available_kb > total_kb) return false;
    return scale_pages(total_kb, 1024, &out->total) &&
           scale_pages(total_kb - available_kb, 1024, &out->used);
}
#else
bool memory_usage(usage_stats*) {
    return false;
}
#endif

bool disk_usage(usage_stats* out) {
    struct statvfs info {};
    if (statvfs("/", &info) != 0 || info.f_blocks == 0 || info.f_bfree > info.f_blocks) return false;
    const std::uint64_t block_size = info.f_frsize != 0 ? info.f_frsize : info.f_bsize;
    return scale_pages(info.f_blocks, block_size, &out->total) &&
           scale_pages(info.f_blocks - info.f_bfree, block_size, &out->used);
}

double usage_percent(const usage_stats& stats) {
    return stats.total == 0 ? 0.0
                            : 100.0 * static_cast<double>(stats.used) / static_cast<double>(stats.total);
}

std::string usage_display(const usage_stats& stats) {
    std::ostringstream out;
    out.imbue(std::locale::classic());
    out << std::fixed;
    auto write_size = [&](std::uint64_t bytes) {
        static constexpr const char* units[] = {"B", "KiB", "MiB", "GiB", "TiB", "PiB", "EiB"};
        double value = static_cast<double>(bytes);
        std::size_t unit = 0;
        while (value >= 1024 && unit + 1 < std::size(units)) {
            value /= 1024;
            ++unit;
        }
        out << std::setprecision(unit == 0 ? 0 : 2) << value << ' ' << units[unit];
    };
    write_size(stats.used);
    out << " / ";
    write_size(stats.total);
    out << " (" << std::setprecision(1) << usage_percent(stats) << "%)";
    return out.str();
}

std::string read_os_version() {
    // 容器可只读挂载宿主机的 os-release，未挂载时读取当前系统。
    for (const char* path : {"/run/host/os-release", "/etc/os-release", "/usr/lib/os-release"}) {
        std::ifstream input(path);
        if (!input) continue;
        auto name = device_info_detail::os_release_name(input);
        if (!name.empty()) return name;
    }
    return "Linux";
}

std::string trim_copy(const std::string& text) {
    std::size_t begin = 0;
    std::size_t end = text.size();
    while (begin < end && std::isspace(static_cast<unsigned char>(text[begin])) != 0) ++begin;
    while (end > begin && std::isspace(static_cast<unsigned char>(text[end - 1])) != 0) --end;
    return text.substr(begin, end - begin);
}

bool parse_u16(const std::string& text, std::uint16_t* out) {
    if (out == nullptr || text.empty()) return false;
    unsigned long value = 0;
    for (char c : text) {
        if (c < '0' || c > '9') return false;
        value = value * 10ul + static_cast<unsigned long>(c - '0');
        if (value > 65535ul) return false;
    }
    *out = static_cast<std::uint16_t>(value);
    return true;
}

/* options.discovery: JSON 布尔经 module_config 的 option_text 变成 "true"/"false",
 * 手写配置也常直接写成字符串, 两种都收。大小写不敏感; 其它值一律拒 —— 不猜意图,
 * 免得 "off"/"0"/"" 这类写法被静默当成 true 而以为关掉了。 */
bool parse_bool(const std::string& text, bool* out) {
    if (out == nullptr) return false;
    std::string lower;
    lower.reserve(text.size());
    for (char c : text) {
        lower.push_back(static_cast<char>(std::tolower(static_cast<unsigned char>(c))));
    }
    if (lower == "true") {
        *out = true;
        return true;
    }
    if (lower == "false") {
        *out = false;
        return true;
    }
    return false;
}

bool valid_module_name(const std::string& name) {
    if (name.empty() || name.size() > 63) return false;
    for (unsigned char c : name) {
        if (c <= 0x20 || c == 0x7f || c == '.') return false;
    }
    return true;
}

void set_error(std::string* error, std::string text) {
    if (error != nullptr) *error = std::move(text);
}

/* 读整份文件文本; 上限 kMaxDeviceFileBytes (要能塞进 UDP 单包) */
bool read_text_file(const std::string& path, std::string* text, std::string* error) {
    if (text == nullptr) {
        set_error(error, "out is null");
        return false;
    }
    text->clear();
    std::ifstream in(path, std::ios::binary);
    if (!in) {
        set_error(error, "cannot open device file: " + path);
        return false;
    }
    char buf[4096];
    while (true) {
        in.read(buf, sizeof(buf));
        const std::streamsize n = in.gcount();
        if (n <= 0) break;
        text->append(buf, static_cast<std::size_t>(n));
        if (text->size() > kMaxDeviceFileBytes) {
            text->clear();
            set_error(error, "device file too large (>60K): " + path);
            return false;
        }
    }
    if (text->empty()) {
        set_error(error, "device file is empty: " + path);
        return false;
    }
    return true;
}

/* 必须是合法 JSON 对象 (不检查任何业务字段) */
bool valid_json_object(const std::string& text, const std::string& path, std::string* error) {
    cJSON* root = cJSON_ParseWithLength(text.data(), text.size());
    if (root == nullptr) {
        set_error(error, "invalid JSON in device file: " + path);
        return false;
    }
    if (!cJSON_IsObject(root)) {
        cJSON_Delete(root);
        set_error(error, "device file must be a JSON object: " + path);
        return false;
    }
    cJSON_Delete(root);
    return true;
}

std::string json_string_field(const cJSON* root, const char* key) {
    const cJSON* item = cJSON_GetObjectItemCaseSensitive(root, key);
    return cJSON_IsString(item) && item->valuestring != nullptr ? item->valuestring : "";
}

std::vector<std::string> json_string_array(const cJSON* root, const char* key) {
    std::vector<std::string> out;
    const cJSON* array = cJSON_GetObjectItemCaseSensitive(root, key);
    if (!cJSON_IsArray(array)) return out;
    const cJSON* item = nullptr;
    cJSON_ArrayForEach(item, array) {
        if (cJSON_IsString(item) && item->valuestring != nullptr) {
            out.emplace_back(item->valuestring);
        }
    }
    return out;
}

struct runtime_ports {
    std::uint16_t http{0};
    std::uint16_t udp{0};
    std::uint16_t tcp{0};
};

runtime_ports broker_ports(xbus_broker* b) {
    runtime_ports ports;
    if (b == nullptr) return ports;
    auto take = [](int value) -> std::uint16_t {
        return (value > 0 && value <= 65535) ? static_cast<std::uint16_t>(value) : 0;
    };
    ports.tcp = 0; /* TCP deleted, MQTT via mosquitto */
    ports.udp = take(xbus_broker_udp_port(b));
    ports.http = take(xbus_broker_http_port(b));
    return ports;
}

void live_modules(xbus_broker* bus_b, std::vector<std::string>* out) {
    out->clear();
    if (bus_b == nullptr) return;
    char names[64][65];
    const int n = xbus_broker_modules(bus_b, &names[0][0], sizeof(names[0]), 64);
    for (int i = 0; i < n; ++i) out->emplace_back(&names[i][0]);
}

void replace_string_array(cJSON* root, const char* key, const std::vector<std::string>& values) {
    cJSON_DeleteItemFromObjectCaseSensitive(root, key);
    cJSON* array = cJSON_AddArrayToObject(root, key);
    if (array == nullptr) return;
    for (const std::string& value : values) {
        cJSON_AddItemToArray(array, cJSON_CreateString(value.c_str()));
    }
}

}  // namespace

std::string device_info_detail::os_release_name(std::istream& input) {
    std::string name, version, line;
    while (std::getline(input, line)) {
        const auto sep = line.find('=');
        if (sep == std::string::npos) continue;
        const auto key = trim_copy(line.substr(0, sep));
        if (key != "PRETTY_NAME" && key != "NAME" && key != "VERSION_ID") continue;
        auto value = trim_copy(line.substr(sep + 1));
        if (value.empty()) continue;
        if (value.front() == '"' || value.front() == '\'') {
            const char quote = value.front();
            std::istringstream field(value);
            if (!(field >> std::quoted(value, quote, quote == '"' ? '\\' : '\0')) || value.empty())
                continue;
        }
        if (key == "PRETTY_NAME") return value;
        if (key == "NAME") name = value;
        if (key == "VERSION_ID") version = value;
    }
    return name.empty() || version.empty() ? name : name + " " + version;
}

bool device_info_detail::add_info(cJSON* root, const utsname& system, const std::string& os_version,
                                  const usage_stats& memory, const usage_stats& disk) {
    return cJSON_AddStringToObject(root, "hostname", system.nodename) &&
           cJSON_AddStringToObject(root, "os_version", os_version.c_str()) &&
           cJSON_AddStringToObject(root, "kernel_version", system.release) &&
           cJSON_AddStringToObject(root, "architecture", system.machine) &&
           cJSON_AddStringToObject(root, "memory_display", usage_display(memory).c_str()) &&
           cJSON_AddStringToObject(root, "disk_display", usage_display(disk).c_str()) &&
           cJSON_AddNumberToObject(root, "memory_percent", usage_percent(memory)) &&
           cJSON_AddNumberToObject(root, "memory_used_bytes", static_cast<double>(memory.used)) &&
           cJSON_AddNumberToObject(root, "memory_total_bytes", static_cast<double>(memory.total)) &&
           cJSON_AddNumberToObject(root, "disk_percent", usage_percent(disk)) &&
           cJSON_AddNumberToObject(root, "disk_used_bytes", static_cast<double>(disk.used)) &&
           cJSON_AddNumberToObject(root, "disk_total_bytes", static_cast<double>(disk.total));
}

struct Device::impl {
    mutable std::mutex mutex;
    Device::config cfg;                   /* 手工模式配置 (文件模式只用到 udp_port) */
    std::string module_name{"device"};    /* 总线地址 */
    std::string file;                     /* 模块模式: 设备数据文件 (空 = 手工模式) */
    xbus_broker* broker{nullptr};         /* Module::attach_broker 注入 */
    std::unique_ptr<discovery::discovery_server> server;
    bool running{false};
    xbus_broker* bus_b{nullptr};          /* 仅用于 info()/合并读活注册表 */
    /* 文件快照 (每回复重读; 失败回退最近一次成功内容) */
    mutable std::string last_file_text;
    mutable std::string last_file_error;
};

Device::Device() : impl_(new impl()) {}
Device::Device(config cfg) : impl_(new impl()) { impl_->cfg = std::move(cfg); }
Device::~Device() { stop(); }

// ---------------------------------------------------------------- 文件读取

bool Device::reload_file(std::string* text) const {
    if (text == nullptr || impl_ == nullptr) return false;
    std::string file;
    std::string cached;
    {
        std::lock_guard<std::mutex> lock(impl_->mutex);
        file = impl_->file;
        cached = impl_->last_file_text;
    }
    if (file.empty()) {  /* 手工模式: 没有文件 */
        *text = cached;
        return !cached.empty();
    }

    std::string fresh;
    std::string error;
    bool ok = read_text_file(file, &fresh, &error) && valid_json_object(fresh, file, &error);
    if (ok) {
        std::lock_guard<std::mutex> lock(impl_->mutex);
        impl_->last_file_text = fresh;
        impl_->last_file_error.clear();
        *text = std::move(fresh);
        return true;
    }
    {
        std::lock_guard<std::mutex> lock(impl_->mutex);
        impl_->last_file_error = error;
    }
    if (!cached.empty()) {  /* 运行中文件坏了/被删: 回退最近一次成功内容 */
        *text = std::move(cached);
        return true;
    }
    return false;
}

// ---------------------------------------------------------------- Module 契约

const char* Device::name() const {
    if (impl_ == nullptr) return "device";
    return impl_->module_name.c_str();
}

void Device::configure(const module_options& options, std::string* error) {
    if (impl_ == nullptr) {
        set_error(error, "device: 实例未初始化");
        return;
    }

    std::string next_file;
    std::string next_module_name = "device";
    std::uint16_t next_udp_port = discovery::kDefaultPort;
    bool next_discovery = true;
    std::string err;

    auto opt = [&options](const char* key) -> const std::string* {
        auto it = options.find(key);
        return it == options.end() ? nullptr : &it->second;
    };

    if (const std::string* text = opt("file"); text != nullptr) next_file = trim_copy(*text);
    if (next_file.empty()) err = "device: options.file 不能为空 (模块模式必须配设备数据文件)";

    if (err.empty()) {
        if (const std::string* text = opt("module_name"); text != nullptr) {
            const std::string value = trim_copy(*text);
            if (!value.empty()) {
                if (!valid_module_name(value)) {
                    err = "device: options.module_name 非法 (不能为空/含 '.'/超过 63 字节)";
                } else {
                    next_module_name = value;
                }
            }
        }
    }
    if (err.empty()) {
        if (const std::string* text = opt("udp_port"); text != nullptr) {
            if (!parse_u16(trim_copy(*text), &next_udp_port)) {
                err = "device: options.udp_port 必须是 0..65535 的整数";
            }
        }
    }
    if (err.empty()) {
        if (const std::string* text = opt("discovery"); text != nullptr) {
            if (!parse_bool(trim_copy(*text), &next_discovery)) {
                err = "device: options.discovery 必须是 true 或 false";
            }
        }
    }

    /* 启动时读一次: 不可读/非 JSON 对象 -> 装载失败 (fail fast) */
    std::string initial;
    if (err.empty()) {
        std::string read_error;
        if (!read_text_file(next_file, &initial, &read_error) ||
            !valid_json_object(initial, next_file, &read_error)) {
            err = "device: options.file 读取失败: " + read_error;
        }
    }

    if (err.empty()) {
        std::lock_guard<std::mutex> lock(impl_->mutex);
        if (impl_->running || active()) {
            err = "device: 已启动, 不能修改配置";
        } else {
            impl_->file = std::move(next_file);
            impl_->module_name = std::move(next_module_name);
            impl_->cfg.udp_port = next_udp_port;
            impl_->cfg.discovery_enabled = next_discovery;
            impl_->cfg.device.clear();       /* 模块模式不读手工字段 */
            impl_->cfg.version.clear();
            impl_->cfg.capabilities.clear();
            impl_->last_file_text = std::move(initial);
            impl_->last_file_error.clear();
        }
    }

    if (!err.empty()) {
        set_error(error, std::move(err));
        return;
    }
    if (error != nullptr) error->clear();
}

void Device::attach_broker(struct xbus_broker* broker) {
    if (impl_ == nullptr) return;
    std::lock_guard<std::mutex> lock(impl_->mutex);
    impl_->broker = broker;
}

void Device::on_start(const std::string&) {
    xbus_broker* broker;
    {
        std::lock_guard<std::mutex> lock(impl_->mutex);
        // 手工 attach_to_bus 只装配总线面，UDP 服务由调用方单独 start。
        if (impl_->bus_b) return;
        broker = impl_->broker;
        if (!broker || (impl_->file.empty() && impl_->cfg.device.empty()))
            throw ::xiya::bus::error(XBUS_ERR_INVALID_ARG);
        impl_->bus_b = broker;
    }
    const int http_port = xbus_broker_http_port(broker);
    if (http_port > 0 && http_port <= 65535) {
        std::lock_guard<std::mutex> lock(impl_->mutex);
        impl_->cfg.http_port = static_cast<std::uint16_t>(http_port);
    }
    if (!start()) throw ::xiya::bus::error(XBUS_ERR_INTERNAL);
}

void Device::close() noexcept { stop(); }

// ---------------------------------------------------------------- 两个面的数据

std::string Device::merged_json() const {
    if (impl_ == nullptr) return "{}";
    bool file_mode = false;
    std::uint16_t discovery_port = 0;
    xbus_broker* bus_b = nullptr;
    {
        std::lock_guard<std::mutex> lock(impl_->mutex);
        file_mode = !impl_->file.empty();
        if (impl_->server) discovery_port = impl_->server->port();
        bus_b = impl_->bus_b;
    }
    if (!file_mode) return discovery::encode_info(udp_info());  /* 手工模式 */

    std::string text;
    if (!reload_file(&text)) return discovery::encode_info(udp_info());
    cJSON* root = cJSON_ParseWithLength(text.data(), text.size());
    if (root == nullptr || !cJSON_IsObject(root)) {
        cJSON_Delete(root);
        return discovery::encode_info(udp_info());
    }

    /* 运行时必要信息覆盖: 端口 / ips / modules (文件里写了也以运行时为准) */
    const runtime_ports ports = broker_ports(bus_b);
    cJSON_DeleteItemFromObjectCaseSensitive(root, "port");
    cJSON_AddNumberToObject(root, "port", ports.http);         /* 兼容旧字段 */
    cJSON_DeleteItemFromObjectCaseSensitive(root, "http_port");
    cJSON_AddNumberToObject(root, "http_port", ports.http);
    cJSON_DeleteItemFromObjectCaseSensitive(root, "udp_port");
    cJSON_AddNumberToObject(root, "udp_port", ports.udp);
    cJSON_DeleteItemFromObjectCaseSensitive(root, "tcp_port");
    cJSON_AddNumberToObject(root, "tcp_port", ports.tcp);
    cJSON_DeleteItemFromObjectCaseSensitive(root, "discovery_port");
    cJSON_AddNumberToObject(root, "discovery_port", discovery_port);
    replace_string_array(root, "ips", discovery::local_ipv4_addresses());
    std::vector<std::string> modules;
    live_modules(bus_b, &modules);
    replace_string_array(root, "modules", modules);

    char* printed = cJSON_PrintUnformatted(root);
    std::string out = printed != nullptr ? printed : "";
    cJSON_free(printed);
    cJSON_Delete(root);
    return out.empty() ? discovery::encode_info(udp_info()) : out;
}

discovery::device_info Device::udp_info() const {
    discovery::device_info out;
    if (impl_ == nullptr) return out;

    bool file_mode = false;
    xbus_broker* bus_b = nullptr;
    {
        std::lock_guard<std::mutex> lock(impl_->mutex);
        file_mode = !impl_->file.empty();
        bus_b = impl_->bus_b;
    }
    if (!file_mode) {  /* 手工模式: 旧行为 */
        {
            std::lock_guard<std::mutex> lock(impl_->mutex);
            out = make_info(impl_->cfg);
        }
        if (bus_b != nullptr) {
            live_modules(bus_b, &out.modules);
        }
        return out;
    }

    /* 文件模式: 从合并数据里取固定 schema 字段; 缺就是空 (无 config 兜底) */
    std::string text;
    if (!reload_file(&text)) return out;
    cJSON* root = cJSON_ParseWithLength(text.data(), text.size());
    if (root == nullptr || !cJSON_IsObject(root)) {
        cJSON_Delete(root);
        return out;
    }
    out.device = json_string_field(root, "device");
    out.version = json_string_field(root, "version");
    out.capabilities = json_string_array(root, "capabilities");
    cJSON_Delete(root);

    out.port = broker_ports(bus_b).http;   /* 每次应答取真实 HTTP 端口 */
    out.ips = discovery::local_ipv4_addresses();
    live_modules(bus_b, &out.modules);
    return out;
}

// ---------------------------------------------------------------- 总线 handler

int Device::on_request(xbus_request* r) {
    static constexpr versioned_handler kHandlers[] = {
        {"read", 1, &Device::on_info},
        {"execute.info", 1, &Device::on_execute_info},
    };
    return dispatch_versioned(r, kHandlers, sizeof(kHandlers) / sizeof(kHandlers[0]));
}

int Device::on_info(xbus_request* r) {
    auto* self = static_cast<Device*>(r->user);
    if (self == nullptr) {
        xbus_request_fail(r, XBUS_ERR_UNAVAILABLE);
        return 0;
    }
    const std::string body = self->merged_json();
    if (body.empty()) {
        xbus_request_fail(r, XBUS_ERR_INTERNAL);
        return 0;
    }
    if (xbus_request_set_body(r, body.c_str()) != XBUS_OK) {
        xbus_request_fail(r, XBUS_ERR_TOO_LARGE);
    }
    return 0;
}

int Device::on_execute_info(xbus_request* r) {
    struct utsname system {};
    usage_stats memory{};
    usage_stats disk{};
    if (!memory_usage(&memory) || !disk_usage(&disk) || uname(&system) != 0) {
        xbus_request_fail(r, XBUS_ERR_UNAVAILABLE);
        return 0;
    }
    cJSON* root = cJSON_CreateObject();
    if (root == nullptr || !device_info_detail::add_info(root, system, read_os_version(), memory, disk)) {
        cJSON_Delete(root);
        xbus_request_fail(r, XBUS_ERR_INTERNAL);
        return 0;
    }
    char* text = cJSON_PrintUnformatted(root);
    cJSON_Delete(root);
    if (text == nullptr) {
        xbus_request_fail(r, XBUS_ERR_INTERNAL);
        return 0;
    }
    const xbus_code rc = xbus_request_set_body(r, text);
    cJSON_free(text);
    if (rc != XBUS_OK) xbus_request_fail(r, rc);
    return 0;
}

// ---------------------------------------------------------------- 生命周期

bool Device::start() {
    if (impl_ == nullptr) return false;
    std::uint16_t udp_port = 0;
    bool discovery_enabled = true;
    {
        std::lock_guard<std::mutex> lock(impl_->mutex);
        if (impl_->running) return true;
        if (impl_->file.empty() && impl_->cfg.device.empty()) return false;
        udp_port = impl_->cfg.udp_port;
        discovery_enabled = impl_->cfg.discovery_enabled;
    }
    if (!discovery_enabled) {
        /* discovery 关掉: 不建 UDP 服务端, 一个端口都不 bind。总线面照常 ——
         * running 仍要置位, 否则 configure 会以为还没启动而允许改配置,
         * 且 merged_json 里 discovery_port 天然报 0 (没有 server)。 */
        std::lock_guard<std::mutex> lock(impl_->mutex);
        impl_->running = true;
        return true;
    }
    const discovery::device_info initial = udp_info();
    auto server = std::make_unique<discovery::discovery_server>(initial, udp_port);
    /* UDP 应答走活 provider: 每次应答重新读文件 + 活注册表 */
    /* UDP 面也直接回合并后的整份 JSON (文件字段 + 运行时端口/ips/modules) */
    server->set_raw_info_provider([this] { return merged_json(); });
    if (!server->start()) return false;
    std::lock_guard<std::mutex> lock(impl_->mutex);
    impl_->server = std::move(server);
    impl_->running = true;
    return true;
}

void Device::stop() noexcept {
    if (active()) Module::close();
    else stop_discovery(); // 手工 start 也可以不接总线
}

void Device::on_stop() noexcept { stop_discovery(); }

void Device::stop_discovery() noexcept {
    std::unique_ptr<discovery::discovery_server> srv;
    {
        std::lock_guard<std::mutex> lock(impl_->mutex);
        srv = std::move(impl_->server);
        impl_->running = false;
        impl_->bus_b = nullptr;
    }
    if (srv) {
        srv->set_info_provider(nullptr);
        srv->set_raw_info_provider(nullptr);
        srv->stop();
    }
}

void Device::on_bind(Endpoint &bus) {
    bind_native(bus, kDeviceOps, &Device::on_request, this);
}

bool Device::attach_to_bus(xbus_broker* b, const char* socket_path, const char* module_name) {
    if (!impl_ || !b || !socket_path || !*socket_path) return false;
    {
        std::lock_guard<std::mutex> lock(impl_->mutex);
        if (impl_->bus_b) return false;
        impl_->bus_b = b;
    }
    try {
        open_bus(module_name && *module_name ? module_name : "device", socket_path);
        return true;
    } catch (...) {
        std::lock_guard<std::mutex> lock(impl_->mutex);
        impl_->bus_b = nullptr;
        return false;
    }
}

std::uint32_t Device::bus_module_id() const noexcept { return module_id(); }
bool Device::attached_to_bus() const noexcept { return valid(); }

bool Device::running() const noexcept {
    if (!impl_) return false;
    std::lock_guard<std::mutex> lock(impl_->mutex);
    return impl_->running;
}

std::uint16_t Device::udp_port() const noexcept {
    if (impl_ == nullptr) return 0;
    std::lock_guard<std::mutex> lock(impl_->mutex);
    if (impl_->server) return impl_->server->port();
    /* discovery 关掉时没有端口可言, 报 0 而不是配置里那个被忽略的 udp_port */
    return impl_->cfg.discovery_enabled ? impl_->cfg.udp_port : 0;
}

bool Device::set_modules(std::vector<std::string> modules) {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    if (impl_->running) return false;
    impl_->cfg.modules = std::move(modules);
    return true;
}

bool Device::set_capabilities(std::vector<std::string> capabilities) {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    if (impl_->running) return false;
    impl_->cfg.capabilities = std::move(capabilities);
    return true;
}

bool Device::set_http_port(std::uint16_t port) {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    if (impl_->running) return false;
    impl_->cfg.http_port = port;
    return true;
}

bool Device::set_version(std::string version) {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    if (impl_->running) return false;
    impl_->cfg.version = std::move(version);
    return true;
}

discovery::device_info Device::info() const {
    if (impl_ == nullptr) return {};
    bool file_mode = false;
    {
        std::lock_guard<std::mutex> lock(impl_->mutex);
        file_mode = !impl_->file.empty();
    }
    if (file_mode) return udp_info();
    discovery::device_info info;
    {
        std::lock_guard<std::mutex> lock(impl_->mutex);
        info = make_info(impl_->cfg);
    }
    xbus_broker* bus_b = nullptr;
    {
        std::lock_guard<std::mutex> lock(impl_->mutex);
        bus_b = impl_->bus_b;
    }
    if (bus_b != nullptr) live_modules(bus_b, &info.modules);
    return info;
}

}  // namespace xiya::biz::xiya
