// modules/include/xiya/biz/xiya/discovery.hpp — 局域网发现协议（独立封装，不依赖总线）
//
// 两个操作 (UDP 信封 op 值域封闭为 {search, read}; 旧 systeminfo 已收敛为 read):
//   search : UDP 广播，按 device 前缀筛选，收集同网段所有命中设备
//   read   : UDP 单播到已知 IP，拿详细设备信息
//
// 请求:
//   {"op":"search","device":"ali"}      // device 为空 = 匹配所有
//   {"op":"read","device":"ali","request_id":"随机 ID"}
//
// 回复 (read 回显 request_id):
//   {"status":true,"code":0,"request_id":"随机 ID","data":{
//       "device":"alice","version":"1.0.0","port":8080,
//       "ips":["192.0.2.10"],
//       "modules":["clock","motor"],
//       "capabilities":["read","write","start","stop"]}}
//
// 匹配规则: responder.device 以 request.device 为前缀即命中 (大小写敏感)；
// request.device 为空则全命中。不命中不回复。单播 read 只接受来源 IP/端口及 request_id
// 均与请求匹配的回复；旧式无 request_id 的 read 回复不会被 search_client 接受。
#pragma once

#include <cstdint>
#include <functional>
#include <string>
#include <string_view>
#include <vector>

namespace xiya::biz::xiya::discovery {

// 统一服务端口: UDP discovery 与 TCP 业务面默认都用它
inline constexpr std::uint16_t kDefaultPort = 54001;

struct device_info {
    std::string device;
    std::string version;
    std::uint16_t port{0};              // 对外 HTTP/REST 端口; 0 = 未启用
    std::vector<std::string> ips;       // 本机 IPv4 列表
    std::vector<std::string> modules;
    std::vector<std::string> capabilities;
};

struct reply {
    std::string from;                   // UDP 源地址 (客户端填)
    device_info info;
};

// 本机非 0.0.0.0 的 IPv4 列表（含回环，按网卡顺序）
std::vector<std::string> local_ipv4_addresses();

// 前缀匹配: requested 为空 => true; 否则 configured 必须以 requested 开头
bool device_matches(const std::string& configured, const std::string& requested);

// 唯一对外查询接口: 必要参数 + &json，调用后 json 可直接打印
struct query {
    std::string nic;              // 网卡名, 空 = 所有广播网卡
    std::string op;               // "search" / "read"
    std::string device;           // search: 前缀; read: 前缀过滤(可空)
    std::string address;          // read: 目标 IP; search 忽略
    std::uint16_t port{kDefaultPort};
    int timeout_ms{2000};
};

// search: *json = 每台设备一行 {"device","address","port"} (port = HTTP)
// read:   *json = 单行完整 JSON
// 失败返回 false, error 带原因
bool query_json(const query& q, std::string* json, std::string* error = nullptr);

// ---------- JSON 编解码 ----------
std::string encode_request(const std::string& op, const std::string& device);
bool decode_request(std::string_view text, std::string* op, std::string* device, std::string* error);

std::string encode_response(const device_info& info);
// 只编 data 部分 (设备信息对象本身)。总线模块把它当 reply body 用,
// 使 UDP discovery 与总线/REST 读到的是同一份 info (单一事实来源)。
std::string encode_info(const device_info& info);
std::string encode_error(int code, const std::string& reason);
bool decode_response(std::string_view text, device_info* info, int* code, std::string* error);

// ---------- 客户端 ----------
class search_client {
public:
    explicit search_client(int timeout_ms = 2000);

    void set_port(std::uint16_t port) noexcept { port_ = port; }
    std::uint16_t port() const noexcept;
    void set_timeout(int ms) noexcept { timeout_ms_ = ms; }
    // 指定网卡名后只向该网卡的广播地址发送 (空 = 枚举所有网卡)
    void set_nic(const std::string& nic) { nic_ = nic; }
    const std::string& nic() const noexcept { return nic_; }

    // 广播 search；返回收包窗口内所有命中设备
    std::vector<reply> search(const std::string& device_prefix);

    // 单播 read 到指定 IP（C++ 方法名保留）；失败/不匹配抛 std::runtime_error
    device_info systeminfo(const std::string& ip, const std::string& device_prefix);

private:
    int timeout_ms_;
    std::uint16_t port_{kDefaultPort};
    std::string nic_;
};

// ---------- 服务端 ----------
// 每源与全局令牌桶；refill=0 表示只授予初始突发额度。超限数据报静默丢弃，不改 wire 协议。
struct rate_limit_config {
    std::uint32_t source_burst{16};
    std::uint32_t source_refill_per_second{8};
    std::uint32_t total_burst{64};
    std::uint32_t total_refill_per_second{16};
    std::uint32_t max_tracked_sources{256}; // 上限 1024，限制来源表内存与查找成本
};

class discovery_server {
public:
    discovery_server(device_info info, std::uint16_t udp_port = kDefaultPort);
    ~discovery_server();

    discovery_server(const discovery_server&) = delete;
    discovery_server& operator=(const discovery_server&) = delete;

    bool start();          // bind 0.0.0.0:udp_port; 失败返回 false
    void stop();
    std::uint16_t port() const noexcept;

    // 线程安全；重置令牌桶。非法配置返回 false 且保留原配置。
    bool set_rate_limit(rate_limit_config config) noexcept;
    // 显式允许的 IPv4 CIDR；空 = 自动采用本机接口/同子网规则。非法项返回 false 且不修改。
    // 这是网络边界而非认证；0.0.0.0/0 会显式重新允许任意来源。
    bool set_source_networks(const std::vector<std::string>& cidr_networks);

    // 活信息源: 服务端线程在每次应答前调用, 取代构造时的静态快照。
    // Device 用它把 info() 挂进广播/查询应答, REGISTER 后 discovery 立即反映。
    // 回调在服务端线程上跑, 实现方自备并发保护; 传空 = 回退静态快照。
    void set_info_provider(std::function<device_info()> provider);

    // 活数据源（原始 JSON 对象文本）: 非空时优先于 set_info_provider。
    // 回复的 data 原样使用该文本（不重排、不补字段）；服务端只读其中可选的 "device"
    // 字符串做前缀过滤（没有 device 字段 = 匹配所有）。文本必须是 JSON 对象，
    // 否则该次回协议错误；回调在服务端线程上跑，实现方自备并发保护。
    void set_raw_info_provider(std::function<std::string()> provider);

private:
    struct impl;
    impl* impl_;
};

}  // namespace xiya::biz::xiya::discovery
