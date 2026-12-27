// runtime/xiya/include/xiya/biz/xiya/device.hpp — 设备身份 + UDP discovery 模块 (总线地址 "device")
//
// 数据来源分两类:
//   运行时必要信息 (模块自己保证, 不信文件): port(HTTP 实际端口) / ips(本机网卡) / modules(活注册表)
//   设备数据 (文件): 其余全部字段 (device/version/capabilities/location/data/...), 原样透传
//
// 模块模式 (推荐): modules.json 里
//   {"name":"device","enabled":true,
//    "options":{"file":"config/device.json","udp_port":"54001"}}
//   - file 必填; 启动读一次校验 (不可读/非 JSON 对象 -> 装载失败)
//   - 每次回复重读文件: 改文件下一次应答立即生效; 运行中坏文件回退最近一次成功内容
//   - 没有 config 兜底: 文件里没有的字段, 回复里就没有
//   - udp_port: 省略=54001, "0"=系统分配, "N"=固定端口
//   - discovery: 省略=true。设 false 则**不启动 UDP discovery 服务端**(不 bind 任何端口),
//     此时 udp_port 被忽略、合并 JSON 里的 discovery_port 报 0。
//     **只关 UDP 面**: 模块照常注册到总线, read/execute.info 可用。
//     例: {"options":{"file":"config/device.json","discovery":false}}
//
// 两种用法:
//   A. Module 契约: Xiya 装载时 create -> configure -> attach_broker -> open -> close
//   B. 手工/测试: Device(cfg) + start() + attach_to_bus() (不读文件, 行为同旧版)
//
// 两个面输出同一份数据:
//   总线 read 与 UDP discovery 应答的 data 都是
//   文件 JSON + 运行时必要信息(端口/ips/modules) 合并后的整份 JSON;
//   UDP discovery 信封仍是 {"status":true,"code":0,"data":<合并JSON>};
//   前缀过滤只用其中可选的 "device" 字段 (每次应答重读, 匹配也用活数据)
//
// 总线 ops = {"read","execute.info"} (method_id: read=1, execute.info=2);
// verbs = READ|EXECUTE; 旧名 systeminfo/info 已收敛到 read, 不再识别。
// op 版本只走 body.v (当前为 v1):
//   read v1 {"v":1} -> 合并后的完整 JSON (target 忽略)
//   execute.info v1 {"v":1} -> Linux: hostname、os_version、kernel_version、architecture，
//                              memory_display 和 disk_display 为已用 / 总量 (使用率)，
//                              保留内存与根文件系统的百分比、已用字节数、总字节数。
//                              其他平台: UNAVAILABLE
//   缺 v -> INVALID_ARG; 未注册版本 -> NOT_SUPPORTED
#pragma once

#include <xiya/biz/xiya/discovery.hpp>
#include <xiya/biz/xiya/module.hpp>

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

struct xbus_channel;
struct xbus_broker;
struct xbus_request;

namespace xiya::biz::xiya {

class Device : public Module {
public:
    // 手工模式配置 (测试 / xiya_rpc discovery serve 用); 模块模式只读 udp_port 与 discovery,
    // 其余字段不读 (设备数据一律来自 options.file)
    struct config {
        std::string device;
        std::string version{"1.0.0"};
        std::uint16_t http_port{0};
        std::uint16_t udp_port{discovery::kDefaultPort};
        std::vector<std::string> modules;
        std::vector<std::string> capabilities;
        // 对应 options.discovery (默认 true)。false = 不启动 UDP discovery 服务端
        // (总线面不受影响), 此时 udp_port 被忽略。
        // **追加在末尾**: 既有代码用位置聚合初始化 config{...}, 插中间会错位。
        // 名字不叫 discovery: 那会遮蔽同名 namespace, 让上面的 discovery::kDefaultPort 歧义。
        bool discovery_enabled{true};
    };

    Device();
    explicit Device(config cfg);
    ~Device() override;

    Device(const Device &) = delete;
    Device &operator=(const Device &) = delete;

    // ---------- Module 契约 (配置驱动用) ----------
    const char *name() const override;  // 总线地址: options.module_name, 默认 "device"
    // options: file(必填) / udp_port / discovery(true|false, 默认 true) / module_name; 其它键忽略
    void configure(const module_options &options, std::string *error = nullptr) override;
    void attach_broker(struct xbus_broker *broker) override;
    void close() noexcept override;               // 幂等

    // ---------- 手工/测试 API ----------
    bool start();
    void stop() noexcept;
    bool running() const noexcept;
    std::uint16_t udp_port() const noexcept;
    bool attach_to_bus(struct xbus_broker *b, const char *socket_path,
                       const char *module_name = "device");
    bool attached_to_bus() const noexcept;
    std::uint32_t bus_module_id() const noexcept;
    bool set_modules(std::vector<std::string> modules);
    bool set_capabilities(std::vector<std::string> capabilities);
    bool set_http_port(std::uint16_t port);
    bool set_version(std::string version);

    // 固定 schema 视图 (手工模式=config 组装; 文件模式=从合并数据取已知字段)
    discovery::device_info info() const;

private:
    void on_bind(Endpoint &bus) override;
    void on_start(const std::string &) override;
    void on_stop() noexcept override;
    void stop_discovery() noexcept;
    static int on_request(xbus_request *r);
    static int on_info(xbus_request *r);
    static int on_execute_info(xbus_request *r);

    // 总线面: 文件 JSON 为底, 运行时三件套覆盖; 手工模式=encode_info(info())
    std::string merged_json() const;
    // UDP 面: 固定 schema; 手工模式=info()
    discovery::device_info udp_info() const;
    // 每回复重读文件; 失败回退最近一次成功内容 (无成功过返回 false)
    bool reload_file(std::string *text) const;

    struct impl;
    std::unique_ptr<impl> impl_;
};

}  // namespace xiya::biz::xiya
