#pragma once

#include <xiya/bus/module_service.hpp>

#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <vector>

namespace xiya::bus::access { class gateway; }
struct xbus_broker;

namespace xiya::biz::xiya {

using module_options = std::map<std::string, std::string>;

class ModuleMonitor;

struct ModuleHealth {
    enum class Level { Unknown, Healthy, Degraded, Paused };
    Level level = Level::Unknown;
    std::string phase;
    std::string error;
};

enum class OnUnhealthy { Report, Restart };

// 已合并的独立进程监督策略。时间均为毫秒。
struct ProcessPolicy {
    int startup_timeout_ms = 5000;
    int shutdown_timeout_ms = 1000;
    struct Restart {
        bool enabled = true;
        int max_attempts = 4;
        int window_ms = 60000;
        std::vector<int> backoff_ms{250, 500, 1000, 2000};
    } restart{};
    std::string module_dir{}; // 为空时使用 XUP2 当前槽或出厂程序目录
};

struct ProcessStatus {
    enum class Phase { Stopped, Starting, Running, Backoff, Failed, Recovering };
    Phase phase = Phase::Stopped;
    int pid = 0;
    std::uint64_t starts = 0;
    std::int64_t started_at_ms = 0;
    std::int64_t uptime_ms = 0;
    std::int64_t retry_in_ms = 0;
    std::string last_error;
    OnUnhealthy on_unhealthy = OnUnhealthy::Report;
    // 与 pid / starts 同一代的采样。独立 SDK 程序可以不提供。
    bool sampled = false;
    bool has_probe = false;
    ::xiya::bus::Module::Activity activity{};
    ModuleHealth health{};
    ProcessPolicy control{};
};

// 宿主装配扩展。独立模块使用公共 ModuleService 即可。
class Module : public ::xiya::bus::ModuleService {
public:
    virtual void configure(const module_options &options, std::string *error = nullptr) {
        (void)options;
        if (error != nullptr) error->clear();
    }
    /* 框架在 open 之前注入本进程 broker; 需要活注册表/实际端口的模块覆写 (如 device) */
    virtual void attach_broker(struct xbus_broker *broker) { (void)broker; }
    // 仅读取已有的业务状态，不发 RPC 或阻塞等待业务工作。
    virtual ModuleHealth health() const { return {}; }
    virtual void attach_monitor(const ModuleMonitor*) {}
    virtual void attach_gateway(const ::xiya::bus::access::gateway*) {}
    // Join and WebUI complete their own open() without a local bus endpoint.
    virtual std::optional<ProcessStatus> process_status() const { return std::nullopt; }
    virtual bool endpoint_ready() const noexcept {
        return endpoint_state().value_or(State::Ready) == State::Ready;
    }

protected:
    template <std::size_t N>
    static void bind_native(Endpoint &bus, const char *const (&ops)[N],
                            int (*handler)(xbus_request *), void *user) {
        for (const char *op : ops) {
            bus.on_native(op, [handler, user](Request &request) {
                auto *r = request.raw();
                r->user = user;
                return handler(r);
            });
        }
    }

private:
    friend class ModuleManager;
    // 管理器只提交本轮探测对应的恢复请求。由监督线程负责回收和重启。
    virtual void recover_unresponsive(std::uint64_t /*generation*/) {}
};

// 模块工厂: 按配置创建一个未打开的 Module 实例。
// 失败返回 nullptr 并写 error; 不允许在工厂里 open/连接总线。
using module_factory = std::unique_ptr<Module> (*)(const module_options &options,
                                                    std::string *error);

struct module_descriptor {
    std::string name;
    // 仅进程外运行时可省略工厂，必须提供 process_binary。
    module_factory factory = nullptr;
    // 仅注入本模块声明的进程级选项，模块自身的 options 仍由 configure 严格校验。
    std::vector<std::string> runtime_keys{};
    // 必须先启动的模块，按目录注册名引用。禁用的依赖不会被自动启用。
    std::vector<std::string> dependencies{};
    // 空值表示仅支持进程内。可执行文件名由目录固定，不从 JSON 读取。
    std::string process_binary{};
    // 只在静态目录中声明无副作用的业务探测。隐式 state 由 Broker 回答，不能检测 handler。
    struct Probe {
        std::string op;
        std::string body = "{}";
    } probe{};
    // 共用进程入口也可以只接受空配置（例如 RTC）。
    bool accepts_process_options = false;
};

} // namespace xiya::biz::xiya
