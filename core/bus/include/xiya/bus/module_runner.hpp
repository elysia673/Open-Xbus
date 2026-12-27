#pragma once

#include <xiya/bus/module_service.hpp>
#include <functional>

namespace xiya::bus {

// POSIX 独立进程入口。主线程调用，运行期间独占 SIGINT、SIGTERM、SIGPIPE。
// service 由调用方持有，必须是尚未打开的本地端点。返回前完成 close。
// 退出码 0 正常停止或帮助，1 启动或连接失败，2 参数错误或地址已占用。
class ModuleRunner {
public:
    static int run(ModuleService& service, int argc, char* argv[]);
    // 可选的非阻塞观察回调，在主线程就绪后定期调用，停止前结束。
    static int run(ModuleService& service, int argc, char* argv[], const std::function<void()>& observe);
};

} // namespace xiya::bus
