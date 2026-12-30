# xbus

xbus 是面向 Linux 和 macOS 的本地消息总线。这个目录可以独立构建，包含 C Broker、C/C++ 客户端与模块 SDK、独立的 Go 和 Rust SDK，以及可运行的 Device 模块。保留原有的 `xiya` 头文件路径和命名空间。

## 快速开始

需要 CMake 3.20 或更高版本、C11、C++17 和 POSIX 线程。cJSON 随源码提供，默认构建不下载依赖。Go 和 Rust 工具链仅用于各自的 SDK。

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j 4
ctest --test-dir build --output-on-failure
```

在项目根目录打开两个终端。第一个终端在本地启动 Broker 和 Device，使用新建的私有目录存放 Unix 套接字。用 Ctrl+C 停止服务。

```sh
mkdir -p -m 700 build/run
./build/xbus-device build/run/device.sock config/device.json
```

第二个终端从同一目录发起请求。

```sh
./build/xbus-read build/run/device.sock
# Linux 还可查询系统信息
./build/xbus-read build/run/device.sock read.system
```

`read` 读取设备文件，并补充端口、IP 地址和已注册模块。示例文件中的设备名为 `demo-01`。两个操作均要求请求体包含版本，例如 `{"v":1}`。Linux 上的 `read.system` 返回主机、系统、内存和磁盘信息。

示例默认关闭 UDP 发现。添加 `--discover` 后，Device 在 UDP 54001 端口响应局域网发现请求。应答会包含设备文件中的自定义字段和本机信息。请使用专门用于公开展示的配置文件，避免放入凭据或内部数据。

## 升级说明

- C 接口 ABI 更新至 15，升级时请一并重新编译 Broker、客户端和模块。Unix 套接字握手协议仍为 v1。
- Device 的系统信息查询从 `execute.info` 改为 `read.system`，原有的 `read` 保持不变。
- Broker 支持按连接数选择 Reactor、按调用方限流、公平队列和高低水位背压。默认配置继续使用轮询和 FIFO。详见[调度与资源策略](docs/kernel-policy.md)。
- C++ 模块可用 `ModuleExecutor` 为不同模块分配独立队列并共享工作线程。调用 `set_probe_source` 后，指定来源的普通探测请求不计入业务回调次数，默认统计全部请求。
- [Go 和 Rust SDK](sdk/README.md) 支持模块互调、通知、双向流和[多路复用](sdk/mux.md)。可直接用上面的 Broker 运行两个 Echo 示例。

## 目录与接口

| 路径 | 内容 |
| --- | --- |
| [core/bus](core/bus) | Broker、注册与路由、位图寻址、同进程队列、共享内存环、帧传输、流式 RPC、异步取件和可选 Trace |
| [core/bus/src/kernel](core/bus/src/kernel) | 分片路由、Reactor 收件箱、计时、流控、请求配对和异步调度 |
| [core/json](core/json) | JSON 写入、编译模板和队列。按模块分配的预填缓存由总线 C++ 层管理 |
| [modules](modules) | Device、UDP 发现、版本分发和必要的模块接口 |
| [examples/device](examples/device) | 本地服务和读取客户端 |
| [examples/module_sdk](examples/module_sdk) | 使用已安装 SDK 的独立 Echo 工程 |
| [sdk/go](sdk/go) | Go 模块与客户端，使用标准库 |
| [sdk/rust](sdk/rust) | Rust 模块与客户端，使用 serde_json 和 libc |
| [tests](tests) | 回归测试和手动压测 |

保留 C 接入钩子。HTTP、MQTT 等协议网关、Web 控制台和产品级宿主均不在本目录内。Trace 提供事件订阅接口，持久化 Recorder 由使用者另行接入。

内核组件的职责、并发访问规则和对应测试见[内核模型](docs/kernel-models.md)。组件头文件仅供内部使用，外部工程继续使用安装后的 `xiya/bus` 公共头文件。

## 安装与集成

```sh
cmake --install build --prefix "$PWD/install"
cmake -S examples/module_sdk -B build-echo -DCMAKE_PREFIX_PATH="$PWD/install"
cmake --build build-echo
```

外部 CMake 工程可以按需选择目标。C API 链接 `xbus::xiya_bus`，C++ 客户端与模块链接 `xbus::xiya_bus_cpp`，嵌入 Device 时使用以下配置。

```cmake
find_package(xbus 2.4 CONFIG REQUIRED COMPONENTS Device)
target_link_libraries(my_app PRIVATE xbus::device)
```

需要共享线程池时，链接 `xbus::module_executor`，包含 `<xiya/biz/xiya/module_executor.hpp>`。在派生的 `ModuleService` 中调用 `set_executor(pool.make_queue({ModuleExecution::Mode::Shared, 1, 64}))`，然后再打开模块。这里的 `pool` 是 `xiya::biz::xiya::ModuleExecutor`，`ModuleExecution` 在同一命名空间下。关闭所有使用该池的模块后再销毁池。

## 构建选项

| 选项 | 默认 | 用途 |
| --- | --- | --- |
| `XBUS_ENABLE_TRACE` | ON | 编译 RPC 事件订阅接口 |
| `XBUS_BUILD_EXAMPLES` | ON | 构建服务端和读取客户端 |
| `BUILD_TESTING` | ON | 编译默认回归测试 |
| `XBUS_NETWORK_TESTS` | OFF | 加入需要绑定 UDP 端口和 Unix 套接字路径的集成测试 |

默认测试使用 socketpair 建立连接，覆盖真实的握手、路由、模块处理和回包。手动压测可运行以下命令。

```sh
./build/tests/xbus_async_test scale 4
./build/tests/xbus_async_test soak
./build/tests/xbus_async_test soak-frame
./build/tests/xbus_async_test soak-batch
./build/tests/xbus_async_test tickets
./build/tests/xbus_shared_route_test bench
cmake --build build --target xbus_inbox_bench xbus_disconnect_bench
./build/tests/xbus_inbox_bench
./build/tests/xbus_disconnect_bench
```

- `scale` 对比预生成正文的直投和帧转发。共享环基准使用宿主内客户端与独立模块进程。
- `soak`、`soak-frame` 和 `soak-batch` 分别测试直投、帧转发和 `Client::submit_fields_batch` 批量提交，持续回显动态 JSON 并逐条核对。
- `tickets` 测量不同取件页上的批量提交和回收。两个独立基准分别测量跨线程收件箱投递和断连清理。

## 许可

本目录的项目代码开源许可证Apache-2.0。第三方 cJSON 的许可声明见 [third_party/cJSON/LICENSE](third_party/cJSON/LICENSE)，仅适用于该依赖。
