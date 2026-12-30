# Go 和 Rust 模块 SDK

两个 SDK 用 Unix 域套接字连接本地 Broker，直接运行独立进程即可。Go 需要 1.21 或更高版本，Rust 使用 Cargo 和随库提供的锁文件。默认 CMake 构建不依赖它们。

## 验证

在仓库根目录运行以下命令。测试需要 Python 3 和本机可用的 Unix 域套接字。首次构建 Rust 依赖时需要访问 Cargo 仓库或已有缓存。

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --target xbus-device xbus-read -j 4
(cd sdk/go && go test ./... && go build -o ../../build/go_echo ./examples/echo)
cargo test --locked --manifest-path sdk/rust/Cargo.toml --target-dir build/rust
cargo build --locked --manifest-path sdk/rust/Cargo.toml --target-dir build/rust --example echo
python3 tests/sdk_echo.py build build/go_echo build/rust/debug/examples/echo
```

[互通测试](../tests/sdk_echo.py) 启动一个临时 Broker 及两种语言的 Echo 模块。C++ 客户端分别调用两个模块，请它们向对方发起 RPC、双向流和多路复用请求。六次调用都应原样返回 `{"v":1}`，完成后测试会关闭进程并清理临时套接字。

也可以沿用[快速开始](../README.md#快速开始)中正在运行的 Broker。在两个新终端分别执行前两条命令，再用第三个终端发起调用。

```sh
./build/go_echo build/run/device.sock
./build/rust/debug/examples/echo build/run/device.sock
./build/xbus-read build/run/device.sock read.peer.mux go_echo
```

## 并发

普通请求和通知默认串行。启用本地工作池前，先确保回调可重入，给共享状态加锁，并设置模块允许的最大并发数。

- Go 设置 `m.MaxConcurrency = 8` 和 `m.Execution = &xbus.Execution{Concurrency: 2, QueueCapacity: 64}`。
- Rust 设置 `module.max_concurrency = 8` 和 `module.execution = Some(xbus_module::Execution { concurrency: 2, queue_capacity: 64 })`。并发数大于 1 时所有普通操作都要用 `on_parallel` 注册。
- 队满时 RPC 返回 `-5`，通知丢弃。任务在队列中超时会跳过回调。并发模式下按请求 ID 关联回复，完成顺序可能改变。

## Go 模块

库在 [go](go)，[Echo 示例](go/examples/echo/main.go) 仅使用 Go 标准库。在自己的 Go 项目中将路径指向本地 SDK。模块路径 `xbus.local/module` 用于本地替换。

```sh
go mod edit -require=xbus.local/module@v0.0.0
go mod edit -replace=xbus.local/module=/absolute/path/to/sdk/go
```

```go
package main

import (
    "context"
    "log"
    xbus "xbus.local/module"
)

func main() {
    m := xbus.Module{Name: "go_echo", Version: "1.3.0", MaxConcurrency: 8}
    if err := m.On("read", func(ctx context.Context, r xbus.Request) xbus.Reply {
        return xbus.Reply{Body: r.Body}
    }); err != nil {
        log.Fatal(err)
    }
    if err := m.Run(); err != nil {
        log.Fatal(err)
    }
}
```

`Body` 是 `json.RawMessage`。例如返回参数错误可用 `xbus.Reply{Code: xbus.InvalidArg}`。有剩余时限时 SDK 将其换算为处理函数的 context 截止时间，耗时操作应主动检查取消。需要嵌入已有程序时可调用 `m.Serve(ctx, socketPath, onReady)`，由调用方处理信号和就绪通知。

```sh
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -trimpath -ldflags="-s -w" -o bin/go_echo .
# Linux x86_64 对应 GOARCH=amd64
```

### Go 双向流

用 `OnStream` 注册操作。建流时通过 `r.Body` 读取 JSON 参数，随后使用 `*xbus.DuplexStream` 收发二进制字节。下面的回显处理函数可以直接接收 Rust 客户端的数据。

```go
err := m.OnStream("open.echo", func(ctx context.Context, r xbus.Request, s *xbus.DuplexStream) error {
    _, err := io.Copy(s, s)
    return err
})
```

客户端可通过独立连接调用 Rust 示例的 `open.echo`。以下函数发送短消息，关闭发送方向后读到对端结束。

```go
func echo(ctx context.Context, c *xbus.Client) ([]byte, error) {
    s, err := c.OpenStream(ctx, "rust_echo", "open.echo", json.RawMessage("{}"))
    if err != nil {
        return nil, err
    }
    defer s.Close()
    if _, err = s.Write([]byte{0, 255, 1}); err != nil {
        return nil, err
    }
    if err = s.CloseWrite(); err != nil {
        return nil, err
    }
    return io.ReadAll(s)
}
```

- `OpenStream` 的 `ctx` 控制整个会话。没有指定截止时间时，默认 5 秒的限制仅用于建流。单次等待可用 `ReadContext` 或 `WriteContext` 设置时限，写入部分数据后按返回的字节数继续。取消整个流用 `Cancel()`，客户端始终应调用 `Close()` 释放连接。
- 读写方向各有 256 KiB 窗口，单块最多 32 KiB。长传输应让两个 goroutine 分别持续读写。读取到 `io.EOF` 表示对端已结束发送。应用自行处理消息边界。
- 处理函数返回 `nil` 时自动结束输出。返回 `xbus.StreamError(-12)` 可向对端传递错误码。服务端每条模块连接同时处理最多 32 条流，独立于普通 RPC 工作池，回调访问共享状态时需要同步。长时间等待业务事件时应同时监听 `ctx.Done()`。
- 只发送数据的下载和订阅可用 `OnOutput`，处理函数签名为 `func(context.Context, xbus.Request, io.Writer) error`。

## Rust 模块

库在 [rust](rust)，[Echo 示例](rust/examples/echo.rs) 使用本地 crate。将依赖加入业务项目的 Cargo.toml。

```toml
[dependencies]
xbus-module = { path = "/absolute/path/to/sdk/rust" }
```

```rust
use xbus_module::{Module, Reply};

fn main() -> std::io::Result<()> {
    let mut module = Module::new("rust_echo", "1.3.0");
    module.max_concurrency = 8;
    module.on_parallel("read", |r| Reply::ok(r.body))?;
    module.run()
}
```

请求正文是 `Vec<u8>`。例如返回参数错误可用 `Reply::error(xbus_module::INVALID_ARG)`。处理函数可以捕获可变业务状态。独立程序在 main 里调用一次 `run()`。已有事件循环的应用可在单独线程使用 `serve(path, &stop, on_ready)`。Rust 使用 serde_json 以及调用 Unix 信号和文件描述符接口的 libc crate。目标 libc 由编译目标决定。

```sh
CARGO_TARGET_AARCH64_UNKNOWN_LINUX_MUSL_LINKER=rust-lld cargo build --release --target aarch64-unknown-linux-musl
CARGO_TARGET_X86_64_UNKNOWN_LINUX_MUSL_LINKER=rust-lld cargo build --release --target x86_64-unknown-linux-musl
```

### Rust 双向流

用 `on_stream` 注册流操作。建流参数是 JSON，之后两个方向独立传输二进制字节。应用自行处理消息边界。已有的下载和订阅可以继续用 `on_output`。

```rust
use std::time::Duration;

module.on_stream("open.echo", |_, stream| {
    let mut buf = [0; 8192];
    loop {
        match stream.read(&mut buf, Duration::from_secs(5)) {
            Ok(0) => return Ok(()),
            Ok(n) => stream.write(&buf[..n])?,
            Err(xbus_module::TIMEOUT) if !stream.cancelled() => continue,
            Err(code) => return Err(code),
        }
    }
})?;
```

客户端用 `client.open_stream("device_1/go_echo", "open.echo", b"{}", Duration::from_secs(5))` 打开独立连接，超时参数限制建流阶段。用 `write` 发送字节，`finish()` 仅关闭发送方向，仍可继续 `read` 直到返回 `Ok(0)`。调用 `cancel()` 或丢弃未完成的客户端流会取消会话。服务端处理函数正常返回时自动结束输出，返回错误码则终止流。

两个方向各有 256 KiB 流控窗口，读取后归还额度。大量双向数据应使用 `split()` 分别在作用域线程中持续读写，避免双方同时等待写入。可参考 [Rust Echo](rust/examples/echo.rs)。

## 多路复用

使用 [MuxSession](mux.md) 在一条双向流上并发收发多个逻辑流。Go 提供 `OnMux`、`OpenMux`、`Open`，Rust 提供 `on_mux`、`open_mux`、`open`。每条逻辑流单独计量窗口，支持半关闭和取消。普通双向流接口保持不变。

## 主动调用其他模块

在处理函数中直接使用请求携带的客户端。SDK 自动连接当前宿主传入的套接字，单独建立 `client` 会话，首次使用才握手。按名称寻址，目标模块热重载后同一客户端仍能继续调用。

Go 调用 Rust 时，把处理函数收到的 `ctx` 传给下游。可用 `context.WithTimeout` 指定更短的超时。没有截止时间时默认等 5 秒。

```go
reply, err := r.Client.Call(ctx, "rust_echo", "read", r.Body)
if err != nil {
    return xbus.Reply{Code: xbus.Internal}
}
return reply
```

Rust 调用 Go 时，传入的 `Duration` 和上游请求的剩余时间取较短值。克隆请求客户端会保留同一个截止时间。

```rust
let timeout = std::time::Duration::from_secs(1);
match r.client.call("go_echo", "read", &r.body, timeout) {
    Ok(reply) => reply,
    Err(e) if e.kind() == std::io::ErrorKind::TimedOut => Reply::error(xbus_module::TIMEOUT),
    Err(_) => Reply::error(xbus_module::INTERNAL),
}
```

- 远端回复保留原始 JSON 正文和错误码。即使本地调用成功，也要检查 `Reply.Code` 或 `reply.code`。例如目标离线为 `-2`，总线超时为 `-3`。本地参数错误、连接失败、读写超时或协议异常通过 Go 的 `error` 或 Rust 的 `io::Error` 返回。
- 单向通知用 `r.Client.Notify(ctx, "rust_echo", "write", r.Body)` 或 `r.client.notify("go_echo", "write", &r.body, timeout)`。返回成功仅表示已写入套接字，不保证对端收到或处理。
- 后台任务可用 `xbus.NewClient(path, "worker-rpc")` 或 `Client::new(path, "worker-rpc")` 单独创建客户端。选择未被模块占用的名字。自行创建的 Go 客户端需调用 `Close()`，请求自带的客户端由 SDK 管理。Rust 最后一个克隆释放时自动关闭。
- 同一客户端最多复用一条空闲连接，并发调用使用独立连接。读写失败会丢弃连接，不自动重发。调用超时后，对端仍可能完成操作，涉及写入时要考虑幂等性。
- 同步嵌套调用 `A → B → A` 要求 A 有两个可用并发名额、B 有一个。工作池饱和时仍可能相互等待，建议设置明确的超时或改用单向通知。

### 互调示例

两个示例均固定调用另一种语言的 Echo。请求来源默认为模块名的前 60 个字符加 `-rpc`。该名称仅供追踪，不作为鉴权依据。

| 调用 | 结果 |
| --- | --- |
| `go_echo.read.peer` 或 `rust_echo.read.peer` | 对端执行 `read`，原样返回请求正文 |
| `read.peer.mux` | 在同一会话中打开多条逻辑流，验证回显、取消和复用 |
| `read.peer.stream` | 通过对端的 `open.echo` 发送带二进制前缀的数据，半关闭后核对回显并返回原始正文 |
| `go_echo.read.peer.caller` | Rust 看到的来源为 `"go_echo-rpc"` |
| `rust_echo.read.peer.caller` | Go 看到的来源为 `"rust_echo-rpc"` |
| `read.execution` | 返回当前的 `[并发数,队列上限]`，内联模式返回 `[0,0]` |
| `read.cycle` | 对端回调当前模块的 `read`，仅在启用并发时使用 |
| `read.peer.denied` | 对端返回 `-12` 和原始正文 |
| `read.peer.slow` | 对端等待 120 毫秒，调用方在 30 毫秒后超时并返回 `-3` |
| `write.peer` | 向对端发送通知，随后可向对端调用 `read.last` 查询 |

## 契约与限制

- 最多注册 32 个操作，按注册顺序从 1 分配方法 ID。操作名采用总线的固定动词，可带子名，例如 `read.temp`。名称和操作名使用 ASCII 字母、数字、下划线、连字符，操作名可用点分段，最多 64 字节。业务版本最长 63 字节。可在启动前设置 Go 的 `Contract` 或 Rust 的 `set_contract`。
- 直接启动接受可选的套接字路径，省略时读取 `XIYA_SOCKET`，默认 `/tmp/xiya.sock`。运行期间 SIGINT 或 SIGTERM 表示停止。异常断开时进程退出。
- 默认串行处理请求和通知。帧上限为 65536 字节，含 48 字节帧头及 TLV。正文应为单个合法 JSON 值或空。回复码 0 表示成功，负值表示错误。通知不回包。请求提供来源、操作、剩余超时及业务去重标识。超时 0 表示未指定，4294967295 表示无限。耗时操作需自行控制时限，避免阻塞其他请求和心跳。
- 两个 SDK 都支持单帧 JSON、双向流、下载和订阅。注册流操作或调用 Go 的 `EnableLargeReplies()`、Rust 的 `enable_large_replies()` 后，模块可以向支持大回复的调用方按窗口返回最大 16 MiB 的 JSON。两个 SDK 的普通 `Call` / `call` 客户端仍然只接收单帧回复。
- 共享内存和自动去重尚未实现。涉及写操作时请按业务需要使用操作标识做幂等处理。
