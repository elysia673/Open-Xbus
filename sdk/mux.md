# Go 与 Rust 双向流多路复用

同一个客户端需要同时访问同一设备、同一模块和同一操作时，可以创建一个 `MuxSession`。会话占用一条 XBUS 双向流，应用在会话上多次打开逻辑流。每条逻辑流仍使用原有的 `DuplexStream` 读写接口。启用多路复用需要两端使用同一协议，普通 `open.echo` 和多路复用 `open.mux` 可以同时注册。

```text
应用 ── MuxSession ── 一条 XBUS 流 ── 本地 Broker ── 模块
        ├─ 1  请求 A                                    ├─ 回调 A
        ├─ 2  请求 B                                    ├─ 回调 B
        └─ 3  请求 C                                    └─ 回调 C
```

### Go

在模块启动前注册操作。外层请求的 `session.Body` 和每条逻辑流的 `params` 分开传递。以下示例仅回显数据。

```go
err := m.OnMux("open.mux", 8, func(ctx context.Context, session xbus.Request,
    params json.RawMessage, d *xbus.DuplexStream) error {
    _, err := io.Copy(d, d)
    return err
})
```

客户端创建一次会话并发打开多条逻辑流。下面省略了客户端初始化，`ctx` 控制会话的整个生命周期，`Open` 的上下文只限制单次建流等待。

```go
mux, err := client.OpenMux(ctx, "rust_echo", "open.mux", json.RawMessage("{}"), 8)
if err != nil { return err }
defer mux.Close()

a, err := mux.Open(ctx, json.RawMessage("{}"))
if err != nil { return err }
defer a.Close()
b, err := mux.Open(ctx, json.RawMessage("{}"))
if err != nil { return err }
defer b.Close()

if err := a.Cancel(); err != nil { return err }
if _, err := b.Write([]byte("hello")); err != nil { return err }
if err := b.CloseWrite(); err != nil { return err }
_, err = io.Copy(dst, b)
return err
```

### Rust

注册回调时依次接收外层参数、逻辑流参数和双向流。处理函数可以在多个线程中同时执行。

```rust
module.on_mux("open.mux", 8, |_session, _params, stream| {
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

客户端可在多个线程间共享 `&MuxSession` 或 `Arc<MuxSession>`。外层 `open_mux` 返回 `io::Result`，逻辑流操作返回 XBUS 错误码。会话须比逻辑流存活更久。

```rust
let wait = Duration::from_secs(5);
let mux = client.open_mux("go_echo", "open.mux", b"{}", wait, 8)
    .map_err(|_| xbus_module::UNAVAILABLE)?;
let a = mux.open(b"{}", wait)?;
let mut b = mux.open(b"{}", wait)?;
a.cancel();
b.write(b"hello")?;
b.finish()?;
let mut buf = [0; 8192];
while let n @ 1.. = b.read(&mut buf, wait)? {
    consume(&buf[..n]);
}
```

### 使用约定

- 客户端发起逻辑流，服务端接受后双方可以同时读写。一次写入可能拆分为多次读取。大数据双向传输时要同时读写，避免两端同时等待对方释放额度。
- 操作和身份在外层会话建立时确定。按设备、操作和授权范围分别持有会话。业务回调应校验每条逻辑流的参数和权限。SDK 不提供跨用户会话池或自动重放。
- 双方分别指定每会话并发上限，取值 1 到 256。示例选择 8。达到任一端上限时，新的逻辑流返回 `UNAVAILABLE`（-5）。XBUS 底层配额保持不变。每个服务端逻辑流占用一个 Go goroutine 或 Rust 线程，按实际资源设置上限。
- 每条逻辑流每个方向最多有 64 KiB 未消费数据。发送端每次最多发送 16 KiB，发完一块后下一块重新排队。物理连接的带宽、写阻塞和断线仍由所有逻辑流共享。
- 正常返回会结束发送方向。需要半关闭后继续接收时，在回调内调用 `CloseWrite` 或 `finish`，读完再返回。客户端 Go 调用 `Close`，Rust 释放逻辑流对象。取消只影响对应逻辑流，关闭整个会话会唤醒所有逻辑流。回调如在等待外部事件，应检查上下文或取消状态。
- 有逻辑流时会话每约 10 秒发送保活帧或其他流量。无逻辑流时停止保活，底层可按空闲超时回收连接。业务在 Go 的 `mux.Context().Done()` 或 Rust 的 `mux.closed()` 检测到会话失效后需重新建连。

### XM v1 帧格式

基于有序字节流。固定 16 字节头，整数采用大端序，之后是指定长度的原始字节。帧可跨底层分块，多个帧也可连续到达。

| 字节偏移 | 内容 |
|---|---|
| 0–2 | ASCII `XM` 和版本字节 `0x01` |
| 3 | 帧类型 |
| 4–7 | 32 位逻辑流 ID，客户端从 1 依次递增，禁止复用和回绕 |
| 8–11 | 32 位值，含义见下表 |
| 12–15 | 32 位正文长度 |

| 类型 | 值 | 正文 |
|---|---|---|
| 7 PING | 0，流 ID 也为 0 | 空 |
| 9 OPEN | 0，隐含授予服务端 65536 字节发送额度 | 空或最多 4096 字节 JSON |
| 10 DATA | 每方向独立的分块序号，从 0 开始 | 1 到 16384 字节 |
| 11 WINDOW | 首次由服务端回复 65536 确认接入，后续按消费字节数归还额度 | 空 |
| 12 END | 本方向下一分块序号 | 空 |
| 13 CANCEL | 0，取消两个方向 | 空 |
| 14 ERROR | 有符号负数 XBUS 错误码 | 空 |

客户端收到首次 WINDOW 后才发数据。序号或窗口违规会终止对应逻辑流。已经回收的 ID 可忽略迟到帧。帧头无效、非法新 ID、控制队列溢出或底层断开会终止会话。

### 验证

按 [SDK 验证步骤](README.md#验证)构建并运行两个 Echo 示例。`read.peer.mux` 会让一条逻辑流保留未读数据，在另一条上完成回显，取消第一条以后再新建一条验证会话仍可复用。实现见 [Go Echo](go/examples/echo/main.go) 和 [Rust Echo](rust/examples/echo.rs)。
