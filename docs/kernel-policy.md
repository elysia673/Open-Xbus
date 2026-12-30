# 内核分层与资源策略

## 层次与所有权

核心模型只依赖 C SDK 和所需的底层接口。Broker 负责组合，`bus_internal.h` 保留为兼容入口。新模型优先包含所需的内部头文件。

| 内部边界 | 创建与写入 | 读取和移交 | 结束 |
| --- | --- | --- | --- |
| kernel_limits.h、budget.h、resource.h | Broker 创建预算，分片申请，启用模块配额时额外登记 | 入队前预留，短写期间保持占用 | 编码或分配失败立即退回，写完或丢弃整帧退回 |
| connection.h、transport.h | 接入线程建连接，固定 owner 操作 fd 和 reader | 解码正文只借到分发返回，队列拥有编码副本，跨线程入队取 qlock | 先撤销注册和票据，再排空或丢弃队列，最后释放连接 |
| registry.h、broker_internal.h | 注册变更持 Broker 锁并暂停各分片 | 路由仅在当前分片内借用连接和 op，换片重新解析 | 断连撤销 MID，重新注册获得新代际 |
| reactor.h、route_access.h | 每个分片一个 owner，维护者持注册锁暂停对应分片 | 进入区间不可嵌套，禁止等待 I/O 或回调 | 退出后不得再用借来的指针 |
| transaction.h、timer_wheel.h | 分片登记完整票号、双方反向索引和超时桶 | 跨片队列只传票号、来源 MID 和正文副本 | 回包、取消、超时、投递失败、断连和停机统一按票号回收 |
| statistics.h | 分片独占直方图和事务计数 | 精确快照暂停分片，仅复制数字，恢复后组装 JSON | 分片数据到停机为止，原有 Broker 汇总计数继续可读 |

Debug 构建检查分片访问、重复归还和计数下溢。每轮最多检查 256 个超时项，过期洪峰期间仍轮询 I/O。取消或续期会更新扫描游标。超时、拒绝和断连用累计计数观测，内核不逐条写日志。

## 配置 Broker

[公共接口](../core/bus/include/xiya/bus/bus_broker.h) 提供两种连接调度策略。默认按轮询分配新连接。选择 `XBUS_LEAST_CONNECTIONS` 时，优先选择连接较少的 Reactor，同负载轮询。已有连接不迁移。请在开始监听之前配置 Reactor 和调度策略。

下面的 C 函数为尚未启动的 Broker 配置四个 Reactor，限制单个调用方对 `device` 的在途请求，并启用公平调度。

```c
#include <xiya/bus/bus.h>

xbus_code configure_broker(xbus_broker *broker) {
    xbus_code rc = xbus_broker_set_reactors(broker, 4);
    if (rc != XBUS_OK) return rc;
    rc = xbus_broker_set_scheduler(broker, XBUS_LEAST_CONNECTIONS);
    if (rc != XBUS_OK) return rc;
    xbus_module_policy policy = {0};
    policy.max_pending = 1024;
    policy.max_pending_per_caller = 128;
    policy.fair_quantum_bytes = 1024;
    return xbus_broker_set_module_policy(broker, "device", &policy);
}
```

- 用 `xbus_broker_check_module_policy` 单独校验策略。传入 `xbus_broker_set_module_policy` 的策略指针为 `NULL` 时移除策略，变更在目标模块下次注册时生效。
- `reactor_plus_one` 为首选事务分片号加一，0 表示自动选择。分片满时仍可借用其他分片的槽位。
- `max_pending`、`max_queue_bytes`、`max_streams` 分别限制模块在途请求、普通帧和流数据的队列字节数、活跃流数量。已有连接、分片和全局上限同时生效。
- `disable_stream` 和 `disable_shared_memory` 分别禁用流和共享内存。禁用流时应将 `max_streams` 留为 0。为防止绕过配额，配置限额、速率、公平队列、水位、固定事务分片或禁用流时使用普通帧路径。
- 编译期可以通过 `XB_TRANSPORT_BACKEND_HEADER` 指定收发与轮询实现，接口见 [transport_posix.h](../core/bus/src/kernel/transport_posix.h)。

## 调用方隔离和背压

示例数值仅用于演示。新字段均可省略，默认保留 FIFO，关闭调用方限额、限速和水位控制。C API 中对应字段为 0 表示省略。策略随目标模块下次注册生效。使用 ABI 15 时需重新编译宿主、调用方与模块，握手协议保持版本 1。

| xbus_module_policy 字段 | 含义与约束 |
|---|---|
| `max_pending_per_caller` | 单条调用连接对一个模块的在途上限，含流，跨事务分片合计。必须为正整数，不超过目标的在途上限。取消、超时、失败、断连和正常完成都释放额度。 |
| `caller_rate`、`caller_burst` | 令牌桶每秒补充量和桶容量，各为 1 至 1000000 的整数。配置桶容量必须同时配置速率，省略容量时使用一秒额度。初始满桶，单调时钟按毫秒补充。普通请求、流打开、通知共用令牌，后续配额或投递失败不退令牌。 |
| `fair_quantum_bytes` | 256 至 65536 的整数。模块出站队列按调用连接做赤字轮询（DRR），每轮增加指定字节额度，按已编码帧长度扣减。 |
| `control_weight` | 1 至 16 的整数，需开启 DRR，默认 1。设为 2 时，open、close、start、stop 及其子操作按一半字节成本计费。它们在高水位时仍可使用剩余硬额度。 |
| `queue_high_bytes`、`queue_low_bytes` | 必须成对设置，0 < 低水位 < 高水位 ≤ 模块队列上限。数据积压达到高水位后拒绝新的普通请求、通知和流打开，降到低水位及以下才恢复。已打开的流、回复和协议控制帧照常遵守各自硬限制。 |

调用方按连接区分。同名连接独立计费，重连或目标换代重新计费。连接池的各条连接分别拥有额度，因此建议同时设置模块总上限。Broker 自行回答的内省查询和本地 state 查询不消耗模块令牌。过载请求返回 `XBUS_ERR_UNAVAILABLE`，通知只累计丢弃。Broker 不自动重试。

调度仅重排连续的普通 REQUEST，保持每个调用方内部的顺序。遇到通知、流、握手或控制帧即停止跨来源重排。每轮最多固定 16 帧并按实际发送顺序填写序号。短写或 EAGAIN 后保持已选顺序。未写出首字节的普通请求在发送前复查绝对截止时刻，过期就按完整票号回收并尝试通知调用方。半帧必须续写完成或断开。

## 批量传输

异步客户端仅合并已有队列中连续、未过期的帧，单次最多 16 帧，单次推进最多 64 帧。短写精确分摊到各帧，未开始的请求仍可撤销。单帧直接发送。

模块 worker 仅在读缓冲中已有下一条完整帧时启动自动回包合并。每批上限 16 帧、16 KiB。无后续帧时立即发送。首次需要合并时按模块连接创建一个辅助线程，若后续 handler 阻塞，辅助线程在首条回复入缓冲约 200 μs 后尝试发送。实际发送仍受线程调度和套接字背压影响。创建失败退回同步发送，模块退出时回收线程。延迟回复、带 operation_id 的请求、直投、已配对的共享内存回包和流沿用各自路径。

## 监控与验证

通过总线内省读取 `health.kernel` 和 `stats.kernel`。槽占用只含分片事务。跨分片回复按回复来源和事务分片差异计数。拒绝统计新请求收到的 UNAVAILABLE。P50、P95、P99 是从分配票号到匹配普通回复的累计采样分桶上界，含业务处理时间，约采样 1/64，不含直投、未回复和仍在流式传输的请求。

`health.kernel` 和 `stats.kernel` 的 `pressure_on`、`pressure_off`、`pressure_rejected` 分别累计进入背压、解除背压与软水位拒绝次数。每个 Reactor 的 `caller_rejected`、`module_rejected`、`rate_rejected`、`queue_expired` 分别记录调用方在途限额、模块在途限额、限速、发送前超时。限速和水位计数包含通知，不能直接与请求拒绝数相加。

```sh
cmake -S . -B build -DBUILD_TESTING=ON -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
ctest --test-dir build -R '^bus[.]kernel_' --output-on-failure
build/tests/xbus_async_test scale 1
build/tests/xbus_async_test scale 4
build/tests/xbus_async_test latency
for n in 1 2 4; do build/tests/xbus_kernel_bench "$n" 50000; done
build/tests/xbus_reactor_routing_test policy 86400
```

独立基准每线程独占一个分片，每批 64 个请求，预热 500 批。计入分片进入和退出、寻址、取号、时间轮、配对和回收，不含网络、编码、模块执行或实际投递。长测第二个参数为秒，72 小时填 259200。使用同一进程持续重注册、断连、配额拒绝和迟到回包，每 10 秒输出 RSS、文件描述符、线程、在途和积压。常规 CTest 只跑短时冒烟。
