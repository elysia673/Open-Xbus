# XBus 内核模型

[内核组件](../core/bus/src/kernel/)直接参与现有请求路径。Broker 的内核模型沿用 Reactor 线程。模块通道在首次合并回包时按需创建辅助发送线程，详见[批量传输](kernel-policy.md#批量传输)。

| 模型 | 组件 | 修改权限 | 集成位置 |
|---|---|---|---|
| 内存 | [分片额度](../core/bus/src/kernel/budget.c) | 执行线程原子扣还，调拨与精确快照串行化 | [连接收发](../core/bus/src/bus_conn_io.c) |
| 内存 | [正文引用](../core/bus/src/kernel/lease.hpp) | 持有效引用者可派生借用，最后一方销毁 | [客户端 Packet](../core/bus/src/facade/async.cpp) |
| 数据结构 | [三级位图](../core/bus/src/kernel/bitmap.h) | 独占或持有同一把外部锁 | 槽表的空闲集合 |
| 表 | [分片槽表](../core/bus/src/kernel/slot_table.h) | 所属 Reactor 或已暂停分片的维护者 | [Pending](../core/bus/src/kernel/transaction.c) |
| 并发 | [SPSC 游标](../core/bus/src/kernel/spsc.h) | 每对 Reactor 一个生产者，目标分片只有一个逻辑消费者 | [跨核回复](../core/bus/src/kernel/delivery.c) |
| 执行 | [SerialExecutor](../core/bus/src/kernel/executor.hpp) | 每个客户端同时只有一个线程推进 | 客户端命令和等待者 |
| 调度 | [RunnableQueue](../core/bus/src/kernel/scheduler.hpp)、[Reactor 队列](../core/bus/src/kernel/reactor_queue.c)、[模块公平队列](../core/bus/src/kernel/fair_queue.c) | 客户端推进者或连接归属线程，跨线程事件先进入收件箱 | 批量发送和连接就绪处理 |
| 依赖 | [Dependencies](../core/bus/src/kernel/dependencies.hpp) | 客户端推进者 | 组、前驱、取消和错误传播 |
| 计时 | [PageTimers](../core/bus/src/kernel/page_timers.hpp)、[时间轮](../core/bus/src/kernel/timer_wheel.c) | 客户端推进者或所属 Reactor | 请求截止时间、结果保留期和 Pending 回收 |
| 分发 | [Dispatcher](../core/bus/src/kernel/dispatcher.hpp) | 客户端推进者 | 直投、帧和大正文上传 |
| 解析 | [Parser](../core/bus/src/kernel/parser.c) | 只读输入字节，调用方持有索引 | 握手行、帧边界、TLV 索引和 JSON 正文校验 |
| 消息 | [Message](../core/bus/src/kernel/message.c) | 持有者修改字段，借用内容只在同步处理期间有效 | 消息构造、字段校验、解包和编码计划 |
| 传输 | [Transport](../core/bus/src/kernel/transport.c) | 每个连接由一个读者接收，写方由通道或 Reactor 串行调度 | 非阻塞收发、批量写、描述符传递和写入预算 |
| 会话 | [Session](../core/bus/src/kernel/session.c) | 连接归属线程握手，租约检查持注册锁并暂停全部分片 | 角色、版本、能力协商和心跳 |
| 注册 | [Registry](../core/bus/src/kernel/registry.c) | 持有注册锁并暂停全部分片 | 发布、更新、就绪和摘除 |
| 观测 | [Observation](../core/bus/src/kernel/observation.c) | 统计按线程累加，订阅快照与事件按注册表锁排序 | 模块查询、健康、统计、Watch |
| 请求事务 | [Transaction](../core/bus/src/kernel/transaction.c) | 在票号所属分片内修改 | 请求配对、取消、超时和断连回收 |
| 流控制 | [Flow](../core/bus/src/kernel/flow.c) | 票号所在分片独占更新 | 窗口、序号、双向结束和大包升级 |
| 路由 | [Router](../core/bus/src/kernel/router.c) | 进入选定分片后解析目标 | 控制请求、状态、通知、请求、响应和流 |
| 投递 | [Delivery](../core/bus/src/kernel/delivery.c) | 目标在分片内借用，出站队列持有消息副本 | 共享槽、帧、控制帧和跨核回复 |
| 生命周期 | [Lifecycle](../core/bus/src/kernel/lifecycle.c) | 初始化时独占，执行线程全部退出后清理 | 创建、监听、停止、清理和释放 |

## Broker 如何协调八个模型

[Broker](../core/bus/src/bus_broker.c) 负责入站分派、断连顺序、周期维护和主循环。[内部接口](../core/bus/src/kernel/broker_models.h) 采用普通 C 函数。客户端直投继续使用原有热路径，无需经过所有 Broker 模型。

```mermaid
flowchart TD
    Input["入站消息"] --> Kind{"协议阶段和类型"}
    Kind -->|"握手或心跳"| Session["会话"]
    Kind -->|"REGISTER 或 READY"| Registry["注册"]
    Session -->|"握手 ACK 已入队"| Registry
    Registry -->|"发布变更"| Observe["观测与订阅"]
    Kind -->|"业务帧"| Router["路由"]
    Router -->|"bus 查询或本地 state"| Observe
    Router -->|"请求"| Tx["请求事务"]
    Router -->|"流续帧"| Flow["窗口与序号"]
    Tx -->|"流式请求"| Flow
    Tx -->|"普通请求"| Delivery["投递"]
    Flow -->|"允许转发"| Delivery
    Router -->|"通知或回复"| Delivery
```

- **注册顺序**。握手 ACK 先入队，再发布模块。动态更新先验证临时能力表，撤销旧直投路径，确认 ACK 入队成功后提交新表。失败时保留旧表并关闭无法确认的连接。订阅快照入队与注册事件推送共用注册表锁。
- **请求索引**。每个连接按分片维护调用方与目标方链头。同步请求共用调用方链，异步请求复用取消索引的 64 个桶，用一字位图标记非空桶。两组双向链接使用四个 32 位分片内下标，0 为空，代际校验仍使用完整外部票号。分配和归还在同一次分片访问中维护所有索引。
- **断连顺序**。先排空已接收的跨核回复，再摘除路由，按双向索引回收关联请求，最后推送注销事件。仅配对清理的复杂度为 O(R + k)，R 为分片数，k 为关联请求数。断连时先获取注册锁并暂停全部分片。全局停机在执行线程退出后统一清理。
- **流结束**。`xb_flow_step` 只计算状态和动作。普通双向流需要两端结束，自动上传结束后解除流绑定并保留请求配对，直到最终回复。窗口或序号不合法时不扣减额度。

## 从字节到消息

[读取器](../core/bus/src/bus_net.c)在握手和二进制收包阶段共用一个缓冲区。解析器只报告当前消息占用的字节数，读取器负责移动游标。握手行后紧跟首帧，或一次收到多帧时，剩余字节留给下一次读取。

```mermaid
flowchart TD
    Read["检查读缓冲区"] --> Boundary{"消息是否完整？"}
    Boundary -->|"缺少字节"| Fill["按剩余时间接收"]
    Fill -->|"收到数据"| Read
    Boundary -->|"握手行"| Open["处理握手"]
    Boundary -->|"完整帧"| Index["校验帧并建立字段索引"]
    Index -->|"结构有效"| Decode["校验消息字段和预算"]
    Decode -->|"客户端"| Owned["复制文本或借用 DATA"]
    Decode -->|"Broker"| View["在临时区解包，借用 DATA"]
    View --> Route["同步路由"]
    Route --> Encode["按编码计划写入出站队列"]
    Encode --> Write["按已写字节推进队首"]
```

### 字段和正文的生命周期

边界检查只读取必要的帧头字段。完整解码沿用[独立帧库](../core/bus/src/frame.c)的版本、类型和 TLV 规则。索引借用输入字节，结构错误时清空索引。重复的单值字段在消息层拒绝，注册操作列表仍可重复出现。

| 入口 | 存储位置 | 释放或失效时机 |
|---|---|---|
| `xb_frame_unpack` | 消息持有字段副本 | 调用方执行 `xbus_message_free` |
| `xb_frame_unpack_stream` 传入 `chunk` | DATA 借用原帧，正文指针留空，其他字段归消息所有 | 下次读之前消费 DATA，消息仍需释放 |
| `xb_message_borrow` | 文本放在调用方提供的临时区，DATA 直接引用原帧 | 下次读取或复用临时区前消费，不能对借用消息执行释放 |
| `xb_frame_prepare` | 编码计划引用原消息 | 到 `xb_frame_write` 完成前，消息及其字段必须保持不变 |

消息设置函数会先复制新字段，再替换旧值。将消息自身的正文、目标名称或操作 ID 传回设置函数时，复制过程仍能访问原始数据。

### 时间限制和短写

- 空闲等待不启动半帧计时，已收齐的帧优先交付。调用方的等待预算先耗尽时返回 `XBUS_ERR_TIMEOUT`，半帧保留到下一次读取。半帧预算先耗尽时返回 `XBUS_ERR_PROTOCOL`，调用方关闭连接。
- 同步写的短写和重试共用一个绝对截止时间。异步通道和 Broker 依据单次写入结果更新队首偏移。发生背压或中断时不消耗字节。
- Broker 握手只在首字节附送描述符。写入成功后关闭发送端副本，后续短写续传只发送剩余字节。暂时阻塞时保留描述符。macOS 上带描述符的发送返回 `EMSGSIZE` 时还要检查可写状态，以免把写满的套接字误判为不支持附送。

## 一轮客户端执行

调用线程和事件线程都可以取得执行权。竞争者把命令放入原子链表，推进者取走后反转为提交顺序。命令完成后调用方就可以离开，因此推进者要在通知前读完该命令所需的字段。

[Client 的 advance](../core/bus/src/facade/async.cpp) 决定一轮中的处理顺序。

1. 读取已到达的帧，收取直投结果，再处理到期的请求和保留结果。判定超时仍使用完成时间和原始截止时间。
2. 执行命令。批量提交先校验依赖，包括同一批尚未挂接的边。子请求继承组和自身截止时间中更早的一个。组封口后等待剩余子请求完成。
3. 从就绪队列分批取出请求。取出时先摘链，再处理超时，因为取消传播可能同时移除其他排队节点。前驱成功会唤醒后继，失败沿依赖链迭代传播，避免深层递归。
4. 分发器先检查通道顺序屏障。屏障生效期间走帧路径，收到帧回复后解除。允许直投时只对未命中的请求发帧。普通模块遇到帧过大才转入上传，沿用原票号和截止时间。`bus` 控制请求直接返回错误。
5. 推进发送缓冲区，按需再收取直投结果，重试等待中的命令，最后更新描述符、关注事件和下次唤醒时间。

## Reactor 唤醒和计时

每个连接固定归属一个 Reactor。归属线程直接维护就绪队列，在处理连接期间保留事件标志。[跨线程收件箱](../core/bus/src/kernel/reactor_queue.c) 按来源 Reactor 分开链头，各占一条缓存行。归属线程自己的下标留给外部生产者。收件箱只传递事件，消息顺序仍由连接出站队列保证。

1. 生产者用原子按位或合并同一连接的事件。只有把事件位从零改为非零的生产者可以写入链指针并发布节点。即使事件来自多个来源，同一连接也只占一个节点。
2. 消费者准备休眠时通过 CAS 把空链头从 0 改为 1。生产者如果先发布，消费者就能取走节点。如果先登记休眠，首次发布的生产者会看到 1 并负责唤醒。多个来源可以分别请求唤醒。
3. 消费者原子摘取一批节点，逐个保存下一节点，再清空事件位。生产者从此可复用该节点。消费者通过本地就绪链将本批恢复为发布顺序，再追加到已有就绪队尾。不同来源不保证全局先后。
4. 断连时先摘除路由和请求，确保针对该连接的生产者都已退出。若仍有残留事件，归属线程收取相关批次，跳过待释放连接，保留其他连接。取消的最坏开销与扫描的待收取节点数成正比。

连接出站锁仍保护帧序号、排队和写入预算。

| 计时位置 | 数据结构 | 到期动作 |
|---|---|---|
| 客户端 | 每个活跃计时页在最小堆中占一项，页内用位图标记 | 只检查到期页。请求完成后按保留期重新登记，领取时撤销。旧页时间可以导致一次提前检查 |
| Broker 分片 | 256 桶时间轮，每格 100 ms | 向上取整选桶，跨越多圈最多扫描一圈。逐条检查绝对时间，未到期的记录留在原桶。`INT64_MAX` 不入轮 |

## 分片访问与维护

[分片访问协议](../core/bus/src/kernel/route_access.h)由 [Reactor](../core/bus/src/bus_reactor.c) 根据当前线程身份选择路径。每个分片的两个状态位独占一条缓存行。

- 归属线程进入时写入 `active`，随后检查 `paused`。未暂停时直接操作分片，离开时以 release 清除 `active`。请求分配、本地取消、回复消费和超时回收通常走这条路径。
- 维护者持有 Broker 注册锁，设置 `paused` 后等待 `active` 清零。双方先写后读使用顺序一致性，确保不会同时误以为对方尚未进入。归属线程遇到暂停先撤回 `active` 再等待注册锁释放。
- 跨分片借槽、访问其他分片的流状态、同步代投只暂停目标分片。这些操作之间仍由注册锁串行化。注册表修改、断连、Trace 配置和精确快照暂停全部分片。
- 禁止在分片内嵌套进入其他分片或获取注册锁。借用的对象在退出前完成同步编码，异步队列仅持有自己的数据。

## 追踪一次跨 Reactor 回复

1. Broker 进入分片后申请槽位和票号，填充 Pending 记录，挂入取消索引和时间轮。首选分片满时可以向其他分片借槽，票号中的 owner 标明记录所在的分片。
2. 模块所在 Reactor 收到符合条件的小回复，向对应队列写入票号、来源模块 ID 和正文副本，再发布队头，最后标记来源并按需唤醒。队列不借用解码缓冲区。
3. 消费者在分片内核对完整票号和目标模块 ID。通过后恢复调用方原始 ID 并投递。错误来源、迟到或重复的回复不能删除新的请求。
4. 在归还请求槽前先摘除时间轮和取消索引，释放共享槽并解除流绑定。消费者读完本批全部数据才发布新队尾。
5. 队列已满时，本条回复尚未发布。原投递路径进入目标分片排空前一批，再处理当前回复。已经发布的回复不能再次投递。切换目标分片时，只有上一个队列的队尾追上队头才能跳过排空。通知位清零时，消费者可能还在投递。

## 组合规则

### 预算与正文借用

所有分片可用额度加上已预留且尚未归还的字节数等于初始化上限。控制帧不占数据帧预算。跨核归还和调整 Reactor 数量都要保持额度守恒。每次成功预留必须恰好归还一次。预算锁是末级锁，持有期间禁止进入分片、获取连接锁或执行 I/O。预算快路径的原子操作不负责发布消息正文。

客户端取件号、Broker 配对记录和执行方正文借用分别管理。进程内直投可以绕过 Broker Pending。客户端取消、超时或领取结果后，模块仍可能读取旧正文。只有停止发放新借用且仅剩所有者自己的引用时，才能原地复用 Packet。否则新请求使用另一个 Packet，旧对象由最后一个持有者回收。

### 位图与票号

位图初始化只开放真实容量内的槽，支持 0 到 65,536 个初始成员。叶位为 1 表示槽可用，上层位为 1 表示子树非空。空集返回 -1，槽 0 有效。

Broker 票号第 63 位留给直投，位 62 到 20 为 43 位代际，位 19 到 16 为 owner，低 16 位为槽号。代际回绕跳过 0。槽表分配身份，完整票号保存在稳定的 Pending 记录中。外部票号必须先通过 `xb_pending_get` 校验，不能直接拿低位归还槽。代际只在同一实例和有效使用期内区分身份，不能作为永久 ID。

### 批量发布

队列容量必须为 2 的幂，游标按无符号整数回绕。生产者用 release 发布队头，消费者用 acquire 获取快照。消费者用 release 归还队尾，生产者用 acquire 确认可复用空间。快照中的位置在归还前独占。切换目标分片或回退时，代为排空的线程必须遵守相同的串行消费约束。

## 四张表的边界

| 表 | 查找方式 | 生命周期 |
|---|---|---|
| [连接表](../core/bus/src/kernel/connection_table.c) | 紧凑数组，连接记录自己的下标 | 接入线程添加，删除时将末项移到空位并更新反向下标。停机在锁内摘取，锁外释放 |
| [模块表](../core/bus/src/kernel/module_table.c) | 开放寻址名称索引，另存注册顺序 | 只发布握手已成功排入 ACK 的模块。同名客户端断开时不能摘掉模块 |
| [路由表](../core/bus/src/kernel/route_table.c) | MID 定位地址槽，再核对完整 MID | 维护地址代际、占用和就绪位。通过目标校验后再检查 method、操作名和 verbs |
| [客户端取件表](../core/bus/src/kernel/ticket_table.hpp) | 每页 64 个槽，每块 64 页，按票号直接定位 | 单个 Client 的推进者分配和回收，页和块在所有发布者退出前保持地址稳定 |

### 注册与撤销

连接表受 Broker 的 `lock` 保护。模块表和路由表的修改先持有该锁，然后暂停全部分片，完成修改后逆序恢复。普通请求进入分片后可借用路由对象，借用不得越过本次分片访问。

- `xb_modules_prepare` 检查名称和容量，为模块预分配 MID。握手失败时放弃本次代际，不对外发布。
- `xb_modules_publish` 在同一个注册临界区内同步更新注册顺序、名称索引及数字路由。处于未就绪状态的目标返回 `XBUS_ERR_NOT_READY`。
- `xb_routes_ready` 只给当前槽内身份匹配的连接置位。旧 MID 查询失败时不会退回同名模块。
- `xb_modules_remove` 先核对连接身份，修复哈希表探测链，再撤销数字地址并保持其余模块的注册顺序。断连清理仍由 Broker 统一协调。
- `bus_hot.c` 继续负责热点边缓存、固定代际与撤销。路由表不持有该缓存的引用。

### 取件和复用

客户端票和 Broker 票具有不同编码。客户端票低 6 位为槽号，位 60 到 62 决定页号宽度。客户端从进程共享计数器按段领取代际，耗尽时拒绝发号。查找必须同时满足页存在、槽已占用、完整票号一致。

取件表初始化槽时，调用方先准备正文。初始化异常不会置占用位。领取结果时，Client 先解除计时登记，再归还槽，更新页修订号并清除就绪位。取件表不负责依赖传播、超时处理和正文借用。跨通道需要严格顺序时使用 `after`。

## 验证

从开源版根目录执行以下命令。`bus.kernel_*` 测试可独立运行，不依赖文件系统监听。

```sh
cmake -S . -B build/kernel -DBUILD_TESTING=ON
cmake --build build/kernel -j 4 --target \
  xbus_kernel_fault_test xbus_kernel_bench xbus_kernel_models_test xbus_kernel_registry_test xbus_kernel_tickets_test xbus_kernel_runtime_test xbus_kernel_wire_test \
  xbus_kernel_behavior_test xbus_kernel_inbox_test xbus_kernel_route_access_test xbus_watch_order_pair_test \
  xbus_module_index_test xbus_bitmap_test xbus_reactor_budget_test xbus_reactor_routing_test \
  xbus_async_test xbus_async_isolation_test xbus_hot_route_test xbus_shared_route_test
ctest --test-dir build/kernel --output-on-failure \
  -R '^bus\.(kernel_.*|watch_order_pair|module_index|bitmap|reactor_(budget|routing)|async(_pool|_isolation)?|(hot|shared)_route(_pool)?)$'
```

| 测试 | 主要覆盖 |
|---|---|
| `bus.kernel_models` | 位图跨层边界、代际回绕、独立预算池、队列饱和与游标回绕、10 万条跨线程消息 |
| `bus.kernel_registry` | 连接表换位、握手失败、模块槽满、旧 MID、迟到 READY、方法校验、收件箱事件合并和时间轮边界 |
| `bus.kernel_inbox` | 四个生产者共享或分开发布，验证事件合并、唤醒、载荷可见性、节点复用与取消 |
| `bus.kernel_route_access` | 归属线程、外部借用和全局维护并发写入，验证暂停范围、互斥和数据可见性 |
| `bus.kernel_tickets` | 4,097 张票跨块扩页、跨客户端隔离、初始化失败和原槽复用 |
| `bus.kernel_runtime` | 四线程提交、等待重试、关闭唤醒、超时摘链、跨页计时、组取消和 4,097 个节点的错误传播、混合分发和顺序屏障 |
| `bus.kernel_wire` | 逐字节分帧、损坏的 TLV、字段复用、二进制正文、握手粘包、半帧超时、背压和描述符传递 |
| `bus.kernel_behavior` | 注册失败回滚、就绪、租约、跨分片取消、碰撞、自调用、断连和停机 |
| `bus.kernel_fault` | 注入传输故障和内存分配失败，检查清理与资源归还 |
| `bus.kernel_policy`、`bus.kernel_soak` | 调度、配额、断连与重新注册 |
| `bus.kernel_governance` | 异步客户端和模块的限流、公平性及背压 |
| `bus.kernel_benchmark` | 多分片事务路径冒烟测试 |
| `bus.watch_order_pair` | 两个 Reactor 并发处理注册和订阅，先交付快照再交付事件 |
| `bus.module_index`、`bus.bitmap`、`bus.reactor_routing` | 哈希冲突、旧票迟到、跨分片借槽和逆序回复 |
| `bus.reactor_budget` | 并发调拨、跨核归还和精确快照 |
| 异步、直投和共享路由测试 | 取消后取件槽复用、旧正文仍被读取、客户端隔离和回退路径 |

### 跨线程收件箱基准

```sh
cmake -S . -B build/kernel -DCMAKE_BUILD_TYPE=RelWithDebInfo -DBUILD_TESTING=ON
cmake --build build/kernel --target xbus_inbox_bench xbus_async_test -j 4
./build/kernel/tests/xbus_inbox_bench
./build/kernel/tests/xbus_async_test scale 4
```

第一个程序分别启动 1 个和 4 个生产线程，每个线程使用独立的来源入口和 32 个连接循环提交 65,536 次写事件。一个消费者持续收取，校验每个来源的顺序并确认节点可复用。测量范围包含线程间交接与确认，不含休眠、fd 唤醒或网络收发。第二个程序单独测量真实请求的帧路径与本地直投路径。

### 断连清理基准

```sh
cmake -S . -B build/kernel -DCMAKE_BUILD_TYPE=RelWithDebInfo -DBUILD_TESTING=ON
cmake --build build/kernel --target xbus_disconnect_bench -j 4
./build/kernel/tests/xbus_disconnect_bench
```

基准使用四个分片，分别改变无关请求和待清理请求数量。每组预热 20 次，采样 501 次。输出为纳秒级中位数和第 95 百分位数。测量只覆盖单线程调用 `xb_conn_cleanup` 的时间，不包含准备请求、关闭文件描述符和并发争锁。端到端吞吐另用 `xbus_async_test scale 4` 测量。
