# Dubbo 原理、层级处理与 NIO 的关系

> 本文是对 `笔记.md` 的展开。`笔记.md` 里记的两条线索——"能否快速在各个服务器间建立连接"、"序列化与反序列化机制快不快"——正好对应 Dubbo 的 **remoting 传输层**和 **serialization 序列化层**，本文把这两层放进完整分层里讲清楚，并说明它们脚下的地基是 NIO。

---

## 0. 一句话总览

- **Dubbo 的原理**：把"远程调用"伪装成"本地方法调用"。代价是必须自己解决：怎么找到服务地址（注册发现）、怎么把 Java 对象变成字节（序列化）、怎么把字节送到对面（传输）、对面收到后怎么反射调回本地方法（代理 + 协议）。
- **Dubbo 的层级**：10 层，每层都是**可插拔的 SPI 扩展点**，靠一个 `URL` 对象把配置串起来。这是 Dubbo 设计的精髓——不是"写死一条链路"，而是"每层都留插槽"。
- **与 NIO 的关系**：Dubbo **自己不碰 socket**。2.x 时代可选 Mina/Netty，2.7+ 默认 Netty4，3.x 只剩 Netty4。socket 读写、粘包拆包、线程模型全部由 Netty 基于 NIO 实现。**NIO 是 Dubbo 高性能的物理地基，Dubbo 是建在 NIO 之上的 RPC + 服务治理层。**

---

## 1. Dubbo 原理总览

### 1.1 三个角色

| 角色 | 职责 |
|---|---|
| **Provider（提供方）** | 实现接口，启动时把 `ip:port/接口名` 注册到注册中心，并监听端口接收调用 |
| **Consumer（消费方）** | 注入接口（代理对象），启动时从注册中心订阅地址列表，本地缓存并发起远程调用 |
| **Registry（注册中心）** | 只存地址、只推变更，**不参与数据面通信**（ZK / Nacos / Redis / multicast） |

外加两个可选角色：**Config Center**（配置中心，ZK/Apollo/Nacos）、**Monitor**（监控中心）。

### 1.2 两条主线流程

**Provider 启动（暴露）：**
```
@DubboService 实现类
  → ServiceConfig.export()
  → 代理包装（JDK 动态代理 / ByteBuddy Wrapper）得到 Invoker
  → 过滤器链（Filter SPI）
  → DubboProtocol.export() 打开 Netty Server 端口
  → RegistryProtocol.export() 把 URL 注册进注册中心
  → 等待调用
```

**Consumer 调用（引用）：**
```
@DubboReference 注入的是接口的代理对象
  → 代理.invoke() → RpcInvocation（方法名 + 参数 + attachments）
  → 集群容错层（Cluster）：选节点（Directory→Router→LoadBalance）
  → 过滤器链
  → DubboInvoker → ExchangeClient → NettyChannel → socket
  → DefaultFuture 阻塞等待响应，requestId 做异步转同步
```

### 1.3 三个关键机制

1. **面向接口的动态代理**——业务代码里没有一行网络代码，`@DubboReference` 注入的其实是代理对象。
2. **SPI 扩展点机制**——`ExtensionLoader` + `@SPI` / `@Adaptive` / `@Activate`。`@Adaptive` 让框架在运行时根据 URL 参数决定用哪个实现（例如 `protocol` 参数决定用 dubbo 还是 triple 协议）。
3. **URL 作为统一配置载体**——Dubbo 把"配置"全部编码成 URL 的 key-value：
   `dubbo://192.168.1.10:20880/com.demo.UserService?version=1.0.0&timeout=3000&serialization=hessian2&cluster=failover`
   这也是 `笔记.md` 里"配置覆盖关系"的来源：URL 参数合并时，**方法级 > 接口级 > 全局**；同级冲突时**消费方 > 提供方**。

---

## 2. 分层架构（Dubbo 到底分了哪些层）

从上到下，一次调用会依次穿过这些层：

```
┌──────────────────────────────────────────────────────────────┐
│ ① 业务/接口层       com.demo.UserService                     │  ← 业务只看到接口
├──────────────────────────────────────────────────────────────┤
│ ② 代理层 ProxyFactory                                        │  ← 把接口调用翻译成 Invoker 调用
│    JdkProxyFactory / JavassistProxyFactory / ByteBuddy…      │
├──────────────────────────────────────────────────────────────┤
│ ③ 配置层 ConfigCenter（ZK/Apollo/Nacos）                     │  ← 动态配置、开关、路由规则
├──────────────────────────────────────────────────────────────┤
│ ④ 注册发现层 Registry / ServiceDiscovery                     │  ← 找地址：ZK/Nacos 注册+订阅+推送
│    RegistryProtocol / RegistryDirectory / ZookeeperRegistry  │
├──────────────────────────────────────────────────────────────┤
│ ⑤ 集群治理层 Cluster                                         │  ← 选谁：容错 + 路由 + 负载均衡
│    MockClusterInvoker → AbstractClusterInvoker               │
│    (Directory → RouterChain → LoadBalance)                   │
├──────────────────────────────────────────────────────────────┤
│ ⑥ 过滤器层 Filter（SPI，可叠加）                             │  ← 横切：超时、限流、鉴权、日志、降级
│    TimeoutFilter / AccessLogFilter / GenericFilter / …        │
├──────────────────────────────────────────────────────────────┤
│ ⑦ 协议层 Protocol                                            │  ← 报文格式：dubbo / triple / rest / injvm
│    DubboProtocol / TripleProtocol / InjvmProtocol            │
├──────────────────────────────────────────────────────────────┤
│ ⑧ 序列化层 Serialization                                    │  ← 对象→字节：hessian2/fastjson2/protobuf/kryo
│    Hessian2Serialization / Fastjson2Serialization / …         │
├──────────────────────────────────────────────────────────────┤
│ ⑨ 传输层 Transport / Transporter / Exchanger                 │  ← 连接管理、编解码、心跳、重连
│    NettyClient / NettyServer / NettyChannel / ExchangeCodec   │
├──────────────────────────────────────────────────────────────┤
│ ⑩ 网络 IO 层：NIO / Netty Reactor                           │  ← 真正的 socket 读写在这里
│    Channel / ByteBuffer / Selector / epoll                   │
└──────────────────────────────────────────────────────────────┘
```

**记忆法**：①②③ 管"面向谁"，④⑤⑥ 管"找谁、怎么兜底"，⑦⑧ 管"长什么样"，⑨⑩ 管"怎么送过去"。

---

## 3. 一次调用的逐层处理（带类名）

### 3.1 消费端（Consumer）

| 步骤 | 发生在哪层 | 具体做了什么 |
|---|---|---|
| 1 | 代理层 | `InvokerInvocationHandler.invoke()` 被业务代码触发，构造 `RpcInvocation`（method、参数、attachments） |
| 2 | 代理层 | `AbstractProxyInvoker.invoke()` → `InvokerInvocationHandler` 反射调用到真实 `Invoker` |
| 3 | 集群层 | `MockClusterInvoker`：若配置了 mock（`mock=force:return null`），直接短路返回，不发网络请求 |
| 4 | 集群层 | `AbstractClusterInvoker.invoke()`：从 `Invoker` 列表中选节点 —— `Directory` 取地址列表 → `RouterChain` 路由（按参数、标签、区域）→ `LoadBalance` 负载均衡（random/roundrobin/leastactive/consistenthash） |
| 5 | 集群层 | 容错策略 `Cluster`：failover（默认重试 2 次）/ failfast / failsafe / forkjoin / broadcast / available / mergeable / zone-aware。失败后走下一个节点 |
| 6 | 通用层 | `AbstractInvoker.invoke()`：超时计时、参数校验、Metrics 埋点、异常统一包装 |
| 7 | 过滤层 | `ProtocolFilterInvoker` 按 `@Activate` 顺序构建过滤器链（超时、并发限制、TPS 限制、可信 IP、访问日志、降级） |
| 8 | 协议层 | `DubboInvoker.doInvoke()` → `ExchangeClient.request()`，构造 `Request`（带唯一 requestId）放入 `DefaultFuture` 的全局 Map，然后 `future.get()` 阻塞等待 |
| 9 | 传输层 | `HeaderExchanger` → `NettyChannel.writeAndFlush()` → Netty pipeline → `socket.write()` |
| 10 | IO 层 | Netty IO 线程（Reactor）执行真正的 `write` 系统调用 |

响应回来时：Netty IO 线程解码 → `Response` 按 requestId 找到 `DefaultFuture` → `future.complete(result)` → 唤醒第 8 步阻塞的业务线程。**这就是"异步转同步"：TCP 是全双工异步的，但用户代码写成了同步方法。**

### 3.2 提供端（Provider）

| 步骤 | 发生在哪层 | 具体做了什么 |
|---|---|---|
| 1 | IO 层 | `NettyServer` 的 boss 线程 accept 连接，交给 worker（IO）线程 |
| 2 | IO 层 | Netty `ByteToMessageDecoder` 读字节 → `NettyCodec` → `DubboCodec`/`ExchangeCodec` 解码（**这里就解决了粘包/拆包**） |
| 3 | 传输层 | `MultiMessageHandler` 拆批量包 → `HeartbeatHandler` 处理心跳 → `HeaderExchangeHandler` 处理请求-响应配对 |
| 4 | 线程模型 | `AllChannelHandler`（`dispatcher=all`，默认）把事件**从 IO 线程丢到业务线程池**，IO 线程立刻回去处理下一个事件 |
| 5 | 协议层 | `DubboProtocol$ExchangeHandler.handleRequest()` → `handler.reply(channel, invocation)` |
| 6 | 反序列化 | `DecodeableRpcInvocation` 把字节反序列化成方法名 + 参数对象 |
| 7 | 业务层 | `Invoker` → `AbstractProxyInvoker` → 反射调用 `UserServiceImpl.sayHello()` |
| 8 | 结果 | 结果封装成 `RpcResult` → 编码 → 写回连接 |

> **关键点**：第 4 步是 Dubbo 性能的核心设计。IO 线程只做"收发字节 + 编解码"，业务逻辑绝不占用 IO 线程，否则一条慢 SQL 会拖垮整台机器上所有连接的读写。

---

## 4. 协议与编解码：Dubbo 是怎么解决"粘包/拆包"的

### 4.1 Dubbo 协议包结构（16 字节固定头 + body）

```
 0      1      2      3      4                    11     12          15    16
 ┌──────┬──────┬──────┬──────┬─────────────────────┬─────┬────────────┬──────────┐
 │ magic│ flag │status│ rsv  │     request id (8B)  │len  │ body len(4B)│  body    │
 │0xdabb│      │      │      │                     │     │            │          │
 └──────┴──────┴──────┴──────┴─────────────────────┴─────┴────────────┴──────────┘
   ↑  魔数：一眼认出是不是 Dubbo 包        ↑ 4字节长度：一次读多少 body 的依据
```

- `magic = 0xdabb`：协议魔数；
- `flags`：位标志位，区分请求/响应、单向/双向、是否为心跳事件、序列化方式编号；
- `request id`：8 字节，用于请求-响应配对（`DefaultFuture` 靠它匹配 Future）；
- `body length`：4 字节 —— **这就是解决粘包的钥匙**。

### 4.2 拆包逻辑

TCP 是字节流，没有消息边界。所以解码分两步：

1. 先读满 **16 字节头**，从中取出 body length；
2. 再读满 `body length` 字节，才算一个完整报文。

`ExchangeCodec`（remoting 层，负责头）+ `DubboCodec`（protocol 层，负责 body 业务字段）组合完成。Netty 侧由 `NettyCodec` 适配成 `ByteToMessageDecoder` / `MessageToByteEncoder`。

> 补充：Dubbo 3 的 `triple` 协议走 HTTP/2，天然有帧边界，不需要自己拆包——这也是它能跨语言互通 gRPC 的原因之一。

---

## 5. 线程模型：Dubbo 在 NIO 之上的关键抽象

Dubbo 的线程模型分两层，**很多人调参时分不清**：

| 层 | 配置项 | 作用 | 默认值 |
|---|---|---|---|
| **dispatcher** | `dispatcher` | 决定**哪些事件离开 IO 线程** | `all`（所有消息+连接事件都进业务线程池，最安全） |
| **threadpool** | `threadpool` / `threads` / `queues` | 决定**离开 IO 线程后用哪个池执行** | `fixed`，200 线程 |

- `all`（默认）：请求、响应、心跳、连接事件全部丢业务线程池 → IO 线程永远不阻塞。
- `message`：只有请求/响应进线程池，心跳等留在 IO 线程。
- `execution`：只有请求进线程池（适合消费端），响应留在 IO 线程。
- `direct`：全在 IO 线程执行（最快，但业务不能阻塞）。
- `connection`：连接事件串行有序执行。

**IO 线程数**：`NettyServer` 里是 `Math.min(Runtime.getRuntime().availableProcessors() + 1, 32)`，可通过 `iothreads` 调整。超过 32 核的机器要手动调大，否则 IO 成为瓶颈。

**消费端优化**：`ThreadlessExecutor` —— 回调直接在**发起调用的业务线程**里执行，省掉一次线程池切换。

**线程池打满时**：Dubbo 不会让消费方干等到超时，而是快速返回一个 `SERVER_THREADPOOL_EXHAUSTED` 响应，把压力尽早暴露出来。

---

## 6. Dubbo 与 NIO 的关系

### 6.1 分层映射

```
┌─────────────────────────────────────────────┐
│  Dubbo 协议层 / 序列化层 / 集群层 / 过滤器层 │   ← Dubbo 自己实现
├─────────────────────────────────────────────┤
│  Dubbo remoting 层 (dubbo-remoting-netty4)  │   ← Dubbo 抽象：Transport / Channel / Codec
│    NettyClient / NettyServer / NettyChannel  │
├─────────────────────────────────────────────┤
│  Netty 4                                    │   ← Reactor 模型、Pipeline、ByteBuf
├─────────────────────────────────────────────┤
│  JDK NIO / Netty native epoll                │   ← Channel / Buffer / Selector
├─────────────────────────────────────────────┤
│  Kernel TCP/IP                              │
└─────────────────────────────────────────────┘
```

### 6.2 Dubbo 在 NIO 之上的封装

| NIO 原语 | Dubbo/Netty 的封装 | 作用 |
|---|---|---|
| `SocketChannel` | `NettyChannel` / `NettyClient` / `NettyServer` | 长连接管理、心跳、重连 |
| `ByteBuffer` | `ByteBuf`（池化、堆外） | 低分配、低 GC |
| `Selector` | `NioEventLoop`（Reactor 线程） | IO 多路复用 |
| `epoll`（Linux 原生） | `netty-transport-native-epoll` | 绕过 JDK Selector 封装开销 |
| 手写拆包 | `ExchangeCodec` + `DubboCodec` | 粘包/拆包 |
| `FutureTask` | `DefaultFuture`（Dubbo 3 用 `CompletableFuture`） | 异步转同步 |

### 6.3 版本上的差异

- **Dubbo 2.7**：`transport` 参数可选 `netty` / `netty4` / `mina`；默认 netty4。
- **Dubbo 3.x**：只保留 **netty4**（模块 `dubbo-remoting-netty4`），Mina 被彻底移除。
- **Netty 5 的 epoll/IOCP**：Netty 5 停留在 beta，Dubbo 3 用的是稳定的 Netty 4.1。
- **JDK Selector 的平台差异**：Linux 上 JDK 8+ 的 `EPollSelectorImpl` 是 epoll 的 Java 封装；Windows 上是 `WindowsSelectorImpl`（select 实现，有 fd 数量限制与全量扫描开销）。所以高性能场景在 Linux 上通常额外引入 native epoll transport。

---

## 7. NIO 到底是怎么提升性能的

### 7.1 起点：BIO 的三个瓶颈

传统阻塞 IO：**一个连接一个线程**。

- 每个线程默认栈 1MB，1 万连接 = 10GB 内存，且线程数受 OS 限制；
- 线程上下文切换（save/restore 寄存器、缓存）成本高；
- `read()` 没数据就阻塞，CPU 空等。

> 这就是经典的 **C10K 问题**：单机能不能撑住 1 万并发连接。

### 7.2 NIO 的六个提升点

**① IO 多路复用：一个线程管上万连接**

```
BIO:  Connection1→Thread1   Connection2→Thread2   ... N个连接 N个线程
NIO:  Selector (1~几个线程) ← 监听 → Channel1, Channel2, ... Channel10000
```
Linux 上 Selector 底层是 `epoll`，内核在连接"就绪"时主动通知，不需要用户态轮询。

**② 就绪通知代替轮询：从 O(n) 到 O(1)**

| | 机制 | 复杂度 | 限制 |
|---|---|---|---|
| `select` | 每次调用要把所有 fd 拷进内核数组再遍历 | O(n) | fd 数受限（1024） |
| `poll` | 同上，但用链表 | O(n) | 无硬限制但仍全量扫描 |
| `epoll` | 内核维护就绪队列 + 就绪事件回调 | **O(1)** | 无 fd 数量限制 |

每次 `epoll_wait` 只返回"真正有事件"的连接，没有事件就挂起线程不占 CPU。

**③ 非阻塞 + 单线程 Reactor：省线程、省切换、省锁**

- IO 线程固定为 `min(CPU+1, 32)`，而不是"连接数"个线程；
- 一个 IO 线程串行处理多个 Channel → **无锁**，没有竞态、没有 `synchronized`；
- 内存访问局部性好，CPU cache 命中率显著提高；
- 省掉海量线程的调度与上下文切换开销。

**④ 零拷贝：把内存拷贝次数压到最低**

拷贝次数对比（发送 1 个包）：

| 方式 | 用户态↔内核态拷贝 | 系统调用 | 说明 |
|---|---|---|---|
| BIO + 堆内 byte[] | **2 次**（读 1 + 写 1） | 2 | 最朴素 |
| NIO + DirectByteBuffer | **1 次** | 2 | 省掉"内核→堆→用户"中的一次 |
| 零拷贝 `sendfile` / `FileChannel.transferTo` | **0 次**（用户态） | 1 | 数据全程在内核态 |
| Netty `FileRegion` | 0 次（用户态） | 1 | 底层调用 sendfile |
| Netty `CompositeByteBuf`（gather write） | 多次内存拼接 → **1 次** write 系统调用 | 1 | 批量写，减少 syscall |

> **诚实地说**：Dubbo 的常规 RPC 调用**不是**零拷贝的——业务对象先被序列化成 `byte[]`，再拷进 Netty 的 `ByteBuf`，再写 socket。零拷贝主要体现在**文件传输、大报文**等场景。Dubbo 能吃到的是"少一次拷贝 + 少一次 syscall"的红利。

**⑤ 堆外内存 + 池化：削掉 GC 这个隐形杀手**

- `DirectByteBuffer`（堆外）→ 不占 Java 堆，不触发 Full GC，不产生 humongous 对象；
- Netty 默认 `PooledByteBufAllocator`：**复用缓冲区**，避免"每请求一次分配 + 释放"的 GC 抖动；
- 代价：堆外内存不受 JVM 堆参数约束，需要用 `-XX:MaxDirectMemorySize` 和 NMT（`-XX:NativeMemoryTracking=summary`）监控，否则容易踩经典的 `DirectByteBuffer` 泄漏。

**⑥ 写合并与流控**

- Netty 的 `writeAndFlush` 会把多个小包合并成一次写（`writev`），减少系统调用次数；
- 高低水位（watermark）机制给 Channel 加背压，避免弱网下写缓冲无限膨胀直到 OOM。

### 7.3 收益汇总表

| 维度 | BIO | NIO + Netty | 提升来源 |
|---|---|---|---|
| 支持连接数 | 数千（受线程/内存限制） | 十万级 | 线程数与连接数解耦 |
| 内存占用 | 1MB 栈/连接 | 每连接几十 KB | 栈 → 堆外小 buffer |
| CPU 利用率 | 大量线程阻塞等待 | 就绪时才调度 | 就绪通知代替轮询 |
| 上下文切换 | 海量 | 极少 | 线程复用 |
| 锁竞争 | 业务共享线程池 | IO 路径无锁 | Reactor 单线程串行 |
| 系统调用 | 每包多次 | 合并后每包少 | writev / 批量化 |

### 7.4 NIO 的代价（必须知道的坑）

1. **复杂度陡增**：回调地狱、状态机、粘包拆包要自己处理；
2. **堆外内存泄漏**：DirectByteBuffer 靠 Cleaner 回收，引用丢失就泄漏，排查要用 NMT；
3. **ET 模式陷阱**：epoll 边缘触发必须一次读干净，否则不再触发通知；
4. **平台差异**：Windows 上 JDK Selector 仍是 select 实现，fd 受限；
5. **惊群问题**：多线程等同一个 epoll fd 时要小心，Netty 用"一个 EventLoop 一个 epoll 实例"天然规避。

---

## 8. 回到 `笔记.md`：Dubbo 的性能该从哪下手

`笔记.md` 里写的两条，正好对应上面第 ⑨⑩ 层和第 ⑧ 层：

### 8.1 "能否快速在各个服务器间建立连接" → 传输层 & IO 层

| 手段 | 配置 | 说明 |
|---|---|---|
| **长连接复用** | 默认行为 | 一个 consumer ↔ 一个 provider 默认只建 1 条 TCP 连接，所有接口调用复用；连接数由 `connections` / `shareconnections` 控制 |
| **预建连接（预热）** | `lazy=false`（默认） | 启动时就把连接建好，而不是第一次调用时才建，避免首次调用抖动 |
| **IO 线程数** | `iothreads` | 默认 `min(CPU+1, 32)`，高核机器要调大 |
| **原生 epoll** | 引入 `netty-transport-native-epoll` | Linux 上绕过 JDK Selector 封装 |
| **连接保活** | `heartbeat` / `timeout` | 默认心跳周期 60s，检测到对端失联后关闭并重连 |
| **池化缓冲** | Netty 默认 | 减少建连后的首次分配开销 |

### 8.2 "序列化与反序列化机制快不快" → 序列化层

Dubbo 3.x 的选择：

| 协议 | 默认序列化 | 体积 | 速度 | 跨语言 |
|---|---|---|---|---|
| `dubbo`（经典） | **hessian2** | 中 | 中 | 是 |
| `dubbo` + 3.2.0+ 双方均有 fastjson2 | **fastjson2**（自动协商） | 小 | 快 | 是 |
| `triple`（Dubbo 3 主力） | **protobuf**（官方推荐） | **最小** | 快 | 是，兼容 gRPC |

> Dubbo 官方从 3.3.0 起仍默认 `dubbo` 协议，但**新系统推荐显式使用 `triple`**。

优化手段：
- 换更省的序列化（protobuf > fastjson2 > hessian2）；
- 报文压缩：`compress=gzip`（**注意 CPU 换带宽**，高比例小包慎用）；
- 精简 `attachments`（每次调用都随包传输的元数据）；
- 大报文改用 `triple` 流式（Streaming），避免一次性占用大 buffer；
- 默认 payload 上限 8MB，超大对象先拆分。

---

## 9. 总结（背这一段就够面试讲）

1. **原理**：Dubbo 用**动态代理 + SPI 扩展点 + URL 统一配置**三件套，把远程调用伪装成本地方法调用；注册中心只管地址不管流量，消费端靠 `Cluster`（容错+路由+负载均衡）选节点。
2. **层级**：从业务接口到 socket 共 10 层，每层一个 SPI 插槽：代理 → 配置 → 注册发现 → 集群治理 → 过滤器 → 协议 → 序列化 → 传输 → 网络 IO。**一次调用会自下而上穿过全部 9 层**。
3. **与 NIO 的关系**：Dubbo 不碰 socket，底层是 Netty4（2.7 可选 Mina，3.x 只有 Netty4）。Dubbo 在 NIO 之上封装了 `Transport/Channel/Codec`、粘包拆包（16 字节头 + body length）、心跳重连、`DefaultFuture` 异步转同步，以及 `dispatcher` + `threadpool` 两层线程模型。
4. **NIO 为什么快**：① IO 多路复用，线程数与连接数解耦；② epoll 就绪通知，O(n) 扫描变 O(1)；③ 非阻塞 + 单线程 Reactor，无锁、无上下文切换、cache 友好；④ 零拷贝/少拷贝（DirectByteBuffer 少一次、sendfile 零次、writev 合并 syscall）；⑤ 堆外内存 + ByteBuf 池化，削掉 GC；⑥ 写合并 + 水位背压。
5. **代价**：复杂度高、堆外内存泄漏需 NMT 监控、Windows 上 JDK Selector 仍是 select 有 fd 限制、ET 模式需一次读干净。

---

## 10. Dubbo 的通信协议是 HTTP 吗？有比 HTTP 更快的协议吗？

### 10.1 结论先说

- **默认不是 HTTP。** Dubbo 默认的 `dubbo://` 是 **Dubbo 私有的二进制 TCP 协议**，跟 HTTP 无关。
- **Dubbo 的协议层是 SPI 插件**，`protocol` 参数决定用哪个实现（`dubbo` / `tri` / `rest` / `hessian2` / `thrift` / `grpc` …）。
- **"比 HTTP 更快的协议"就是 `dubbo://` 本身**（相对 HTTP/1.1）；而 HTTP/2 也不慢——Triple 正是跑在 HTTP/2 上的。

### 10.2 Dubbo 支持的协议一览（按是否基于 HTTP 分组）

| 协议 URL | 传输层 | 报文格式 | 说明 |
|---|---|---|---|
| `dubbo://` | TCP | **私有二进制** | Dubbo 2/3 默认。快、封闭，跨语言需网关 |
| `tri://` (Triple) | TCP | **HTTP/2** + protobuf | Dubbo 3 主力协议。兼容 gRPC、支持流式、网关友好 |
| `grpc://` | TCP | HTTP/2 | 直接使用 gRPC 协议 |
| `rest://` / `http://` | TCP | HTTP/1.1 + JSON | REST 风格，最通用也最"重" |
| `hessian://` | TCP | HTTP + Hessian2 | Content-Type: `application/x-hessian2` |
| `thrift://` | TCP | Thrift 二进制 | 复用 Thrift 生态 |
| `webservice://` | TCP | HTTP + SOAP/XML | 兼容性最好，开销也最大 |
| `injvm://` | 无网络 | 内存直调 | 同 JVM 内，零网络开销 |
| `redis://` `memcached://` `rmi://` | TCP | 各自协议 | 直接复用第三方协议 |

> 官方协议清单：<https://dubbo.apache.org/zh-cn/docs/references/protocols/>

### 10.3 为什么 dubbo 协议比 HTTP/1.1 快

**① 文本 vs 二进制**

HTTP 的请求行和 Header 是 ASCII 文本，每次都要逐行扫描、按 `:` 切分、转小写；常见请求头加起来 200~500 字节。
Dubbo 是 **16 字节定长二进制头**，字段位置固定，按偏移直接读，解析成本接近零。

dubbo 协议头字段布局（官方 SPEC）：

```
magic(16 bits)=0xdabb │ Req/Res(1) │ 2Way(1) │ Event(1) │ Serialization ID(5)
                  │ Status(8 bits) │ Request ID(64 bits) │ Data Length(32 bits)  = 16 字节
```

**② 没有队头阻塞（HOL）**

HTTP/1.1 在一条 TCP 连接上必须**按顺序**处理请求，前一个没返回，后一个只能排队。
Dubbo 协议每个请求带 8 字节 `requestId`，**多个请求可以并发交错发送、响应乱序返回**，靠 requestId 配对。

**③ 文本序列化的体积膨胀**

JSON 相对二进制序列化通常大 2~3 倍。报文体积直接决定占用带宽和传输耗时——在 RTT 敏感的场景，体积就是延迟。

### 10.4 官方基准测试说了什么（**别迷信"协议即性能"**）

Apache Dubbo 官方压测（4C8G Linux + JDK 1.8，单连接，消费端 32 并发线程）：

| 调用类型 | Dubbo2 协议<br>(hessian2) | Dubbo3 协议<br>(hessian2) | Dubbo3 协议<br>(protobuf) | Triple<br>(protobuf) | Triple<br>(protobuf+hessian2) |
|---|---|---|---|---|---|
| 无参方法 | 30333 ops/s<br>P99 2.5ms | 30414<br>P99 2.4ms | 24123<br>P99 3.2ms | **7016**<br>P99 8.7ms | **6635**<br>P99 9.1ms |
| pojo 返回值 | 8984<br>P99 6.1ms | 12279<br>P99 5.7ms | 21479<br>P99 3.0ms | **6255**<br>P99 8.9ms | **6491**<br>P99 10ms |
| pojo 列表 | 1916<br>P99 34ms | 2037<br>P99 34ms | **12722**<br>P99 7.7ms | **6920**<br>P99 9.6ms | 2833<br>P99 27ms |

官方结论原文：

> "Triple 协议本身是基于 HTTP/2 构建，因此在单条链路上的 RPC 调用并未比基于 TCP 的 Dubbo2 有提升，反而在某些调用场景出现一定下降。但 Triple 协议更大的优势在于**网关穿透性、通用性，以及 Stream 通信模型带来的总体吞吐量提升**。"

两个必须记住的推论：

1. **同为 protobuf，Dubbo 协议比 Triple 快 1.6~3.6 倍**（无参 24123 vs 7016；pojo 21479 vs 6255）。
2. **同样是 dubbo 协议，把 hessian2 换成 protobuf，pojo 列表场景 2037 → 12722，快 6 倍多。**
   → **序列化选型的影响远大于协议选型。** 这条数据比任何"XX 协议更快"的口号都有说服力。

> 压测报告：<https://dubbo.apache.org/zh/docs3-v2/java-sdk/reference-manual/performance/rpc-benchmarking>

### 10.5 那到底该选哪个

| 场景 | 建议 |
|---|---|
| 纯 Java 内部服务，要极致延迟/吞吐 | `dubbo://` + **protobuf** |
| 新项目、跨语言、要被网关/浏览器/gRPC 工具访问、要流式 | `tri://` + protobuf（官方推荐的新项目方案） |
| 需要被外部 HTTP 系统调用 | `rest://`，或**同时暴露 `dubbo://` + `tri://` 双协议**（同一接口多协议暴露，客户端各选各的） |
| 同 JVM 内调用 | `injvm://` |
| 已有 gRPC 体系 | `grpc://` |

> Dubbo 官方从 3.3.0 起默认协议仍是 `dubbo`，但**推荐新系统显式配置 `triple`**——理由是生态与通用性，**不是单链路更快**。

### 10.6 "HTTP 慢"的真正来源（别冤枉 HTTP 本身）

1. **HTTP/1.1 文本头 + JSON 文本体** —— 体积与解析成本双杀；
2. **短连接** —— 每次调用都要三次握手（+TLS 握手）；
3. **没有连接池 / Keep-Alive 没做好**；
4. **层层网关转发** —— 每跳重新封装一次。

换成 **HTTP/2 + protobuf + 长连接** 之后，差距会从"几倍"缩到"百分之几十"。
HTTP/3（QUIC，基于 UDP、无队头阻塞、支持 0-RTT）理论上更优，但 **Dubbo 目前不支持**。

## 11. 性能到底由什么决定（经验排序，影响从大到小）

1. **序列化格式**（体积 + CPU）—— 影响最大，换 protobuf/kryo 往往立竿见影；
2. **报文大小** —— 决定带宽占用、是否触发 MTU 分片与重传放大；
3. **网络 RTT 与链路质量** —— 跨机房 20ms 以上的场景，抠协议毫无意义；
4. **线程模型** —— IO 线程有没有被业务阻塞、上下文切换多不多；
5. **连接管理** —— 长连接、连接池、预建连；
6. **协议本身（dubbo vs HTTP/2）** —— 相对影响最小，但**收益最确定、改造成本最低**。

> 一句话：**先调序列化 → 再看包大小和 RTT → 最后才轮到换协议。**

## 12. 延伸阅读

- Apache Dubbo 官方文档 — 序列化参考：<https://dubbo.apache.org/en/overview/mannual/java-sdk/reference-manual/serialization/serialization/>
- Apache Dubbo 官方文档 — Triple 协议：<https://dubbo.apache.org/zh/docs/references/protocols/tri>
- Apache Dubbo 官方文档 — dubbo 协议：<https://dubbo.apache.org/en/overview/mannual/java-sdk/tasks/protocols/dubbo/>
- 源码入口（Apache Dubbo 3.x）：
  - `dubbo-remoting/dubbo-remoting-api` → `exchange/codec/ExchangeCodec.java`
  - `dubbo-remoting/dubbo-remoting-netty4` → `NettyServer.java` / `NettyClient.java` / `NettyCodec.java`
  - `dubbo-rpc/dubbo-rpc-api` → `cluster/support/AbstractClusterInvoker.java`
  - `dubbo-rpc/dubbo-rpc-default` → `protocol/dubbo/DubboProtocol.java` / `DubboCodec.java`
  - `dubbo-common` → `extension/ExtensionLoader.java`（SPI 机制核心）
