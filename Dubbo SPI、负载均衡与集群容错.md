# Dubbo 的 SPI、负载均衡与集群容错机制

> 本文是对 `笔记.md` 的展开。`Dubbo原理与NIO.md` 讲的是"一次调用怎么从业务代码走到 socket"，本文讲的是**走之前 Dubbo 怎么决策**：用哪个扩展实现（SPI）、调哪一个节点（路由 + 负载均衡）、调失败了怎么办（集群容错）。
>
> **版本口径**：本文所有结论均以 **Dubbo 3.3.7** 官方源码为准（`org.apache.dubbo:dubbo:3.3.7` 及 `dubbo-cluster:3.3.7` 的 sources jar），凡涉及版本差异的地方用 **2.7.23** 源码做了对照。凡源码与网上文章不一致的，以源码为准。

---

## 0. 一句话总览

- **Dubbo 的 SPI 不是 JDK 的 `ServiceLoader`**，是自研的 `ExtensionLoader`：读的是 `META-INF/dubbo/internal/<接口全名>` 这种"接口全名 = 文件名"的配置，key-value 形式，配套 `@SPI` / `@Adaptive` / `@Activate` / `@Wrapper` 四个注解。
- **负载均衡**是 SPI 接口 `LoadBalance` 的 6 个实现，默认 `random`；它只回答"在这批候选节点里挑谁"。
- **集群容错**是 SPI 接口 `Cluster` 的 9 个实现，默认 `failover`；它回答"失败了下一步怎么办"。
- 三者的关系：**Cluster 是总指挥，Router 划定候选集，LoadBalance 在候选集里点一个，Cluster 决定失败后换不换、换几个。**

```
消费端一次调用在"选节点 + 兜底"这条线上的完整路径：

  代理层 invoke()
        │
        ▼
  MockClusterInvoker            ← 配了 mock 就短路返回，不发网络请求
        │
        ▼
  Cluster(=failover)  ── doInvoke 循环 ──────────────────────────┐
        │                                                        │
        │ ① Directory.list(invocation)                          │
        │        └─ RegistryDirectory：拿到地址列表               │
        │        └─ RouterChain.route：路由过滤（条件/标签/脚本） │
        │        └─ 得到候选 Invoker 列表                        │
        │                                                        │
        │ ② initLoadBalance(invokers, invocation)               │
        │        └─ 按 URL 参数 loadbalance 取 LoadBalance 实现   │
        │                                                        │
        │ ③ select(lb, invocation, invokers, selected) ─────────┤
        │        └─ LoadBalance.doSelect：挑一个                  │
        │        └─ 若挑中的已试过 / 不可用 → reselect 再挑       │
        │                                                        │
        │ ④ invokeWithContext(invoker, invocation) ──────────────┘
        │        └─ 失败 → 回到 ① 重新 list + 挑下一个（重试）
        ▼
  协议层 / 传输层 → 网络
```

---

## 1. Dubbo 的 SPI 机制

### 1.1 为什么不用 JDK 的 ServiceLoader

JDK `ServiceLoader` 只能读 `META-INF/services/<接口全名>`，且配置里只能写实现类的全限定名。Dubbo 需要"**名字 → 实现类**"的映射（因为 URL 里写的是 `cluster=failover` 这种短名，不是类名），所以自研了一套。

Dubbo 2.7 起 SPI 配置格式从"只有类名"改成 key-value，源码里 `@SPI` 的注释写明了原因：

> 如果第三方库被静态字段或方法引用，而那个库不存在，类初始化就会失败。旧格式下 Dubbo 无法知道扩展的 id，也就无法把异常和具体扩展对应起来，只能报"加载 mina 失败"。改成 key-value 后就能精确报错。

### 1.2 三个加载策略：配置放哪个目录

`ExtensionLoader` 通过 `LoadingStrategy`（`org.apache.dubbo.common.extension`）决定去哪里读配置。3.3.7 有三个策略实现，按 `Prioritized` 排序后依次加载：

| 策略类 | 目录 | 优先级 | overridden | 用途 |
|---|---|---|---|---|
| `DubboInternalLoadingStrategy` | `META-INF/dubbo/internal/` | `MAX_PRIORITY` | false | **Dubbo 自带**扩展，官方 jar 内部用 |
| `DubboLoadingStrategy` | `META-INF/dubbo/` | `NORMAL_PRIORITY` | true | **用户扩展**放这里，可以覆盖同名官方扩展 |
| `ServicesLoadingStrategy` | `META-INF/services/` | `MIN_PRIORITY` | true | 兼容 **JDK ServiceLoader** 写法 |

> `Prioritized.MAX_PRIORITY = Integer.MIN_VALUE`、`MIN_PRIORITY = Integer.MAX_VALUE`——数值越小越先加载。所以加载顺序是 internal → dubbo → services。
>
> `overridden=true` 表示"同名的后来者覆盖先来者"。internal 是 false，所以 **官方扩展不会被用户扩展顶掉，除非用户在 `META-INF/dubbo/` 里声明同名**（那时用户的在后面加载且 overridden=true，会覆盖 official 的）。
>
> 实际后果：`META-INF/dubbo/` 里写 `failover=com.my.MyFailoverCluster`，就能替换掉官方的 `FailoverCluster`——**Dubbo 允许覆盖内置扩展，这是它做二次开发的主要入口**。

配置文件内容就是 `名字=实现类全名`，一行一个：

```
# META-INF/dubbo/internal/org.apache.dubbo.rpc.cluster.LoadBalance
random=org.apache.dubbo.rpc.cluster.loadbalance.RandomLoadBalance
roundrobin=org.apache.dubbo.rpc.cluster.loadbalance.RoundRobinLoadBalance
leastactive=org.apache.dubbo.rpc.cluster.loadbalance.LeastActiveLoadBalance
consistenthash=org.apache.dubbo.rpc.cluster.loadbalance.ConsistentHashLoadBalance
shortestresponse=org.apache.dubbo.rpc.cluster.loadbalance.ShortestResponseLoadBalance
adaptive=org.apache.dubbo.rpc.cluster.loadbalance.AdaptiveLoadBalance
```

**一行可以写多个名字**（逗号分隔），等价于一个类注册成多个扩展名：

```java
@Override
public String getMethodParameter(...) // 反例参考
// 源码：ExtensionLoader.loadClass → String[] names = NAME_SEPARATOR.split(name);
```

### 1.3 四个注解

| 注解 | 位置 | 作用 | 源码依据 |
|---|---|---|---|
| `@SPI` | 接口上 | 标记这是扩展点接口；`value()` 指定**默认扩展名**；`scope()` 指定作用域 | `SPI.java` |
| `@Adaptive` | 接口的**方法**上 | 运行时根据 URL 参数动态选实现；`value()` 是参数名列表 | `Adaptive.java` |
| `@Activate` | 实现类上 | 声明"什么条件下自动激活"；`group` / `value` / `order` / `onClass` | `Activate.java` |
| `@Wrapper` | 包装类上 | 包装其他扩展（装饰器），`matches`/`mismatches` 控制包谁，`order` 控制顺序 | `Wrapper.java` |

#### `@SPI` 的默认值与作用域

```java
@SPI(Cluster.DEFAULT)              // Cluster.java，DEFAULT = "failover"
public interface Cluster { ... }

@SPI(RandomLoadBalance.NAME)      // LoadBalance.java，NAME = "random"
public interface LoadBalance { ... }
```

`@SPI` 还带 `scope()`（3.x 新增），默认 `ExtensionScope.APPLICATION`，四个取值：

| scope | 实例范围 |
|---|---|
| `FRAMEWORK` | 整个框架共享，跨应用/模块 |
| `APPLICATION` | 一个应用内共享，跨模块（**默认值**） |
| `MODULE` | 一个模块内独享 |
| `SELF` | 自己管自己（如 `ExtensionInjector`） |

作用域由 `ExtensionDirector` 管理：`FrameworkModel → ApplicationModel → ModuleModel` 三层，**子层继承父层的扩展实例**（`ExtensionDirector.getExtensionLoader` 沿 parent 链向上找）。

#### `@Adaptive`：Dubbo 的"运行时多态"

这是 Dubbo SPI 最关键的一步。以 `LoadBalance` 为例：

```java
@SPI(RandomLoadBalance.NAME)
public interface LoadBalance {
    @Adaptive("loadbalance")
    <T> Invoker<T> select(List<Invoker<T>> invokers, URL url, Invocation invocation);
}
```

`@Adaptive("loadbalance")` 意味着：调用 `select` 时，**从传入的 `URL` 里取 `loadbalance` 参数的值**（取不到就用 `@SPI` 的默认值 `random`），再拿这个名字去 `ExtensionLoader` 里取实例。

**实现方式是运行时生成字节码**：`ExtensionLoader.createAdaptiveExtension()` → `AdaptiveClassCodeGenerator.generate()` 生成一个 `Xxx$Adaptive` 类的源码 → 交给 `Compiler`（SPI：`adaptive` / `jdk` / `javassist`）编译 → 加载。

生成的代码大致等价于：

```java
public Invoker select(List invokers, URL url, Invocation invocation) {
    String extName = url.getParameter("loadbalance", "random");  // 找不到就用 @SPI 默认值
    return ((LoadBalance) ExtensionLoader.getExtensionLoader(LoadBalance.class)
                .getExtension(extName)).select(invokers, url, invocation);
}
```

> **这是 Dubbo 与 Spring 的本质差异**：Spring 用编译期/运行期生成代理实现"按条件选 Bean"，Dubbo 是**按 URL 里的一个字符串选实现**，所以 Dubbo 的所有扩展都能被一个 URL 参数动态换掉。
>
> 常见误区：不是所有扩展都走 `@Adaptive`。`Cluster` 的 `join` 方法标了 `@Adaptive`，但**实际调用时用的是 `Cluster.getCluster(scopeModel, name)` 按名字取**（见 `ReferenceConfig`：`Cluster.getCluster(registryUrl.getScopeModel(), cluster, false)`）——URL 参数 `cluster=failover` 决定用哪个 Cluster 实现。

#### `@Activate`：自动激活 + 排序

```java
@Activate(group = CommonConstants.PROVIDER, order = -30000)   // ClassLoaderFilter
@Activate(group = CommonConstants.CONSUMER, value = ACTIVES_KEY) // ActiveLimitFilter
@Activate(group = PROVIDER, order = Integer.MIN_VALUE)           // ContextFilter / ProfilerServerFilter
```

四个属性：

| 属性 | 含义 |
|---|---|
| `group` | 按角色分组：`provider` / `consumer` / `router` 等，调用方传入 group 过滤 |
| `value` | **URL 参数名列表**，URL 里出现其中任意一个就激活（值为空表示"配了但强制关闭"也算激活） |
| `order` | 绝对顺序，**小的在前**（`ActivateComparator`：`a1.order > a2.order ? 1 : -1`） |
| `onClass` | 类路径上存在这些类才激活（`loadClassIfActive` 里 `ClassUtils.isPresent` 判断） |

激活结果的排序规则（`ActivateComparator.compare`）：
1. 先比 `order`，小的在前；
2. `order` 相同时**比类名字典序**（`o1.getSimpleName().compareTo(o2.getSimpleName())`）——源码注释说这是为了"避免两个 filter 在不同加载场景下顺序不一致"。

#### `@Wrapper`：装饰器

`@Wrapper` 标注的类通过构造器接收被包装的扩展实例，实现装饰器模式。`ExtensionLoader.createExtension(name, wrap=true)` 会按 `WrapperComparator` 排序后依次包装。

真实例子：`ScopeClusterWrapper`（`@Wrapper(order = -1)`）包住所有 Cluster 实现，`MockClusterWrapper` 包住 Cluster 用于 mock 短路。

### 1.4 依赖注入：扩展可以注入其他扩展

`ExtensionInjector` 是 SPI 接口，3.3.7 有 4 个实现：

| 名字 | 实现 | 作用 |
|---|---|---|
| `adaptive` | `AdaptiveExtensionInjector` | 注入**自适应**扩展（按 URL 动态选的那个） |
| `spi` | `SpiExtensionInjector` | 注入普通扩展 |
| `scopeBean` | `ScopeBeanExtensionInjector` | 从 Dubbo 内部 Bean 容器取 |
| `spring` | `SpringExtensionInjector` | 从 Spring 容器取 |

`ExtensionLoader.injectExtension` 会扫描扩展类的 **setter 方法**，按参数类型找到对应的扩展注入。所以一个 Filter 可以直接 `setRegistry(Registry)` 拿到注册中心扩展。

### 1.5 扩展实例的生命周期

`ExtensionLoader` 内部有 4 个缓存：

| 字段 | 作用 |
|---|---|
| `cachedClasses` | 名字 → Class（`Holder`，软引用） |
| `extensionInstances` | Class → **原始实例**（不含 wrapper），全局唯一 |
| `cachedInstances` | 名字 → **包装后实例**（含 wrapper 链） |
| `cachedAdaptiveInstance` | 自适应实例 |

创建顺序（`createExtension`）：
```
new 实例 → postProcessBeforeInitialization → injectExtension（依赖注入）
        → postProcessAfterInitialization → [wrapper 包装] → initExtension（Lifecycle.initialize）
```

**注意**：同一 Class 的原始实例是**全局单例**（`extensionInstances` 按 Class 缓存），但按名字取到的**包装后实例是每个名字一份**。

`destroy()` 时会把 `Disposable` 和 `Lifecycle` 实例清理掉——这是 Dubbo 3.x 停机钩子的一环。

---

## 2. 负载均衡（LoadBalance）

### 2.1 接口与选点位置

```java
@SPI(RandomLoadBalance.NAME)   // 默认 random
public interface LoadBalance {
    @Adaptive("loadbalance")
    <T> Invoker<T> select(List<Invoker<T>> invokers, URL url, Invocation invocation);
}
```

调用点：`AbstractClusterInvoker.initLoadBalance`：

```java
return applicationModel.getExtensionLoader(LoadBalance.class)
        .getExtension(invokers.get(0).getUrl()
                .getMethodParameter(RpcUtils.getMethodName(invocation),
                                    "loadbalance", "random"));
```

**关键点：负载均衡是"方法级"配置的**——`@DubboReference(loadbalance = "leastactive")` 或方法级 `loadbalance=xxx`，同名方法可以配不同策略。

### 2.2 六种实现对照

| 名字 | 类 | 算法 | 适用场景 |
|---|---|---|---|
| `random` | `RandomLoadBalance` | **按权重随机** | 默认。无状态、开销最小 |
| `roundrobin` | `RoundRobinLoadBalance` | **平滑加权轮询** | 机器性能一致、要求流量均匀 |
| `leastactive` | `LeastActiveLoadBalance` | 选**活跃数最少**的一批，再在其中按权重随机 | 机器性能差异大、有长尾请求 |
| `consistenthash` | `ConsistentHashLoadBalance` | 一致性哈希（**虚拟节点**） | 需要相同参数打到相同节点（缓存亲和） |
| `shortestresponse` | `ShortestResponseLoadBalance` | 滑动窗口估算**最短响应时间** | 对延迟敏感 |
| `adaptive` | `AdaptiveLoadBalance` | **P2C**（Power of Two Choices） | Dubbo 3.x 新增，自适应负载 |

> **版本差异**：2.7.23 的 `LoadBalance` SPI 只有前 5 个，**没有 `adaptive`**。`adaptive` 是 Dubbo 3.x 才加的 P2C 实现。

### 2.3 权重与预热：所有策略的公共底座

`AbstractLoadBalance.getWeight(invoker, invocation)`：

```java
weight = url.getMethodParameter(methodName, "weight", DEFAULT_WEIGHT);  // 默认 100
if (weight > 0 && timestamp > 0) {
    long uptime = System.currentTimeMillis() - timestamp;
    int warmup = url.getParameter("warmup", DEFAULT_WARMUP);           // 默认 10 分钟
    if (uptime > 0 && uptime < warmup) {
        weight = calculateWarmupWeight((int) uptime, warmup, weight);
    }
}
return Math.max(weight, 0);
```

预热公式：

```java
static int calculateWarmupWeight(int uptime, int warmup, int weight) {
    int ww = (int) (uptime / ((float) warmup / weight));
    return ww < 1 ? 1 : Math.min(ww, weight);
}
```

**含义**：服务刚启动 `uptime` 毫秒时，实际权重从 1 线性涨到配置的 `weight`，耗时 `warmup`（默认 10 分钟）才完全生效。这是为了避免新实例上线瞬间被压垮。

> 坑：`warmup` 默认 **10 分钟**很长。如果你的服务发版频繁，滚动重启期间流量倾斜会很明显，通常会显式调小（比如 `warmup=60000`）。

### 2.4 各算法细节

#### random（默认）

`RandomLoadBalance.doSelect` 的两条路径：

1. **所有 invoker 权重相同** → `invokers.get(ThreadLocalRandom.current().nextInt(length))`，均匀随机；
2. **权重不同** → 构造**前缀和数组** `weights[]`，随机取 `offset ∈ [0, totalWeight)`，二分查找落在哪个区间。

细节：节点数 ≤ 4 时用**线性扫描**前缀和（`if (offset < weights[i])`），> 4 时才用 `Arrays.binarySearch`。这是典型的"小规模优化"。

另外 `needWeightLoadBalance` 判断：只有 URL 里**显式配了 `weight` 或 `timestamp`** 才走加权路径，否则一律均匀随机。

#### roundrobin（平滑加权轮询）

不是简单的取模，而是**Dubbo 借鉴 Nginx 的平滑加权轮询**：

```java
long cur = weightedRoundRobin.increaseCurrent();   // current += weight
if (cur > maxCurrent) { selectedInvoker = invoker; }
...
selectedWRR.sel(totalWeight);                       // current -= totalWeight
```

每个节点维护一个 `current` 累加值，每次选择时全部 `+weight`，选最大的，然后把它 `-totalWeight`。效果是流量按权重**平滑**过渡，不会出现"连续切到同一台然后突然跳走"的抖动。

另外：权重变化会被感知（`if (weight != wrr.getWeight()) wrr.setWeight(weight)`），且有 **60 秒回收机制**——`RECYCLE_PERIOD = 60000`，节点下线后其权重记录会被清理，避免 `methodWeightMap` 无限膨胀。

#### leastactive

先用 `RpcStatus.getStatus(url, method).getActive()` 取每个节点的**活跃调用数**，筛出活跃数最小的一批；只有一批时直接返回；多批时按权重随机。

注意"活跃数"是**消费者本地的计数**（调用发出时 +1，返回时 -1），不是服务端真实并发数，所以它反映的是"这个节点在我这里是堵着的程度"。

#### consistenthash

- 虚拟节点数：`hash.nodes` 默认 **160**；
- 每个物理节点生成 `replicaNumber / 4` 个 MD5，每个 MD5 取 4 个 32 位哈希 → 实际 `replicaNumber` 个虚拟节点；
- **哈希键**：`hash.arguments` 指定用方法的第几个参数做 key，默认 `"0"`（第一个参数）；
- 用 `TreeMap<Long, Invoker>` 存虚拟节点，`ceilingEntry(hash)` 找顺时针第一个。

**关键实现细节**：用 `invokers.hashCode()` 作为"候选集是否变化"的指纹：

```java
int invokersHashCode = invokers.hashCode();
if (oldSelector != null && oldSelector.identityHashCode == invokersHashCode) {
    return oldSelector.select(invocation);   // 复用，避免每次重建哈希环
}
```

候选集变了才重建哈希环——因为重建一次的成本是 O(节点数 × 虚拟节点数)。

#### shortestresponse

用**滑动窗口**估算响应时间：

```java
long getEstimateResponse() {
    int active = rpcStatus.getActive() + 1;
    return getSucceededAverageElapsed() * active;
}
```

即「平均成功耗时 × (当前活跃数 + 1)」——把排队时间也算进去。窗口默认 30 秒（`SHORTEST_RESPONSE_SLIDE_PERIOD`），到期后**异步重置**偏移量（`executorService.execute(...)`，不阻塞调用线程）。

#### adaptive（P2C，3.x 新增）

不追踪所有节点，而是**随机挑 2 个，比负载，选低的**：

```java
int pos1 = random.nextInt(length);
int pos2 = random.nextInt(length - 1); if (pos2 >= pos1) pos2++;
return chooseLowLoadInvoker(invokers.get(pos1), invokers.get(pos2), invocation);
```

节点数正好为 2 时直接比较。负载由 `AdaptiveMetrics.getLoad(serviceKey, weight, timeout)` 给出，**权重和超时都会参与计算**。

P2C 的依据是"**众数法则 / power of two choices**"：随机选 2 个比全量最优，平均表现就接近最优，且复杂度是 O(1) 而非 O(n)。这是 Netflix Ribbon 等系统验证过的结论。

### 2.5 选点之外的"重选"逻辑

`AbstractClusterInvoker.doSelect` 在负载均衡**之外**还加了一层：

```java
Invoker<T> invoker = loadbalance.select(invokers, getUrl(), invocation);
boolean isSelected = selected != null && selected.contains(invoker);   // 是不是已经试过的
boolean isUnavailable = availableCheck && !invoker.isAvailable();       // 是不是不可用
if (isSelected || isUnavailable) {
    Invoker<T> rInvoker = reselect(loadbalance, invocation, invokers, selected, availableCheck);
    ...
}
```

`reselect` 的策略：
1. 优先从**没试过的**节点里选（`reselectCount` 默认 **10** 个候选）；
2. 全试过了 → 从 `selected` 里挑一个**可用**的；
3. 都没有 → 返回 null，调用方退化成取 `invokers.get((index + 1) % size)`（下一个节点）。

`reselectCount` 的存在是为了**防止候选集很大时反复重试导致长时间挂起**。

还有 **sticky（粘滞）** 特性：`cluster.sticky=true` 时，同一消费者会一直用同一个节点（`stickyInvoker`），直到该节点不可用。这能显著提高后端缓存命中率。

---

## 3. 集群容错（Cluster）

### 3.1 接口与包装链

```java
@SPI(Cluster.DEFAULT)   // DEFAULT = "failover"
public interface Cluster {
    @Adaptive
    <T> Invoker<T> join(Directory<T> directory, boolean buildFilterChain);
}
```

3.3.7 的 SPI 声明（`META-INF/dubbo/internal/org.apache.dubbo.rpc.cluster.Cluster`）：

```
mock=org.apache.dubbo.rpc.cluster.support.wrapper.MockClusterWrapper
scope=org.apache.dubbo.rpc.cluster.support.wrapper.ScopeClusterWrapper
failover=...FailoverCluster
failfast=...FailfastCluster
failsafe=...FailsafeCluster
failback=...FailbackCluster
forking=...ForkingCluster
available=...AvailableCluster
mergeable=...MergeableCluster
broadcast=...BroadcastCluster
zone-aware=...support.registry.ZoneAwareCluster
```

> **版本差异**：2.7.23 的列表里**没有 `scope`**（`ScopeClusterWrapper` 是 3.x 才有的），但**多了 `broadcast2`**（3.x 已移除）。

### 3.2 九种策略对照

| 名字 | 类 | 行为 | 适用场景 |
|---|---|---|---|
| `failover` | `FailoverCluster` | **失败重试**其他节点，默认重试 2 次（共 3 次） | **默认**。幂等读操作 |
| `failfast` | `FailfastCluster` | **只调一次**，失败立即抛 | 非幂等写操作（下单、支付） |
| `failsafe` | `FailsafeCluster` | 吞掉异常，返回 `null` | 审计日志等"不能影响主流程" |
| `failback` | `FailbackCluster` | 失败后**后台定时重试**，立即返回 null | 消息通知类 |
| `forking` | `ForkingCluster` | 并行调多个，**谁先返回用谁** | 实时性要求高的查询 |
| `available` | `AvailableCluster` | 只调**第一个可用**节点，不重试 | 单点、无冗余 |
| `broadcast` | `BroadcastCluster` | **调用所有**节点，逐个通知 | 缓存刷新、配置下发 |
| `mergeable` | `MergeableCluster` | 调**所有分组**并**合并结果** | 分组聚合查询 |
| `zone-aware` | `ZoneAwareCluster` | **多注册中心**时按 zone 就近 | 多注册中心/多机房 |

### 3.3 failover：最常用的一个

`FailoverClusterInvoker.doInvoke` 的核心循环：

```java
int len = calculateInvokeTimes(methodName);   // retries + 1
List<Invoker<T>> invoked = new ArrayList<>(); // 已试过的
for (int i = 0; i < len; i++) {
    if (i > 0) {
        copyInvokers = list(invocation);   // 每次重试前重新 list！
        checkInvokers(copyInvokers, invocation);
    }
    Invoker<T> invoker = select(loadbalance, invocation, copyInvokers, invoked);
    invoked.add(invoker);
    try {
        Result result = invokeWithContext(invoker, invocation);
        return result;      // 成功即返回
    } catch (RpcException e) {
        if (e.isBiz()) throw e;   // 业务异常不重试！
        le = e;
    } catch (Throwable e) {
        le = new RpcException(e.getMessage(), e);
    }
}
throw new RpcException(...);
```

三个必须记住的细节：

1. **重试次数 = `retries` + 1**。默认 `DEFAULT_RETRIES = 2`，所以**默认总共调用 3 次**（1 次原始 + 2 次重试）。很多人以为是 2 次。
2. **业务异常不重试**。`e.isBiz()` 为 true 时直接抛出——因为业务失败（比如"余额不足"）重试也没意义，重试反而放大副作用。这是 failfast 与 failover 的核心区别。
3. **每次重试都重新 `list()`**。源码注释说得很清楚："Reselect before retry to avoid a change of candidate `invokers`"——因为注册中心推送可能在这期间改变了节点列表。`invoked` 列表会因此失准，所以 `select` 时要把它作为 `selected` 传进去避免重复选同一个。

另外 `calculateInvokeTimes` 支持**运行时动态指定**：

```java
Object retry = RpcContext.getClientAttachment().getObjectAttachment("retries");
if (retry instanceof Number) { len = ((Number) retry).intValue() + 1; }
```

业务代码可以通过 `RpcContext` 附件改这一次的重试次数（用完即移除）。

> **生产必知**：`failover` + `retries=2` 意味着**最坏情况下延迟是 3 倍**。如果接口 P99 已经接近 timeout，重试会把请求堆在服务端——**写接口必须显式配 `cluster=failfast` 或 `retries=0`**。

### 3.4 failfast

只选一次、只调一次，异常直接抛。源码里同样有 `e.isBiz()` 判断，但业务异常原样抛，网络异常包装成 `RpcException` 并带上"调了哪个节点、用什么负载均衡、哪个方法、哪个版本"。

### 3.5 failsafe

```java
try {
    Invoker<T> invoker = select(loadbalance, invocation, invokers, null);
    return invokeWithContext(invoker, invocation);
} catch (Throwable e) {
    logger.error(...);
    return AsyncRpcResult.newDefaultAsyncResult(null, null, invocation); // 忽略
}
```

**吞掉所有异常返回 null**。注释写明用途："Usually used to write audit logs and other operations"。

### 3.6 failback

失败后**不抛异常、不重试**，而是把调用丢进 `HashedWheelTimer` 后台重试：

```java
failTimer = new HashedWheelTimer(new NamedThreadFactory("failback-cluster-timer", true),
                                 1, TimeUnit.SECONDS, 32, failbackTasks);
failTimer.newTimeout(retryTimerTask, RETRY_FAILED_PERIOD, TimeUnit.SECONDS);  // 5 秒
```

- 重试间隔 `RETRY_FAILED_PERIOD = 5` 秒；
- 重试次数 `retries` 默认 `DEFAULT_FAILBACK_TIMES = 3`；
- 定时器队列容量 `failbackTasks` 默认 100。

**注意**：重试是**无条件重试**（不看是不是业务异常），且**没有"只对可重试操作"的保护**——用 failback 的接口必须自己保证幂等。

### 3.7 forking

并行调多个节点，**谁先返回用谁**：

```java
int forks = getUrl().getParameter("forks", DEFAULT_FORKS);      // 默认 2
int timeout = getUrl().getParameter("timeout", DEFAULT_TIMEOUT); // 默认 1000ms
CompletableFuture.supplyAsync(() -> invokeWithContextAsync(...), executor)
    .whenComplete((v, t) -> { if (t == null) ref.offer(v); ... });
Object ret = ref.poll(timeout, TimeUnit.MILLISECONDS);
```

`ref` 是 `LinkedBlockingQueue<>(1)`——**容量 1，谁先成功谁占位，后来的直接丢弃**。所以 forking 会浪费掉其他节点的计算结果（源注释也自嘲："does not work well with async call"、"need to waste more service resources"）。

**适用**：实时性要求高的查询（比如聚合多个下游取最快）。**不适用**：写操作（会重复执行）。

### 3.8 broadcast

依次调用**所有**节点，失败计数超过阈值才抛异常：

```java
int broadcastFailPercent = url.getParameter("broadcast.fail.percent", 100); // 默认 100
int failThresholdIndex = invokers.size() * broadcastFailPercent / 100;
...
failIndex++;
if (failIndex >= failThresholdIndex) break;
```

`broadcast.fail.percent` 默认 100 表示"全部失败才算失败"；配 0 表示"有一个失败就整体失败"。

每发给一个节点都会**复制一份 `RpcInvocation`**（`new RpcInvocation(...)`，并把 attributes 包成 `Collections.synchronizedMap`），避免多节点共享同一个 invocation 对象。

### 3.9 mergeable

分组聚合：调所有 group，然后用 `Merger` 合并结果。

```java
String merger = getUrl().getMethodParameter(invocation.getMethodName(), "merger");
if (ConfigUtils.isEmpty(merger)) {
    // 没有配 merger → 只调第一个可用的 group
}
```

`Merger` 也是 SPI，3.3.7 提供 `MapMerger` / `ListMerger` / `SetMerger` / 各类型数组 Merger。

**注意**：如果方法没配 `merger`，mergeable 的行为退化成"只调一个 group"，**不会**真的聚合。

### 3.10 zone-aware

多注册中心场景的策略，优先级：

1. **`preferred=true`** 的注册中心优先；
2. 当前请求的 **zone** 与注册中心的 `zone` 相同的优先（zone 从 `RpcContext` 附件 `REGISTRY_ZONE` 取，或用 `ZoneDetector` 自动探测）；
3. 都匹配不上 → **按注册中心权重**做负载均衡；
4. 兜底 → 取第一个可用的。

zone 强制模式（`REGISTRY_ZONE_FORCE=true`）下，找不到同 zone 就**直接抛 `IllegalStateException`**，不降级。

> **谁在用 zone-aware**：`ReferenceConfig` 里，**多注册中心订阅时默认用 `zone-aware`**（`registryUrl.getParameter("cluster", ZoneAwareCluster.NAME)`），而单注册中心/直连用默认的 `failover`。
>
> 注释里还说明了套娃关系：`ZoneAwareClusterInvoker(StaticDirectory) -> FailoverClusterInvoker(RegistryDirectory, routing happens here) -> Invoker`——**先选注册中心，再在注册中心内做 failover**。

### 3.11 MockClusterInvoker：mock 短路

`MockClusterWrapper` 包装所有 Cluster，`MockClusterInvoker.invoke` 检查 URL 的 `mock` 参数：

| `mock` 值 | 行为 |
|---|---|
| 不配 / `false` | 正常调用 |
| `force:return null` | **不调真实服务**，直接返回 null |
| `force:return <值>` | 返回指定值 |
| `fail:return null` | 真实调用，**只有抛业务异常**才返回 null（网络异常照常抛） |

`fail:` 模式的判断逻辑在源码里是：`result.getException() instanceof RpcException && rpcException.isBiz()` 才 mock。

---

## 4. 路由（Router）：负载均衡之前的"缩小候选集"

严格说路由不属于用户问的"SPI/负载均衡/容错"，但它是**理解这三者关系的前提**，所以放在这里。

### 4.1 两套 Router 并存（3.x）

| 体系 | 接口 | SPI 名字 | 说明 |
|---|---|---|---|
| 旧 Router | `org.apache.dubbo.rpc.cluster.Router` | `RouterFactory` | 2.x 体系，3.x 保留兼容 |
| 状态路由 | `org.apache.dubbo.rpc.cluster.router.state.StateRouter` | `StateRouterFactory` | **3.x 主力** |

`StateRouterFactory` 的 3.3.7 实现：

```
mock=MockStateRouterFactory
condition=ConditionStateRouterFactory
service=ServiceStateRouterFactory
app=AppStateRouterFactory
provider-app=ProviderAppStateRouterFactory
standard-mesh-rule=StandardMeshRuleRouterFactory
script-app=AppScriptRouterFactory
tag=TagStateRouterFactory
```

对比 2.7.23 的 `RouterFactory`：`file` / `condition` / `service` / `app` / `tag` / `mock` / `address`——**3.x 少了 file/address，多了 provider-app/mesh/script**。

### 4.2 RouterChain：双链无锁切换

`RouterChain` 用 **main + backup 两条链**实现"更新地址时不影响正在进行的调用"：

```
setInvokers(invokers, switchAction):
  1. 加写锁 → currentChain = backupChain   （先把请求导到旧链）
  2. 拿 mainChain 的写锁 → mainChain.setInvokers(invokers)   （在主链上更新）
  3. notifyingInvokers.set(invokers)          （记录新列表）
  4. switchAction.run()                       （切换 Directory 里的 invokers 引用）
  5. 加写锁 → currentChain = mainChain        （切回主链）
  6. backupChain.setInvokers(invokers)         （在备链上更新）
```

**调用方**通过 `getSingleChain(url, availableInvokers, invocation)` 判断该用哪条链：如果当前用的是 backup 链、且手上的 `availableInvokers` 还是老列表 → 用 main 链；否则用当前链。

判断"手上的列表是不是新的"靠**引用比较**（`availableInvokers.getOriginList() == notifying.getOriginList()`），不是版本号。

**这是 Dubbo 3.x 相对 2.x 的一个实质改进**：2.x 是加写锁直接换列表，地址变更时会有短暂停顿。

---

## 5. 三者的协作关系（一张图）

```
                        ┌──────────────────────────────────────────┐
                        │  Cluster（容错策略，默认 failover）       │
                        │  Cluster.join(directory) → ClusterInvoker │
                        └───────────────┬──────────────────────────┘
                                        │ invoke()
                                        ▼
                        ┌──────────────────────────────────────────┐
                        │  ① Directory.list(invocation)            │
                        │     RegistryDirectory：地址列表           │
                        │        └─ RouterChain.route()           │
                        │           ├─ 条件路由（按参数/环境）      │
                        │           ├─ 标签路由（按 tag）           │
                        │           └─ 脚本路由                     │
                        │     → 候选 Invoker 列表                  │
                        └───────────────┬──────────────────────────┘
                                        ▼
                        ┌──────────────────────────────────────────┐
                        │  ② LoadBalance.select()                  │
                        │     random / roundrobin / leastactive /  │
                        │     consistenthash / shortestresponse /  │
                        │     adaptive                             │
                        │     （含权重 + 预热衰减）                 │
                        │     → 选中 1 个 Invoker                  │
                        └───────────────┬──────────────────────────┘
                                        ▼
                        ┌──────────────────────────────────────────┐
                        │  ③ invokeWithContext()                  │
                        │     失败 → 回到 ①（failover 重新 list    │
                        │           + reselect 换节点重试）         │
                        └──────────────────────────────────────────┘
```

**一句话区分**：
- **路由**回答"**哪些节点有资格**被调用"（规则驱动，减少候选集）；
- **负载均衡**回答"**有资格的节点里调谁**"（算法驱动，单次选择）；
- **集群容错**回答"**调失败了怎么办**"（策略驱动，可能触发多轮）。

---

## 6. 常见配置速查

```yaml
dubbo:
  consumer:
    cluster: failover        # 容错策略
    retries: 2               # 重试次数（总调用 = retries + 1 = 3）
    loadbalance: random      # 负载均衡
    # 写接口建议：
    # cluster: failfast
    # retries: 0
```

```yaml
# 方法级覆盖（同接口不同方法不同策略）
dubbo:
  provider:
    com.demo.UserService:
      findById:
        loadbalance: leastactive
      create:
        cluster: failfast
```

| 想做的事 | 配置 |
|---|---|
| 写接口不重试 | `cluster=failfast` |
| 写接口失败也不抛 | `cluster=failsafe` |
| 最多重试 1 次（总共 2 次调用） | `retries=1` |
| 完全不重试 | `retries=0` |
| 按机器性能分流 | `weight=200`（在 provider 侧配） |
| 缩短预热期 | `warmup=60000` |
| 相同参数打同一节点 | `loadbalance=consistenthash` + `hash.arguments=0` |
| 快速失败不堆积 | `cluster=failfast` + `timeout` 调小 |
| 缓存亲和 | `cluster.sticky=true` |

---

## 7. 版本差异汇总（2.7.23 → 3.3.7）

| 变化点 | 2.7.23 | 3.3.7 |
|---|---|---|
| `LoadBalance` 实现 | 5 个 | **6 个**，新增 `adaptive`（P2C） |
| `Cluster` 实现 | 10 个（含 `broadcast2`） | **10 个**（去 `broadcast2`，新增 `scope`） |
| 路由体系 | `RouterFactory`（file/condition/service/app/tag/mock/address） | `StateRouterFactory` 为主（+provider-app/mesh/script），旧 `RouterFactory` 保留兼容 |
| SPI 作用域 | 无 | `@SPI(scope=...)`：FRAMEWORK/APPLICATION/MODULE/SELF |
| 扩展管理器 | 全局静态 `ExtensionLoader` | `ExtensionDirector` + 三层 ScopeModel，可继承 |
| RouterChain | 单链，加锁切换 | **双链（main/backup）无锁切换** |
| 依赖注入 | `ExtensionFactory`（spring/spi/adaptive） | `ExtensionInjector`（adaptive/spi/scopeBean/spring） |
| 扩展实例清理 | 弱 | `destroy()` 支持 `Disposable` / `Lifecycle` |

---

## 8. 面试怎么讲（背这三条）

1. **SPI**：Dubbo 自研 `ExtensionLoader`，配置在 `META-INF/dubbo/`（用户）和 `META-INF/dubbo/internal/`（官方），格式 `名字=实现类`。四个注解：`@SPI`（默认实现）、`@Adaptive`（**运行时按 URL 参数选实现，字节码生成**）、`@Activate`（条件激活 + 排序）、`@Wrapper`（装饰器）。扩展之间可以 setter 依赖注入。

2. **负载均衡**：`LoadBalance` 6 个实现，默认 `random`。所有策略都基于**权重 + 预热衰减**（默认 weight=100，warmup=10 分钟）。`roundrobin` 是平滑加权轮询，`leastactive` 看本地活跃数，`consistenthash` 用 160 个虚拟节点，`adaptive` 是 P2C 随机挑两个比负载。

3. **集群容错**：`Cluster` 9 个策略，默认 `failover`。**failover 重试次数 = retries + 1（默认总共 3 次调用），业务异常不重试，每次重试前重新 list 地址**。写接口必须配 `failfast`。`broadcast` 调所有节点，`mergeable` 聚合合并，`zone-aware` 用于多注册中心就近。

---

## 9. 源码索引（Apache Dubbo 3.3.7）

- SPI 核心：`dubbo-common` → `org/apache/dubbo/common/extension/ExtensionLoader.java`、`extension/{SPI,Adaptive,Activate,Wrapper}.java`、`extension/{DubboInternal,Dubbo,Services}LoadingStrategy.java`、`extension/ExtensionDirector.java`、`extension/ExtensionScope.java`
- 集群层：`dubbo-cluster` → `org/apache/dubbo/rpc/cluster/{Cluster,LoadBalance,Router,Directory,RouterChain}.java`
- 选点主链路：`dubbo-cluster` → `rpc/cluster/support/AbstractClusterInvoker.java`（`select` / `reselect` / `initLoadBalance`）
- 负载均衡：`dubbo-cluster` → `rpc/cluster/loadbalance/{Abstract,Random,RoundRobin,LeastActive,ConsistentHash,ShortestResponse,Adaptive}LoadBalance.java`
- 容错策略：`dubbo-cluster` → `rpc/cluster/support/{Failover,Failfast,Failsafe,Failback,Forking,Available,Broadcast,Mergeable}ClusterInvoker.java`、`support/registry/ZoneAwareClusterInvoker.java`
- SPI 声明文件：`META-INF/dubbo/internal/org.apache.dubbo.rpc.cluster.{Cluster,LoadBalance}`、`META-INF/dubbo/internal/org.apache.dubbo.rpc.cluster.router.state.StateRouterFactory`

> 验证方式：从 Maven 中央仓库下载 `org.apache.dubbo:dubbo:3.3.7` 与 `org.apache.dubbo:dubbo-cluster:3.3.7` 的 `-sources.jar` 解压直读；版本对照用 `dubbo:2.7.23` 的 sources jar。
