# dubboInAction

《Dubbo 实战》笔记配套的可运行 Demo —— 用 `api / provider / consumer` 三模块，
以 **Dubbo 2.6.2 + Spring XML 声明式配置**演示一次完整的 Dubbo 远程调用。

> 同一套业务接口还有一份 **Spring Boot 整合版（注解写法）**，见
> [第九节：Dubbo 与 Spring Boot 整合](#九dubbo-与-spring-boot-整合注解写法)。
> 两套实现并存、互不影响，可以直接对照着学「XML 声明式」和「注解 + application.yml」两种风格的差异。

## 一、模块结构

```
dubboInAction/                     parent（packaging=pom），统一管理版本与依赖
├── dubbo-api/                 对外暴露的接口与 DTO，不含任何实现依赖
│   └── com.fxy.dubbo.api.GreetingService / com.fxy.dubbo.api.dto.User
├── dubbo-provider/            服务实现 + Spring XML + 启动类
│   ├── resources/META-INF/spring/dubbo-demo-provider.xml
│   └── com.fxy.dubbo.provider.GreetingServiceImpl / ProviderApplication
├── dubbo-consumer/            消费方 Spring XML + 启动类 + 自己的本地业务层
│   ├── resources/META-INF/spring/dubbo-demo-consumer.xml
│   └── com.fxy.dubbo.consumer.ConsumerApplication
│       └── com.fxy.dubbo.consumer.service.UserService / UserServiceImpl
├── dubbo-provider-springboot/    同一服务的 Spring Boot 版（@DubboService + application.yml）
│   ├── resources/application.yml
│   └── com.fxy.dubbo.provider.springboot.ProviderSpringBootApplication
│       └── com.fxy.dubbo.provider.springboot.service.GreetingServiceImpl
└── dubbo-consumer-springboot/    同一服务的 Spring Boot 版（@DubboReference + application.yml）
    ├── resources/application.yml
    └── com.fxy.dubbo.consumer.springboot.ConsumerSpringBootApplication
        ├── com.fxy.dubbo.consumer.springboot.service.UserService / UserServiceImpl
        └── com.fxy.dubbo.consumer.springboot.runner.DubboDemoRunner
```

- **provider 与 consumer 之间没有任何编译期依赖**，只共同依赖 `dubbo-api`。
- consumer 侧有一层自己的本地业务接口 `UserService`，实现里注入 provider 的远程引用再转调，
  上层业务代码感知不到 RPC 细节。

## 二、环境依赖

| 组件 | 版本 | 说明 |
|---|---|---|
| JDK | 1.8（本机 `E:\jdks\jdk-8`） | 与 parent pom 的 `source/target 8` 一致 |
| Maven | 3.6.1（本机 `E:\mavens\maven-3.6.1`） | 也装了 3.8.1，两者都可用 |
| ZooKeeper | 3.4.11（Docker） | 注册中心，宿主端口 2181 |
| dubbo-admin | 0.6.0（Docker） | 控制台，宿主端口 38080，root/root |
| **Dubbo** | **2.7.23（`org.apache.dubbo:dubbo`）** | `org.apache.dubbo` 这个 groupId 从 2.7.0 才开始用 |
| Curator | 2.12.0 | 4.x 配 ZK 3.4.x；2.7.23 没有 curator5 变体，所以**不用升级 ZK 容器** |
| ZooKeeper client | 3.4.9 | 与服务端 3.4.11 匹配 |
| Netty | 4.1.66.Final | **2.7 的默认传输层是 netty4**（2.6.x 默认是 netty3） |
| Spring | 4.3.30.RELEASE | 2.7 的 Spring XML 扩展兼容 Spring 4.3 和 5.x |

### 2.6.2 → 2.7.23 升级了什么

| 变化 | 说明 |
|---|---|
| 坐标换组 | `com.alibaba:dubbo` → `org.apache.dubbo:dubbo` |
| 传输层 netty3 → netty4 | 2.6.2 的 `@SPI("netty")` 指向 netty3；2.7.23 指向 **netty4**（io.netty 4.x），所以依赖从 `org.jboss.netty` 换成了 io.netty 4.x |
| 新增 curator-x-discovery | Dubbo 2.7 的应用级服务发现（ServiceDiscoveryRegistry）要用它 |
| 去掉 hessian-lite | 2.7.23 的主 jar 里已经内置了 hessian-lite 的类（`com/alibaba/com/caucho/hessian/**`），不需要单独依赖 |
| 去掉 dubbo-serialization-hessian2 | 主 jar 里已含全部 7 种序列化的实现类和 SPI 文件 |
| **Java 代码零改动** | grep 全仓库没有任何 `org.apache.dubbo` / `com.alibaba.dubbo` 的 import（XML 方式启动，代码只依赖 Spring） |
| **XML 零改动** | 2.7.23 的命名空间仍是 `http://dubbo.apache.org/schema/dubbo`，与 2.6.2 一字不差 |

### 两个必须知道的坑

**① shade 之后必须补回 manifest 的 `Implementation-Version`**

Dubbo 的 `release` 参数是从 jar manifest 的 `Implementation-Version` 读的。shade 会重写 manifest，
不补回去的话 `release` 会退化成项目版本 `1.0-SNAPSHOT`，**dubbo-admin 会按 3.x 的模型去解析 2.7 的元数据**，
直接抛 `JsonParseException` → 服务详情接口 500 → 「提供者」和「元数据」两栏全空。

```xml
<transformer implementation="org.apache.maven.plugins.shade.resource.ManifestResourceTransformer">
    <mainClass>com.fxy.dubbo.provider.ProviderApplication</mainClass>
    <manifestEntries>
        <Implementation-Version>${dubbo.version}</Implementation-Version>
    </manifestEntries>
</transformer>
```

（用 IDEA 直接跑 `target/classes` 不受影响，因为 classpath 上是原始的 `dubbo-2.7.23.jar`，它的 manifest 里本来就有 `Implementation-Version: 2.7.23`。）

**② 升级后要重启一次 dubbo-admin**

admin 是长驻进程，内存里缓存着每个应用的 Dubbo 版本。跨版本切换后不重启，它会拿旧版本号去选解析模型，
表现就是上面那个 500。`docker restart dubbo-admin` 即可。

### 依赖裁剪说明

最终每个模块只保留 8 个直接依赖，用不上的都排掉了：

| 排掉的东西 | 原因 |
|---|---|
| `dubbo-remoting-zookeeper` | 它的 16 个类在 `dubbo:2.6.2` 主 jar 里已经有了，留着只会产生重复类；它唯一的价值是带 curator/zkclient，我们已经直接声明了 |
| `dubbo-serialization-hessian2` | 主 jar 里**已经带了全部 7 种序列化的实现类和 SPI 文件**（`Hessian2Serialization`、`FastJsonSerialization`、`KryoSerialization`…），这个 artifact 只有 4 个重复类；真正缺的是 Hessian 协议本体，所以直接声明 `com.alibaba:hessian-lite` 更准确（它的类在 `com/alibaba/com/caucho/hessian/**`） |
| `io.netty:*`（netty4 六个模块） | **Dubbo 2.6.2 的默认传输层是 `@SPI("netty")`，即 netty 3**（`org.jboss.netty:netty`，由 dubbo 自带）。netty4 要显式配 `transporter=netty4` 才用得上 |
| `log4j:log4j` | 由 dubbo-common 传递，classpath 上有 log4j 会让 Spring/Dubbo 的日志被吞掉（`No appenders could be found`） |
| `com.101tec:zkclient` | 2.6.x 的 ZK transport 默认走 curator（`@SPI("curator")`），zkclient 是遗留实现 |
| `curator-recipes` | 反编译 Dubbo 的 `CuratorZookeeperClient`，它引用的 curator 类只有 `framework/**` 和 `RetryPolicy`/`RetryNTimes`（在 curator-client 里），**没有任何 `framework/recipes/**`** —— 子节点监听走的是 `getChildren().usingWatcher()`，不是 NodeCache，所以 recipes 用不到 |
| `fastjson` / `kryo` / `fst` | 备用序列化实现，默认只用 hessian2 |
| `io.netty:netty`（netty3） | zookeeper 3.4 自带的 NettyServerCnxnFactory 用的，本项目走 curator 不经过它 |
| `jline` | zk 自带的交互式 shell |
| `netty-all` | 它会顺带拖进 http2 / dns / rxtx / udt / sctp / 各平台 native 等几十个模块 |

最终依赖树（provider / consumer 一致）：

```
com.fxy:dubbo-api
org.apache.dubbo:dubbo:2.7.23               → javassist, spring-context-support, fastjson, gson, snakeyaml
org.apache.curator:curator-framework:2.12.0
org.apache.curator:curator-client:2.12.0    → guava, slf4j-api
org.apache.curator:curator-x-discovery:2.12.0 → curator-recipes, jackson-mapper-asl
org.apache.zookeeper:zookeeper:3.4.9
io.netty:netty-{common,buffer,transport,codec,handler,resolver}:4.1.66.Final
org.springframework:spring-context:4.3.30.RELEASE → commons-logging
org.slf4j:slf4j-simple:1.7.36
```

几个依赖为什么必须留：

- **curator-framework** —— Dubbo 的 `CuratorZookeeperClient` 直接用 `CuratorFramework` / `CuratorFrameworkFactory` / `api.*`
- **curator-client** —— Dubbo 直接用 `org.apache.curator.RetryPolicy` 和 `org.apache.curator.retry.RetryNTimes`，这两个类在 client 里
- **curator-x-discovery** —— Dubbo 2.7 的应用级服务发现要用它（2.6.2 不需要）
- **zookeeper** —— curator 底层就是 ZK 客户端
- **netty 4.x 六个核心模块** —— Dubbo 2.7 的 dubbo 协议传输层就是 netty4（不引 netty-all）
- **spring-context** —— 我们用的是官方文档那种 Spring XML 写法（`<dubbo:service>` / `<dubbo:reference>` 由 Spring 的 XML 解析器处理），换回纯 Java API 配置才不需要它
- **slf4j-simple** —— 只有日志实现，没有它 Dubbo 会退回 JDK 日志且 Spring 的日志看不到

> **注意**：`commons-logging` **不能**排除 —— Spring 4.x 依赖的是真实的 commons-logging jar
> （`spring-jcl` 是 Spring 5 才有的），排除后 `AbstractApplicationContext` 会直接
> `NoClassDefFoundError: org/apache/commons/logging/LogFactory`。
>
> fat jar 约 17.5 MB（2.7.23 主 jar 3MB + netty4 + curator + zk + spring）。




## 三、Spring XML 配置方式

**`dubbo-demo-provider.xml`**（`dubbo-provider/src/main/resources/META-INF/spring/`）：

```xml
<dubbo:application name="dubbo-provider"/>
<dubbo:registry address="zookeeper://127.0.0.1:2181?qos.enable=false"/>
<dubbo:protocol name="dubbo" port="20880"/>
<dubbo:service interface="com.fxy.dubbo.api.GreetingService" ref="greetingService"/>
<bean id="greetingService" class="com.fxy.dubbo.provider.GreetingServiceImpl"/>
```

**`dubbo-demo-consumer.xml`**：

```xml
<!-- 消费方应用名用于计算依赖关系，不是匹配条件，不要与提供方一样 -->
<dubbo:application name="consumer-of-dubbo-provider-app"/>
<dubbo:registry address="zookeeper://127.0.0.1:2181?qos.enable=false"/>
<dubbo:consumer timeout="3000" retries="0"/>
<dubbo:reference id="greetingService" interface="com.fxy.dubbo.api.GreetingService"/>
<bean id="userService" class="com.fxy.dubbo.consumer.service.UserServiceImpl">
    <constructor-arg ref="greetingService"/>
</bean>
```

启动方式就是官方文档那一套：

```java
ClassPathXmlApplicationContext context = new ClassPathXmlApplicationContext("classpath:META-INF/spring/dubbo-demo-provider.xml");
```

官方文档给消费方的三点提示，这里都对应上了：

1. **该接口需单独打包，在服务提供方和消费方共享** → `dubbo-api` 模块
2. **对服务消费方隐藏实现** → 消费方只依赖接口，不依赖 provider
3. **也可以使用 IoC 注入** → `<constructor-arg ref="greetingService"/>` 把远程代理注入 `UserServiceImpl`

消费方同时演示了两种调用姿势：

```java
// 写法一（官方文档）：直接从容器里拿远程代理
GreetingService demoService = (GreetingService) context.getBean("greetingService");
String hello = demoService.greet("world");

// 写法二（IoC 注入）：本地业务 bean 内部持有同一个远程代理
UserService userService = context.getBean(UserService.class);
String greeting = userService.sayHello("Johnny");
User user = userService.getUser("1001");
```

### 两个容易踩的坑

1. **XML 命名空间**：2.6.2 的 jar 里 `META-INF/spring.schemas` 映射的是
   `http://dubbo.apache.org/schema/dubbo`（老文档里的 `http://www.apache.org/dubbo/schema/dubbo`
   是 2.5.x 时代的地址，在 2.6.2 上会找不到 handler）。
2. **QOS 端口冲突**：2.6.x 的 QOS 默认监听 22222，同机跑 provider/consumer 会报
   `BindException: Address already in use`。开关不是系统属性，而是**注册中心 URL 上的参数**，
   所以要写成 `zookeeper://127.0.0.1:2181?qos.enable=false`。

## 四、构建

```powershell
$env:JAVA_HOME='E:\jdks\jdk-8'
E:\mavens\maven-3.6.1\bin\mvn.cmd clean package
```

产出两个可直接运行的 fat jar：

- `dubbo-provider\target\dubbo-provider-1.0-SNAPSHOT.jar`
- `dubbo-consumer\target\dubbo-consumer-1.0-SNAPSHOT.jar`

> IDEA 里如果标红：右键根 pom → Maven → **Reload All Maven Projects**，
> 让 IDEA 重新识别新增的三个子模块。

## 五、运行

两个终端各开一个：

```powershell
# 终端 1：服务提供方
java -jar dubbo-provider\target\dubbo-provider-1.0-SNAPSHOT.jar

# 终端 2：服务消费方
java -jar dubbo-consumer\target\dubbo-consumer-1.0-SNAPSHOT.jar
```

## 六、验证

1. provider 日志：

   ```
   Export dubbo service com.fxy.dubbo.api.GreetingService to url dubbo://192.168.10.247:20880/...
   Register: dubbo://192.168.10.247:20880/com.fxy.dubbo.api.GreetingService...
   Start NettyServer bind /0.0.0.0:20880
   ```

2. consumer 控制台每 5 秒打印：

   ```
   [consumer] 远程服务代理类型: com.alibaba.dubbo.common.bytecode.proxy0
   [consumer] 第 1 次调用 -> demoService.greet("world"): Hello world, 来自 dubbo-provider 的问候
   [consumer] 第 1 次调用 -> userService.sayHello(): Hello Johnny, 来自 dubbo-provider 的问候
   [consumer] 第 1 次调用 -> userService.getUser(): User{id='1001', name='Dubbo User 1001', city='Hangzhou'}
   ```

3. 控制台 http://localhost:38080 （root/root）：
   - 服务列表里能看到 `com.fxy.dubbo.api.GreetingService`（应用 `dubbo-provider`）
   - 服务详情 → **提供者**：`192.168.10.247 | 20880 | 接口级 | 1000 | hessian2 | 100`
   - 服务详情 → **元数据**：`greet`、`queryUser` 两个方法及参数/返回值

4. ZK 里 `/dubbo/com.fxy.dubbo.api.GreetingService/providers` 有节点，
   `/dubbo/metadata/com.fxy.dubbo.api.GreetingService/provider/dubbo-provider` 里有元数据 JSON

## 七、生产环境下 dubbo-api 怎么发布

本 Demo 三个模块在同一个 Maven 工程里，consumer 直接引用 `dubbo-api` 模块。
真实生产环境通常拆成独立仓库，流程是：

```
服务方团队  →  mvn deploy  →  公司 Nexus/Artifactory  →  消费方按坐标依赖
```

在 `dubbo-api/pom.xml` 里补一段 `distributionManagement` 指向内部仓库即可，
同时给 api 模块一个**独立版本号**（不要跟着 provider 的 `1.0-SNAPSHOT` 一起滚）。

版本演进规则见官方《服务化最佳实践》：

- 接口**加方法 / DTO 加字段** → 向后兼容，consumer 可以先升
- 接口**删方法 / DTO 删字段** → 不兼容，必须改版本号
- 不兼容时：先升一半 provider → 全量升 consumer → 再升剩下 provider

另一种形态是 **IDL 代码生成**（Dubbo 3 跨语言场景的标准做法）：
用 Protobuf/Thrift 定义 `.proto`，provider 与 consumer 各自生成 stub，
契约不再是 jar 而是 schema 文件。参考 `apache/dubbo-samples` 里的 dubbo3-protobuf 示例。

## 八、参考文档

- 官方文档首页 https://dubbo.apache.org/zh-cn/
- 2.7 完整中文文档 https://dubbo.apache.org/zh-cn/docsv2.7/
- **服务化最佳实践** https://dubbo.apache.org/zh-cn/docsv2.7/user/best-practice/
  （分包 / 粒度 / 版本 / 兼容性 / 枚举值 / 序列化 / 异常 / 调用）
- 快速开始 https://dubbo.apache.org/zh-cn/docsv2.7/user/quick-start/
- 注册中心-Zookeeper https://dubbo.apache.org/zh-cn/docsv2.7/user/references/registry/zookeeper/
- 服务协议 https://dubbo.apache.org/zh-cn/docsv2.7/user/references/protocol/
- 服务治理 https://dubbo.apache.org/zh-cn/overview/what/advantages/governance/
- 官方示例仓库 https://github.com/apache/dubbo-samples

---

## 九、Dubbo 与 Spring Boot 整合（注解写法）

前面几节是 **Spring XML 声明式** 的写法。这一节是同一套业务接口的 **Spring Boot 整合版**：
`<dubbo:xxx>` 全部搬到 `application.yml` 的 `dubbo.*` 节点，`<dubbo:service>` / `<dubbo:reference>`
换成 `@DubboService` / `@DubboReference` 注解。

两套模块**并存**，共用同一个 `dubbo-api`，互不影响，可以同时跑、也可以对照着看。

### 9.1 版本矩阵

| 组件 | XML 版 | Spring Boot 版 | 说明 |
|---|---|---|---|
| JDK | 1.8 | 1.8 | Boot 3.x 要 JDK 17，和本工程 `source/target 8` 冲突，所以停在 Boot 2.7.x |
| Spring Framework | 4.3.30.RELEASE | **5.3.31** | Boot 2.7.18 对应的版本；Dubbo 2.7 的 XML 扩展兼容 4.3 和 5.x |
| Spring Boot | — | 2.7.18 | `spring-boot-maven-plugin` 出可执行 fat jar |
| Dubbo | 2.7.23 | 2.7.23 | 同一个 `org.apache.dubbo:dubbo` 主 jar，版本必须一致 |
| Dubbo starter | — | `dubbo-spring-boot-starter:2.7.23` | 自带 `dubbo-config-spring`（注解）、`dubbo-spring-boot-autoconfigure`（配置绑定） |
| Curator / ZK client | 2.12.0 / 3.4.9 | 2.12.0 / 3.4.9 | 与 ZK 3.4.11 容器匹配，不用升级容器 |
| Netty | 4.1.66.Final | 4.1.66.Final | Dubbo 2.7 的 dubbo 协议传输层 |

### 9.2 XML ↔ 注解 对照

| XML 写法 | Spring Boot 写法 |
|---|---|
| `<dubbo:application name="x"/>` | `application.yml` → `dubbo.application.name: x` |
| `<dubbo:registry address="zookeeper://..."/>` | `dubbo.registry.address: zookeeper://127.0.0.1:2181` |
| `<dubbo:protocol name="dubbo" port="20880"/>` | `dubbo.protocol.name` / `dubbo.protocol.port` |
| `<dubbo:provider timeout="3000"/>` | `dubbo.provider.timeout: 3000` |
| `<dubbo:consumer timeout="3000" retries="0"/>` | `dubbo.consumer.timeout` / `dubbo.consumer.retries` |
| `<dubbo:monitor protocol="registry"/>` | `dubbo.monitor.protocol: registry` |
| `<dubbo:service interface="..." ref="greetingService"/>` | 类上加 `@DubboService` |
| `<dubbo:reference id="greetingService" interface="..."/>` | 字段上加 `@DubboReference` |
| `<dubbo:service>` 要能被 Spring 扫到 | `@EnableDubbo(scanBasePackages = "...")`（或 `dubbo.scan.base-packages`） |

provider 端：

```java
@Service
@DubboService(version = "1.0.0", timeout = 3000)
public class GreetingServiceImpl implements GreetingService { ... }
```

consumer 端：

```java
@Service
public class UserServiceImpl implements UserService {

    @DubboReference(version = "1.0.0", timeout = 3000, retries = 0, check = false)
    private GreetingService greetingService;
    ...
}
```

### 9.3 运行

```powershell
$env:JAVA_HOME='E:\jdks\jdk-8'
E:\mavens\maven-3.6.1\bin\mvn.cmd clean package

# 终端 1：服务提供方
java -jar dubbo-provider-springboot\target\dubbo-provider-springboot-1.0-SNAPSHOT.jar

# 终端 2：服务消费方
java -jar dubbo-consumer-springboot\target\dubbo-consumer-springboot-1.0-SNAPSHOT.jar
```

**Spring Boot 版用的是 20881 端口**（XML 版是 20880），两个 provider 可以同时跑。
服务版本固定为 `1.0.0`，XML 版没有版本号，所以两套 provider 在 ZK 里各注册各的，互不串台。

### 9.4 验证

consumer 控制台每 5 秒打印：

```
[consumer-springboot] 远程服务代理类型: org.apache.dubbo.common.bytecode.proxy0
[consumer-springboot] 第 1 次调用 -> greetingService.greet("world"): Hello world, 来自 dubbo-provider-springboot 的问候
[consumer-springboot] 第 1 次调用 -> userService.sayHello(): Hello Johnny, 来自 dubbo-provider-springboot 的问候
[consumer-springboot] 第 1 次调用 -> userService.getUser(): User{id='1001', name='Dubbo User 1001', city='Hangzhou'}
```

provider 日志：

```
Export dubbo service com.fxy.dubbo.api.GreetingService to ... bind.port=20881 ... version=1.0.0
Register: dubbo://192.168.10.247:20881/com.fxy.dubbo.api.GreetingService?...&version=1.0.0
Start NettyServer bind /0.0.0.0:20881
```

ZK 里多出两个节点：

```
/dubbo/com.fxy.dubbo.api.GreetingService/providers/...20881...version=1.0.0
/dubbo/com.fxy.dubbo.api.GreetingService/consumers/...application=dubbo-consumer-springboot
/dubbo/metadata/com.fxy.dubbo.api.GreetingService/provider/dubbo-provider-springboot
```

### 9.5 三个必须知道的坑

**① `spring-context` 不能在 parent 里统一钉版本**

XML 版要 Spring 4.3.30，Boot 版要 Spring 5.3.31。而 **parent 的 `dependencyManagement` 直接声明会盖过子模块导入的 BOM**：

```
+- org.springframework.boot:spring-boot:jar:2.7.18
|  \- org.springframework:spring-context:jar:4.3.30.RELEASE   ← 被 parent 污染
|     +- org.springframework:spring-aop:jar:5.3.31             ← 版本撕裂，启动即炸
```

所以 parent 里**不再**声明 `spring-context`，改成：XML 版在自己的 pom 里显式写 `${spring.version}`（4.3.30），
Boot 版在自己的 `dependencyManagement` 里导入 `spring-framework-bom` 5.3.31 + `spring-boot-dependencies` 2.7.18。
两个版本线就此彻底隔离，`mvn dependency:tree` 可验证。

**② curator / zookeeper / netty 必须显式声明**

`dubbo-spring-boot-starter` 传递的 `dubbo` 主 jar 里，netty-all 被本工程排掉了（它会拖进几十个无关模块），
curator / zookeeper 也不在传递依赖里。Boot 模块照抄 XML 模块的那 10 个依赖即可，
否则运行时报 `ClassNotFoundException` / 注册中心连不上。

**③ QOS 的 22222 端口**

Dubbo 的 QOS 运维口默认监听 22222，同机跑多个 Dubbo 进程会冲突。**2.7 的开关是 `dubbo.application.qos-enable`**，
不是系统属性；源码里就是这么判的：

```
qos won't be started because it is disabled. Please check dubbo.application.qos.enable
is configured either in system property, dubbo.properties or XML/spring-boot configuration.
```

所以 `application.yml` 里写：

```yaml
dubbo:
  application:
    qos-enable: false
```

（XML 版走的是注册中心 URL 上的参数 `zookeeper://127.0.0.1:2181?qos.enable=false`，两套写法殊途同归。）

