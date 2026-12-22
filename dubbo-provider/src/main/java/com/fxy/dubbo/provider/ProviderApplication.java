package com.fxy.dubbo.provider;

import org.springframework.context.support.ClassPathXmlApplicationContext;

import java.util.concurrent.CountDownLatch;

/**
 * 服务提供方启动类：用 Spring XML 声明式暴露服务。
 *
 * <p>Dubbo 2.6.x 官方文档的写法是：把 {@code <dubbo:application> / <dubbo:registry> / <dubbo:protocol> / <dubbo:service>}
 * 写在 provider.xml 里，再由 {@link ClassPathXmlApplicationContext} 加载，Spring 启动时自动完成服务导出与注册。
 *
 * <p>可覆盖的参数（{@code -D} 系统属性优先，其次同名环境变量）：
 * <ul>
 *   <li>{@code -Ddubbo.registry.address=zookeeper://127.0.0.1:2181} 注册中心地址</li>
 *   <li>{@code -Ddubbo.protocol.port=20880} dubbo 协议端口</li>
 * </ul>
 */
public class ProviderApplication {

    private static final String CONFIG_LOCATION = "classpath:META-INF/spring/dubbo-demo-provider.xml";

    public static void main(String[] args) throws Exception {
        // 加载 Spring 配置，容器启动过程中 Dubbo 会解析 <dubbo:service> 并导出、注册服务
        ClassPathXmlApplicationContext context = new ClassPathXmlApplicationContext(CONFIG_LOCATION);

        System.out.println("[provider] 已启动，服务接口 com.fxy.dubbo.api.GreetingService 已导出并注册到 ZK");
        System.out.println("[provider] 进程常驻中，Ctrl+C 退出");

        // 常驻：主线程阻塞在这里；关闭时销毁 Spring 容器，触发 Dubbo 的注销与 Netty 关闭
        Runtime.getRuntime().addShutdownHook(new Thread(context::close));
        new CountDownLatch(1).await();
    }
}
