package com.fxy.dubbo.provider.springboot;

import org.apache.dubbo.config.spring.context.annotation.EnableDubbo;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

import java.util.concurrent.CountDownLatch;

/**
 * 服务提供方启动类（Spring Boot 整合版）。
 *
 * <p>和 XML 版（{@code com.fxy.dubbo.provider.ProviderApplication}）的差别只有两处：
 * <ul>
 *   <li>{@code @EnableDubbo(scanBasePackages = ...)} 取代 XML 里的 {@code <dubbo:service>} 声明动作，
 *       它负责扫描指定包下带 {@code @DubboService} 的类并把它们导出成 Dubbo 服务；</li>
 *   <li>{@code <dubbo:application> / <dubbo:registry> / <dubbo:protocol>} 这些声明式配置
 *       全部搬到了 {@code application.yml} 的 {@code dubbo.*} 节点下。</li>
 * </ul>
 *
 * <p>{@code scanBasePackages} 也可以不写，改成在 application.yml 里配置
 * {@code dubbo.scan.base-packages=com.fxy.dubbo.provider.springboot}，两种写法等价。
 *
 * <p>可覆盖的参数（{@code -D} 系统属性优先，其次同名环境变量）：
 * <ul>
 *   <li>{@code -Ddubbo.registry.address=zookeeper://127.0.0.1:2181} 注册中心地址</li>
 *   <li>{@code -Ddubbo.protocol.port=20881} dubbo 协议端口</li>
 * </ul>
 */
@SpringBootApplication
@EnableDubbo(scanBasePackages = "com.fxy.dubbo.provider.springboot")
public class ProviderSpringBootApplication {

    public static void main(String[] args) throws InterruptedException {
        // Spring Boot 启动过程中 Dubbo 完成服务导出 + 注册到 ZK
        SpringApplication.run(ProviderSpringBootApplication.class, args);

        System.out.println("[provider-springboot] 已启动，服务接口 com.fxy.dubbo.api.GreetingService "
                + "（version=1.0.0）已导出并注册到 ZK");
        System.out.println("[provider-springboot] 进程常驻中，Ctrl+C 退出");

        // 这是一个非 web 应用，main 线程必须阻塞住，进程才会常驻；
        // Ctrl+C 时 Spring Boot 的 shutdown hook 会关闭容器，触发 Dubbo 注销与 Netty 关闭
        new CountDownLatch(1).await();
    }
}
