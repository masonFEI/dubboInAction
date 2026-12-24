package com.fxy.dubbo.consumer.springboot;

import org.apache.dubbo.config.spring.context.annotation.EnableDubbo;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * 服务消费方启动类（Spring Boot 整合版）。
 *
 * <p>和 XML 版（{@code com.fxy.dubbo.consumer.ConsumerApplication}）的差别只有两处：
 * <ul>
 *   <li>{@code @EnableDubbo(scanBasePackages = ...)} 让 Dubbo 扫描并处理代码里的
 *       {@code @DubboReference}，取代 XML 里的 {@code <dubbo:reference>}；</li>
 *   <li>{@code <dubbo:application> / <dubbo:registry> / <dubbo:consumer>} 这些声明式配置
 *       全部搬到了 {@code application.yml} 的 {@code dubbo.*} 节点下。</li>
 * </ul>
 *
 * <p>真正的调用逻辑放在 {@code DubboDemoRunner}（{@link org.springframework.boot.CommandLineRunner}）里，
 * 容器启动完成后每 5 秒调一次远程服务并打印结果，进程常驻不退出。
 */
@SpringBootApplication
@EnableDubbo(scanBasePackages = "com.fxy.dubbo.consumer.springboot")
public class ConsumerSpringBootApplication {

    public static void main(String[] args) {
        SpringApplication.run(ConsumerSpringBootApplication.class, args);
    }
}
