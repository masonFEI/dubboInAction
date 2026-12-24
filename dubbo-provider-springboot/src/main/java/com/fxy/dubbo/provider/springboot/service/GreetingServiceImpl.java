package com.fxy.dubbo.provider.springboot.service;

import com.fxy.dubbo.api.GreetingService;
import com.fxy.dubbo.api.dto.User;
import org.apache.dubbo.config.annotation.DubboService;
import org.springframework.stereotype.Service;

/**
 * 服务实现：真正跑在 provider 进程里，被 consumer 通过 Dubbo 协议远程调用。
 *
 * <p>{@code @DubboService} 就是 XML 版 {@code <dubbo:service interface="..." ref="greetingService"/>}
 * 的注解版本：
 * <ul>
 *   <li>{@code version} —— 服务版本。消费方用同样的 version 才能匹配到这个提供者，
 *       这样 XML 版（无版本）和 Spring Boot 版（1.0.0）可以在同一个 ZK 里共存互不串台；</li>
 *   <li>{@code timeout} —— 服务端超时时间（毫秒），和 XML 的 {@code <dubbo:provider timeout="..."/>} 对应。</li>
 * </ul>
 *
 * <p>类上的 {@code @Service} 不能省：{@code @DubboService} 只负责「导出成 Dubbo 服务」，
 * 把它变成一个能被 Spring 容器管理的 bean 还得靠 Spring 的 {@code @Service}。
 */
@Service
@DubboService(version = "1.0.0", timeout = 3000)
public class GreetingServiceImpl implements GreetingService {

    @Override
    public String greet(String name) {
        return "Hello " + name + ", 来自 dubbo-provider-springboot 的问候";
    }

    @Override
    public User queryUser(String id) {
        return new User(id, "Dubbo User " + id, "Hangzhou");
    }
}
