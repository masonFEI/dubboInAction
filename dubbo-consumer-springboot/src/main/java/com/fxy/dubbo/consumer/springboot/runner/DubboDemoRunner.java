package com.fxy.dubbo.consumer.springboot.runner;

import com.fxy.dubbo.api.GreetingService;
import com.fxy.dubbo.api.dto.User;
import com.fxy.dubbo.consumer.springboot.service.UserService;
import org.apache.dubbo.config.annotation.DubboReference;
import org.springframework.boot.CommandLineRunner;
import org.springframework.stereotype.Component;

/**
 * 演示用的定时调用器：容器启动完成后，每 5 秒调一次远程服务并打印结果。
 *
 * <p>这里同时演示两种姿势（和 XML 版 consumer 一一对应）：
 * <ol>
 *   <li><b>官方写法</b>：直接持有 {@code @DubboReference} 注入的远程代理来调用；</li>
 *   <li><b>IoC 写法</b>：通过本地业务层 {@link UserService} 转调，上层代码感知不到 RPC 细节。</li>
 * </ol>
 *
 * <p>两个 {@code @DubboReference} 指向同一个服务，Dubbo 会为它们各生成一个代理，
 * 各自独立维护连接与负载均衡状态；演示场景下这样最直观。
 */
@Component
public class DubboDemoRunner implements CommandLineRunner {

    /** 写法一：直接使用远程服务代理 */
    @DubboReference(version = "1.0.0", timeout = 3000, retries = 0, check = false)
    private GreetingService greetingService;

    /** 写法二：本地业务层，内部再转调远程接口 */
    private final UserService userService;

    public DubboDemoRunner(UserService userService) {
        this.userService = userService;
    }

    @Override
    public void run(String... args) throws Exception {
        System.out.println("[consumer-springboot] 远程服务代理类型: " + greetingService.getClass().getName());

        int round = 0;
        while (true) {
            round++;
            try {
                // 写法一：直接执行远程方法
                String hello = greetingService.greet("world");
                System.out.println("[consumer-springboot] 第 " + round + " 次调用 -> greetingService.greet(\"world\"): " + hello);

                // 写法二：转调本地业务层
                String greeting = userService.sayHello("Johnny");
                User user = userService.getUser("1001");
                System.out.println("[consumer-springboot] 第 " + round + " 次调用 -> userService.sayHello(): " + greeting);
                System.out.println("[consumer-springboot] 第 " + round + " 次调用 -> userService.getUser(): " + user);
            } catch (Exception e) {
                System.out.println("[consumer-springboot] 第 " + round + " 次调用失败: " + e.getMessage());
            }
            Thread.sleep(5000L);
        }
    }
}
