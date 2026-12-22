package com.fxy.dubbo.consumer;

import com.fxy.dubbo.api.GreetingService;
import com.fxy.dubbo.api.dto.User;
import com.fxy.dubbo.consumer.service.UserService;
import org.springframework.context.support.ClassPathXmlApplicationContext;

/**
 * 服务消费方启动类：加载 Spring 配置并调用远程服务。
 *
 * <p>官方文档的写法是：{@code <dubbo:reference>} 声明的 {@link GreetingService} 会被 Spring 容器里的
 * Dubbo 代理对象替换，然后 {@code context.getBean("greetingService")} 拿到的就是一个可以直接调用的远程代理。
 *
 * <p>这里同时演示两种用法：
 * <ol>
 *   <li>官方写法：直接 {@code context.getBean("greetingService")} 拿远程代理调用；</li>
 *   <li>IoC 写法：把远程代理注入到 consumer 自己的 {@link UserService} 实现里，屏蔽 RPC 细节。</li>
 * </ol>
 */
public class ConsumerApplication {

    private static final String CONFIG_LOCATION = "classpath:META-INF/spring/dubbo-demo-consumer.xml";

    public static void main(String[] args) throws Exception {
        // 加载 Spring 配置，容器启动时 Dubbo 会解析 <dubbo:reference> 并生成远程服务代理
        ClassPathXmlApplicationContext context = new ClassPathXmlApplicationContext(CONFIG_LOCATION);

        // 写法一（官方文档）：直接从容器里获取远程服务代理
        GreetingService demoService = (GreetingService) context.getBean("greetingService");

        // 写法二（IoC 注入）：本地业务 bean 内部持有同一个远程代理
        UserService userService = context.getBean(UserService.class);

        System.out.println("[consumer] 远程服务代理类型: " + demoService.getClass().getName());

        Runtime.getRuntime().addShutdownHook(new Thread(context::close));

        int round = 0;
        while (true) {
            round++;
            try {
                // 官方写法：直接执行远程方法
                String hello = demoService.greet("world");
                System.out.println("[consumer] 第 " + round + " 次调用 -> demoService.greet(\"world\"): " + hello);

                // 本地业务层写法：转调远程接口的两个方法
                String greeting = userService.sayHello("Johnny");
                User user = userService.getUser("1001");
                System.out.println("[consumer] 第 " + round + " 次调用 -> userService.sayHello(): " + greeting);
                System.out.println("[consumer] 第 " + round + " 次调用 -> userService.getUser(): " + user);
            } catch (Exception e) {
                System.out.println("[consumer] 第 " + round + " 次调用失败: " + e.getMessage());
            }
            Thread.sleep(5000L);
        }
    }
}
