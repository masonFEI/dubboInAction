package com.fxy.dubbo.consumer.springboot.service;

import com.fxy.dubbo.api.GreetingService;
import com.fxy.dubbo.api.dto.User;
import org.apache.dubbo.config.annotation.DubboReference;
import org.springframework.stereotype.Service;

/**
 * consumer 侧的实现：把 provider 的远程引用注入进来，业务方法内部再转调远程接口。
 *
 * <p>这里的 {@link GreetingService} 注入的是 Dubbo 在运行时生成的代理对象，
 * 调用它会走「负载均衡 → 集群容错 → 序列化 → 网络传输 → provider」整条链路。
 *
 * <p>{@code @DubboReference} 就是 XML 版 {@code <dubbo:reference id="greetingService" interface="..."/>}
 * 的注解版本，常用参数一一对应：
 * <ul>
 *   <li>{@code version} —— 必须和提供方 {@code @DubboService} 的 version 一致，否则匹配不到提供者；</li>
 *   <li>{@code timeout / retries} —— 对应 XML 的 {@code <dubbo:consumer timeout="3000" retries="0"/>}；</li>
 *   <li>{@code check = false} —— 启动时不去检查提供者是否在线，
 *       这样 provider 还没起来时 consumer 也能先启动，等 provider 起来后自然恢复调用。</li>
 * </ul>
 */
@Service
public class UserServiceImpl implements UserService {

    /** provider 暴露的远程接口，由 Dubbo 在运行时注入代理实现 */
    @DubboReference(version = "1.0.0", timeout = 3000, retries = 0, check = false)
    private GreetingService greetingService;

    @Override
    public String sayHello(String name) {
        return greetingService.greet(name);
    }

    @Override
    public User getUser(String id) {
        return greetingService.queryUser(id);
    }
}
