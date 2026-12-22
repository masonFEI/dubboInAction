package com.fxy.dubbo.consumer.service;

import com.fxy.dubbo.api.GreetingService;
import com.fxy.dubbo.api.dto.User;

/**
 * consumer 侧的实现：构造时注入 provider 的远程引用（Dubbo 生成的动态代理），
 * 业务方法内部再转调远程接口。
 *
 * <p>这里的 {@link GreetingService} 注入的是 Dubbo 的代理对象，
 * 调用它会走「负载均衡 → 集群容错 → 序列化 → 网络传输 → provider」整条链路。
 */
public class UserServiceImpl implements UserService {

    /** provider 暴露的远程接口，由 Dubbo 在运行时注入代理实现 */
    private final GreetingService greetingService;

    public UserServiceImpl(GreetingService greetingService) {
        this.greetingService = greetingService;
    }

    @Override
    public String sayHello(String name) {
        return greetingService.greet(name);
    }

    @Override
    public User getUser(String id) {
        return greetingService.queryUser(id);
    }
}
