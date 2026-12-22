package com.fxy.dubbo.provider;

import com.fxy.dubbo.api.GreetingService;
import com.fxy.dubbo.api.dto.User;

/**
 * 服务实现：真正跑在 provider 进程里，被 consumer 通过 Dubbo 协议远程调用。
 */
public class GreetingServiceImpl implements GreetingService {

    @Override
    public String greet(String name) {
        return "Hello " + name + ", 来自 dubbo-provider 的问候";
    }

    @Override
    public User queryUser(String id) {
        return new User(id, "Dubbo User " + id, "Hangzhou");
    }
}
