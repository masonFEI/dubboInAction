package com.fxy.dubbo.consumer.springboot.service;

import com.fxy.dubbo.api.dto.User;

/**
 * consumer 自己的本地业务接口。
 *
 * <p>和 XML 版 {@code com.fxy.dubbo.consumer.service.UserService} 一样：
 * 上层业务只认这个接口，不感知 RPC 细节；真正的远程调用藏在实现类里。
 */
public interface UserService {

    /**
     * 转调远程服务的 {@code greet}。
     */
    String sayHello(String name);

    /**
     * 转调远程服务的 {@code queryUser}。
     */
    User getUser(String id);
}
