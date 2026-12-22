package com.fxy.dubbo.consumer.service;

import com.fxy.dubbo.api.dto.User;

/**
 * consumer 自己的本地业务接口。
 *
 * <p>它不是 RPC 接口，不会被注册到 ZK，只是把「远程调用」包在本地业务层后面，
 * 这样上层业务代码不需要关心远程引用从哪来。
 */
public interface UserService {

    /**
     * 内部转调 provider 的 greet 接口。
     */
    String sayHello(String name);

    /**
     * 内部转调 provider 的 queryUser 接口。
     */
    User getUser(String id);
}
