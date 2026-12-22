package com.fxy.dubbo.api;

import com.fxy.dubbo.api.dto.User;

/**
 * 演示用的服务接口：provider 实现它并注册到 ZK，consumer 通过 @Reference 语义（ReferenceConfig）调用。
 *
 * <p>接口必须序列化传输，所以参数与返回值都实现 {@link java.io.Serializable}。
 */
public interface GreetingService {

    /**
     * 简单问候。
     *
     * @param name 调用方传入的名字
     * @return provider 侧拼装的问候语
     */
    String greet(String name);

    /**
     * 返回一个 POJO，用于验证 Hessian2 对自定义对象的序列化。
     */
    User queryUser(String id);
}
