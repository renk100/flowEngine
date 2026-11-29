/** 模块说明：短时间窗口请求指纹防抖存储抽象。 */
package com.workflow.infra.idempotent;

import java.time.Duration;

/**
 * 在短窗口（默认 2 秒）内原子抢占请求指纹，阻止完全相同的重复写请求穿透到业务层。
 */
public interface RequestDeduplicationStore {

    /**
     * 尝试在窗口期内占用该请求指纹。
     *
     * @param fingerprint 请求指纹（接口 + 参数 + 关键 Header + 请求体的摘要）
     * @param window      防重窗口时长
     * @return true 表示首次进入允许放行；false 表示窗口内重复请求应拦截
     */
    boolean tryAcquire(String fingerprint, Duration window);

    /**
     * 尝试在窗口期内占用请求指纹并返还本次占用令牌，用于精确 Compare-And-Delete 释放，
     * 避免慢请求 5xx 超时释放时误删后来新建请求的防抖锁。
     *
     * @param fingerprint 请求指纹
     * @param window      防重窗口时长
     * @return 非 null 表示抢锁成功（返回持锁令牌）；null 表示窗口内重复请求应拦截
     */
    default String tryAcquireToken(String fingerprint, Duration window) {
        return tryAcquire(fingerprint, window) ? "1" : null;
    }

    /**
     * 释放已占用的请求指纹（用于下游发生 5xx/瞬时异常时解除防抖锁定，允许客户端立即合法重试）。
     *
     * @param fingerprint 请求指纹
     */
    default void release(String fingerprint) {
    }

    /**
     * 基于持锁令牌精确释放指纹，仅当当前持锁值等于 {@code ownerToken} 时才删除。
     */
    default void release(String fingerprint, String ownerToken) {
        release(fingerprint);
    }
}
