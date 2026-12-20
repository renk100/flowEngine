/** 模块说明：流程引擎源码文件 RedisIdempotencyStore.java。 */
package com.workflow.infra.idempotent;

import com.workflow.api.dto.ApiResponse;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.time.Duration;
import java.util.Optional;
import java.util.UUID;
import java.util.List;

/**
 * Redis implementation for multi-Gateway command idempotency.
 */
public class RedisIdempotencyStore implements IdempotencyStore {
    private static final String PREFIX = "workflow:idem:";

    private final StringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper;

/** 方法说明：初始化 `RedisIdempotencyStore`，保存组件运行所需的依赖和初始状态。 */
    public RedisIdempotencyStore(StringRedisTemplate redisTemplate, ObjectMapper objectMapper) {
        this.redisTemplate = redisTemplate;
        this.objectMapper = objectMapper;
        warmUp();
    }

    /** 方法说明：启动时预热 Lua 脚本与连接，避免首个请求承担脚本装载与建连延迟。 */
    private void warmUp() {
        try {
            getOrCreateProcessing("warmup:" + UUID.randomUUID(),
                    "warmup", Duration.ofSeconds(1));
        } catch (RuntimeException error) {
            // 预热失败不阻断启动，运行期首次调用会回退到正常路径
            org.slf4j.LoggerFactory.getLogger(RedisIdempotencyStore.class)
                    .warn("幂等 Redis Lua 预热失败，将按需加载: {}", error.getMessage());
        }
    }

    @Override
/** 方法说明：从 Redis 读取并反序列化命令幂等记录。 */
public Optional<IdempotencyRecord> get(String commandId) {
        String value = redisTemplate.opsForValue().get(key(commandId));
        if (value == null) {
            return Optional.empty();
        }
        try {
            return Optional.of(objectMapper.readValue(value, StoredRecord.class).toRecord());
        } catch (JacksonException error) {
            throw new IllegalStateException("Invalid idempotency record for commandId=" + commandId, error);
        }
    }

    /** 方法说明：Lua 原子完成"读 + 不存在则写 PROCESSING"，单次往返替代查重与抢占两次调用。 */
    private static final String GET_OR_CREATE_LUA =
            "local value = redis.call('GET', KEYS[1]) "
            + "if value then return value end "
            + "redis.call('SET', KEYS[1], ARGV[1], 'EX', tonumber(ARGV[2])) "
            + "return false";

    private static final org.springframework.data.redis.core.script.DefaultRedisScript<Object> GET_OR_CREATE_SCRIPT =
            new org.springframework.data.redis.core.script.DefaultRedisScript<>(GET_OR_CREATE_LUA, Object.class);

    @Override
/** 方法说明：单次 Redis 往返完成幂等查重与处理中登记，减少命令链路 RTT。 */
public Optional<IdempotencyRecord> getOrCreateProcessing(String commandId, String payloadHash, Duration ttl) {
        Object result = redisTemplate.execute(GET_OR_CREATE_SCRIPT,
                List.of(key(commandId)),
                serialize(new StoredRecord(payloadHash, IdempotencyStatus.PROCESSING, null)),
                String.valueOf(ttl.toSeconds()));
        if (result == null || result instanceof Boolean) {
            return Optional.empty();
        }
        try {
            return Optional.of(objectMapper.readValue(String.valueOf(result), StoredRecord.class).toRecord());
        } catch (JacksonException error) {
            throw new IllegalStateException("Invalid idempotency record for commandId=" + commandId, error);
        }
    }

    @Override
/** 方法说明：以原子方式登记命令正在处理，阻止并发重复执行。 */
public boolean putProcessingIfAbsent(String commandId, String payloadHash, Duration ttl) {
        return Boolean.TRUE.equals(redisTemplate.opsForValue()
                .setIfAbsent(key(commandId), serialize(new StoredRecord(payloadHash, IdempotencyStatus.PROCESSING, null)), ttl));
    }

    @Override
/** 方法说明：记录命令成功结果，使后续重试可以直接返回缓存响应。 */
public void markSucceeded(String commandId, String payloadHash, ApiResponse<?> response, Duration ttl) {
        redisTemplate.opsForValue().set(key(commandId),
                serialize(new StoredRecord(payloadHash, IdempotencyStatus.SUCCEEDED, response)), ttl);
    }

    @Override
/** 方法说明：记录命令失败结果，使后续重试复用同一失败响应。 */
public void markFailed(String commandId, String payloadHash, ApiResponse<?> response, Duration ttl) {
        redisTemplate.opsForValue().set(key(commandId),
                serialize(new StoredRecord(payloadHash, IdempotencyStatus.FAILED, response)), ttl);
    }

    @Override
/** 方法说明：删除指定命令的幂等记录，允许后续重新执行。 */
    public void delete(String commandId) {
        redisTemplate.delete(key(commandId));
    }

/** 方法说明：生成幂等记录在 Redis 中使用的键。 */
    private String key(String commandId) {
        return PREFIX + commandId;
    }

    /** 方法说明：供异步批量写者复用幂等键。 */
    public static String keyOf(String commandId) {
        return PREFIX + commandId;
    }

    /** 方法说明：供异步批量写者复用幂等记录序列化格式。 */
    public static String serializeRecord(String payloadHash, IdempotencyStatus status, ApiResponse<?> response,
                                         ObjectMapper objectMapper) {
        try {
            return objectMapper.writeValueAsString(new StoredRecord(payloadHash, status, response));
        } catch (JacksonException error) {
            throw new IllegalStateException("Failed to serialize idempotency record", error);
        }
    }

    /** 方法说明：将幂等存储记录序列化为 Redis 中保存的 JSON。 */
    private String serialize(StoredRecord record) {
        return serializeRecord(record.payloadHash(), record.status(), record.response(), objectMapper);
    }

    /** 方法说明：Redis 中保存的幂等记录值对象（载荷哈希、处理状态与响应体）。 */
    private record StoredRecord(String payloadHash, IdempotencyStatus status, ApiResponse<?> response) {
/** 方法说明：将 Redis 存储结构转换为运行时幂等记录。 */
        private IdempotencyRecord toRecord() {
            return new IdempotencyRecord(payloadHash, status, response);
        }
    }
}
