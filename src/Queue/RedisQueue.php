<?php

declare(strict_types=1);

namespace BinlogRelay\Queue;

use Redis;

/**
 * Redis 队列写入（Stream / List 两种目标）
 *
 * - stream：XADD，支持 MAXLEN ~ N 近似裁剪，消费端有 consumer group / ACK
 * - list  ：LPUSH（新元素在左）+ LTRIM 裁剪，消费端用 BRPOPLPUSH 可靠取
 *
 * List 用 LPUSH 而不是 RPUSH，是为了配合消费端的 BRPOPLPUSH：
 * BRPOPLPUSH 从右侧取最旧元素，与 LPUSH 入队形成 FIFO。
 *
 * 字段一律经 Message::toStreamFields() 降级成标量：Stream 每字段一个字符串，
 * List 则整条序列化成单个 JSON 字符串。
 */
final class RedisQueue
{
    private const JSON_FLAGS = JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES | JSON_INVALID_UTF8_SUBSTITUTE;

    /**
     * 写入一条消息。可在 multi(PIPELINE) 事务内调用。
     *
     * @param array<string,mixed> $fields Message::fromChange()/fromDdl() 的原始返回值（含数组）
     * @param string $type stream | list
     * @param int    $maxLen 近似上限；<=0 表示不裁剪
     */
    public static function push(Redis $redis, string $key, array $fields, string $type = 'stream', int $maxLen = 0): void
    {
        if ($type === 'list') {
            $payload = json_encode(Message::toStreamFields($fields), self::JSON_FLAGS) ?: '{}';
            $redis->lPush($key, $payload);
            if ($maxLen > 0) {
                // 保留左侧最新的 maxLen 条，丢弃最旧的（与 Stream 近似裁剪语义一致）
                $redis->lTrim($key, 0, $maxLen - 1);
            }
            return;
        }

        // stream：MAXLEN ~ N 是 O(1) 近似裁剪，不会阻塞写入
        $redis->xAdd($key, '*', Message::toStreamFields($fields), $maxLen, true);
    }

    /** 判断配置的队列类型是否合法，非法时退回 stream */
    public static function normalizeType(string $type): string
    {
        return strtolower($type) === 'list' ? 'list' : 'stream';
    }
}
