<?php

declare(strict_types=1);

namespace BinlogRelay\Consumer;

use Redis;

/**
 * Redis List 队列实现（至少一次语义）
 *
 * 与 Stream 的 consumer group 不同，List 原生没有 ACK/pending，这里手工实现：
 *
 *   生产端  LPUSH main                        （newest 在左）
 *   消费端  BRPOPLPUSH main processing         （从右取最旧，原子地移到 processing）
 *   成功    LREM processing 1 payload          （从 processing 删除即确认）
 *   崩溃    processing 里的元素仍在，下次启动搬回 main
 *
 * 语义等价于 Stream 的"未 ACK 可重投"：取出后先落到 processing，
 * 只有处理成功才从 processing 删除。
 *
 * List 没有官方消息 id，Consumer 需要一个 id 做 ACK 映射：
 * 这里生成短计数 id（L-<n>），并在客户端内维护 id → payload 的映射，
 * ack 时按 payload 从 processing 删除。映射在 ack 后即释放，长期运行不会膨胀。
 */
final class RedisListClient implements StreamInterface
{
    /** @var array<string,string> entryId => 原始 payload */
    private array $inFlight = [];

    private int $seq = 0;

    public function __construct(
        private readonly Redis $redis,
        private readonly string $processingPrefix = '',
    ) {
    }

    public function redis(): Redis
    {
        return $this->redis;
    }

    public function type(): string
    {
        return 'list';
    }

    /** List 没有 consumer group，保留接口以兼容调用方 */
    public function ensureGroup(string $stream, string $group): void
    {
    }

    /** 处理中的列表名：默认 <stream>:processing */
    private function processingKey(string $stream): string
    {
        return $this->processingPrefix !== '' ? $this->processingPrefix : $stream . ':processing';
    }

    public function readGroup(string $stream, string $group, string $consumer, int $count, int $blockMs): ?array
    {
        // 首条阻塞取（避免空转），后续非阻塞批量取
        $timeout = max(1, (int)ceil($blockMs / 1000));
        $first = $this->redis->brPopLPush($stream, $this->processingKey($stream), $timeout);
        if ($first === false || $first === null) {
            return null;
        }

        $values = [(string)$first];
        while (count($values) < $count) {
            $next = $this->redis->rPopLPush($stream, $this->processingKey($stream));
            if ($next === false || $next === null) {
                break;
            }
            $values[] = (string)$next;
        }

        $out = [];
        foreach ($values as $payload) {
            $fields = $this->decode($payload);
            if ($fields === null) {
                // 坏数据：直接从 processing 删除，避免卡死队列
                $this->redis->lRem($this->processingKey($stream), $payload, 1);
                continue;
            }
            $id = 'L-' . (++$this->seq);
            $this->inFlight[$id] = $payload;
            $out[$id] = $fields;
        }
        return $out === [] ? null : $out;
    }

    public function ack(string $stream, string $group, array $ids): void
    {
        if ($ids === []) {
            return;
        }
        foreach ($ids as $id) {
            $payload = $this->inFlight[$id] ?? null;
            if ($payload === null) {
                continue;
            }
            // 从 processing 删除即确认；LREM 幂等
            $this->redis->lRem($this->processingKey($stream), $payload, 1);
            unset($this->inFlight[$id]);
        }
    }

    /**
     * 接管崩溃遗留：把 processing 里的元素搬回主队列再取回
     *
     * 与 Stream 的 XAUTOCLAIM 对应。单实例消费同一主队列，本进程启动时
     * 上一进程已死，直接全量回投即可，无需判断空闲时长。
     */
    public function autoClaim(string $stream, string $group, string $consumer, int $minIdleMs, int $count): array
    {
        if ($minIdleMs <= 0) {
            return [];
        }

        $proc = $this->processingKey($stream);
        $moved = 0;
        // 从右（最旧）搬回主队列左端，保持 FIFO
        while ($moved < $count) {
            $payload = $this->redis->rPopLPush($proc, $stream);
            if ($payload === false || $payload === null) {
                break;
            }
            $moved++;
        }
        if ($moved === 0) {
            return [];
        }

        // 回投后立即按正常流程取回交给调用方；此时 main 非空，不会阻塞
        return $this->readGroup($stream, $group, $consumer, $count, 0) ?? [];
    }

    /** @param array<string,string> $fields */
    public function add(string $stream, array $fields): string
    {
        $payload = json_encode($fields, JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES) ?: '{}';
        $this->redis->lPush($stream, $payload);
        return $payload;
    }

    public function lag(string $stream, string $group): array
    {
        $len = (int)$this->redis->lLen($stream);
        $pending = (int)$this->redis->lLen($this->processingKey($stream));
        // List 的 lag 就是主队列积压；pending 是已取出未确认
        return [
            'stream_len' => $len,
            'pending'    => $pending,
            'lag'        => $len,
        ];
    }

    /** @return array<string,string>|null */
    private function decode(string $payload): ?array
    {
        $data = json_decode($payload, true);
        return is_array($data) ? $data : null;
    }
}
