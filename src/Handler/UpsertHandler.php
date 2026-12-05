<?php

declare(strict_types=1);

namespace BinlogRelay\Handler;

use BinlogRelay\Event\Change;
use BinlogRelay\Replication\Support\PdoConnection;
use PDO;
use RuntimeException;

/**
 * 写数据库（幂等 upsert / delete）的可直接使用示例
 *
 * 设计要点：
 * - 连接作为构造参数注入，进程内复用，不在 handle() 里建连
 * - handle() 只跑 SQL；连接探活/重连交给批次边界的 ping()
 * - 实现 PingableHandlerInterface，HandlerChain 会在每批前调用 ping()；
 *   ping() 自带节流（默认 30s 一次），高事务量下不会逐批往返
 *
 * 崩溃后会重放最后一批，所以写入必须幂等：这里用 ON DUPLICATE KEY UPDATE。
 *
 * 用法（config/relay.php）——推荐注入自带 ping 的 PdoConnection（支持断线重建）：
 *
 *   'handlers' => [
 *       new BinlogRelay\Handler\UpsertHandler(
 *           new BinlogRelay\Replication\Support\PdoConnection(
 *               host: env('TARGET_HOST', '127.0.0.1'),
 *               port: (int) env('TARGET_PORT', 3306),
 *               user: env('TARGET_USER', 'root'),
 *               password: env('TARGET_PASS', ''),
 *               dbname: env('TARGET_DB', 'mirror'),
 *           ),
 *           tablePrefix: 'mirror_',
 *           // 可选：探活节流间隔，默认 30 秒。0 表示每批都探活（不推荐）
 *           pingIntervalSec: 30.0,
 *       ),
 *   ],
 *
 * 也可以直接注入一个现成的 PDO（此时 ping() 用 SELECT 1 探活，不负责重建，
 * 断线需要你在外部自行处理——因此更推荐 PdoConnection）：
 *
 *   new BinlogRelay\Handler\UpsertHandler($pdo)
 */
final class UpsertHandler implements PingableHandlerInterface
{
    /** 上次真实探活时间 */
    private float $lastPingAt = 0.0;

    /** 是否强制下次真实探活（首次 / handle 失败后置位） */
    private bool $forcePing = true;

    /**
     * @param PDO|PdoConnection $db          目标库连接（复用，不做延迟建连）
     * @param string            $tablePrefix 目标表前缀，空串表示与源表同名
     * @param array<string,list<string>> $tableKey 覆盖定位键：表名 => 主键列。
     *        留空时用 Change::tableKey（来自 binlog 的表结构）。
     * @param float             $pingIntervalSec 探活节流间隔（秒）。批次边界是事务提交，
     *        高事务量下可能几千次/秒，逐批 SELECT 1 不划算；限制为每 N 秒最多探活一次。
     *        连接只会在空闲超时时失效，而空闲必然使下次 ping 超出该窗口，因此不会漏检。
     */
    public function __construct(
        private readonly PDO|PdoConnection $db,
        private readonly string $tablePrefix = '',
        private readonly array $tableKey = [],
        private readonly float $pingIntervalSec = 30.0,
    ) {
    }

    /**
     * 批次边界探活（带节流）：PdoConnection 自带断线重连；裸 PDO 只做 SELECT 1。
     *
     * - 距上次探活不足 pingIntervalSec 且未强制 → 跳过，省一次往返
     * - handle() 抛异常后置 forcePing，下一批必定真实探活并重连
     */
    public function ping(): void
    {
        $now = microtime(true);
        if (!$this->forcePing && $now - $this->lastPingAt < $this->pingIntervalSec) {
            return;
        }
        $this->lastPingAt = $now;
        $this->forcePing = false;

        if ($this->db instanceof PdoConnection) {
            $this->db->ping();
            return;
        }
        $this->db->query('SELECT 1');
    }

    public function handle(array $changes): void
    {
        if ($changes === []) {
            return;
        }

        // 按表分组，一次事务、每张表一条多值 SQL
        /** @var array<string,array{upsert:list<Change>,delete:list<Change>}> $byTable */
        $byTable = [];
        foreach ($changes as $c) {
            $byTable[$c->table] ??= ['upsert' => [], 'delete' => []];
            if ($c->op === Change::DELETE) {
                $byTable[$c->table]['delete'][] = $c;
            } else {
                $byTable[$c->table]['upsert'][] = $c;
            }
        }

        $pdo = $this->pdo();
        $pdo->beginTransaction();
        try {
            foreach ($byTable as $table => $groups) {
                if ($groups['upsert'] !== []) {
                    $this->upsert($pdo, $table, $groups['upsert']);
                }
                if ($groups['delete'] !== []) {
                    $this->remove($pdo, $table, $groups['delete']);
                }
            }
            $pdo->commit();
        } catch (\Throwable $e) {
            // 失败可能是连接断了：强制下一批先真实探活并重连，再退出重放
            $this->forcePing = true;
            $pdo->rollBack();
            throw $e;   // 抛出即停止推进点位，重启后重放
        }
    }

    private function pdo(): PDO
    {
        return $this->db instanceof PdoConnection
            ? $this->db->pdo()
            : $this->db;
    }

    /** @param list<Change> $changes */
    private function upsert(PDO $pdo, string $table, array $changes): void
    {
        $rows = array_map(static fn(Change $c): array => $c->row, $changes);
        $cols = array_keys($rows[0]);
        if ($cols === []) {
            return;
        }

        // 只保留所有行都有的列，避免占位符数量与列不一致
        $cols = array_values(array_filter($cols, static function (string $c) use ($rows): bool {
            foreach ($rows as $r) {
                if (!array_key_exists($c, $r)) {
                    return false;
                }
            }
            return true;
        }));
        if ($cols === []) {
            return;
        }

        $colSql = implode(',', array_map([$this, 'quote'], $cols));
        $tuple = '(' . implode(',', array_fill(0, count($cols), '?')) . ')';

        $values = [];
        $tuples = [];
        foreach ($rows as $row) {
            $tuples[] = $tuple;
            foreach ($cols as $c) {
                $values[] = self::normalize($row[$c] ?? null);
            }
        }

        // 主键/唯一键列不参与 UPDATE 赋值
        $keyCols = $this->keysFor($changes[0]);
        $updateCols = array_values(array_diff($cols, $keyCols));
        $updates = $updateCols === [] ? '' : implode(',', array_map(
            fn(string $c): string => $this->quote($c) . '=VALUES(' . $this->quote($c) . ')',
            $updateCols
        ));

        $sql = sprintf(
            'INSERT INTO %s (%s) VALUES %s%s',
            $this->qualified($table),
            $colSql,
            implode(',', $tuples),
            $updates === '' ? '' : ' ON DUPLICATE KEY UPDATE ' . $updates
        );
        $pdo->prepare($sql)->execute($values);
    }

    /** @param list<Change> $changes */
    private function remove(PDO $pdo, string $table, array $changes): void
    {
        $keys = $this->keysFor($changes[0]);
        if ($keys === []) {
            // 无键表：无法精确定位，跳过并留给 alert/日志（不要误删）
            return;
        }

        if (count($keys) === 1) {
            $k = $keys[0];
            $vals = array_map(static fn(Change $c) => self::normalize($c->row[$k] ?? null), $changes);
            $sql = sprintf(
                'DELETE FROM %s WHERE %s IN (%s)',
                $this->qualified($table),
                $this->quote($k),
                implode(',', array_fill(0, count($vals), '?'))
            );
            $pdo->prepare($sql)->execute($vals);
            return;
        }

        $where = implode(' AND ', array_map(fn(string $k): string => $this->quote($k) . '=?', $keys));
        $stmt = $pdo->prepare(sprintf('DELETE FROM %s WHERE %s', $this->qualified($table), $where));
        foreach ($changes as $c) {
            $stmt->execute(array_map(static fn(string $k) => self::normalize($c->row[$k] ?? null), $keys));
        }
    }

    /** @return list<string> */
    private function keysFor(Change $c): array
    {
        $override = $this->tableKey[$c->table] ?? null;
        if ($override !== null) {
            return array_values($override);
        }
        return $c->tableKey;
    }

    private function qualified(string $table): string
    {
        return $this->quote($this->tablePrefix . $table);
    }

    private function quote(string $identifier): string
    {
        return '`' . str_replace('`', '``', $identifier) . '`';
    }

    private static function normalize(mixed $v): mixed
    {
        // 二进制列在 Change 中被包成 ['__binary__' => base64]
        if (is_array($v) && isset($v['__binary__'])) {
            return base64_decode((string)$v['__binary__']);
        }
        if (is_array($v)) {
            return json_encode($v, JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES);
        }
        if (is_bool($v)) {
            return $v ? 1 : 0;
        }
        return $v;
    }
}
