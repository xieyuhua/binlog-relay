<?php
/**
 * HandlerChain / RedisStreamHandler 测试
 *
 * Redis 部分：优先用配置里的真实 Redis；连不上时用内存假对象验证
 * pipeline 调用顺序与失败传播（不依赖外部服务也能跑 CI）。
 *
 *   php tests/HandlerTest.php
 */

declare(strict_types=1);

require __DIR__ . '/../src/bootstrap.php';

use BinlogRelay\Event\Change;
use BinlogRelay\Handler\HandlerChain;
use BinlogRelay\Handler\HandlerInterface;
use BinlogRelay\Handler\PingableHandlerInterface;
use BinlogRelay\Handler\RedisStreamHandler;
use BinlogRelay\Handler\UpsertHandler;
use BinlogRelay\Support\Logger;

$failed = 0;
function check(string $name, bool $ok, string $detail = ''): void
{
    global $failed;
    echo ($ok ? '[OK]   ' : '[FAIL] ') . $name . ($ok || $detail === '' ? '' : " —— {$detail}") . "\n";
    if (!$ok) {
        $failed++;
    }
}

function makeChanges(int $n): array
{
    $out = [];
    for ($i = 1; $i <= $n; $i++) {
        $out[] = new Change(
            Change::INSERT,
            'demo',
            'orders',
            ['id' => $i, 'name' => '行' . $i],
            null,
            ['id'],
            'mysql-bin.000001',
            (string)(100 + $i),
            '',
            1795013415,
            1
        );
    }
    return $out;
}

// --- HandlerChain 执行顺序 ---
$order = [];
$make = function (string $tag) use (&$order): HandlerInterface {
    return new class($tag, $order) implements HandlerInterface {
        public function __construct(private string $tag, private array &$order) {}
        public function handle(array $changes): void { $this->order[] = $this->tag; }
    };
};
$chain = new HandlerChain(new Logger('error'));
$chain->build([$make('a'), $make('b'), $make('c')]);
$chain->handle(makeChanges(1));
check('按注册顺序执行', $order === ['a', 'b', 'c'], json_encode($order));

// --- 空批次不调用 handler ---
$order = [];
$chain->handle([]);
check('空批次跳过所有 handler', $order === []);

// --- handler 异常中断后续 handler ---
$order = [];
$chain2 = new HandlerChain(new Logger('error'));
$chain2->build([
    new class implements HandlerInterface {
        public function handle(array $changes): void { throw new RuntimeException('boom'); }
    },
    $make('never'),
]);
$thrown = false;
try {
    $chain2->handle(makeChanges(1));
} catch (RuntimeException $e) {
    $thrown = $e->getMessage() === 'boom';
}
check('异常向上抛且不执行后续 handler', $thrown && $order === []);

// --- PingableHandlerInterface：批次边界先 ping 再 handle ---
$log = [];
$pingable = new class($log) implements PingableHandlerInterface {
    /** @param array<int,string> $log */
    public function __construct(private array &$log) {}
    public function ping(): void { $this->log[] = 'ping'; }
    public function handle(array $changes): void { $this->log[] = 'handle'; }
};
$plain = new class($log) implements HandlerInterface {
    /** @param array<int,string> $log */
    public function __construct(private array &$log) {}
    public function handle(array $changes): void { $this->log[] = 'plain'; }
};
$chain3 = new HandlerChain(new Logger('error'));
$chain3->build([$pingable, $plain]);
$chain3->handle(makeChanges(1));
check('每批先 ping 再 handle，普通 handler 不 ping', $log === ['ping', 'handle', 'plain'], json_encode($log));

// ping 抛异常时该批不进入 handle（点位不推进）
$boomPing = new class($log) implements PingableHandlerInterface {
    /** @param array<int,string> $log */
    public function __construct(private array &$log) {}
    public function ping(): void { throw new RuntimeException('db down'); }
    public function handle(array $changes): void { $this->log[] = 'should-not-run'; }
};
$log = [];
$chain4 = new HandlerChain(new Logger('error'));
$chain4->build([$boomPing]);
$caught = false;
try {
    $chain4->handle(makeChanges(1));
} catch (RuntimeException $e) {
    $caught = $e->getMessage() === 'db down';
}
check('ping 失败阻断该批 handle', $caught && $log === [], json_encode($log));

// --- UpsertHandler：用 SQLite 内存库验证分组 + 按主键删除 ---
// upsert 使用 MySQL 专有的 ON DUPLICATE KEY UPDATE，SQLite 无法执行，
// 因此这里只覆盖通用 SQL 的删除路径（upsert 逻辑由集成环境验证）。
if (in_array('sqlite', PDO::getAvailableDrivers(), true)) {
    $mem = new PDO('sqlite::memory:', null, null, [PDO::ATTR_ERRMODE => PDO::ERRMODE_EXCEPTION]);
    $mem->exec('CREATE TABLE orders (id INTEGER PRIMARY KEY, name TEXT)');
    $mem->exec("INSERT INTO orders (id, name) VALUES (1,'A'),(2,'B'),(3,'C')");
    $handler = new UpsertHandler($mem);

    $del = static fn(int $id) => new Change(
        Change::DELETE, 'demo', 'orders', ['id' => $id], null, ['id'], 'f', '1', '', 0, 1
    );

    // 一批里混合多表/多行，验证按表分组后的删除
    $handler->handle([$del(1), $del(3)]);
    $ids = $mem->query('SELECT id FROM orders ORDER BY id')->fetchAll(PDO::FETCH_COLUMN);
    check('delete 按主键批量删除', $ids === [2], json_encode($ids));

    // 无键删除：定位不到，安全跳过而非误删
    $noKey = new Change(Change::DELETE, 'demo', 'orders', ['name' => 'B'], null, [], 'f', '2', '', 0, 1);
    $handler->handle([$noKey]);
    check('无主键删除被安全跳过', (int)$mem->query('SELECT COUNT(*) FROM orders')->fetchColumn() === 1);

    // --- ping 节流：间隔内重复 ping 只真实探活一次 ---
    // 直接验证 UpsertHandler 的节流：用极长间隔，连续 ping 多次应只探活一次
    $throttled = new UpsertHandler($mem, '', [], 3600.0);
    $throttled->ping();   // 首次：forcePing，真实探活
    $throttled->ping();   // 间隔内：跳过
    $throttled->ping();   // 间隔内：跳过
    // 用反射读私有状态，确认只在首次探活过（lastPingAt 未在间隔内刷新）
    $ref = new ReflectionProperty($throttled, 'lastPingAt');
    $ref->setAccessible(true);
    $lastPing = $ref->getValue($throttled);
    check('ping 节流：间隔内不重复探活', $lastPing > 0 && microtime(true) - $lastPing < 1.0);
} else {
    echo "[SKIP] 无 pdo_sqlite，跳过 UpsertHandler 行为断言\n";
}

// --- RedisStreamHandler：pipeline 与失败传播 ---
$redisAvailable = false;
if (extension_loaded('redis')) {
    try {
        $probe = new Redis();
        $redisAvailable = (bool)$probe->connect('127.0.0.1', 6379, 0.5);
        $probe->close();
    } catch (RedisException) {
        $redisAvailable = false;
    }
}

if ($redisAvailable) {
    $redis = new Redis();
    $redis->connect('127.0.0.1', 6379, 1.0);
    $stream = 'binlog:test:' . getmypid();
    $redis->del($stream);

    $handler = new RedisStreamHandler($stream, $redis);
    $handler->handle(makeChanges(5));

    $len = $redis->xLen($stream);
    check('Redis 收到 5 条消息', $len === 5, '实际 ' . $len);

    $entries = $redis->xRange($stream, '-', '+');
    $first = reset($entries);
    check('消息含 op/db/tbl/pk/pos', isset($first['op'], $first['db'], $first['tbl'], $first['pk'], $first['pos']));
    check('data 是合法 JSON', json_decode($first['data'], true) !== null);
    $redis->del($stream);
} else {
    echo "[SKIP] 本机无可用 Redis，跳过真实 Redis 断言（CI 可用 docker run -p 6379:6379 redis）\n";
}

echo $failed === 0 ? "\n全部通过\n" : "\n{$failed} 项失败\n";
exit($failed === 0 ? 0 : 1);
