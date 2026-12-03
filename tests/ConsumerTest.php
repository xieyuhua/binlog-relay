<?php
/**
 * 消费端测试（无需真实 Redis / 下游服务）
 *
 * 覆盖：
 * - Message 编解码与旧格式降级
 * - Consumer：成功 ACK、失败不 ACK、指数退避后重试、超限进死信
 * - Sink 的表/操作过滤
 * - HttpSink 真实发请求（本地一次性 HTTP 服务接收并校验 body）
 *
 *   php tests/ConsumerTest.php
 */

declare(strict_types=1);

require __DIR__ . '/../src/bootstrap.php';

use BinlogRelay\Consumer\Consumer;
use BinlogRelay\Consumer\StreamInterface;
use BinlogRelay\Event\Change;
use BinlogRelay\Queue\Message;
use BinlogRelay\Sink\SinkInterface;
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

/* ===== 1. Message 编解码 ===== */
$change = new Change(
    Change::UPDATE, 'shop', 'orders',
    ['id' => 7, 'status' => 'paid'],
    ['id' => 7, 'status' => 'new'],
    ['id'], 'mysql-bin.000012', '4321', 'gtid-1', 1795013415, 3
);
$fields = Message::fromChange($change);
check('生产端为扁平结构', in_array('row', array_keys($fields), true) && !isset($fields['data']));
check('幂等键在 id 字段', $fields['id'] === 'shop.orders:7', $fields['id']);
check('kind 标识事件类型', $fields['kind'] === 'row', $fields['kind'] ?? '');
check('row 是原生数组而非 JSON 字符串', is_array($fields['row']));

$msg = Message::fromEntry('1795-0', $fields);
check('消费端还原 op', $msg->op === 'update');
check('消费端还原 row', $msg->row() === ['id' => 7, 'status' => 'paid']);
check('消费端还原 before', $msg->before() === ['id' => 7, 'status' => 'new']);
check('消费端还原 tableKey', $msg->tableKey() === ['id']);
check('消费端还原 pos', $msg->pos === 'mysql-bin.000012:4321');

// 线格式：XADD 只接受标量，嵌套字段必须是 JSON 字符串，不能再是字面量 "Array"
$wire = Message::toStreamFields($fields);
$allScalar = true;
foreach ($wire as $v) {
    if (!is_string($v)) { $allScalar = false; break; }
}
check('线格式全部为字符串（可直接 XADD）', $allScalar);
check('线格式 row 是 JSON 而非 Array', is_string($wire['row']) && str_starts_with($wire['row'], '{'));
check('线格式 table_key 是 JSON 数组', is_string($wire['table_key']) && str_starts_with($wire['table_key'], '['));
$rt = Message::fromEntry('1795-9', $wire);
check('线格式往返后 row 无损', $rt->row() === ['id' => 7, 'status' => 'paid']);
check('线格式往返后 before 无损', $rt->before() === ['id' => 7, 'status' => 'new']);
check('线格式往返后 tableKey 无损', $rt->tableKey() === ['id']);

$broken = Message::fromEntry('1795-1', [
    'op' => 'insert', 'db' => 'shop', 'tbl' => 'orders', 'pk' => 'shop.orders:8',
    'pos' => 'bin:1', 'ts' => '1795000000', 'data' => '{not json',
]);
check('data 损坏时保留表信息', $broken->table === 'orders' && $broken->op === 'insert');
check('data 损坏时 row 为空数组', $broken->row() === []);

// 旧嵌套格式（带 data）仍可解析，用于平滑升级
$legacy = Message::fromEntry('1795-2', [
    'op' => 'delete', 'db' => 'a', 'tbl' => 'b', 'pk' => 'a.b:1',
    'pos' => 'bin:1', 'ts' => '1',
    'data' => '{"op":"delete","database":"a","table":"b","row":{"id":1},"table_key":["id"]}',
]);
check('旧嵌套格式仍可解析', $legacy->op === 'delete' && $legacy->table === 'b'
    && $legacy->row() === ['id' => 1], json_encode($legacy->row()));

/* ===== 2. 假 Stream / 假 Sink ===== */
final class FakeStream implements StreamInterface
{
    /** @var list<array{0:string,1:array}> */
    public array $pending = [];
    public array $acked = [];
    public array $added = [];
    private bool $groupCreated = false;

    public function __construct(array $entries = [])
    {
        foreach ($entries as $id => $fields) {
            $this->pending[] = [(string)$id, $fields];
        }
    }

    public function type(): string
    {
        return 'stream';
    }

    public function ensureGroup(string $stream, string $group): void
    {
        $this->groupCreated = true;
    }

    public function groupCreated(): bool
    {
        return $this->groupCreated;
    }

    public function readGroup(string $stream, string $group, string $consumer, int $count, int $blockMs): ?array
    {
        if ($this->pending === []) {
            return null;
        }
        $out = [];
        foreach (array_splice($this->pending, 0, $count) as [$id, $fields]) {
            $out[$id] = $fields;
        }
        return $out;
    }

    public function ack(string $stream, string $group, array $ids): void
    {
        array_push($this->acked, ...$ids);
    }

    public function autoClaim(string $stream, string $group, string $consumer, int $minIdleMs, int $count): array
    {
        return [];
    }

    public function add(string $stream, array $fields): string
    {
        $this->added[] = ['stream' => $stream, 'fields' => $fields];
        return 'x' . count($this->added);
    }

    public function lag(string $stream, string $group): array
    {
        return ['stream_len' => 0, 'pending' => 0, 'lag' => 0];
    }
}

final class FlakySink implements SinkInterface
{
    public array $written = [];
    public int $calls = 0;

    public function __construct(private readonly int $failTimes = 0)
    {
    }

    public function boot(): void
    {
    }

    public function close(): void
    {
    }

    public function name(): string
    {
        return 'flaky';
    }

    public function write(array $messages): void
    {
        $this->calls++;
        if ($this->calls <= $this->failTimes) {
            throw new RuntimeException('模拟下游失败');
        }
        foreach ($messages as $m) {
            $this->written[] = $m->entryId;
        }
    }
}

function sampleEntries(): array
{
    return [
        '1-0' => ['op' => 'insert', 'db' => 'a', 'tbl' => 't', 'pk' => 'a.t:1', 'pos' => 'b:1', 'ts' => '1', 'data' => '{"op":"insert","row":{"id":1}}'],
        '2-0' => ['op' => 'insert', 'db' => 'a', 'tbl' => 't', 'pk' => 'a.t:2', 'pos' => 'b:2', 'ts' => '2', 'data' => '{"op":"insert","row":{"id":2}}'],
    ];
}

function runOnce(StreamInterface $stream, SinkInterface $sink, int $maxRetries = 3, string $dlq = 'dlq', float $backoff = 0.01): void
{
    $consumer = new Consumer(
        $stream, $sink, new Logger('error'),
        'stream', 'group', 'worker',
        10, 0, $maxRetries, $dlq, 0, $backoff
    );
    // 消费一轮后退出：deadline 设到过去之后，readGroup 首次返回后 process 完成即停
    $consumer->runUntil(microtime(true) + 0.05);
}

// 2a. 成功 → 全部 ACK
$stream = new FakeStream(sampleEntries());
$sink = new FlakySink();
runOnce($stream, $sink);
check('成功时 sink 收到全部消息', count($sink->written) === 2, json_encode($sink->written));
check('成功时全部 ACK', $stream->acked === ['1-0', '2-0'], json_encode($stream->acked));
check('自动创建 consumer group', $stream->groupCreated());

// 2b. 首次失败 → 重试成功并 ACK
$stream = new FakeStream(sampleEntries());
$sink = new FlakySink(1);
runOnce($stream, $sink);
check('失败后重试成功并 ACK', $stream->acked === ['1-0', '2-0'], json_encode($stream->acked));
check('sink 被调用两次', $sink->calls === 2, (string)$sink->calls);

// 2c. 一直失败 → 进死信并 ACK 原消息
$stream = new FakeStream(sampleEntries());
$sink = new FlakySink(99);
runOnce($stream, $sink, 2);
check('超限后写入死信 2 条', count($stream->added) === 2, (string)count($stream->added));
check('死信带 error/source', isset($stream->added[0]['fields']['error'], $stream->added[0]['fields']['source']));
check('死信保留 op/db/table/id',
    $stream->added[0]['fields']['op'] === 'insert'
    && $stream->added[0]['fields']['table'] === 't'
    && $stream->added[0]['fields']['id'] === 'a.t:1'
    && $stream->added[1]['fields']['id'] === 'a.t:2', json_encode($stream->added[0]['fields']));
check('进死信后原消息被 ACK', $stream->acked === ['1-0', '2-0'], json_encode($stream->acked));

// 2d. 未配置死信 → 不 ACK、消息留在 pending
$stream = new FakeStream(sampleEntries());
$sink = new FlakySink(99);
runOnce($stream, $sink, 2, '');
check('无死信时消息保持 pending', $stream->acked === [] && $stream->added === []);

/* ===== 3. Sink 过滤 ===== */
$http = new BinlogRelay\Sink\HttpSink('http://127.0.0.1:1/', [], 1.0, 0, ['orders'], []);
$ref = new ReflectionMethod($http, 'filter');
$ref->setAccessible(true);
$m1 = Message::fromEntry('1', ['op' => 'insert', 'db' => 'a', 'tbl' => 'orders', 'data' => '{}']);
$m2 = Message::fromEntry('2', ['op' => 'insert', 'db' => 'a', 'tbl' => 'users', 'data' => '{}']);
check('表过滤生效', count($ref->invoke($http, [$m1, $m2])) === 1);

$http2 = new BinlogRelay\Sink\HttpSink('http://127.0.0.1:1/', [], 1.0, 0, [], ['delete']);
$ref2 = new ReflectionMethod($http2, 'filter');
$ref2->setAccessible(true);
$m3 = Message::fromEntry('3', ['op' => 'delete', 'db' => 'a', 'tbl' => 'orders', 'data' => '{}']);
check('操作类型过滤生效', count($ref2->invoke($http2, [$m1, $m3])) === 1);

/* ===== 4. HttpSink 真实请求（本地一次性服务） ===== */
$port = 18081;
$bodyFile = sys_get_temp_dir() . '/relay_http_body.json';
@unlink($bodyFile);
$script = sys_get_temp_dir() . '/relay_srv_' . getmypid() . '.php';
file_put_contents($script, '<?php
$srv = stream_socket_server("tcp://127.0.0.1:' . $port . '", $e, $s);
if (!$srv) { exit(1); }
$conn = stream_socket_accept($srv, 15);
if (!$conn) { exit(1); }
$req = "";
while (!feof($conn)) {
    $chunk = fread($conn, 65536);
    if ($chunk === "" || $chunk === false) break;
    $req .= $chunk;
    if (strpos($req, "\r\n\r\n") !== false) {
        $len = 0;
        if (preg_match("/Content-Length:\s*(\d+)/i", $req, $m)) $len = (int)$m[1];
        $body = substr($req, strpos($req, "\r\n\r\n") + 4);
        if (strlen($body) >= $len) break;
    }
}
file_put_contents(' . var_export($bodyFile, true) . ', $req);
fwrite($conn, "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok");
fclose($conn);
');
$proc = proc_open(
    [PHP_BINARY, $script],
    [1 => ['file', PHP_OS_FAMILY === 'Windows' ? 'NUL' : '/dev/null', 'w'], 2 => ['file', PHP_OS_FAMILY === 'Windows' ? 'NUL' : '/dev/null', 'w']],
    $pipes
);
usleep(400_000);

$ok = false;
try {
    $messages = [];
    foreach (sampleEntries() as $id => $f) {
        $messages[] = Message::fromEntry($id, $f);
    }
    $sink = new BinlogRelay\Sink\HttpSink("http://127.0.0.1:{$port}/ingest");
    $sink->write($messages);
    $raw = @file_get_contents($bodyFile);
    $body = $raw === false ? '' : substr($raw, strpos($raw, "\r\n\r\n") + 4);
    $json = json_decode($body, true);
    check('HttpSink 发送 events 数组', is_array($json) && isset($json['events']) && count($json['events']) === 2);
    check('HttpSink 单条含 op/db/table/id/row',
        isset($json['events'][0]['op'], $json['events'][0]['db'], $json['events'][0]['table'], $json['events'][0]['id'])
        && isset($json['events'][0]['row']));
    $ok = true;
} catch (Throwable $e) {
    check('HttpSink 请求', false, $e->getMessage());
} finally {
    if (is_resource($proc)) {
        proc_terminate($proc);
        proc_close($proc);
    }
    @unlink($script);
    @unlink($bodyFile);
}

/* ===== Stream / List 双队列 ===== */

// RedisQueue::push 用桩对象记录调用，验证 list 走 LPUSH+JSON、stream 走 XADD
final class QueueStub extends Redis
{
    public array $calls = [];
    public function __construct() {}
    public function xAdd(string $key, string $id, array $values, int $maxlen = 0, bool $approx = false, bool $nomkstream = false): Redis|string|false {
        $this->calls[] = ['xadd', $key, $values];
        return '1-0';
    }
    public function lPush(string $key, mixed ...$elements): Redis|int|false {
        $this->calls[] = ['lpush', $key, $elements];
        return count($elements);
    }
    public function lTrim(string $key, int $start, int $end): Redis|bool {
        $this->calls[] = ['ltrim', $key, $start, $end];
        return true;
    }
}

$stub = new QueueStub();
BinlogRelay\Queue\RedisQueue::push($stub, 'q:s', Message::fromChange($change), 'stream', 1000);
check('stream 走 XADD', $stub->calls[0][0] === 'xadd');
check('XADD 字段全为标量', $stub->calls[0][2]['row'] === json_encode($change->row, JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES));

$stub2 = new QueueStub();
BinlogRelay\Queue\RedisQueue::push($stub2, 'q:l', Message::fromChange($change), 'list', 1000);
check('list 走 LPUSH', $stub2->calls[0][0] === 'lpush');
$payload = $stub2->calls[0][2][0];
$decoded = json_decode($payload, true);
check('LPUSH 元素是整条 JSON', is_array($decoded) && isset($decoded['id'], $decoded['row']));
check('LPUSH 后 LTRIM 裁剪', ($stub2->calls[1][0] ?? '') === 'ltrim');
check('非法类型退回 stream', BinlogRelay\Queue\RedisQueue::normalizeType('FOO') === 'stream');

// RedisListClient 逻辑：用一个内存桩模拟 Redis 的 List
final class ListStub extends Redis
{
    public array $lists = [];
    public function __construct() {}
    public function lPush(string $key, mixed ...$elements): Redis|int|false { $this->lists[$key] ??= []; foreach ($elements as $x) array_unshift($this->lists[$key], $x); return count($this->lists[$key]); }
    public function rPopLPush(string $srckey, string $dstkey): Redis|string|false {
        if (empty($this->lists[$srckey])) return false;
        $v = array_pop($this->lists[$srckey]);
        $this->lists[$dstkey] ??= []; array_unshift($this->lists[$dstkey], $v);
        return $v;
    }
    public function brPopLPush(string $src, string $dst, int|float $timeout): Redis|string|false { return $this->rPopLPush($src, $dst); }
    public function lRem(string $key, mixed $value, int $count = 0): Redis|int|false { $arr = $this->lists[$key] ?? []; $rm = 0; foreach ($arr as $i => $x) { if ($x === $value) { unset($arr[$i]); $rm++; break; } } $this->lists[$key] = array_values($arr); return $rm; }
    public function lLen(string $key): Redis|int|false { return count($this->lists[$key] ?? []); }
}

$lr = new ListStub();
$lr->lPush('q', json_encode(['id' => 1]), json_encode(['id' => 2]));
$client = new BinlogRelay\Consumer\RedisListClient($lr);
$batch = $client->readGroup('q', '-', 'c1', 10, 0);
check('List 读到 2 条', is_array($batch) && count($batch) === 2);
check('List 读取后主队列清空', $lr->lLen('q') === 0);
check('List 元素转入 processing', $lr->lLen('q:processing') === 2);
$client->ack('q', '-', array_keys($batch));
check('ACK 后 processing 清空', $lr->lLen('q:processing') === 0);
check('List 客户端 type=list', $client->type() === 'list');

$lr2 = new ListStub();
$lr2->lists['q:processing'] = [json_encode(['id' => 9])];
$c2 = new BinlogRelay\Consumer\RedisListClient($lr2);
$reclaimed = $c2->autoClaim('q', '-', 'c1', 60000, 10);
check('崩溃遗留从 processing 恢复到主队列并取回', count($reclaimed) === 1);

echo $failed === 0 ? "\n全部通过\n" : "\n{$failed} 项失败\n";
exit($failed === 0 ? 0 : 1);
