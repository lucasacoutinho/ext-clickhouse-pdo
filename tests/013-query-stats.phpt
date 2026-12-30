--TEST--
PDO ClickHouse sends query IDs and keeps a progress snapshot on each statement
--EXTENSIONS--
pdo_clickhouse
clickhouse
--SKIPIF--
<?php
require __DIR__ . '/pdo_clickhouse_test.inc';
pdo_clickhouse_test_skip();
?>
--FILE--
<?php
require __DIR__ . '/pdo_clickhouse_test.inc';

$pdo = pdo_clickhouse_test_pdo();
$id = PDO::CLICKHOUSE_ATTR_QUERY_ID;
$stats = PDO::CLICKHOUSE_ATTR_QUERY_STATS;
$empty = [
    'query_id' => '', 'rows' => 0, 'bytes' => 0, 'total_rows' => 0,
    'written_rows' => 0, 'written_bytes' => 0,
];
var_dump($pdo->getAttribute($stats) === $empty);
$stmt = $pdo->prepare('SELECT queryID() AS id');
var_dump($stmt->getAttribute($stats) === $empty);
$default = 'pdo-default-' . getmypid();
$override = 'pdo-override-' . getmypid();
$pdo->setAttribute($id, $default);
$stmt->execute();
var_dump($stmt->fetchColumn() === $default, $pdo->getAttribute($id) === $default);
$first = $stmt->getAttribute($stats);
var_dump($first['query_id'] === $default && $first === $pdo->getAttribute($stats));

$stream = $pdo->prepare(
    'SELECT queryID() AS id, number FROM numbers(1024) SETTINGS max_block_size=32, max_threads=1',
    [PDO::CLICKHOUSE_ATTR_STREAMING => true, $id => $override]
);
$stream->execute();
var_dump($stream->getAttribute($id) === $override && $stream->fetchColumn() === $override);
var_dump($stream->getAttribute($stats) === $pdo->getAttribute($stats));
while ($stream->fetchColumn() !== false) {}
$completed = $stream->getAttribute($stats);
var_dump($completed['query_id'] === $override && $completed['rows'] >= 1024
    && $completed['bytes'] > 0 && $completed === $pdo->getAttribute($stats));

$pdo->exec('CREATE TEMPORARY TABLE _pdo_stats (id UInt64) ENGINE = Memory');
$pdo->exec('INSERT INTO _pdo_stats VALUES (1), (2)');
$written = $pdo->getAttribute($stats);
var_dump($written['query_id'] === $default && $written['written_rows'] === 2);
$insert = $pdo->prepare('INSERT INTO _pdo_stats SELECT number FROM numbers(3)', [$id => '']);
$insert->execute();
$written = $insert->getAttribute($stats);
var_dump($written['query_id'] === '' && $written['written_rows'] === 3
    && $written === $pdo->getAttribute($stats) && $insert->rowCount() === 3);
var_dump($stmt->getAttribute($stats) === $first && $stream->getAttribute($stats) === $completed);
$pdo->setAttribute($id, '');
$stmt->execute();
var_dump($stmt->getAttribute($stats)['query_id'] === ''
    && $pdo->getAttribute($stats)['written_rows'] === 0);

// A second PDO object must not ping or steal an active persistent cursor.
function persistentHandle(): PDO {
    return new PDO(pdo_clickhouse_test_dsn(),
        getenv('CLICKHOUSE_USER') ?: 'default', getenv('CLICKHOUSE_PASS') ?: '',
        [PDO::ATTR_PERSISTENT => 'pdo-stats-' . getmypid(), PDO::ATTR_ERRMODE => PDO::ERRMODE_EXCEPTION]);
}
$owner = persistentHandle();
$owner->setAttribute($id, 'persistent-' . getmypid());
$cursor = $owner->prepare('SELECT number FROM numbers(32)', [PDO::CLICKHOUSE_ATTR_STREAMING => true]);
$cursor->execute();
$peer = persistentHandle();
try {
    $peer->exec('SELECT 1');
    throw new RuntimeException('Overlapping persistent query accepted');
} catch (PDOException $e) {
    if ($e->errorInfo[0] !== 'HY000') {
        throw $e;
    }
}
unset($owner, $cursor);
echo 'persistent ', $peer->query('SELECT 42')->fetchColumn(), "\n";
unset($peer);
$next = persistentHandle();
if ($next->getAttribute($id) !== '' || $next->getAttribute($stats) !== $empty) {
    throw new RuntimeException('Persistent handle retained a query ID or statistics');
}

class CursorOwner extends PDO {
    public $cursor;
}
foreach ([false, true] as $persistent) {
    $loop = new CursorOwner(pdo_clickhouse_test_dsn(), getenv('CLICKHOUSE_USER') ?: 'default',
        getenv('CLICKHOUSE_PASS') ?: '', [
            PDO::ATTR_PERSISTENT => $persistent,
            PDO::ATTR_ERRMODE => PDO::ERRMODE_EXCEPTION,
        ]);
    $loop->setAttribute($id, 'cycle-' . getmypid());
    $loop->cursor = $loop->prepare('SELECT number FROM numbers(1024)', [PDO::CLICKHOUSE_ATTR_STREAMING => true]);
    $loop->cursor->execute();
    $loop->cursor->fetchColumn();
    $reference = WeakReference::create($loop);
    unset($loop);
    gc_collect_cycles();
    // Older PDO versions hide the statement's reference to the connection
    // from the collector. Break that cycle explicitly when it still exists.
    if ($reference->get() !== null) {
        $reference->get()->cursor = null;
    }
    if ($reference->get() !== null) {
        throw new RuntimeException('Cursor owner is still referenced');
    }
}
$reused = new PDO(pdo_clickhouse_test_dsn(), getenv('CLICKHOUSE_USER') ?: 'default',
    getenv('CLICKHOUSE_PASS') ?: '', [PDO::ATTR_PERSISTENT => true]);
if ($reused->getAttribute($id) !== '' || (int) $reused->query('SELECT 43')->fetchColumn() !== 43) {
    throw new RuntimeException('Persistent cursor was not released after GC');
}
?>
--EXPECT--
bool(true)
bool(true)
bool(true)
bool(true)
bool(true)
bool(true)
bool(true)
bool(true)
bool(true)
bool(true)
bool(true)
bool(true)
persistent 42
