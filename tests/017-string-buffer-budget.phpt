--TEST--
PDO ClickHouse includes String length prefixes in the exact buffered byte limit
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

function with_limit(int $limit, string $compression): PDO {
    return new PDO(pdo_clickhouse_test_dsn() . ";compression=$compression;max_buffered_bytes=$limit",
        getenv('CLICKHOUSE_USER') ?: 'default', getenv('CLICKHOUSE_PASS') ?: '',
        [PDO::ATTR_ERRMODE => PDO::ERRMODE_EXCEPTION]);
}

foreach (['none', 'lz4', 'zstd'] as $compression) {
    foreach ([0 => 1, 127 => 1, 128 => 2, 16383 => 2, 16384 => 3, 65537 => 3] as $size => $prefix) {
        $query = "SELECT repeat('x', $size) AS s FROM numbers(2)";
        $limit = strlen('s') + strlen('String') + 2 * ($size + $prefix);
        $expected = array_fill(0, 2, str_repeat('x', $size));
        $pdo = with_limit($limit, $compression);
        if ($pdo->query($query)->fetchAll(PDO::FETCH_COLUMN) !== $expected) {
            throw new RuntimeException("Incorrect result at $size bytes");
        }

        $pdo = with_limit($limit - 1, $compression);
        try {
            $pdo->query($query);
            throw new RuntimeException("Exceeded limit at $size bytes");
        } catch (PDOException $e) {
            if (strpos($e->getMessage(), 'max_buffered_bytes') === false) {
                throw $e;
            }
        }
        if ($pdo->query("SELECT '' AS s")->fetchColumn() !== '') {
            throw new RuntimeException('Failed to reuse connection');
        }
    }
    echo "$compression OK\n";
}
?>
--EXPECT--
none OK
lz4 OK
zstd OK
