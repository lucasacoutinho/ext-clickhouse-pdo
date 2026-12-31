# PDO driver for ClickHouse

`pdo_clickhouse` connects PDO to ClickHouse over native TCP. It uses
the `clickhouse` extension for the protocol and column types.

[Install](https://github.com/lucasacoutinho/clickhouse-php/blob/main/INSTALL.md) · [Prepared statements](#queries-and-statements) · [Packagist](https://packagist.org/packages/lucasacoutinho/ext-clickhouse-pdo)

## Connect

Load the modules in this order in `php.ini`.

```ini
extension=clickhouse
extension=pdo_clickhouse
```

Use the native TCP port, usually `9000`. This query works on an empty database.

```php
$pdo = new PDO(
	'clickhouse:host=127.0.0.1;port=9000;dbname=default',
	'default',
	'',
	[PDO::ATTR_ERRMODE => PDO::ERRMODE_EXCEPTION]
);

$stmt = $pdo->query('SELECT number FROM numbers(5)');
echo implode(', ', $stmt->fetchAll(PDO::FETCH_COLUMN)); // 0, 1, 2, 3, 4
```

## Result limits

PDO buffers `SELECT` results by default. The driver rejects a result that
exceeds either limit on the connection.

| DSN option | Default | Measures |
| --- | --- | --- |
| `max_buffered_rows` | `1000000` | Rows in one result |
| `max_buffered_bytes` | `67108864` (64 MiB) | Uncompressed serialized column values and result schema |

Set either option in the DSN to a positive integer up to `PHP_INT_MAX`.

```php
$pdo = new PDO('clickhouse:host=127.0.0.1;max_buffered_rows=10000;max_buffered_bytes=8388608');
```

When a result exceeds a limit, the driver cancels and drains the query.
PDO reports an error and discards the partial result. You can reuse the
connection for the next statement.

The byte count includes string length prefixes, nested values and
LowCardinality dictionaries. It excludes PHP object overhead, other
statements, the incoming block decoded by clickhouse-cpp and the connection's
two 64 KiB socket buffers. To bound the result on the server, set
`max_result_bytes` and `result_overflow_mode='throw'`. Connect only to
trusted servers. The upstream protocol decoder can allocate memory before
the driver checks these limits.

## Requirements

The driver supports PHP 7.4 through 8.6 with PDO enabled.
Use matching versions of `clickhouse` and `pdo_clickhouse`.

## Native version pairing

`pdo_clickhouse` includes headers installed by `ext-clickhouse` and constructs
the same C++ types at runtime. The minor release lines must match. PHP 8.6
requires 1.6.3 or newer of both extensions.

| `pdo_clickhouse` | `ext-clickhouse` |
| --- | --- |
| 1.6.4 and later in 1.6.x | 1.6.4 and later in 1.6.x |
| 1.6.0 through 1.6.3 | 1.6.x |
| 1.5.x | 1.5.x |
| 1.4.x | 1.4.x |
| 1.3.x | 1.3.x |
| 1.2.x | 1.2.x |

The build looks for native headers in `../ext-clickhouse` first, then in
the PHP include directory. For 1.6.4, build the matching native extension
before compiling PDO.

## Queries and statements

Prepared statements use PDO's emulated parameter handling:

```php
$statement = $pdo->prepare(
    'SELECT * FROM events WHERE account_id = :account_id LIMIT 10'
);
$statement->bindValue('account_id', 42, PDO::PARAM_INT);
$statement->execute();

$events = $statement->fetchAll(PDO::FETCH_ASSOC);
```

DDL and inserts use the same PDO methods:

```php
$pdo->exec(
    'CREATE TABLE IF NOT EXISTS test '
    . '(id UInt64, name String) ENGINE = Memory'
);

$pdo->exec("INSERT INTO test VALUES (1, 'Alice'), (2, 'Bob')");
```

### Streaming and query statistics

Streaming and query statistics require 1.6.4.

For a forward-only result, enable streaming on the prepared statement.
The driver keeps one data block at a time. The buffered row and byte limits
do not apply to this mode. Calling `fetchAll()` still builds the full PHP array.

```php
$stmt = $pdo->prepare('SELECT number FROM numbers(1000000)', [
    PDO::CLICKHOUSE_ATTR_STREAMING => true,
    PDO::CLICKHOUSE_ATTR_QUERY_ID => 'export-42',
]);
$stmt->execute();
try {
    while (($row = $stmt->fetch(PDO::FETCH_ASSOC)) !== false) {
        echo $row['number'], "\n";
    }
} finally {
    $stmt->closeCursor();
}
$stats = $stmt->getAttribute(PDO::CLICKHOUSE_ATTR_QUERY_STATS);
```

Finish or close the cursor before running another query on this connection.
Closing early cancels and drains the response. `rowCount()` is zero during
streaming and reports rows fetched once the cursor finishes or closes.

Use `$pdo->setAttribute(PDO::CLICKHOUSE_ATTR_QUERY_ID, $id)` to set a default
query ID. A statement option overrides it. The default is the empty string.
Read `PDO::CLICKHOUSE_ATTR_QUERY_STATS` on the connection for the most recent
query or on a statement for its own counters. The result contains `query_id`,
`rows`, `bytes`, `total_rows`, `written_rows` and `written_bytes`. Progress is
cumulative and may include server reads that produced no result rows.

The DSN accepts `recv_timeout_ms` and `send_timeout_ms` from 0 through
2147483647. Zero disables the corresponding socket timeout. After a lost
connection or socket timeout (`08S01`), reconnect before issuing another query.
Server exceptions carry their ClickHouse error number in `errorInfo[1]`.

### Typed block inserts

In 1.6.4, send a `Block` over the current PDO connection. This example
uses the `test` table created above.

```php
$block = new ClickHouse\Driver\Block();
$block->appendColumn('id', ClickHouse\Driver\Column::create('UInt64', [3, 4]));
$block->appendColumn('name', ClickHouse\Driver\Column::create('String', ['Eva', 'Dan']));
$written = pdo_clickhouse_insert_block($pdo, 'test', $block, ['max_threads' => 1]);
```

Pass an unquoted table name or `database.table` and an optional array of
query settings. The function uses the existing PDO session, checks column
names and types against the server before sending data and returns the
number of rows sent on success. It throws `PDOException` on driver errors.
A failed native insert may require a fresh session. The driver never replays
the insert. Select Decimal256 as String to avoid a type error and session reset.

### Transactions

ClickHouse does not provide the transaction semantics expected by PDO. The
driver therefore rejects `beginTransaction()`, `commit()`, and `rollBack()`
instead of reporting success for operations that cannot make writes atomic or
revert them. Writes are executed immediately.

## TLS

TLS settings are part of the DSN. Boolean options accept `1`, `0`, `true`,
`false`, `yes`, `no`, `on`, and `off`, without regard to case. The driver
rejects invalid values.

```php
$dsn = 'clickhouse:host=host.example.com;port=9440;dbname=default'
    . ';ssl=on'
    . ';ca_file=/path/to/ca.pem'
    . ';client_cert=/path/to/client.crt'
    . ';client_key=/path/to/client.key';

$pdo = new PDO($dsn, 'default', 'secret');
```

Supported options are `ssl`, `skip_verify`, `ca_path`, `ca_file`,
`client_cert`, and `client_key`. When SSL is enabled, the client uses system CA
locations and SNI unless the DSN overrides them.

## Build from source

Build `native/ext-clickhouse` first. The PDO build uses the sibling headers
in this checkout or the installed headers when building the PIE package.

```bash
git clone --recurse-submodules https://github.com/lucasacoutinho/clickhouse-php.git
cd clickhouse-php/native/ext-clickhouse-pdo

phpize
./configure --enable-pdo-clickhouse
make
make install
```

## Docker

The PDO image includes both extensions.

```bash
docker pull ghcr.io/lucasacoutinho/ext-clickhouse-pdo:php8.5-v1.6.3
```

## Testing

Run the PHPT suite against a live ClickHouse server with `ext-clickhouse`
installed:

```bash
CLICKHOUSE_HOST=127.0.0.1 make test
```

The GitHub Actions matrix also runs integration tests, sanitizers, coverage,
formatting, and clang-tidy.

## Contributing

Send changes to [clickhouse-php](https://github.com/lucasacoutinho/clickhouse-php)
under `native/ext-clickhouse-pdo`. Open an
[issue](https://github.com/lucasacoutinho/clickhouse-php/issues) with the
PHP version, both extension versions, and a minimal reproduction.

## License

[MIT](LICENSE)
