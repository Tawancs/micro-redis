# Micro-Redis

A lightweight, asynchronous, and linearizable in-memory key-value store compatible with the **RESP2 (REdis Serialization Protocol)**. Built from scratch in **Rust** using **Tokio** and **Bytes**.

---

## Key Architectural Concepts

### 1. Multi-Threaded Concurrency with Granular Locking
The server supports the standard 16 Redis databases using a shared-state architecture. To maximize throughput while preventing data races, locking is handled at the individual database level rather than globally. This allows multiple threads to safely read and write to different databases concurrently without bottlenecking the entire server.

### 2. Binary Safety & Zero-Copy Framing
Keys and values are represented internally as raw `bytes::Bytes` and RESP frames are
parsed from the connection buffer without converting payloads to `String`.
* Keys and values may contain null bytes (`\0`), embedded `\r\n`, non-UTF-8 binary
  data, images, or JSON payloads.
* Payloads are passed through as bytes, avoiding unnecessary allocation and
  UTF-8 conversion.
* Only the command name is converted to a string for case-insensitive routing and
  uppercased before dispatch. The command name is control data; keys and values
  remain binary-safe.

### 3. Blocking Lists (`BLPOP` / `BRPOP`)
`BLPOP` and `BRPOP` are implemented as an atomic check followed by an asynchronous
wait:
1. The command locks the selected namespace and checks each requested key in order.
   If a non-empty list is found, it pops from the left (`BLPOP`) or right
   (`BRPOP`) and returns immediately.
2. If multiple keys are supplied, the first key containing an element wins.
3. If all keys are empty, the command registers one waiter for every requested key
   while still holding the namespace lock. This prevents a push from occurring
   between the check and waiter registration.
4. The lock is released before the task waits. The receiver is awaited with the
   requested timeout, so the database remains available to other clients.
5. When another client runs `LPUSH` or `RPUSH`, the push checks the waiter queue
   before appending to the list. A matching waiter receives `(key, value)` through
   a Tokio `oneshot` channel; the value is handed directly to the blocked client
   and is not inserted into the list. Values without a matching waiter are pushed
   normally.

An `oneshot` channel is used instead of a notification-only primitive because the
signal carries the exact key and value that belong to the blocked operation. A
notification would require the awakened task to re-lock the database and try to
pop again, allowing another client to consume the element first and causing a
spurious wake-up.

### 4. Session Lifecycle & Database Isolation
Each client TCP connection maintains state in a dedicated Tokio task:
* `current_db: usize` (defaults to `0`).
* `is_new_session: bool` (initializes as `true`).
* **Session constraint:** `SELECT <index>` is permitted only while
  `is_new_session == true`. After the first non-exempt command, subsequent
  `SELECT` attempts return an error.
* **Compatibility whitelist:** `PING`, `COMMAND`, `HELLO`, `CLIENT`, and `INFO`
  do not end the new-session period. This allows Redis clients to perform
  connection handshakes before selecting a database.

### 5. Sequential Pipelining, Buffering & Keep-Alive
* Each connection starts with a `BytesMut` buffer capacity of 4096 bytes.
* Multiple RESP commands received in one TCP read are parsed and executed
  sequentially. This preserves the order of pipelined writes, so a later read
  cannot be processed before an earlier write from the same connection.
* Connections have an idle read timeout of 300 seconds. An inactive connection is
  closed after the timeout to avoid retaining resources indefinitely.

---

## Supported Redis Commands

| Command | Syntax | Description | Reply Type |
| :--- | :--- | :--- | :--- |
| **`PING`** | `PING [message]` | Tests connection liveness or echoes a custom bulk string message. | Simple String `+PONG` or Bulk String |
| **`SET`** | `SET key value` | Stores a binary-safe string value at key. | Simple String `+OK` |
| **`GET`** | `GET key` | Retrieves the binary string value. Returns `WRONGTYPE` if key is not a string. | Bulk String `$len\r\n...` or Null `$-1\r\n` |
| **`EXISTS`** | `EXISTS key [key ...]` | Counts how many of the specified keys exist in the current database. | Integer `:N\r\n` |
| **`SELECT`** | `SELECT index` | Switches current database index (`0`..=`15`). Allowed only at start of session. | Simple String `+OK` |
| **`LPUSH`** | `LPUSH key val [val ...]` | Prepends one or multiple values to the head of a list. Creates list if absent. | Integer `:len\r\n` |
| **`RPUSH`** | `RPUSH key val [val ...]` | Appends one or multiple values to the tail of a list. Creates list if absent. | Integer `:len\r\n` |
| **`BLPOP`** | `BLPOP key [key ...] timeout` | Blocking pop from the head of the first non-empty list. Waits up to `timeout` seconds. | Array `*2\r\n$key\r\n$val\r\n` or Null Array `*-1\r\n` |
| **`BRPOP`** | `BRPOP key [key ...] timeout` | Blocking pop from the tail of the first non-empty list. Waits up to `timeout` seconds. | Array `*2\r\n$key\r\n$val\r\n` or Null Array `*-1\r\n` |

---

## Getting Started

### Build and Run

Build and start the server in release mode on the default port `6379`:
```bash
cargo run --release
```

To use a different listening port, pass `--port` after `--`:
```bash
cargo run --release -- --port 6380
```

The server listens on `127.0.0.1` unless configured otherwise by the application.
Stop it with `Ctrl-C`.

### Connecting with Clients

You can connect to Micro-Redis using any standard Redis client, including the official `redis-cli`:
```bash
redis-cli -p 6379
```

Or using `nc` / `netcat`:
```bash
# Send PING in RESP format
printf "*1\r\n\$4\r\nPING\r\n" | nc 127.0.0.1 6379
# Response: +PONG
```

Example session:
```text
127.0.0.1:6379> PING
PONG
127.0.0.1:6379> SET user:1 "Alice"
OK
127.0.0.1:6379> GET user:1
"Alice"
127.0.0.1:6379> LPUSH tasks "task1" "task2"
(integer) 2
127.0.0.1:6379> RPUSH tasks "task3"
(integer) 3
127.0.0.1:6379> BLPOP tasks 5.0
1) "tasks"
2) "task2"
```

### Running the Test Suite

Run all unit and integration tests:
```bash
cargo test
```

Run only integration tests:
```bash
cargo test --test server_integration_tests
```

Run only command unit tests:
```bash
cargo test cmd::test
```