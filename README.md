# MITRDB

[![CI](https://github.com/codertaukir/MITRDB/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/codertaukir/MITRDB/actions/workflows/ci.yml)

A transactional database engine written in Rust.

MITRDB is built from the storage layer up: a B+Tree storage engine, a write-ahead log with
crash recovery, MVCC transactions with serializable range locking, and online backup.
It is a **single-node, Linux-only** embedded and networked SQL/ORM engine (`v0.1.1`).

### `v0.1.1` Production & Operational Guidelines
- **Daily online backups:** Schedule `server.backup(dir)` followed by `Server::validate_backup(dir)` (and periodic `Server::restore` drills to a fresh directory).
- **Restrictive file permissions:** Run the server under `umask 077` (systemd: `UMask=0077`) so `.db`, `.wal`, checkpoint metadata, and backup files remain owner-only (`0600` / `0700`).
- **Disk space monitoring:** Keep ample free disk space on the WAL volume; WAL segments are reclaimed on `server.checkpoint()`, and a full disk fails writes cleanly without silent data loss.
- **Per-request sessions in web servers:** For concurrent request handlers (such as Axum), create one session per task (`create_session`) and use `Server::session_table(session_id, ...)` or `Server::session_orm(session_id)`.

---

## Features

**Storage**
- B+Tree storage engine with variable-length keys and values, leaf/internal splits, merges and rebalancing
- Fixed-size 4 KB pages with CRC32C checksums (torn or corrupted pages are detected and rejected)
- Linked 4 KB overflow page chains + streaming BLOBs for `TEXT` / `BYTES`: inline fast path up to 2,048 bytes per field, SQL literal / inline row payloads up to 256 KiB + 1 byte, streaming BLOBs up to 128 MiB by default (configurable)
- Buffer pool with clock eviction and pinned-frame protection
- Deferred page freeing, so freed pages are only reused after the owning transaction finalizes

**Durability and recovery**
- Write-ahead logging (redo and undo records) with CRC32C-protected records
- Group commit: concurrent commits share a single fsync, and a commit returns only after its log record is durable
- Segmented WAL with rotation and checkpoint-driven reclamation of obsolete segments
- ARIES-style crash recovery: redo of committed work, undo of uncommitted work, idempotent on repeated restarts
- Torn-tail detection and truncation on startup

**Transactions**
- MVCC with snapshot visibility
- Serializable isolation with range locking (gap and next-key locks that prevent phantoms)
- Deadlock detection and lock upgrades
- Background-safe vacuum that prunes old versions and tombstones without resurrecting deleted records
- Native `UUID` type: canonical `xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx` text form, binary 16-byte storage, byte-ordered index, `TEXT <-> UUID` coercion, bad format strictly rejected

**Operations**
- Online backup with a manifest and per-file checksums, validated on restore
- WAL pinning so checkpoints cannot reclaim segments needed by an in-progress backup
- Built-in metrics and an optional per-phase insert profiler

**Performance**
- Hardware-accelerated CRC32C on x86_64 (SSE4.2), with a portable slicing-by-8 fallback; both produce identical output

## Architecture

The project is a Cargo workspace. Each crate has one responsibility:

| Crate | Responsibility |
|---|---|
| `mitrdb-common` | Shared types, constants and the error type |
| `mitrdb-observe` | Metrics and the insert profiler |
| `mitrdb-storage` | Pages, disk manager, buffer pool, B+Tree, WAL, recovery, backup |
| `mitrdb-txn` | MVCC, lock manager, range locks, transactions, vacuum |
| `mitrdb-catalog` | Table and schema metadata |
| `mitrdb-query` | Query parsing and planning |
| `mitrdb-exec` | Query execution |
| `mitrdb-server` | Server and benchmark examples |

## Install - Binary (no Rust needed, Linux x86_64)

Download v0.1.1: https://github.com/codertaukir/MITRDB/releases/tag/v0.1.1

curl -L https://github.com/codertaukir/MITRDB/releases/download/v0.1.1/mitrdb-v0.1.1-linux-x86_64.tar.gz -o mitrdb.tar.gz
SHA256: 175a433c9be870ce870765ac7c9006f36dd94c412eec586f6d988997f418a69b
Verify: echo SHA + mitrdb.tar.gz | sha256sum -c -
Extract: tar -xzf mitrdb.tar.gz
Test: ./mitrdb-cli --db /tmp/test.db --wal /tmp/test.wal --sql CREATE TABLE t (id INT PRIMARY KEY, name TEXT);

## Install - From source (Rust needed)

cargo build --release
Binary: target/release/mitrdb-cli (server + SQL, mitrdb-server is library, uski binary nahi banti)



```bash
# use binary download above, cargo install mitrdb-server kaam nahi karta - server library hai
```

## Getting started

### Requirements
- Binary install: no Rust needed, Linux x86_64 only.
- From source: recent stable Rust toolchain (Rust 2024 edition / let-chains support)
- Linux only. Other platforms are not supported.

### Build
```bash
cargo build --release
```

### Run the tests
```bash
cargo test --workspace
```

The suites cover crash recovery (including torn tails and crashes during checkpoints), WAL
segmentation, online backup and restore, MVCC visibility, vacuum, group commit concurrency
and serializable range locking.

### Run the benchmark
```bash
cargo run --release -p mitrdb-server --example perf_bench -- \
    /tmp/bench.db /tmp/bench.wal 100000 10 batch 1 4096
```

Arguments: database path, WAL path, rows to insert, measured scans, transaction mode,
warm-up scans, buffer pool frames.

> Disk matters: `/tmp` (tmpfs, RAM) gives ~80k rows/s, `$HOME` disk (`/dev/sda3`) gives ~52k rows/s on same code. Compare only on same disk.

To see where insert time goes, enable the per-phase profiler:
```bash
MITRDB_PROFILE_INSERT=1 cargo run --release -p mitrdb-server --example perf_bench -- \
    /tmp/bench.db /tmp/bench.wal 100000 10 batch 1 4096
```
Leave it off when measuring throughput, because profiling adds overhead.

## Usage (Rust)

Copy-paste recipes: [docs/QUICKSTART.md](docs/QUICKSTART.md) — Table/ORM CRUD, UPSERT, CHECK IN, partial unique, FK, DEFAULT, transactions, sessions, pagination, BLOB.

### Tables

```rust
let (db, _report) = Server::open("data.db", "data.wal", 1024)?;

// Create the table, or add new nullable columns. Safe to run again.
db.table("users").sync("id int primary key, email text not null unique, age int")?;

db.table("users").insert(&[("id", val(1)), ("email", val("a@b.c")), ("age", val(30))])?;

let rows = db.table("users").find().filter("age", ">", val(17)).order_by_desc("age").limit(10).run()?;
db.table("users").delete().filter("id", "=", val(1)).run()?;
```

### Schema builder

Mongoose-style schema in Rust code, no migration files. Safe to run on every start: it creates the table or adds new nullable columns, and keeps your data.

```rust
let users = db.define_table("users", |t| {
    t.id().primary_key();
    t.string("name").not_null();
    t.integer("age");
    t.string("email").unique();
    t.boolean("active");
    t.bytes("avatar_hash");
})?;

users.insert(&[("id", val(1)), ("name", val("Asha")), ("email", val("a@b.c"))])?;
users.drop_column("avatar_hash")?;   // logical drop, see Limits
```

### Parameters (no SQL injection)

Use `$1, $2, ...` placeholders with `execute_sql_params`. Values are bound, never spliced into the SQL text:

```rust
db.execute_sql_params("INSERT INTO users VALUES ($1, $2)", &[val(1), val("O'Brien")])?;
db.execute_sql_params("UPDATE users SET age = age + $1 WHERE id = $2", &[val(1), val(7)])?;
```

Placeholders work for values in INSERT, UPDATE (`SET col = $n`, `col = col +/- $n`), WHERE comparisons, and `LIMIT $n` / `OFFSET $n` (non-negative integers). Missing, extra, or invalid parameters are errors. Plain `execute_sql` rejects `$n`. `Table::find/count/update/delete` already bind their values this way. Use `execute_sql_params_in_session(session_id, sql, params)` to run parameterized queries inside explicit per-request sessions.

### Big files

`TEXT` / `BYTES` payloads go through three tiers, all transactional and CRC32C-verified:

- **Inline:** fields up to 2,048 bytes (rows up to 3,800 bytes) stay on the B+Tree leaf page.
- **SQL literal / inline row:** up to **256 KiB + 1 byte** per row payload via WAL-logged 4 KB overflow page chains. Larger SQL literals fail fast with `OUT_OF_SPACE`.
- **Streaming BLOB:** up to **128 MiB by default** (per-server configurable via `Server::set_max_blob_bytes`), written in 64 KB chunks with flat RAM (measured: 25 MB direct + 60 MB over TCP, HWM delta 0 MB). Direct API: `begin_blob_write_default` / `write_blob_chunk` / `finish_blob_write` returns a `BlobRef` to store in a row. Over TCP (incl. TLS + auth): `BLOB_UPLOAD_START` -> binary chunks (<= 64 KB, each `CHUNK_OK`) -> `BLOB_UPLOAD_FINISH` -> `blob_ref`; download via `BLOB_DOWNLOAD_RANGE head total crc offset len` or `BLOB_DOWNLOAD_STREAM head total crc`, in 64 KB frames. Idle timeout 30 s, total timeout 10 min (both close the connection, roll back, free pages); max 8 concurrent uploads per server, 1 per connection; exceeding the max aborts the transaction, no truncated blob.

`FileStore` is for files that live outside the database, WAL and transactions (see below); the DB keeps only the file name in a normal `text` column.

```rust
let files = FileStore::open("data/files")?;
let saved = files.save(&mut reader)?;        // any std::io::Read, written in 1 MB chunks
// store saved.name in a text column
let mut file = files.open_read(&saved.name)?;
files.delete(&saved.name)?;
```

Files get random 32-character names, are written to a temp file and renamed, and use owner-only permissions. `FileStore` does not limit file size, does not encrypt, and does not delete a file when a row is deleted: that is the caller's job.

### ORM (struct = schema)

The `mitrdb-orm` crate turns a Rust struct into the table schema. No migration files.

```rust
use mitrdb_orm::*;

#[derive(Model, Debug)]
struct User {
    #[col(primary_key, auto)] id: i64,
    #[col(unique)] email: String,
    age: Option<i32>,
    #[col(check = ">= 0")] score: i64,
    #[col(created_at)] created_at: Timestamp,
    #[col(updated_at)] updated_at: Timestamp,
}

db.sync::<User>()?;
let id = db.insert_get_id(&user)?;
let adults = db.find(User::age.gt(18)).order_by(User::id).run()?;
db.update::<User>().set(User::age, 31).filter(User::id.eq(id)).run()?;
```

### Recipes: UPSERT / CHECK IN / Partial unique
```rust
t.upsert(&[("id", val(1)), ("name", val("Asha"))], &["id"], &[("name", UpsertSet::Excluded("name".into()))])?;
t.upsert_do_nothing(&[("id", val(1))], &["id"])?;
// Literal SET also works (not only EXCLUDED): SET name = 'B2'
// Unique (non-PK) conflict also works: ON CONFLICT (email) DO UPDATE SET name = 'B2'
// where email has a UNIQUE index. See docs/LIMITATIONS.md UPSERT for full limits.
db.table("users").add_check_in("status", &[val("active"), val("banned")])?;
// ORM: #[col(check = "in ('active','banned')")] status: String,
db.execute_sql("CREATE UNIQUE INDEX users_email_active ON users (email) WHERE revoked_at IS NULL")?;
```
Full guide: [docs/QUICKSTART.md](docs/QUICKSTART.md). ORM has no upsert — Use Table API or SQL UPSERT.

### Per-request sessions (`session_table` & `session_orm`)

For concurrent async workers (e.g., Axum handlers) running explicit transactions without contending on `default_session`, bind a dedicated `SessionId` per task:

```rust
let sid = db.create_session();

// Typed Table API scoped to `sid`
let users = db.session_table(sid, "users");
db.execute_in_session(sid, "BEGIN")?;
users.insert(&[("id", val(10)), ("email", val("dev@example.com")), ("age", val(28))])?;
db.execute_in_session(sid, "COMMIT")?;

// Typed Struct ORM scoped to `sid`
let orm = db.session_orm(sid);
db.execute_in_session(sid, "BEGIN")?;
let id = orm.insert_get_id(&user)?;
let found = orm.find_by_id::<User, i64>(id)?;
db.execute_in_session(sid, "COMMIT")?;

db.close_session(sid)?;
```

Supports auto-increment ids, `created_at`/`updated_at`, `like`, foreign keys (`references = "table.col"`), CHECK, and savepoints.
See [docs/ORM.md](docs/ORM.md), [docs/LIMITATIONS.md](docs/LIMITATIONS.md) and
`cargo run --release -p mitrdb-orm --example quickstart`.

## Limits

Know these before you use MITRDB.

**Data**
- Engine types: `INT`, `TEXT`, `BOOL`, `BYTES`, `TIMESTAMP`, `FLOAT`, `UUID` (see [docs/LIMITATIONS.md](docs/LIMITATIONS.md)).
- Individual `TEXT` / `BYTES` values: fields <= 2,048 bytes stay inline on B+Tree leaf pages; SQL literal / inline row payloads up to **256 KiB + 1 byte** via WAL-logged, CRC32C-verified 4 KB overflow page chains; larger payloads use the streaming BLOB API (default max 128 MiB, configurable) — see [Big files](#big-files). Oversize / over-max payloads return a clean `OUT_OF_SPACE` error with nothing half-written. `FileStore` (`files.rs`) is for files outside the DB, WAL and transactions.
- A `UNIQUE` column allows many `NULL` values; real duplicate values are rejected. All `NULL` rows share one index entry, so concurrent writes of `NULL` into the same unique column run one after another (from code reading, not measured).

**SQL**
- `CREATE TABLE IF NOT EXISTS` and `CREATE [UNIQUE] INDEX IF NOT EXISTS` do nothing (0 rows affected) when the name already exists. The old table or index is not changed.
- `JOIN`, `INNER JOIN`, `LEFT JOIN` work. Equality conditions in `ON` use index-assisted lookups on the right table's primary key or secondary index when the outer side is selective (`<= 256` distinct keys), falling back to an in-memory hash join; other conditions (`<`, `!=`, ...) use a nested loop. `WHERE` is applied after the join, so very large unselective joins can still use substantial memory.
- In a `JOIN` query, an `ORDER BY` column must also appear in the `SELECT` list (otherwise an error is returned).
- Large deletes write a lot of WAL. One `DELETE FROM t WHERE id >= 0` over 10k, 20k and 40k rows (table with an INT primary key, an INT and a TEXT column, no secondary index) took about 157, 139 and 117 us per row, wrote about 6 KB of WAL per row, and raised the process peak memory by about 45, 59 and 82 MB (2-5 KB per row). Per-row time and memory fall as the row count grows, so do not extrapolate. Measured on a release build with the files on tmpfs, one run per size; real disks with slower fsync were not measured. Delete in batches (for example a few thousand rows per statement) for big tables. This is a known limitation, not yet optimized.
- Indexes on columns with few distinct values (many rows per value) slow inserts: inserting 100k rows with 1000 distinct indexed values ran about 3x slower and wrote about 9x more WAL than the same insert without the index (measured, one machine).
- A write that fills the WAL's disk fails with an error and the transaction is marked for recovery; nothing is silently lost. Keep enough free disk space for the WAL.
- `LIMIT $n` / `OFFSET $n`, `DEFAULT`, and composite indexes (max 4 columns, leftmost-prefix equality) are supported.
- `LIKE` (`%`, `_`) works on text columns: case-sensitive, no escape. A literal prefix (`'ab%'`) on an indexed column uses an index range scan; a leading `%` / `_` or an unindexed column does a full scan plus filter.
- `SAVEPOINT x`, `ROLLBACK TO x`, `RELEASE x` work inside `BEGIN ... COMMIT`.
- Foreign keys (RESTRICT or ON DELETE CASCADE), CHECK and DEFAULT are enforced by the Table/ORM API only; raw SQL INSERT/UPDATE/DELETE on such tables (and on FK parent tables) is refused, SELECT still works. Details in [docs/LIMITATIONS.md](docs/LIMITATIONS.md).
- One index value can match many rows (tested with thousands): the row list is stored in chunks. Updating or deleting one row of a very large group rewrites part of that group's list, so it gets slower as the group grows (not measured).
- `ALTER TABLE t DROP [COLUMN] c` (and `table.drop_column("c")`) is a **logical drop**: the column is renamed internally to `__dropped_<pos>` and hidden from `SELECT *`, rows are not rewritten, so the data stays on disk and no space is reclaimed. You cannot drop a primary key column, an indexed column, or the last live column. Column names that start with `__dropped_` are reserved and rejected.
- `INSERT` can write many rows: `INSERT INTO t VALUES (1,'a'), (2,'b')` (up to 1000 rows). With auto-commit it is all or nothing. Inside an explicit transaction, rows before a failing row stay in that transaction. `INSERT INTO t (b, a) VALUES (...)` also works; columns you leave out become NULL.
- `UPDATE ... SET col = col + N` and `col = col - N` work on `INT` columns (`N` is a whole number). `NULL` stays `NULL`, overflow gives an error and changes nothing. Other expressions (for example `a = b + 1`, `col * 2`) are not supported.
- `sync()` creates tables and adds nullable columns without losing data. It also switches a column between `NOT NULL` and nullable: making it `NOT NULL` fails with the first offending primary key if any row holds `NULL`, and the column stays nullable. It does not remove columns or change the primary key. A changed column type is refused unless you call `sync_allow_type_change()` (see below). If you remove `unique` from a column, `sync()` drops that unique index (rows are kept, but duplicates are allowed from then on).
- `ALTER TABLE t ALTER COLUMN c DROP NOT NULL`, `... SET NOT NULL` and `... TYPE <type>` work, with `table.set_nullable("c")`, `table.set_not_null("c", default)` and `table.change_type("c", "text")` as Rust calls. `SET NOT NULL` scans the table first. With a default, `set_not_null` fills the `NULL` rows in its own transaction and then sets the flag; these two steps are not atomic. A type change rewrites every row through a hidden shadow column: casts are strict (`INT`<->`TEXT`, `INT`<->`BOOL` for 0/1 only, `TEXT`<->`BYTES` for valid UTF-8), and the first bad row aborts the whole change. The changed column moves to the end of the column list (this changes the order for positional `INSERT`). Primary key and indexed columns are refused. These changes are not safe against concurrent writers. Failure injection was tested for page I/O errors only, not for WAL append or fsync errors.
- `WHERE` nesting depth is limited to 128.
- DDL (`CREATE`/`DROP`/`ALTER`) is not transactional: it takes effect at once and cannot be rolled back, so it is rejected inside `BEGIN ... COMMIT`.

**Network**
- One frame is at most 1 MB.
- There is one shared token. There are no users or roles.
- 5 failed logins in 60 seconds from one IP rate-limit that IP.
- Slow or silent connections are closed (handshake and frame timeouts).
- Binding to a non-local address requires TLS and a token. On localhost the default has no auth.
- When the database runs on a separate server, always use TLS and a token.

**Files**
- `.db`, `.wal` and backup files are set to owner-only (`0600`, backup folder `0700`) when opened or created. A small internal free-list file may still be created with the default permissions, so also run the server with `umask 077` (systemd: `UMask=0077`).
- Backup is a Rust call (`server.backup(path)`), not an SQL command. It refuses an existing destination folder.
- There is no `CREATE DATABASE`. MITRDB is an embedded single-node engine: one database file is one database (`Server::open(path)`).

### Chat batch path (owned, no per-row clone)

Batch per conversation, SQL per message nahi.

Normal: db.table("messages").insert_many_async_owned(rows)
Payment: db.table("messages").insert_many_owned(rows2)

Takes Vec by value, row len + FK/CHECK check karke InsertMany chalata hai. Engine generic hai.

### Verification / release gate (v0.1.1, kaise check kare)

Test: cargo test --workspace --release
Clippy: cargo clippy --workspace --release (0 warnings)
Fmt: cargo fmt -p <crate> --check (sirf changed crate, poora repo nahi)
Audit: cargo audit (exit 0, no vuln)

Soak 1h: SOAK_DURATION_SECS=3600 VACUUM_SECS=60 nohup ./scripts/soak_test.sh > ~/soak_1h_vacuum.log 2>&1 &
Check: tail -f ~/soak_1h_vacuum.log ; ps aux | grep soak ; du -sh /var/tmp/mitrdb_psoak.*
Default soak 6h hai (21600s), gate ke liye 1h kaafi hai.

Backup big drill: cargo run --release -p mitrdb-server --example backup_big_drill /tmp/mitrdb_bigdrill
Restore drill: cargo run --release -p mitrdb-server --example restore_drill <backup_dir> <dest_dir> (angle bracket mat likhna, asli path likhna, backup dir pehle bana hua hona chahiye)

v0.1.1 results: test PASS, clippy 0 warnings, audit exit 0, soak 1h PASS rows=79450 lost=0 phantom=0 peak 20MB, big drill 1M rows backup 0.71s restore 5.81s bad=0

### Install - see top: Install - Binary (no Rust needed)

## Benchmarks

All numbers below are `perf_bench` Sync workload. Async `insert_many` numbers are different, see 2026-12-01 evening section. Compare only on same disk.

All numbers are measured on Linux (4 cores) using release builds. Real-disk numbers are on btrfs, where one fsync takes about 12 ms (measured with `dd oflag=dsync`). Run-to-run spread on real disk is large, so treat them as indicative only.

| Workload | Storage | Result |
|---|---|---|
| Insert, one explicit transaction, row by row (`./scripts/bench.sh`, 10k rows) | tmpfs | ~42,000 - 57,000 rows/s (full-scan p50 26 - 31 ms) |
| Same (`perf_bench batch`) | real disk | about 36,000 - 40,000 rows/s |
| Insert, `perf_bench batch`, 100k rows | tmpfs (`/tmp`) | ~78,000 - 81,000 rows/s, median 80,045, full-scan p50 ~196ms |
| Insert, `perf_bench batch`, 100k rows | disk (`$HOME`, `/dev/sda3`) | ~51,000 - 55,000 rows/s, median ~52,000, full-scan p50 ~231ms |
| Vacuum, 100k rows + 50k deletes, batch SQL | disk | VACUUM 155ms, pruned 150k versions, post-vacuum scan 53ms vs 230ms without vacuum, re-insert 31.7k rows/s batch (was 2.1k per-row), delete batch 23k rows/s (was 7k per-row) |
| Autocommit, 1000 rows per `INSERT ... VALUES`, 1M rows | real disk | about 16,000 - 28,000 rows/s (3 runs) |
| Autocommit, 1 row per statement, 1 thread | real disk | about 77 rows/s (fsync-bound) |
| Autocommit, 1 row per statement, 8 threads (adaptive group commit) | real disk | about 300 rows/s |
| Autocommit, 100 rows per statement, 1 to 8 threads (default session) | real disk | about 5,500 to 14,000 rows/s |

Other measured points (1M rows, about 50 bytes per row, real disk): full scan 3.9 s, point lookup about 300 us, `CREATE INDEX` 20 s, peak memory about 960 MB, reopen about 1.5 s after the open-time checkpoint.

Reproduce with `./scripts/bench.sh` and the examples in `crates/mitrdb-server/examples`.

Vacuum-insert 50k (Dec 4, after freelist batching, `vacuum_bench`): BufDiskAlloc 160us -> 21.6us, BufNewPage 184us -> 45us, SplitAlloc 191us -> 48us, rows 50000 correct. See Design notes Freelist batching for why the per-alloc save was removed safely.

## Verified checks

Every item was run a small number of times on one machine; counts and exact scopes are listed. See [docs/LIMITATIONS.md](docs/LIMITATIONS.md) and [docs/PILOT.md](docs/PILOT.md).

**Hardware power loss** (QEMU VM, hard `virsh destroy`, `cache=directsync`, ext4, 4 writer threads; each cut verified: acked rows present, no phantom rows, no duplicates, DB accepts new writes after recovery):
- INSERT only: 10 cuts
- INSERT/UPDATE/DELETE soak: 4 cuts, plus one ~100 min soak (WAL rotated through 5 segments) with 1 cut
- Multi-table `BEGIN..COMMIT` + counter `UPDATE n = n + 1`: 4 cuts, atomicity held
- DDL loop (CREATE TABLE, INSERT, CREATE INDEX, ALTER ADD COLUMN, DROP TABLE), single thread: 4 cuts

**Process crash (`SIGKILL` / `kill -9`, host):**
- Active checkpoint storm + concurrent group-commit and 16 KB overflow writers (`crash_recovery_concurrent.rs`): acknowledged rows durable, uncommitted transactions rolled back, B+Tree roots consistent after recovery
- Online backup with concurrent I/U/D writers (each backup restored and verified)
- TCP + TLS with 100 and 200 clients, plus default connection limit (128) under 220 concurrent clients, oversized frame rejection, slow-client timeouts, and auth IP rate limiting (`network_limits.rs`)
- Concurrent DDL + DML sessions (`concurrent_ddl_dml.rs`), 16-worker Axum pooled SQL sessions (`axum_concurrency_stress.rs`), 24-worker Axum ORM sessions (`axum_orm_concurrency_stress.rs`), and continuous I/U/D + vacuum + checkpoint soak (`scripts/soak_test.sh`)

**Earlier process-crash checks (one run each):** disk full on an 8 MB tmpfs fails inserts with a clean `No space left on device` error, and after restart every acknowledged row is present (`lost=0`, `phantom=0`, `duplicates=0`); 1M rows insert, scan, point lookups and index creation give correct results; a 1M-row database backed up in 2.8 s under 4 inserting threads and restored with no missing, corrupt or duplicate rows.

**UUID (13 tests, all PASS):** `s1_uuid_codec` 2 tests (roundtrip, truncated fails), `s1_uuid_core` 3 tests (parse roundtrip, key order, reject bad), `s1_uuid_sql` 8 tests (insert/select, where lookup, index/order, join, update coerce, alter add, invalid rejects, text col stays text).

**Not tested:** other filesystems/hardware, VM hardware power cut (`virsh destroy`) mid-checkpoint or during online backup, runs longer than ~100 min.

## Design notes

- **Write-ahead rule.** A page is never written to disk before the log records describing
  its changes are durable.
- **Group commit.** One thread becomes the flush leader, writes and fsyncs a batch of
  pending records outside the WAL mutex, then wakes the waiting committers. Operations that
  do WAL I/O under the mutex (flush-all, checkpoint, backup) wait for any active leader
  first, so two writers never touch the same segment at once.
- **Checksums.** Pages, WAL records, checkpoint metadata and backup files are all CRC32C
  protected, and corruption fails closed rather than being silently accepted.
- **Freelist batching (DiskAlloc).** The freelist file (`.free`) is a cache, not the source of truth. The source of truth is the FREE flag in each page header in the DB file. Before this fix, every page allocation that reused a free page saved the whole freelist file: open tmp file + chmod + write + close + rename, 5 syscalls per alloc, about 160us per alloc. The fix removes the per-alloc save. The in-memory freelist is still updated on every alloc/free. Durability comes from `sync()`, which does `file.sync_all()` plus a durable freelist save (tmp + rename + file fsync + parent dir fsync). Crash safety: on `open_or_create`, every freelist entry is checked against its page header, a live page (FREE flag 0) is dropped from the freelist, so a stale freelist can never cause a live page to be reused. If the freelist file is missing or corrupt, it is rebuilt by scanning the DB file for pages with the FREE flag set. A freed page that is not yet in the freelist file is a space leak, not corruption, and is recovered when the freelist is rebuilt. Measured on vacuum_bench 50k rows (Dec 4): BufDiskAlloc 160us -> 21.6us, BufNewPage 184us -> 45us, SplitAlloc 191us -> 48us, rows 50000 correct after re-insert. File permission is set once at creation with `OpenOptions::mode(0o600)`, not with a chmod on every save.

## Roadmap

Current status: Phase A (BLOB) + B (TCP) + C (probes) + D (UPSERT, partial unique, CHECK IN) done. Phase E (docs + final gate) done, v0.1.1 released.
Poora tracker: [ROADMAP.md](ROADMAP.md). Copy-paste usage: [docs/QUICKSTART.md](docs/QUICKSTART.md).
Out of scope now: NoSQL, replication, consensus, sharding. Single-node, Linux-only. Multinode / cluster NOT in this repo, separate cluster repo me jayega.


## Contributing

MITRDB is at `v0.1.1` (single-node, Linux-only). Issues, benchmarks, and discussion are welcome.

## License

Licensed under the Apache License, Version 2.0. See the [LICENSE](LICENSE) file for details.

## 2026-11-30 - Perf + MITRLY Status (superseded, see 2026-12-01 evening below - S8/S3/S4/S5 are now done)
Perf: raw insert median 62k rows/sec (58k-65k range), durable 50k, full-scan p50 48.7ms - perf_bench 25000 rows, 50 scans, batch 250.
Commits: 21551aa batched InsertMany, c779d05 put_pre_locked, 2ad429d lockbook cleanup, 460a455 roadmap docs, clippy clean.
Soak: 6h no-vacuum PASS (peak 572MB) + 1h VACUUM PASS (3600s, VACUUM_SECS=60, rows=79450 checked=119175 lost=0 phantom=0, peak 20MB growth 16MB - vacuum fixed MVCC buildup).
Clippy: workspace clean, duplicate-PK InsertMany test PASS.
MITRLY: MUST core ready - M1 256 KiB + 1 byte SQL literal via overflow + 128 MiB streaming BLOB, M2 per-request sessions, M3 unique TEXT many NULL, M7 InsertMany, M8 crash recovery. Remaining: S8 UPSERT D1 in-progress, S3 partial unique not done, S4 composite secondary needs confirmation, S5 FK app-enforced, M10 70+ tables boot cost check remaining.



## 2026-12-01 - Perf + UUID + Vacuum
Perf: `perf_bench` 100k rows, `InsertMany` batch - 80k rows/s on `/tmp` (tmpfs), 52k rows/s on `$HOME` disk, same code, diff is disk not code. CPU 800MHz throttled during run, scan 196ms tmpfs vs 231ms disk.
Vacuum: 100k insert + 50k delete + vacuum - vacuum helps scan (53ms vs 230ms) but not insert. Re-insert after delete is 31.7k rows/s batch (was 2.1k per-row), delete batch 23k rows/s. Bottleneck was per-row SQL, not vacuum.
UUID: `UUID` type done, 13 tests PASS, no perf regression on `INT` path (stash test: 51k with UUID, 51k without UUID).

## 2026-12-02 - Network Fast Users Secured (TLS + AUTH)
TCP `ASYNC <SQL>` prefix: normal message Async, default Sync (payment). `execute_in_session_async` + thread-local `ForceAsyncCommit`. Probe `fast_users_secured_probe` (TLS + AUTH ON).
1-row/frame: 16 user 7261 rows/s p50 1.42ms, 64 user 6530-8339 rows/s, 128 user 8421 rows/s p99 96-190ms - throughput flat, bottleneck per-frame + contention, not Async alone.
Batch-100/frame: 64 user 59680 rows/s, 0.96ms/row, 0 error - batching is the real fix. Tokio network-only next, multi-node on hold.

## 2026-12-02 - Tokio Network-Only (User -> Server -> DB)
Architecture: User -> Server (Tokio) -> DB. DB never talks directly to the user. Tokio is only the Server network part — accept + TLS + AUTH + framing. DB stays sync/blocking, via `spawn_blocking`. Old blocking TCP server was kept as fallback then. Step 7 (2026-12-07) deleted it — single Tokio path now, BLOB on Tokio.
Commit: b21e373 Tokio network-only: accept + TLS + AUTH + framing, DB via spawn_blocking.
Step 7: fca87aa BLOB upload/download on Tokio + wire probe, 0f01d2a bind_tcp delegates to Tokio + dead blocking delete + slow-loris single-deadline frame timeout fix, a1a3089 Tokio 100ms idle tick resolves poisoned commits via spawn_blocking (old accept-loop parity). `bind_tcp` API unchanged (local_addr/shutdown/wait), CLI + attack tests run on Tokio.
Tests: `tokio_basic_probe` PASS — PING + CREATE + INSERT + SELECT + ASYNC + QUIT. `tokio_fast_users_probe` PASS — TLS + AUTH, 16 users batch-10 8000 rows errs 0, 32 users batch-100 320000 rows errs 0.
Numbers (same load, same VM): 16 users batch-10 cold — Tokio 3947 rows/s vs old 8790 rows/s (cold-start difference). 32 users batch-100 warm — Tokio 11078 rows/s vs old 10784 rows/s, req p50 276ms vs 271ms, p99 661ms vs 825ms — equal, Tokio p99 slightly better. Handshake Tokio 10ms vs old 1ms — TLS async scheduling, tuning remaining.
Soak (VM): 1 min PASS 20 rounds growth 0MB, 5 min PASS 139 rounds growth 0MB, 10 min PASS 294 rounds growth 1MB. 30 min stopped by user, skip.
To go faster: batch B-tree leaf-latch (1 leaf lock me 100 rows), WAL group-commit, Tokio worker + vectored write, DB worker pool — neeche Next me.

## 2026-12-01 (evening) - WAL Async + InsertMany + Batch B-tree

Durability: normal messages Async, payment/important Sync. Async = background sync 10ms, power-crash loss max 10ms, process-crash 0 loss. Sync = 0 loss, path unchanged.
API: `ForceAsyncCommit`, `insert_async`, `execute_sql_async`, `insert_many` / `insert_many_async`, `commit_async`, `commit_or_abort_async`.
InsertMany: exec builds sorted `kvs`, per-row leaf-latch fast-path. `relieve_wal_pressure` per-64 removed, batch-500 commit flushes WAL. [SUPERSEDED by 2026-12-02 evening below - kvs sort dropped, relieve per-64 restored, see da7fdf8]
Batch B-tree: `insert_batch_logged` (cc6fd13) + `put_batch_pre_locked` (a2ed872) kept for future leaf-latch batch. Root write-lock + hint invalidation hurt 4-thread, so exec stays per-row. Batch loop cut BtreeMutation 75877 -> 1568, WalAppend 85k -> 14k, but rows/sec did not improve due to contention, so reverted.
Perf (4-core, release, InsertMany Async batch-500, 80k rows): 75k-126k rows/sec run-to-run variance, median ~100k. Single-row Async 42,624 vs Sync 4,158. Do not quote one number as final, soak after. [SUPERSEDED by 2026-12-02 evening below - 130k-192k range]
Axum/Tokio: DB core sync/blocking, Axum handlers use `spawn_blocking`, do not mix Tokio loop with WAL fsync.
Clippy: workspace clean (4d3feb9).
Next: persistent soak (soak_test.sh = single process, I/U/D mix, RSS slope, lost/phantom verify) + data-safety (crash-replay, checksum, duplicate/rollback) - see docs/PILOT.md.


## 2026-12-02 (evening) - InsertMany per-row restore + WAL A/B + flaky fix (da7fdf8)

Exec: `InsertMany` per-row path restored, `kvs` sort + batch all-shard lock dropped. `relieve_wal_pressure` per-64 restored on both paths (indexed `exec_insert` loop + `exec_insert_many_no_index`). `rollback_to_mark` unchanged, no data loss, atomicity preserved. Batch B-tree fns `insert_batch_logged` / `put_batch_pre_locked` kept but unused.
Test: `axum_concurrency_stress` flaky 481 flushes for 480 commits - `relieve` / `close_session` / background fsync can add 1 extra flush outside commits. Assertion now allows `+workers` slack, gross over-flush still fails. Rerun x3 PASS, full workspace green.
WAL A/B (same machine, idle): relieve ON 192k / 164k / 187k vs OFF 172k / 185k - same range, WAL NOT bottleneck. Keep relieve ON for WAL pressure safety. Earlier 97k was machine load / throttling, not code.
Soak: 60s + 300s RSS PASS + 6h persistent PASS (21600s, 1 process, I/U/D mix, rows=188731 checked=283095 lost=0 phantom=0, peak 572MB - vacuum did not run, so MVCC accumulated, vacuum to be added in next soak).
Perf (4-core, release, 2026-12-02 evening, idle machine): Batch 130k, Sep-table 173k, Fast-users 91k (32 users batch-100, 320k rows, errs 0), Single-row Sync 4794/sec avg 209us (1 row = 1 fsync, durability cost), Single-row Async 70961/sec avg 14us (group-commit coalesce), Raw batch 88k rows/sec, Raw auto 432us. Update: 2000 ops = 500 syncs (4x coalesce). Delete: 2000 ops = 2000 syncs, 30ms total. Quote range 130k-192k, not one number.
