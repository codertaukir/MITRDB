# MITRDB pilot rules (Mittr)

Status: PILOT only. Experimental, single-node. PostgreSQL / YugabyteDB is not a replacement for.
CI: run #180 (commit 7eca40d, branch main): success (audit, test, deny). Later commits are docs-only, check their CI separately.

Test done (QEMU VM hardware power-cut: `virsh destroy`, `directsync`, ext4, 4 threads; each cut one run):
- Power-loss INSERT-only: 10 cuts. I/U/D soak: 4 cuts + ~100 min soak 1 cut (WAL 5 segments, 65141 ids). Multi-table txn + counter: 4 cuts. DDL loop (single thread): 4 cuts. Sab in `lost=0 phantom=0` (txn: `torn=0`; DDL: `bad=0`).
- Host, process `SIGKILL` / `kill -9` (VM hardware power-loss not): active checkpoint + concurrent group-commit / 16 KB overflow writes (`crash_recovery_concurrent.rs`); backup + concurrent I/U/D writers (each backup restore+verify, `bad=0`); TCP+TLS 100/200 clients + default 128 connection limit under 220 clients (`network_limits.rs`); concurrent DDL+DML (`concurrent_ddl_dml.rs`) and Axum pooled session stress (`axum_concurrency_stress.rs`, `axum_orm_concurrency_stress.rs`).
This is test evidence, not a guarantee.

## 1. Sirf non-critical data
- Mittr data whose loss is acceptable (test users, logs, cache-type). Do not make it sole source of messages/keys.
- For source of truth keep old DB (Postgres/Yugabyte) running, MITRDB stays shadow/pilot.

## 2. Regular backup + restore verify
Backup must be taken inside the server (process cannot open DB from outside, dir lock exists):

    let m = server.backup(format!("{root}/bk/{ts}"))?;      // ts = unix secs, every hour
    Server::validate_backup(format!("{root}/bk/{ts}"))?;

Restore check (once a week, in a separate dir; destination must not already EXIST):

    Server::restore(format!("{root}/bk/{ts}"), format!("{root}/rst/{ts}"))?;
    // then open restored .db/.wal via Server::open, check row counts, delete dir

- Aakhri 24 backups rakho, purane delete do.
- Backup from one process only, one at a time (backup_lock exists).

## 3. No COUNT(*) on large tables
- COUNT(*) on 10M rows took ~100 s (measured). On 1M ~4 s full scan.
- Keep small counter table, update it in same explicit txn (BEGIN..COMMIT) as row insert/delete.
- Counter `UPDATE c SET n = n + 1 WHERE k = 1`: autocommit, ROLLBACK, COMMIT, reopen test pass (counter_update.rs, one run).
- Use batch INSERT (VALUES ...) or explicit txn, not one-by-one row autocommit.

## 4. One DB dir = one process
- Server::open takes exclusive lock on <db>.lock. Second open gives "already open" error.
- In Mittr server one MITRDB instance, one process. In rolling deploy start new only after old stops.
- Lock not guaranteed on network filesystem (NFS), use local disk only.

## Abhi untested
- Different filesystem / hardware / disk config; VM hardware power-loss (`virsh destroy`) mid-checkpoint or during backup
- ALTER DROP/RENAME COLUMN under power loss
- Real network (non-loopback WAN/packet loss) under high TLS concurrency
- soak longer than ~100 min

## 2026-12-02 - Soak + Data-safety (to do tomorrow)
- Soak: `scripts/soak_test.sh` long run, RSS + growth check, no leak.
- Crash: SIGKILL mid-batch, restart, acked rows present, uncommitted rolled back, no phantom/dup.
- Power-loss: VM hard cut, WAL replay, checksum pass, DB accepts new writes.
- Correctness: duplicate-PK, rollback_to_mark, MVCC visibility, split-case partial batch.
- Gate: 3-run median + soak PASS + clippy clean, warna revert.
