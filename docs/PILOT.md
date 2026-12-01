# MITRDB pilot rules (Mittr)

Status: PILOT only. Experimental, single-node. PostgreSQL / YugabyteDB ka replacement nahi.
CI: run #180 (commit 7eca40d, branch main): success (audit, test, deny). Baad ke commits docs-only hain, unka CI alag dekho.

Test hua (QEMU VM hardware power-cut: `virsh destroy`, `directsync`, ext4, 4 threads; har cut ek run):
- Power-loss INSERT-only: 10 cuts. I/U/D soak: 4 cuts + ~100 min soak 1 cut (WAL 5 segments, 65141 ids). Multi-table txn + counter: 4 cuts. DDL loop (single thread): 4 cuts. Sab mein `lost=0 phantom=0` (txn: `torn=0`; DDL: `bad=0`).
- Host, process `SIGKILL` / `kill -9` (VM hardware power-loss nahi): active checkpoint + concurrent group-commit / 16 KB overflow writes (`crash_recovery_concurrent.rs`); backup + concurrent I/U/D writers (har backup restore+verify, `bad=0`); TCP+TLS 100/200 clients + default 128 connection limit under 220 clients (`network_limits.rs`); concurrent DDL+DML (`concurrent_ddl_dml.rs`) aur Axum pooled session stress (`axum_concurrency_stress.rs`, `axum_orm_concurrency_stress.rs`).
Ye test evidence hai, guarantee nahi.

## 1. Sirf non-critical data
- Mittr ka wo data jo kho jaye to chalega (test users, logs, cache-type). Messages/keys ka akela source mat banao.
- Source of truth ke liye purana DB (Postgres/Yugabyte) chalta rahe, MITRDB shadow/pilot rahe.

## 2. Regular backup + restore verify
Backup server ke andar hi lena hai (process bahar se DB nahi khol sakta, dir lock hai):

    let m = server.backup(format!("{root}/bk/{ts}"))?;      // ts = unix secs, har ghante
    Server::validate_backup(format!("{root}/bk/{ts}"))?;

Restore check (hafte mein ek baar, alag dir mein; destination pehle se EXIST nahi hona chahiye):

    Server::restore(format!("{root}/bk/{ts}"), format!("{root}/rst/{ts}"))?;
    // phir restored .db/.wal Server::open se kholo, row counts dekho, dir delete karo

- Aakhri 24 backups rakho, purane delete karo.
- Backup ek hi process se, ek hi time par (backup_lock hai).

## 3. Bade table par COUNT(*) nahi
- 10M rows par COUNT(*) ~100 s laga (measure hua). 1M par ~4 s full scan.
- Chhoti counter table rakho, row insert/delete ke saath usi explicit txn (BEGIN..COMMIT) mein update karo.
- Counter `UPDATE c SET n = n + 1 WHERE k = 1`: autocommit, ROLLBACK, COMMIT, reopen test pass (counter_update.rs, ek run).
- Batch INSERT (VALUES ...) ya explicit txn use karo, ek-ek row autocommit nahi.

## 4. Ek DB dir = ek process
- Server::open <db>.lock par exclusive lock leta hai. Dusra open "already open" error dega.
- Mittr server mein ek hi MITRDB instance, ek hi process. Rolling deploy mein purana band hone ke baad naya start karo.
- Lock network filesystem (NFS) par guaranteed nahi, local disk hi use karo.

## Abhi untested
- Doosra filesystem / hardware / disk config; VM hardware power-loss (`virsh destroy`) mid-checkpoint ya backup ke dauran
- ALTER DROP/RENAME COLUMN under power loss
- Real network (non-loopback WAN/packet loss) under high TLS concurrency
- ~100 min se lamba soak

## 2026-12-02 - Soak + Data-safety (kal karna hai)
- Soak: `scripts/soak_test.sh` long run, RSS + growth check, no leak.
- Crash: SIGKILL mid-batch, restart, acked rows present, uncommitted rolled back, no phantom/dup.
- Power-loss: VM hard cut, WAL replay, checksum pass, DB accepts new writes.
- Correctness: duplicate-PK, rollback_to_mark, MVCC visibility, split-case partial batch.
- Gate: 3-run median + soak PASS + clippy clean, warna revert.
