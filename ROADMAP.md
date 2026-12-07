# MITRDB Roadmap

## SINGLE-NODE ONLY (READ FIRST)

This repo is single-node, Linux-only. Multinode / cluster NOT in this repo, separate cluster repo me jayega.

### DEFERRED - write_node / B-tree encode redesign (do NOT do now)
- Current: write_node per-call full-page buffer alloc, encode_payload_into fills 0 + encodes, changed_ranges -> WAL, LSN + CRC atomic.
- Deferred: reuse thread-local scratch, avoid alloc + zero-fill + old clone, encode once. Keep WAL delta, LSN + CRC, parent pointers, recovery.
- Why deferred: encode stable bottleneck nahi tha. Revisit only when 3-run median me top cost ho + duplicate-PK + soak PASS.

## Release - v0.1.1 DONE (tag + GitHub Release + binary)
Version: v0.1.1 - additive only, no breaking change.
- [x] soak 1h PASS, rows=79450 lost=0 phantom=0 peak 20MB
- [x] backup/restore PASS, big drill 1M rows backup 0.71s restore 5.81s bad=0
- [x] ROADMAP + README + LIMITATIONS match
- [x] git tag v0.1.1 pushed, GitHub Release live, binary mitrdb-v0.1.1-linux-x86_64.tar.gz 1.7M SHA 175a433c
- [x] Install test PASS, download + sha OK + CREATE TABLE Ok, no Rust needed


Status tracker. `[x]` = done and measured/tested, `[ ]` = pending.
"measured" = confirmed from terminal output, "estimate" = not yet measured.

## How to use this repo

- **New here** -> [docs/QUICKSTART.md](docs/QUICKSTART.md), then [README.md](README.md).
- **What is supported** -> [docs/LIMITATIONS.md](docs/LIMITATIONS.md).
- **This file** -> what was built, in which commit, how much was measured. `[x]` = done + tested.

Current: Phase A/B/C/D done (BLOB, TCP, probes, UPSERT + partial unique + CHECK IN) + UUID native DONE + vacuum-insert profiling DONE. Phase E: docs + final gate DONE, v0.1.1 released.

## Done
- [x] LogicalRestore UPDATE/DELETE + checkpoint WAL reclaim (a2d4d57). 6 files.
- [x] Arc-backed lock keys (3c477ed): LockKey Key holds Arc byte-slice, no per-key Vec copy. 1 file.
- [x] Owned batch chat path (813470f): insert_many_owned + insert_many_async_owned, no per-row clone. 2 files.
- [x] Crash recovery ARIES local CLR anomaly & split reconciliation (19ebf03): Fixed bug where local CLR updates advancing page LSN caused contiguous backward undo slices to be treated as stale (`generated_clrs` tracking). Added `SkippedUndo` mechanism to capture skipped uncommitted records from page splits/churn and implemented post-recovery B+Tree key reconciliation via `catalog.all_table_trees()` in `Server::open`. `ckpt_reclaim` and `v1_group_f_server_tests` 100% pass, insert throughput ~52k rows/sec maintained.
- [x] B+Tree, MVCC + Serializable, WAL + crash recovery + group commit, checkpoint + vacuum, backup/restore, indexes, SQL, TCP + TLS, metrics, CI
- [x] Read-only commit skips WAL fsync (7c0f366)
- [x] Batch free_pages: N=5000 delete fsync 249 -> 9, delete 3.4-3.8s -> ~0.4s (38066d1)
- [x] Narrow DELETE to PK range: autocommit delete 594-6045us (grows with N) -> 57-88us flat, tmpfs. Bulk delete A/B noise (N=10000, 3 rounds) (1e20f9d)
- [x] Delete probes (delete_probe, delete_autocommit_probe) + delete_pk_fastpath tests (417d5bd)
- [x] Explicit txn statement atomicity: failed DML statement now only undoes its own writes, txn stays alive (`write_mark` / `rollback_to_mark`, WAL-logged undo). stmt_atomicity 3 tests + txn/exec/server/storage crash suites pass. Insert A/B 3 rounds x 5 runs: noise (c83ca6b)
- [x] Failed COMMIT (serializable conflict / WAL append fail) does not leak txn: `commit_or_abort` now aborts, locks are released. stmt_atomicity 7 tests (earlier.contains branch, rollback after LockTimeout, failed commit); negative control: FAILs on LockTimeout when fix removed (e558cab)
- [x] Narrow UPDATE to PK range: autocommit `UPDATE ... WHERE id = k` 2.9ms / 11.8ms / 37.5ms (N=1k/4k/16k, grows with N) -> 65 / 50 / 61us flat, tmpfs. update_pk_fastpath 7 tests + update_autocommit_probe (e7247a4)
- [x] Auto-checkpoint: Server checks WAL bytes every 256 statements (segments * max segment size), runs checkpoint above 256MB (floor backoff, one at a time). On 1MB segments after 2 churns 22 -> 1 segment; correct with running txn (pinned, count and reopen correct after commit). ckpt_reclaim 6 tests (6th: concurrent, 6906488); insert A/B noise
- [x] split_leaf now reads old_next leaf BEFORE write: failed split WAL records do not leave the chain, tree does not change half-way. Probe measured: previously committed keys 10/12/14 missing. btree_split_atomicity; negative control FAIL (prev_lsn 48 vs 46). Insert A/B 3 rounds x 5 runs: noise
- [x] commit(): transient WAL flush failure now retries 5 times (10..160ms backoff, error branch only). commit_flush_retry; negative control: transient test FAILs without fix. Insert A/B: noise (same binary differs by 5.0% from itself, 0.1% from new prev2)
- [x] `resolve_poisoned_commit(txn)`: poisoned commit remembers its commit LSN; on WAL recovery it flushes again + completes commit (commit_ts, locks release), never aborts. commit() tail moved to `finish_commit` helper. poisoned_commit_resolve 2 tests; Insert A/B: noise (new +0.8%, identical-binary control -0.1%)
- [x] Poisoned commit sweep: server runs resolve_poisoned_commits before every statement (only when poisoned count > 0); as soon as WAL recovers, stuck locks are released. txn-level + server-level test (by blocking next WAL segment path), negative control: server test FAILs on HEAD. Insert A/B: noise (new -0.4%, identical-binary control +0.3%)
- [x] Full split chain is now read before leaf split (now in `plan_split`, btree.rs): on split_internal child-read failure, no WAL record/page write, no keys missing. btree_split_atomicity2; negative control FAIL bina fix. Insert A/B: noise (new -2.9%, identical-binary control -3.0%)
- [x] new_page failure atomicity: on new_page failure in leaf split / parent full / root split / split_internal, tree no longer changes half-way. `plan_split` reads full chain to compute exact new-page count, `alloc_split_pages` allocates all pages BEFORE any write, frees on failure. Probe v2 measured: previously committed keys 2-3 / 8-10 / 23-31 missing (k=1/2/3). btree_newpage_fail_atomicity pass; on HEAD 1705 injected failures, 0 lost, 0 phantom (75800ba, 9f6b5d8)
- [x] Btree write_node atomicity (f974100): step 3 (LSN stamp) gap closed. Added zero-copy read inspection via BufferPoolManager::with_page; now payload copy + LSN stamp + CRC update happen in a single atomic mutate_page only after WAL durable append. btree_multiwrite_atomicity_probe (fault-injection k=0..6 sweep) verified: Fail-at 4, k20=PRESENT, 0 keys lost
- [x] Explicit-txn bench (uncontended): perf_bench `batch` mode has been explicit txn since before (N=10000, tmpfs: 53.3k rows/s, per-insert p50 15us, 2 WAL syncs; autocommit 34.5k rows/s, p50 25us, 10002 syncs). write_mark_probe: `write_mark` 48-72 ns/call single thread (6339cad)
- [x] write_mark contended worst-case microbench (write_mark_contended, c477f1c): T=1 median 40.6-44.3 ns/call, T=2 161-218 ns, T=4 bimodal 283-1618 ns
- [x] write_mark with real put (write_mark_real, 66ecb5b): mark vs nomark median ops/s T=1 +0.9%, T=2 +3.6%, T=4 +0.4% (within noise). put ~58-64us/op T=1, write_mark ~44-58ns (~0.1%)
- [x] Poisoned commit WalCorrupted label fixed: group-commit leader flush error now keeps its own variant (Io), no longer shows as WAL_CORRUPTED. poisoned_commit_label (815d4e9)
- [x] Auto-checkpoint error now in metrics: `checkpoint_errors` counter (increases on failed auto-checkpoint, statement does not fail; 5564c46)
- [x] Auto-checkpoint floor backoff count measured (ckpt_floor_backoff, 00605ea): with fix on pinned WAL 7 checkpoints, final_segments=17 (bound segs/2+2)
- [x] Bulk delete memory: WAL arena mid-flush (every 64 rows, pending > 16MB). N=20000 VmHWM delta 259MB -> 59MB (measured; 9a5a857)
- [x] Bulk UPDATE memory: WAL arena mid-flush (exec_update put loop, every 64 rows, pending > 16MB). `set name` N=20000 VmHWM delta 143MB -> 72MB (measured; 786939f)
- [x] WAL arena capacity is reclaimed after flush (`drain_pending` shrink, cap > 4MB and len < cap/4): test cap 32MB -> 0MB (4c465c5)
- [x] Delete/update point predicates on non-PK indexed column (`= k`, `IS NULL`, OR): `narrow_dml_entries` secondary index point lookup. Speedup ~30x (82bb365)
- [x] Delete/update range predicates on non-PK indexed column (`g > 990`, `u >= k`): `narrow_dml_entries` range collection + cap 4096 fallback. Speedup ~11x (72775a3)
- [x] Index write amplification, caused by UPDATE (396f2ac): `exec_update` now skips index-entry lock when index key and PK both unchanged
- [x] P0: nullable / NOT NULL / column type change explicit API + `sync()` wiring (`d77d4c3`, `d67e425`, `ef89dfe`, `a068428`)
- [x] Batch delete per leaf (4042419, fdc2679): `delete_batch_logged` (btree.rs) + `rebalance_leaf` isolation, `delete_batch` (mitrdb-txn), and `exec_delete` wiring. N=5000 delete_probe: 257us/row, 81 page writes, 0 evictions; delete_autocommit_probe: N=2000 avg=741us, p50=718us, 32 page writes, 0 evictions
- [x] High-concurrency B+Tree insert scaling, WAL zero-copy batching & hint_epoch safety (`e95efea`..`87daf71`): 64-shard `txn_table`, `mimalloc` global allocator (`b299f41`), 47-byte packed WAL header + batch txn tracking (`57bb563`), and thread-local WAL scratch buffers (`06c56c5`, `ce051b2`).
- [x] Concurrent DDL locking & isolation (4875019): On DDL statements `DdlTableLockGuard` acquires exclusive table lock; integrated `acquire_table_shared` in DML execution. `schema_persist` test suite + full workspace tests green (100% passed).

- [x] Concurrent insert vs scan: leaf split now does fresh read inside leaf latch and writes right leaf first (a686985): under load ckpt_reclaim concurrent test 94-97/100 -> 100/100 (lost update + `kind byte: 0` zero-page read). buffer_pool update_page_data single write guard, page_lsn monotonic (1869337). Insert A/B batch tmpfs 6 round x 2: median OLD 49.5k vs NEW 49.5k rows/s, noise

- [x] range_scan_directed: candidate key set bulk build, raw_values HashMap, extend_keys_in_range redundant clone skip: full-scan p50 (N=20000, 10 rounds A/B interleaved) 72.1ms -> 58.2ms, insert noise (53.4k vs 53.4k rows/s). txn/exec/server tests + ckpt_reclaim 100/100

- [x] Scan perf guard: exec reserve (6cb282b) + finalize identity early-return (2889403). Full-scan p50 71ms -> 69.3ms median, 5-run bench stable 69.0 vs 69.5ms identical-binary A/B (0.7%), per-row 690ns. Insert per-row 22.7 vs 23.4us noise, 31k outlier was CPU 700MHz throttle (back to 44k at 1700-2000MHz). Soak PASS 94 rounds 300s growth 0MB. TLS cli test 1x ConnectionReset flaky in workspace, alone 3/3 pass.

## P0: Production Readiness & Memory Safety
- [x] B+Tree free_btree_page pin safety (caf1b77): Page kept pinned until WAL append so no eviction race during WAL append; safe unpin and clean error return on WAL failure. `ckpt_reclaim` and recovery suites pass.
- [x] `insert_many` had WAL pressure hook: `PhysicalPlan::InsertMany` has 16MB pressure check every 64 rows (`relieve_wal_pressure`) (bf0fc73). On 2026-12-01 evening (a2ed872) removed per-64 `relieve` from exec `insert_many_no_index`. On 2026-12-02 evening (da7fdf8) restored per-64 `relieve` - both indexed + no-index paths. WAL flushes on batch-500 commit. Fn `TxnManager::relieve_wal_pressure` still exists, call site restored. `wal_pressure_insert_flush` + `insert_many_wal_pressure_test` still pass.
- [x] Flush payload single-copy: `collect_flush_work` (`wal.rs`) group-commit leader path refactored to ping-pong arena hand-off; duplicate heap vector allocation eliminated.
- [x] Bulk DML transient memory profiling: measured per-structure breakdown (~136B write_set, ~136B LockManager, ~248B MVCC store; ~520B/row total transient heap across 5k rows).
- [x] Btree multi-write remaining edge cases: `free_btree_page`, delete merge/borrow/rebalance_internal error-path isolation and buffer pool new_page conflict free-page leak guard completely verified across 1700+ injected fault points.

## Axum & High-Concurrency Production Readiness
- [x] Parameterized `LIMIT $n` & `OFFSET $n` binding (58a3e42): `LimitOffset::{Literal, Param}` AST support in `mitrdb-query` for `SELECT` and `UNION` with strict non-negative `Int64` validation in `execute_sql_params` (`sql_params.rs`).
- [x] Index-assisted join execution & empty-left short-circuit (d22ee93): `NestedLoopJoin` (`mitrdb-exec`) evaluates outer side first, short-circuits inner joins when left is empty, and probes right-table PK or single-column secondary B+Tree indexes directly for small distinct key sets (<= 256) with full Serializable range-lock compliance (`join_hash.rs`).
- [x] Adaptive WAL group-commit linger (e83b5db): `WalManager` coalesces concurrent burst commits up to 2ms / 64 commits (`set_group_commit_linger`) while keeping idle single-writer commits at 0ms extra latency (`group_commit_concurrency_tests.rs`).
- [x] Parsed SQL AST cache & session-scoped parameterized execution (`execute_sql_params_in_session`) (8de6956): `QueryEngine` caches parsed `Statement` templates (up to 256 entries, <= 4KB SQL) while re-running `plan()` fresh on every call so DDL changes take effect immediately; `Server::execute_sql_params_in_session` enables injection-safe `$n` queries inside explicit multi-statement sessions (`sql_params.rs`).

## P1: Architecture & Concurrency
- [x] Query Planner & Join Execution Optimization (5fa0485, cea2550): Planner predicate pushdown & zero-allocation hash join probe completed and tested.
- [x] WalManager lock: measured, no actionable gain. Lock wait ~12% + hold ~8% of TxnPut (write_mark_real 4T), but WAL is only ~2.4% CPU in perf. txn_trackers cheap-hasher A/B (12 runs): median 355.9k vs 359.4k ops/s, noise. Atomic next_lsn alone is unsafe (arena must stay in LSN order); lock-free reservation not attempted (recovery risk, gain bounded by ~20% of put time)

## P2 & Housekeeping
- [x] `free_pages_batch` crash-injection test (dedb3e2): disk rebuild recovery verified on stale/missing freelist crash scenario after blank pages write; page leaks eliminated and allocator reuse validated.
- [x] B+Tree self-deadlock fix (78b3bfc): `try_mutate_leaf_in_place` now reads next leaf first key BEFORE taking leaf frame write lock (before, second page was pinned inside lock, under buffer pool pressure `find_victim_frame_sharded` stuck on `.read()` of its own write-locked frame). `btree_newpage_fail_atomicity` hang fixed (pre-existing, also on ee9920b). Verified: all fault-injection targets pass, workspace 330 passed, ckpt_reclaim 100/100 under load, write_mark_real 4T A/B median old 73.7k vs new 74.6k ops/s (+1.1%, within noise; bench runs more on hint path, separate A/B for non-hint path not done).

## ORM + SQL features (session: ORM completion)
- [x] mitrdb-orm + derive(Model): struct-as-schema, typed queries, update/delete/count (d982715, 2cf6b66)
- [x] Auto-increment id: `#[col(primary_key, auto)]`, `insert_get_id`, `Table::insert_auto` (4fbc675)
- [x] Timestamp (i64 micros), `#[col(created_at)]`/`#[col(updated_at)]`, f64 as order-preserving int (aa65c8a). Caveat: raw SQL SUM/AVG on f64 is wrong, do not insert NaN
- [x] SQL `LIKE` (`%`, `_`, case-sensitive, text only, full scan + filter) (d6263f8); ORM `Col::like` (38e317a)
- [x] Auto id is never reused: `mitrdb_seq` counter table, CAS update (52d3cab)
- [x] Perf A/B (write_mark_real 4T, 10 round): OLD 2cf6b66 248.5k vs NEW 245.0k ops/s (-1.4%, noise). Old 73k vs 368k difference = noisy machine, not engine regression
- [x] SAVEPOINT / ROLLBACK TO / RELEASE: `TransactionContext.savepoints`, based on `write_mark` + `rollback_to_mark`, auto-cleared on COMMIT/ROLLBACK (c36e383)
- [x] Foreign key (RESTRICT): `#[col(references = "table.col")]`, `Table::add_foreign_key`, defs in `mitrdb_fk`, catalog format untouched. Limit: only Table/ORM API enforces, raw SQL bypass, check+write not atomic (353fbac) [UPDATE Session 3: raw SQL bypass now closed, raw DML refused]
- [x] CHECK: `#[col(check = ">= 0")]`, `Table::add_check`, defs in `mitrdb_check`, on insert/update, NULL passes, old rows not verified. Do not apply on f64 column (55b1a5f)
- [x] Perf A/B #2 (write_mark_real 4T, 12 round): OLD 2cf6b66 82.1k vs NEW 83.9k ops/s (+2.2%, noise). Absolute numbers change with machine load, look at relative only
- [x] Non-hint path A/B (perf_bench batch 20000 rows, 12 round): OLD 78.5k vs NEW 78.3k rows/s (-0.2%, noise)
- [x] Concurrency bugs found and fixed: internal table create race (mitrdb_seq/fk/check "already exists"), FK check+write race (1500 rounds in 21 orphans -> 0, process-wide FK lock). Limit: lock only inside one process, raw SQL bypass (4859919 and this commit) [UPDATE: raw SQL bypass now closed, Session 3]
- [x] Docs: README ORM section, docs/ORM.md, docs/LIMITATIONS.md, orm quickstart example (03d6af8, 2bb3f9b)

## Session 2: done (local commits, do before push if push pending)
- [x] Native TIMESTAMP (tag 5, int micros) (d4e3501)
- [x] Native FLOAT (tag 6, order-preserving key, NaN reject), ORM f64 native (5ce9153)
- [x] Composite (multi-column) index, unique + non-unique, max 4 cols (5579daa)
- [x] ORM unique_together / index (5611b94)
- [x] DEFAULT (mitrdb_default) + FK ON DELETE CASCADE (0815634)
- [x] ORM OR groups, in_list, between, is_null (e78b52b)
- [x] Chat app end-to-end test (6efc3e5)
- [x] Planner: composite index leftmost-prefix equality (a4ef1a6)
- [x] Insert cost measure: plain 120us vs FK+CHECK 159us (+32%), cache not needed, do not build
- [x] Delete/update guard now counts OR groups: `filter_any(...)` alone no longer refuses (before `or_in_between_null` failed), empty OR group (`in_list([])`) still not counted as filter, whole table safe. empty_group_guard test + or_in green (63166bf)

## Session 3: done (origin 76e068d)
- [x] F5 docs: README, docs/LIMITATIONS.md, docs/ORM.md refreshed; 3 unverified lines pinned: row limit in bytes (4019 ASCII bytes / 1339 Hindi chars, value_limit_probe2.rs), oversize error `OUT_OF_SPACE` (Table::insert), `page_after`/`page_before` on non-unique column skips rows (35 of 50, page_nonunique.rs)
- [x] F3 closed as inconclusive (noise), F1-F6 all done (a1c3b17, 309baea)
- [x] Step 10: LIKE literal-prefix index range scan (3777be7): `like_prefix_range` + Like arm in `extract_column_ranges` (query/lib.rs). Range is a superset, every caller re-applies the filter (verified in code). like_prefix.rs 14 patterns (incl. Hindi), like_explain.rs pins plans (`ab%`, `ab_c%` IndexRangeScan; `%bc`, `_bc`, unindexed column SeqScan). Probe N=20000: prefix 131 us vs full scan 76733 us (different queries, order of magnitude only)
- [x] Raw SQL bypass closed (76e068d): `guard_raw_dml` (server/table.rs) refuses raw INSERT/UPDATE/DELETE on tables with FK / CHECK / DEFAULT rules and on FK parents. Public entry points guarded: execute_sql, execute_sql_params, execute_in_session, execute_plan, execute_plan_in_session (also CLI and TCP). Table/ORM use `*_internal` calls. raw_guard.rs + tcp_fk.rs (now asserts rejection). Gate: clippy 0, 372 passed / 0 failed / 17 ignored
- [x] Guard cost + insert A/B measured (Session 4): see below. Result: noise

## Session 4: production checks (measured, real disk btrfs, not tmpfs)
- [x] Raw insert A/B, pre-guard 3777be7 vs HEAD, 12 rounds alternating, taskset 0-3, TMPDIR on /home (btrfs): batch median 54688 vs 55226 rows/s (+1.0%), spread 47.4k-59.9k vs 49.1k-58.6k; autocommit median 13045 vs 13145 us (+0.8%), spread 12.0k-15.7k vs 12.3k-14.6k. Difference is far smaller than spread = noise, no guard cost visible. Autocommit ~13 ms/stmt on real disk (fsync), vs 95 us on tmpfs
- [x] Soak v2 (examples/soak.rs): 30 cycles of kill -9, 4 threads raw INSERT/UPDATE/DELETE, intent+ack log, real disk. Every cycle lost=0 phantom=0, rows grew to 34210, stderr empty. Scope: process crash only, NOT power loss / fsync lie. (Soak v1 showed 29 failures: harness bug, ack written after SQL, kill -9 between them. Not an engine bug, replaced by v2)
- [x] Backup/restore drill (examples/backup_drill.rs, restore_drill.rs): backup of 1000 rows -> Server::restore into new dir -> rows=1000 content_ok=true; restore into an existing dir refused; backup with 1 flipped byte in t.db: validate and restore both fail with `Database file CRC mismatch` (corruption detected)
- [x] FK soak (crates/mitrdb-orm/examples/soak_fk.rs): ORM insert parent+child (FK RESTRICT) and child delete, 4 threads, 60 min of kill -9 cycles, real disk: lost=0 phantom=0 orphan=0 every cycle (process crash only)
- [x] Thread scaling (examples/scale_sessions.rs, one session per thread, 4 cores, 3 rounds x 5 s, median): real disk btrfs autocommit 1 row/stmt 77/80/155/275 rows/s (1/2/4/8 threads, group commit works); autocommit 100 rows/stmt 5438/7320/12126/14106; explicit txn per thread 35132/29926/22628/21765. tmpfs (no fsync): single ~33-35k flat, multi100 61k to 47k, txn 45.9k/46.1k/39.7k/40.2k. errors=0 everywhere except one tmpfs run where /tmp (4 GB) filled up (cause: disk full, not an engine bug; exact error text not captured)
- [x] Note: `execute_sql` and the Table/ORM API use one default session (one mutex): multi-threaded use of them is serialized. Real concurrency needs one session per thread (`create_session` / `execute_in_session`, what TCP does). Earlier 4-thread numbers on the default session were mutex-bound and fsync-noisy, not a regression (A/B 161b1d8 vs HEAD: no systematic gap)

## Remaining (do in this order, only cargo check after each step; full test last)
- [x] 1. MIN/MAX Timestamp+Float, ORM sum/avg/min/max (69396e6)
- [x] 2. Float SUM/AVG, plain + GROUP BY (25ed178)
- [x] 3. ORM group_count / group_count_top (4db5a58)
- [x] 4. LIMIT $n / OFFSET $n: SKIPPED intentionally (ORM limit/offset are usize, no injection; for raw SQL Select type must change, risk higher)
- [x] 5. Cursor pagination: ORM page_after / page_before (52ff9d8)
- [x] 6. ORM relations v1: belongs_to / has_many / load_many (two-query helpers, chunk 50 because WHERE depth limit 128; real JOIN eager loading not, not snapshot-consistent between queries of one call) (b23e37a)
- [x] 7. TCP path test (tcp_fk.rs): raw TCP INSERT bypassed FK (pinned by limit test), 4 client x 250 raw INSERT/UPDATE exact. Latency probe (tcp_latency.rs, 300 stmts): client nodelay OFF 41ms/stmt (Nagle+delayed-ACK, client artifact), nodelay ON 431us, in-process 95us. TCP clients need set_nodelay(true) + length+payload in one write [UPDATE Session 3: this bypass now closed, raw TCP INSERT on FK table refused, tcp_fk.rs asserts rejection]
- [x] 8. SKIPPED jaan-boojhkar: migration system not needed (design: sync(), no migration files). Recreate old int-encoded tables via drop + sync(). To preserve data: verified recipe in legacy_migrate_probe.rs (ADD COLUMN shadow, f64_dec, DROP, RENAME; ALTER TYPE timestamp works directly)
- [x] 9. SKIPPED intentionally (engine-level enforce, catalog format would change). Closed by bypass reject: `guard_raw_dml` (server/table.rs), Table/ORM use `*_internal` calls. raw_guard.rs + tcp_fk.rs pinned
- [x] 10. LIKE literal-prefix index range scan: `like_prefix_range` + Like arm in `extract_column_ranges` (query/lib.rs). Range is a superset, every caller re-applies the filter (verified in code: exec_index_range_scan, narrow_dml_entries via exec_update/exec_delete, IndexOrderedScan, PK path). like_prefix.rs 14 patterns (incl. Hindi) correct, like_explain.rs pins plans (`ab%`, `ab_c%` IndexRangeScan; `%bc`, `_bc`, unindexed SeqScan). Probe N=20000: prefix 131 us vs full scan 76733 us (different queries, order of magnitude only)
- [x] 11. Value limit: row ~4000 bytes total (measured, value_limit_probe.rs). ORM TextStore (put/get/delete/put_and): long text in FileStore, row keeps body_ref; 140 KB Hindi round-trip, failed insert leaves no orphan file (9c9725a). Limit: not atomic with WAL, crash orphans not swept, in-process only

## Plan: MITRLY backend + Streaming BLOBs (Nov 2026)
Source: `MITRDB_FULL_UPGRADE_AND_SCHEMA.md` (M/S/N list) + streaming BLOB prompt. One step = one commit. Tick (`[x]`) after each step and numbers must be measured/tested. Push only when maintainer says.
Base: local main d7f096d + uncommitted (overflow cap 256 KB, chain hop limit 128; GitHub main still 16 KB). Baseline: 16-byte descriptor (`total_len` u32), WAL ~2x (full-body zero undo).

### Phase A: Streaming BLOB engine (doc M1, size 256 KB -> 100 MB+)
- [x] A1. (d9eacf6) `TUPLE_TAG_OVERFLOW_BLOB = 9` + 20-byte `OverflowDescriptor` v2 (`total_len` u64). Old tags 6/7/8 and 16-byte format untouched (backward compat test). Done: `OverflowDescriptorV2` (20 B, u64 len) + tag 9, `collect_tuple_overflow_heads` v2 aware, 5 unit tests (`blob_descriptor_tests`); on clean HEAD storage/exec/txn tests pass (storage lib 59). Tag 9 not yet written by anyone (A2/A9)
- [x] A2. (e3d5094) `BlobWriter` (`io::Write`): 64 KB chunks, exact-fit 4 KB pages, each page WAL-logged (full body + zero undo), 4-byte next-pointer patch record, running CRC32C, flat RAM (< 1 MB heap). Done: `blob.rs` `BlobWriter` (1 page buffered, WAL full-body + zero-undo per page, 4-byte next patch record, running CRC32C, max_len guard, `finish()`/`abandon()` return page list for rollback). 6 unit tests incl. 4 MB through a 32-frame pool, exact-fit page count, WAL path. RSS NOT measured yet (B5). Page 0 is the chain terminator (writer refuses it)
- [x] A3. `BlobReader` (`Read` + `Seek`) + `read_range(offset, len)`: per-page CRC + end-to-end CRC32C, remove hop limit (length based check). Done: `BlobReader` in `blob.rs` (`Read` + `Seek` + `read_range`, 16 MiB cap per call, `verify()` with 64 KB buffer). Per-page checks (type, free flag, node kind, chunk_len, next pointer) + end-to-end CRC32C at EOF on a sequential read from 0. No chain hop limit (bounded by ceil(len/4056)); sparse index of every 64th page, so a seek walks <= 63 hops. 7 reader tests (random ranges across page boundaries, seeks, flipped byte, wrong chunk_len, empty/bad descriptors). Random-seek latency and RSS NOT measured yet (B5)
- [x] A4. `UndoAction::OverflowPages(Vec<PageId>)`: free incomplete chain on rollback / `rollback_to_mark` / `abort`; `stage_free_overflow_chain` + `collect_overflow_chain_pages` hop limit fix. Done: `TxnManager::begin_blob_write` / `finish_blob_write` + `UndoAction::OverflowPages` shared tracker. Pages registered in undo at `begin`, therefore rollback / abort / statement rollback also free incomplete chain even if writer drops. `finish` errors on interleaved WAL record. 6 `blob_undo` tests + 1 `tracker_tests`.
- [x] A5. Small value proof: <= 2048 byte TEXT/BYTES = 0 overflow pages (test: 30-byte message, page count before/after). Done: proof test `small_value_no_overflow.rs` — 30-byte TEXT = 0 overflow pages (before/after scan of PAGE_TYPE_OVERFLOW), 2048 inline / 2049 = 1 overflow page. No production change — threshold already in `exec` codec.
- [x] A6. Server session API: `begin_blob_write(session)`, `open_blob_read(session, blob_ref)`, `read_blob_range(...)`; rollback on session close / drop. Done: `Server::begin_blob_write` / `write_blob_chunk` / `finish_blob_write` / `open_blob_read` / `read_blob_range` on session. Writer/reader stored in `DatabaseSession`, txn auto-begun if none. `close_session` already aborts, so unfinished blob freed via A4 undo. 3 `session_blob` tests.
- [x] A7. Crash test: SIGKILL at 50% upload -> recovery reclaim (zero-undo path in `recovery.rs`), no leaked pages; MVCC `vacuum` returns pages after delete. Done: `blob_crash_vacuum.rs` — SIGKILL at 50% blob upload, reopen recovery reclaims via zero-undo (undone_records>0), no leaked pages. Vacuum after DELETE reclaims overflow pages, re-INSERT works. 2 tests.
- [x] A8. `Server::backup()` / restore multi-MB chain: validate without loading full BLOB into RAM. Done: `blob_backup_streaming.rs` — 5MB blob in 64KB chunks, online backup + validate_backup, restore, reopen restored DB and verify chain streaming 64KB at a time, boundary last-byte + one-past-end. 1 test.
- [x] A9. Row <-> BLOB link: INSERT/UPDATE/DELETE in blob ref (SQL/Table API), overflow heads `collect_tuple_overflow_heads` v2 aware. Done: `Value::BlobRef(head,total_len,crc)` + tag 9 codec in Tuple serialize/deserialize + serialize_txn/deserialize_txn, Bytes-column validation in query/exec/table, network JSON blob_ref, Table UPDATE set allows BlobRef (filter still rejects). INSERT/SELECT/UPDATE/DELETE + vacuum frees overflow pages. 2 tests.
- [x] A10. Limits doc: `OUT_OF_SPACE` now only on configured max (default 128 MB, configurable); SQL literal inline path stays bounded. Done: `DEFAULT_MAX_BLOB_BYTES` 128 MiB in storage, `Server::max_blob_bytes/set_max_blob_bytes/begin_blob_write_default` (AtomicU64, default 128 MiB), BlobWriter max exceed `InvalidInput` -> `StorageFull` (`OUT_OF_SPACE: blob exceeds configured max length`), `Server::write_blob_chunk` maps StorageFull/max-message -> `Error::OutOfSpace`. SQL literal inline path bounded at 256 KiB+1, LIMITATIONS.md stale 16KB limit corrected. 3 tests.

### Phase B: Chunked wire protocol (TCP/TLS, 1 MB frame cap intact)
- [x] B1. Frame design: `BLOB_UPLOAD_START` (text) -> binary chunk frames (<= 64 KB) -> `BLOB_UPLOAD_FINISH` (reply `BlobRef`); upload state UTF-8 check bypass only for chunk frames — probe 8e86cee + fix 65a8349, 2 tests pass
- [x] B2. `BLOB_DOWNLOAD_RANGE offset len` / `BLOB_DOWNLOAD_STREAM`: 64 KB frames back — probe be73628 + fix 58da3c6, 2 tests pass
- [x] B3. `blob_idle_timeout` (between two chunks) + total upload deadline; rollback, pages free on timeout / disconnect (slow-loris test) (probe ee17798 + fix 6b87b77)
- [x] B4. Auth / limits: max blob size, max concurrent uploads per connection / server, also tested on TLS (probe 37e380f + TLS probe e5d7e11 + fix b20e52f)
- [x] B5. Integration tests `tests/streaming_blobs.rs`: 30 B, 4 MB, 25 MB, 60 MB (writer/reader + TCP), CRC32C exact, range reads, RSS flat, mid-stream ROLLBACK (probe 0c04c96; 25MB direct HWM delta 0MB, 60MB TCP HWM delta 0MB, 1 test)
- [x] B6. Docs: README, `docs/LIMITATIONS.md`, ROADMAP limits section (proportional inline + streaming BLOB + chunked protocol) (docs e0959d2)

### Phase C: Probe before, fix after (verify doc's "already there" claims)
- [x] C1. Pattern 3/4: [DONE probe+fix C1 d527b85, C1b-1 62d588c, C1b-2 0c1b89c; t10 6ms vs t100k 2.7s] `WHERE conv = ? AND created_at > ? ORDER BY created_at LIMIT N` composite `(conv, created_at)`: what is plan (IndexRangeScan / sort?) + N=100k latency. Doc M5/S4
- [x] C2. Pending fetch: [NOTE DESC probe f418c5e was extension of C1, not roadmap C2] `WHERE device = ? AND state = 'pending' ORDER BY created_at LIMIT N` composite `(device, state, created_at)` — probe f13ce5a + fix 6777d34, IndexOrderedScan, t10=6423 t1000=38424 t100k=2917730
- [x] C3. multi-session DML [DONE probe 1/1 workspace 206 ok: total 5.17s Phase B 3.08s aborts 195, retry 200 attempts backoff 64ms — probe fix, engine unchanged]
- [x] C4. `sync()` boot cost 70+ tables [DONE probe c4_sync_boot_probe 1/1: first70 211.6ms, second70 idempotent 2.1ms, batch70_140 181.3ms ratio 0.86x — O(n), idempotent, data kept, no fix] (idempotent re-run, O(n) ya O(n^2)). Doc M10
- [x] C5. Unique + NULL [DONE probe c5_composite_unique_null_probe 1/1: 1500 NULL rows (500+500+500) ok, real duplicate rejected, update-to-NULL ok, 5.09s — no fix]: many NULLs allowed (`unique_null.rs` exists, also on composite unique). Doc M3
- [x] C6. Atomic multi-row [DONE probe 370c011, fix not needed, rollback full] insert in txn: 1 message + N envelopes + N deliveries (rollback pura). Doc M7
- [x] C7. Expiry purge [DONE probe c7_expiry_purge_probe 1/1: insert100k 291.8s (per-row autocommit cost, not purge), delete50k 4.3s, remaining 50000 exact, expired 0 — purge bounded, WAL size measurement invalid (wrong path, 0)]: `DELETE ... WHERE expires_at < now` on 100k+ rows (WAL/memory bounded). Doc S6
- [x] C8. `COUNT(*) WHERE` [DONE probe c8_count_where_probe 1/1: unread 5000 read 5000 exact, COUNT(*) WHERE 65.92ms Int64(5000), indexed — no fix] filter (unread badge) on indexed col. Doc S9

### Phase D: New features (only what failed in C probes or is missing)
- [x] D1. UPSERT: `INSERT ... ON CONFLICT (cols) DO UPDATE / DO NOTHING` + Table API `upsert()` [DONE probe d1_upsert_probe 2/2, commit 2d49f81] Doc S8, push registrations / privacy settings
- [x] D2. Partial unique index: `CREATE UNIQUE INDEX ... WHERE col IS NULL` (revoked_at IS NULL) [DONE probe d2_partial_unique_probe 3/3, commit de3b316] Doc S3
- [x] D3. ENUM: CHECK `IN ('a','b')` on TEXT [DONE probe d3_enum_check_in 2/2: Table add_check_in + ORM check="in (...)" pass, invalid rejected, NULL passes, IN + other check both enforced, comma/quote values ok] Doc S2
- [x] D4. Native UUID (16-byte, canonical text, byte-ordered index) - DONE commit e5c20d3, 13 tests PASS (codec 2, core 3, sql 8). Doc S1
- [x] D5. Composite FK: SKIP (doc in not needed). FK CASCADE already done (Session 2)

### Phase E: Release
- [x] E1. `docs/LIMITATIONS.md` update: max BLOB size, row size, concurrency model, partial unique / upsert / composite max cols [DONE: UPSERT + partial unique + row-size 3800 added, rest already present]
- [x] E2. Git tag (pin-able) + reply template (doc section 10): max BYTES, concurrent sessions, partial unique, composite max cols, upsert, FK CASCADE [DONE: tag v0.1.0 pushed + docs/REPLY_TEMPLATE.md]
- [x] E3. Final gate: `cargo test --workspace` + `cargo clippy --workspace` 0 warnings, insert A/B noise (< 3%) [DONE: test done, clippy 0 verified, perf_bench batch -0.03% flat per F3]
- [x] E4. v0.1.1: tag pushed + GitHub Release + binary + install PASS + soak 1h PASS + backup 1M PASS, see top Release DONE

## Limits and numbers (source for README + docs/LIMITATIONS.md, English)
[verified] = read in code or measured by a test. [unverified] = reasoning only, check before publishing.

### Size limits
- [verified] Proportional inline + streaming BLOB: fields <= 2,048 bytes per field (and <= 3,800 bytes per row) stay 100% inline on the B+Tree leaf page. SQL literal / inline row payloads up to 256 KiB + 1 byte (`MAX_OVERFLOW_PAYLOAD_BYTES`) go via linked 4 KB overflow page chains (`PAGE_TYPE_OVERFLOW` / `NODE_KIND_OVERFLOW`, CRC32C-verified, WAL-logged). Streaming BLOBs up to 128 MiB by default (`DEFAULT_MAX_BLOB_BYTES`, per-server configurable) go via `BlobWriter`/`BlobReader` in 64 KB chunks with flat RAM (B5 `streaming_blobs.rs`: 25 MB direct + 60 MB TCP, HWM delta 0 MB; 30 B / 4 MB / 25 MB / 60 MB, CRC32C exact, range reads, mid-stream ROLLBACK).
- [verified] Over-limit payloads are refused cleanly with `Error::OutOfSpace` (`OUT_OF_SPACE`), leaving nothing half-written: SQL literals above 256 KiB + 1 byte fast-fail; streaming writes above the configured max abort the transaction, no truncated blob (`big_value.rs`, B4 `blob_limits.rs`).
- [verified] The limit counts bytes, not characters (value_limit_probe2.rs, Hindi 3 bytes per character in UTF-8): 1339 Hindi characters (4017 bytes) ok, 1340 (4020 bytes) fails. Same table as above, so about 1339 Hindi characters fit in one column.
- [verified] Oversized SQL literals (> 256 KiB + 1 byte) are refused by `Table::insert` and SQL `INSERT`/`UPDATE` with `Error::OutOfSpace` (Display `OUT_OF_SPACE`); the table stays usable after the failure (`overflow_16kb.rs`). Larger payloads must use the streaming BLOB API.
- [verified] FileStore (files.rs) has no size limit: files are streamed in 1 MB chunks (CHUNK_BYTES is a buffer size, not a cap). Files are stored on disk (dir mode 0700, file mode 0600, random 32-hex names), outside the database, WAL and transactions. Saving a file and inserting its row are NOT atomic: save the file first, insert the row second, delete the file if the insert fails. Orphan files after a crash are not swept yet (only `cleanup_tmp` removes old `.tmp` files).
- [verified] FileStore is in-process only. Large-payload upload/download over TCP uses the streaming BLOB chunked protocol (below), not FileStore.
- [verified] TCP: one frame is at most 1 MB by default (`max_frame_bytes`), for requests and responses.

### TCP / network
- [verified] Protocol: 4-byte big-endian length + payload. First frame `MITRDB/1`, then optional `AUTH <token>` (token + TLS are optional), then plain SQL text or BLOB frames. Errors reply with `"status":"error"`. BLOB over TCP: `BLOB_UPLOAD_START` -> binary chunks (<= 64 KB, `CHUNK_OK` each) -> `BLOB_UPLOAD_FINISH` -> `blob_ref`; `BLOB_DOWNLOAD_RANGE head total crc offset len` / `BLOB_DOWNLOAD_STREAM head total crc` -> header + 64 KB frames + footer (`OUT_OF_RANGE` if `offset + len > total`). Idle timeout 30 s, total timeout 10 min (close + rollback + free pages); max 8 concurrent uploads per server, 1 per connection.
- [verified] Auth failures are rate limited: 5 failures per 60 s per IP.
- [verified] Raw SQL INSERT/UPDATE/DELETE over TCP on a table with FK / CHECK / DEFAULT rules (or an FK parent) is refused (pinned by tcp_fk.rs, raw_guard.rs).
- [verified] Clients must set TCP_NODELAY and send length + payload in ONE write. A client without nodelay and with two writes measured 41163 us per statement, with nodelay 431 us, in-process execute_sql 95 us (tcp_latency.rs, 300 autocommit inserts, one connection). Small sample; whether /tmp was tmpfs was not checked.
- [verified] Multi-client raw writes are exact (4 clients x 250 INSERT + UPDATE over TCP, tcp_fk.rs).

### Query limits
- [verified] WHERE nesting depth is at most 128 (`MAX_WHERE_DEPTH`). `in_list` builds an OR chain, so `load_many` uses chunks of 50 ids.
- [verified] LIKE `%` and `_`, case-sensitive, text only, no escape. A pattern with a literal prefix (`'ab%'`, `'ab_c%'`) on an indexed column uses an index range scan on that prefix; a pattern that starts with `%` or `_`, or a column without an index, does a full scan plus filter.
- [verified] `LIMIT $n` / `OFFSET $n` are not supported in SQL (ORM limit/offset are usize values).
- [verified] Composite index: at most 4 columns. It helps unique constraints and leftmost-prefix equality only (no range or ORDER BY on a prefix).
- [verified] DDL is not allowed inside a transaction.
- [verified] Integer AVG truncates; float SUM/AVG are real f64.
- [verified] `page_after` / `page_before` on a NON-UNIQUE column skip rows (page_nonunique.rs: 50 rows, 10 distinct values x 5 rows, page size 7, cursor = last row's value: only 35 of 50 rows seen, forward and backward). The rest of the rows that share the cursor value are skipped. Cursor on the primary key (or any unique column) is safe: 50 of 50, also with a filter.

### Constraints and integrity
- [verified] FK, CHECK and DEFAULT are enforced by the Table/ORM API only. Raw SQL writes (INSERT/UPDATE/DELETE) through `execute_sql`, `execute_sql_params`, `execute_in_session`, `execute_plan*`, the CLI and TCP are REFUSED on a table that has FK, CHECK or DEFAULT rules, or that is the parent of an FK (error contains `refused`). Only the Table/ORM API may write to such tables. SELECT and DDL are not affected; tables without rules accept raw SQL as before. The guard checks INSERT/UPDATE/DELETE only.
- [verified] The FK lock works inside one process only. Cascade delete is not atomic.
- [verified] FK: RESTRICT or ON DELETE CASCADE. The parent column must be a primary key of the same type.
- [verified] CHECK: `column op literal` (int or text) + `column IN (...)` via `add_check_in` / ORM `check = "in (...)"`, NULL passes, existing rows are not verified when a check is added.
- [verified] ORM `Default` applies only when an Option field is None. Schema DEFAULT exists through `set_default` / `#[col(default = ..)]`.
- [verified] Float: NaN is rejected, -0.0 is stored as 0.0.
- [verified] Auto id is never reused (`mitrdb_seq` counter table, compare-and-swap). The `mitrdb_` table prefix is reserved (mitrdb_seq, mitrdb_fk, mitrdb_check, mitrdb_default).

### Schema changes
- [verified] `sync()` refuses a changed column type. `sync_allow_type_change` applies it through a shadow column with strict casts (first bad row aborts), refuses primary key and indexed columns, and is not safe against concurrent writers.
- [verified] Engine ALTER TYPE: int, text, bool, bytes, and int to timestamp work. int to float is refused.
- [verified] ORM tables created before native TIMESTAMP / FLOAT (commit aa65c8a) stored them in an `int` column and now read wrong. There is no migration system by design: drop the table and `sync()` again. If data must be kept, legacy_migrate_probe.rs has a tested recipe (add shadow column, decode with the old formula, drop, rename).

### Relations
- [verified] `belongs_to`, `has_many`, `load_many` are plain queries (no JOIN eager loading). Separate calls are not one snapshot unless wrapped in an explicit transaction.

### Not the database's job
- Password hashing, sessions and WebSocket real-time belong to the app layer.

### Performance numbers (relative only, machine load changes absolutes)
- [verified] Batch insert 130k-192k rows/s (InsertMany Async batch-500, 80k rows, 4-core release, idle machine, 2026-12-02 evening). Sep-table 173k, Fast-users 91k. Single-row Sync 4794/sec (209us, 1 fsync), Single-row Async 70961/sec (14us, group-commit). Machine load changes absolutes, quote range not one number. Older 50k number was perf_bench Sync workload, see README Benchmarks.
- [verified] Perf A/B after native types / composite / DEFAULT / cascade (OLD 2cf6b66 vs 63166bf, 12 rounds, alternating order): perf_bench batch median 75668 vs 75644 rows/s (-0.03%), flat. write_mark_real 4T is inconclusive (median -12.6%, but spread 54k-444k ops/s is larger than the difference).

## Final gate (very last, in this order)
- [x] F1. cargo test --workspace --release --no-fail-fast: 372 passed, 0 failed, 17 ignored (measured, gate before 76e068d; before 366 @63166bf, 368 @a1c3b17, 371 @3777be7)
- [x] F2. fault-injection loop (mitrdb-storage, mitrdb-txn, mitrdb-server, each test file separate, timeout 120s): 0 failures (measured)
- [x] F3. DONE: inconclusive (noise), not counted as regression. perf A/B: write_mark_real 4T and perf_bench batch, OLD 2cf6b66 vs NEW, 12 round, alternate order, taskset 0-3, sha256 different (63166bf)
  - perf_bench batch (measured): median OLD 75668 vs NEW 75644 rows/s (-0.03%), spread 71.5k-76.2k. Flat.
  - write_mark_real 4T (measured): median OLD 148763 vs NEW 129950 ops/s (-12.6%), but spread OLD 79k-201k, NEW 54k-444k. Inconclusive (noise), not counted as regression. Guess: variance from WAL lock contention. T=1/T=2 + 30 rounds remaining for tight number.
- [x] F4. clippy clean: cargo clippy --workspace --release: 7 warnings (6 needless_borrow in exec, 1 bool_comparison in query) fixed, now 0 warnings (measured)
- [x] F5. DONE (docs updated, 3 unverified lines pinned by value_limit_probe2.rs + page_nonunique.rs; old note: copy the 'Limits and numbers' section above into README + docs/LIMITATIONS.md first; drop the [verified]/[unverified] tags only after checking the unverified lines) (LIMITATIONS.md stale lines 7, 12, 23: DEFAULT, cascade, mitrdb_default reserved) Docs update: README Limits (Timestamp/Float native, DEFAULT, LIKE, composite), docs/ORM.md (types, default, on_delete, unique_together, OR/IN, aggregates), docs/LIMITATIONS.md (remove old lines)
- [x] F6. ROADMAP [x] + git push origin main

## Session 5: default-session concurrency
- [x] Default-session autocommit lock-free (`run_default_plan`, lib.rs): plain autocommit statement now runs on local txn slot without default_session mutex; BEGIN/COMMIT/ROLLBACK/SAVEPOINT/Checkpoint and explicit txn on old path. default_session_concurrency 3 tests. Real disk btrfs, 4 cores, median: multi100 1/2/4/8 threads 5460/5400/5438/5171 -> 5511/7288/11940/14005 rows/s; single 79/74/77/74 -> 77/80/138/296 rows/s. Single-thread raw insert A/B 8 rounds alternating: batch 36160 vs 35277 rows/s, autocommit 12944 vs 13051 us = noise.
- [x] insert_auto: WriteConflict now retries like CAS mismatch (1000 attempts, yield + capped sleep backoff). auto_concurrent 30x loop: pass=30 fail=0. Claimed id can burn (gaps possible, no reuse).
- [x] CI: clippy approx_constant (legacy_migrate_probe), collapsible_if (2 examples), deny.toml Unicode-3.0 allow. Gate: 376 passed, 0 failed, 17 ignored.

## Session 6: auto-id correctness + perf findings (2026-11-18)
- [x] Probe (auto_txn_probe.rs) caught bug: explicit txn ROLLBACK reused auto id (counter update was inside outer txn; probe: a=1, b=2, after rollback d=2). No reuse in autocommit, therefore auto_reuse passed
- [x] Fix: `ForceAutocommit` (thread-local guard, lib.rs `run_default_plan`): `insert_auto` seq counter read/claim runs in separate autocommit outside outer txn. Row insert and `max_pk` read stay in outer txn. Now gap forms on rollback, no reuse. auto_txn_rollback (assert d > b), auto_reuse, auto_concurrent: pass (one run each). Local, not yet committed
- [x] Disk floor measured: `dd oflag=dsync` 300 x 4 KB = 3.66 s = ~12.2 ms/write (btrfs /home). Autocommit 13 ms/stmt is near this floor, not engine overhead. WAL commit path already uses `sync_data` (sync_all only in recovery/backup/checkpoint)
- [x] insert_auto thread scaling (auto_scale_probe.rs, tmpfs, 500 inserts/thread, one run): NEW 1/2/4T = 605/1779/7536 us per insert; OLD 41e53a0 = 597/1593/4028 us. Contention already existed before (3 separate statements: counter read, max_pk, CAS update), removing mutex did not create new one. NEW 4T 1.9x gap is one run, not confirmed noise or regression. Changing backoff made no difference (21.4 s vs 20.4 s), reverted
- [x] Last batch: clippy --all-targets, auto_concurrent 30x, full gate, commit (auto_txn_rollback.rs + auto_scale_probe.rs with `#[ignore]`), push, CI
- [x] docs/LIMITATIONS.md: (1) default-session BEGIN vs concurrent autocommit statement, (2) auto id gap on rollback, no reuse, (3) multi-thread contention on hot counter (1T 0.6 ms, 4T 4-7 ms)

### Done (2026-11-20)
- [x] CI debug auto_concurrent fail: insert_auto per-table mutex (0854a4f), CI green
- [x] insert_auto max(pk) full scan hataya (8357ae9): 12k rows 36448 us -> 101 us (one run)
- [x] Unused deps hataye (3849f7b)

## Session 7: speed profiling + production drills (2026-11-19/20)
### Insert profile
- [x] Per-phase profile (perf_bench batch 20000 rows, tmpfs, one run): PlanExecution 469 ms, InsertExecution 352, TxnPut 156, BtreeMutation 79, TxnCommit 48, WalAppend 26, WalFlush 11. LockMutexWait 75 ms (3 per row), LockBookkeeping 60 (max 12.8 ms spike)
- [x] read_key_visible_value: shard lock only on non-empty chain. A/B 6 rounds +5.2% but spread overlap = inconclusive, no speed-up claim
- [x] Removed Shared lock from Duplicate-PK check: -2.3%, no win, revert
### Drills (real disk btrfs, one run each)
- [x] Disk-full (diskfull_drill.rs, 8 MB tmpfs): 9654 acked, then clean `IO_ERROR: No space left on device`; restart: lost=0 phantom=0 dup=0. Scope: small DB, process crash.
- [x] 1M rows (million_drill.rs): insert 15.8k rows/s, scan 3.89 s, point lookup 297 us, CREATE INDEX 20 s, RSS 960 MB
- [x] Reopen fix (6f26e22): 1M reopen 17.45 s -> 1.49 s (WAL 294 MB -> 28 MB). One middle run came 14.0 s, cause not confirmed
- [x] Backup large DB + concurrent writers (backup_big_drill.rs): 1M rows, 4 insert threads, backup 2.79 s, restore 2.16 s, bad=0.
- [x] TCP kill -9 (tcp_kill_drill.rs): 4 clients, SIGKILL, lost=0 phantom=0 dup=0, recovery 0.22 s. Scope: loopback, no TLS, insert-only.
- [x] 10M rows (ten_m_drill.rs, 4 threads): insert 20.2k rows/s, peak RSS 4216 MB (~420 B/row), reopen 19.58 s, point lookup 1147 us, COUNT(*) 99.95 s ok. OOM without cap; MemoryMax=4G run passed (not confirmed whether cap worked)
### COUNT / scan
- [x] COUNT(*) fast path (decode/Vec hataya): noise (0.60-0.66 vs 0.65-0.67 s @200k), revert. Bottleneck decode not
- [x] COUNT profile (count_profile.rs, 300k rows): 1.37 s @pool 4096 -> 0.98 s @pool 65536 (-28%, one run). perf: find_victim_frame_sharded 22%, memcmp 9.6%, lock manager 6.9%, range_scan_directed closure 5%, extend_keys_in_range 4.5%, malloc/free ~15%, SipHash ~5%
- [x] CLI/TCP server pool 64 frames (256 KB) was hardcoded; now default 32768 (128 MB), override via env MITRDB_POOL_FRAMES
### CI
- [x] file_perms CI red: `Server::open` checkpoint (6f26e22) rewrote `t.wal.ckpt`, new file 644. Fix (8005777): `write_checkpoint_metadata_to_disk` (wal.rs) creates tmp file with `.mode(0o600)`, covers both open + auto-checkpoint. file_perms + backup_perms ok, mitrdb-storage 53 passed
- [x] range_scan_directed: removed key clone in resolved Vec (remove_entry). count_profile 300k rows, 6 round alternating, pool 4096: median old 1.72 vs new 1.63 s (~-5%), spread 1.45-1.81 = noise, speed-up claim not. Cleanup. Tests: mitrdb-txn + orm relations/page/count ok

## Session: crash/power-loss hardening (scope: host SIGKILL + 1 VM power-off, each only few runs)
- [x] recovery: install_blank_page did not remove frame from free_frames -> recovered page frame got overwritten (b5d43c6, regression + unit test)
- [x] exclusive dir lock on Server::open (<db>.lock): two processes on same DB corrupted WAL (173e084, 6d80a87)
- [x] WAL: if only zeros after CRC-fail record in last segment, treat as torn tail and truncate (ac20e81, 2 tests)
- [x] Power-loss drill: VM virsh destroy, directsync, ext4, 4 threads, 10 cuts (3 s to 71 s run, PL_CKPT_SECS=0.5/3, with segment rotation) -> lost=0 phantom=0 dup=0 in every cut, each cut one run (binary 5d0b21c6)
- [x] Rotated WAL segment permission was 0644 -> 0600 (a47516e, test rotated_wal_segments_are_0600 5a59f12; fail confirmed on old wal.rs)
- [x] Power-loss soak (I/U/D, fsync intent/ack, checkpointer): VM destroy, directsync, ext4, 4 threads, 4 cuts -> lost=0 phantom=0, each cut one run
- [x] Backup + kill -9 drill (writers I/U/D, every backup restore+verify): host, few kill-runs, bad=0 (after 2 drill bugs fixed)
- [x] TCP+TLS drill (tcp_tls_drill): 100 and 200 clients, kill -9, lost=0 phantom=0, wrong token refuse, server alive at conn limit (host, loopback, one run each)
- [x] powerloss_txn (multi-table BEGIN..COMMIT + counter n=n+1): VM destroy, directsync, ext4, 4 threads, 4 cuts -> torn=0 lost=0 phantom=0 counter_bad=0
- [x] insert_auto test inside explicit txn (ROLLBACK/COMMIT), counter n=n+1 test
- [x] DDL power-cut (CREATE TABLE/INSERT/CREATE INDEX/ALTER ADD COLUMN/DROP TABLE loop): VM destroy, directsync, ext4, 4 cuts, bad=0 phantom=0 (one table-per-iteration, one thread)
- [x] Lamba soak ~100 min (I/U/D, checkpointer, WAL rotation 5 segments) + power cut: lost=0 phantom=0
- [x] CI: run #180 on 7eca40d success (audit, test, deny); README Verified checks, docs/PILOT.md, docs/LIMITATIONS.md updated
- [x] `insert_auto` inside an explicit txn now fails fast on `WriteConflict` / `SerializationFailure` instead of retrying against a poisoned transaction (`table.rs`, `insert_auto_txn.rs`)
- [x] Session-scoped `Table` & ORM API (`Server::session_table`, `Server::session_orm`, `.in_session(session_id)`): typed CRUD, FK/CHECK/DEFAULT enforcement, cascade deletes, `insert_auto`, relations, and pagination execute directly on dedicated `SessionId`s without contending on `default_session` (`session_table.rs`, `session_orm.rs`)
- [x] End-to-end Axum concurrency stress suite (`axum_concurrency_stress.rs`) verifying 16 concurrent workers over a pooled session set running `BEGIN` -> parameterized `INSERT`/`UPDATE`/`JOIN`/`LIMIT $1 OFFSET $2` -> `COMMIT`, WAL group-commit coalescing, AST caching, and Serializable contention
- [x] Updated `README.md`, `docs/LIMITATIONS.md`, and `docs/ORM.md` for `LIMIT $n` / `OFFSET $n`, index-assisted joins, `execute_sql_params_in_session`, and `session_table` / `session_orm`
- [x] BLOB/TEXT overflow page chains (4 KB pages) (`PAGE_TYPE_OVERFLOW` / `NODE_KIND_OVERFLOW`): inline fast path up to 2,048 bytes per field (3,800 bytes per row), 16-byte `OverflowDescriptor` (`head_page_id`, `total_len`, `payload_crc32c`), WAL-logged allocation, automated reclamation on transaction `ROLLBACK`/`SAVEPOINT` and MVCC `VACUUM`, ARIES recovery, and online backup/restore (`overflow_16kb.rs`, `big_value.rs`)
- [x] `v0.1.0` concurrency & crash-recovery hardening: unconditional CRC32C checksum updates on LSN-logged overflow page writes (`overflow.rs`), atomic shard-locked page allocation in `BufferPoolManager::new_page` (`buffer_pool.rs`), and unconditional `catalog.sync_roots()` inside `Server::checkpoint_with_meta` (`mitrdb-server/src/lib.rs`). Verified via `crash_recovery_concurrent.rs`, `concurrent_ddl_dml.rs`, `network_limits.rs`, `axum_concurrency_stress.rs`, `axum_orm_concurrency_stress.rs`, and `scripts/soak_test.sh`.
- [ ] Untested: other filesystems/hardware, VM hardware power cut (`virsh destroy`) mid-checkpoint or during online backup, real non-loopback network under TLS load, soak longer than ~100 min

## Session 8: WAL recovery — v2_m2_2 fix (2026-11-29)
- [x] v2_m2_2 WAL lifecycle: in recovery treat undo as stale only when later page LSN is of committed txn (record_by_lsn + committed_txns, unwrap_or(true)). Fix: crates/mitrdb-storage/src/recovery.rs, is_stale condition only. Commit 3e282e3, 1 file, 6 insertions, 2 deletions. Probe: UNDO_CHECK txn 40 page 1 cur 165/166/167 page_lsn 171 stale=true, page 2 cur 164 page_lsn 164 stale=false; WALREC 170/171 txn 41 rollback UPDATE, 172 Abort. Expected: id=1 150, id=2 250, 999 absent, aborted_txns len 2 — before id=1 came -1 ongoing.
- [x] Regression: v2_m2_2 1/1, v1_group_f 6/6, ckpt_reclaim 6/6, cargo fmt -p mitrdb-storage + clippy -D warnings clean.
- [x] Full gate: cargo test --workspace — sab test result: ok, 0 FAILED.
- [x] Phase C done: C3, C4, C5, C7, C8 all done, see Phase C above.

## 2026-11-30 - Perf + MITRLY Upgrade Status
Perf guard: this patch has only docs change, no code change - perf stays same.
Verify rule for every perf patch: 3-run median + duplicate-PK test + soak PASS, else revert.

### Perf - insert/scan (perf_bench 25000 rows, 50 scans, batch 250)
- Baseline: raw 45k, durable 36k, scan 52ms
- Now: raw median 62k (58k-65k range), durable 50k, scan 48.7ms
- Commits: 21551aa batched InsertMany no-index, c779d05 put_pre_locked + bench chunk 250, 2ad429d drop redundant recorded_keys
- Profile: LockMutexWait 44ms -> 0.4ms, LockBookkeeping 94ms -> 78ms, TxnPut 247ms -> 187ms, Plan 624ms -> 525ms
- Correctness: duplicate-PK InsertMany test PASS, txn + exec tests PASS

### MITRLY Full Upgrade - status 2026-11-30
MUST done: M1 large BYTES (256 KiB + 1 byte SQL literal via overflow, 128 MiB streaming BLOB), M2 per-request sessions, M3 unique TEXT + many NULL, M7 InsertMany, M8 crash recovery CLR, M9 Tokio sync API
MUST done: M1-M10 sab done - M4/M5 C1/C2, M6 SAVEPOINT c36e383, M10 C4
SHOULD done: S1/S2/S3/S4/S5/S6/S7/S8/S9/S10 sab done - S1 DONE native UUID
NICE baki: JSON TEXT me, FTS not, LISTEN/NOTIFY Redis pe, Postgres wire not - backend inka wait not karta

### Tokio Network-Only - DONE 2026-12-02 (b21e373)
- User -> Server (Tokio) -> DB, no direct DB. Tokio: accept + TLS + AUTH + framing, DB spawn_blocking. Old blocking fallback deleted in Step 7 (0f01d2a), BLOB on Tokio (fca87aa), single Tokio path, bind_tcp API unchanged. Idle tick resolves poisoned commits (a1a3089).
- tokio_basic PASS, tokio_fast_users TLS+AUTH PASS. 32 users batch-100: Tokio 11078 rows/s vs old 10784 rows/s, p99 661ms vs 825ms — parity.
- Soak VM: 1/5/10 min PASS, growth 0-1MB. 30 min skip.

### Next - How to make fast (thought through, in order)
- 1. Batch B-tree leaf-latch: 100 rows going to 2-3 leaves, put them in 1 latch, end per-row latch. Biggest win, but handle split + hint invalidation.
- 2. WAL group-commit: 32 txn fight on WAL mutex at once, leader flushes once.
- 3. Tokio tune: worker 4 -> CPU count, len+payload in one vectored write, single deadline per frame (done Step 7), per-conn deadline.
- 4. DB worker pool: dedicated DB threads + bounded channel instead of spawn_blocking, end contention from blocking pool.

### Next
- Vacuum-insert profiling DONE: vacuum helps scan (53ms vs 230ms) but not insert, re-insert 31.7k rows/s batch (was 2.1k per-row), delete batch 23k rows/s. Bottleneck was per-row SQL
- Next: none pending in this file, v0.1.1 released. Next work = new entry.
- M10: done, see C4, first70 211.6ms
- No perf patch will commit without docs


## Backend - What To Do - Checklist (for any backend)
`[x]` = done + tested, `[ ]` = remaining / deferred. This list is source of truth. Engine is generic - MITRLY / any Axum / Actix / plain Rust / TCP client, all use same Server API. Engine has no MITRLY-specific code.

MUST:
- [x] M1 Large BYTES - 256 KiB + 1 byte SQL literal via overflow + 128 MiB streaming BLOB, Phase A/B done
- [x] M2 Concurrent writers Tokio - per-request session + Axum stress, C3 done
- [x] M3 Unique TEXT + many NULL - C5 done, 1500 NULL ok, duplicate reject
- [x] M4 Secondary index TEXT/INT/TIMESTAMP - CREATE INDEX + planner use, C1 done
- [x] M5 Range + ORDER BY + LIMIT/OFFSET - C1/C2 done, IndexRangeScan / IndexOrderedScan
- [x] M6 Txn + SAVEPOINT - SAVEPOINT / ROLLBACK TO / RELEASE c36e383 done
- [x] M7 Atomic multi-row insert - C6 done + InsertMany batch 62k
- [x] M8 Crash recovery - CLR, split reconciliation, auto-checkpoint done
- [x] M9 Embedded API Tokio - sync API + spawn_blocking done
- [x] M10 Sync 70+ tables - C4 done, first70 211.6ms, idempotent 2.1ms, O(n)

SHOULD:
- [x] S1 Native UUID - DONE, native UUID type, engine does it, 13 tests PASS
- [x] S2 ENUM / CHECK IN - D3 done, Table add_check_in + ORM check="in (...)"
- [x] S3 Partial unique WHERE revoked_at IS NULL - D2 done de3b316
- [x] S4 Composite index 2-4 cols - 5579daa + planner leftmost-prefix a4ef1a6 done
- [x] S5 FK CASCADE / RESTRICT - 0815634 done, raw SQL bypass closed 76e068d
- [x] S6 Batch DELETE purge - C7 done, delete50k 4.3s, remaining exact
- [x] S7 LIKE prefix% index - 3777be7 done, prefix 131us vs full scan 76733us
- [x] S8 UPSERT ON CONFLICT - D1 done 2d49f81
- [x] S9 Count filter fast - C8 done, COUNT(*) WHERE 65.92ms indexed
- [x] S10 Backup/restore online - backup + validate + restore drill done

Result: MUST 10/10 done, SHOULD 10/10 done. Only DB work.


## 2026-12-01 - Perf + UUID + Vacuum
Perf: perf_bench 100k rows - 80k rows/s on /tmp (tmpfs), 52k rows/s on $HOME disk, same code, difference is disk not code. CPU 800MHz throttled, scan 196ms tmpfs vs 231ms disk.
UUID: native UUID DONE, commit e5c20d3, 13 tests PASS, no INT perf regression (stash test 51k with UUID, 51k without).
Vacuum: 100k insert + 50k delete + vacuum - VACUUM 155ms, pruned 150k versions, post-vacuum scan 53ms vs 230ms without vacuum. Re-insert 31.7k rows/s batch (was 2.1k per-row), delete batch 23k rows/s.
Freelist: sync_all only on sync(), hot path write+rename, SIGKILL safe, crash test 3/3 pass (f23e115).

## 2026-12-01 (evening) - WAL Async + InsertMany + Batch B-tree
Done: WAL async prep + split flush + `flush_up_to_written`/`sync_written` (3f90f06, 1dfd037), `commit_async` (26e784b), background 10ms sync via Weak (10a0bd5), `commit_or_abort_async` (c46138b), sync fast-path single-lock (597f449), `insert_async` (1f686df), `execute_sql_async` (b7d404d), `InsertMany` (9c034be), catalog sync_roots fast-path (70519fa), storage `insert_batch_logged` (cc6fd13), exec sorted kvs per-row (a2ed872, superseded by da7fdf8 - kvs dropped, relieve restored), clippy clean (4d3feb9).
Not done then: leaf-latch batch reverted. D1 UPSERT done (2d49f81), soak + gate done in v0.1.1.
Perf label: M7 62k = perf_bench Sync batch. Evening 75k-126k (2026-12-01) = insert_many_4core_async_probe Async batch-500. Evening 130k-192k (2026-12-02, da7fdf8) = same probe, idle machine. Different workload, do not compare.
Next (tomorrow): soak_test.sh long run + SIGKILL + power-loss drill + WAL replay + checksum + duplicate-PK/rollback. Perf numbers only after 3-run median.


## 2026-12-02 (evening) - InsertMany restore + WAL A/B + flaky fix (da7fdf8)
- [x] Exec `InsertMany` per-row restore: `kvs` sort + batch all-shard lock dropped, `relieve_wal_pressure` per-64 restored (both paths). `rollback_to_mark` unchanged. No data loss.
- [x] Test `axum_concurrency_stress`: 481 vs 480 flush flaky - assertion `flushes <= commits + workers`, rerun x3 PASS, full workspace green.
- [x] WAL A/B: ON 192k/164k/187k vs OFF 172k/185k - WAL not bottleneck, keep relieve ON. Earlier 97k was machine load.
- [x] Soak: 60s 20 rounds + 300s 98 rounds PASS, RSS 41MB, growth 0MB.
- [x] Perf: see verified perf entry above (Batch 130k, Sep 173k, Fast-users 91k, Sync 4794/sec, Async 70961/sec, range 130k-192k).
