# MITRDB — Reply template (copy-paste)

Use this when someone asks what MITRDB can / cannot do. All numbers are verified in ROADMAP.md Limits section.

## Max BYTES
- Inline: <= 2,048 bytes per field, <= 3,800 bytes per row — stays on B+Tree leaf page.
- SQL literal / inline row payload: up to 256 KiB + 1 byte (`MAX_OVERFLOW_PAYLOAD_BYTES`) via overflow page chains (CRC32C, WAL-logged). Above that -> `OUT_OF_SPACE`, nothing half-written.
- Streaming BLOB: up to 128 MiB by default (`DEFAULT_MAX_BLOB_BYTES`, per-server configurable) via `BlobWriter`/`BlobReader`, 64 KB chunks, flat RAM.
- Limit counts bytes, not characters (Hindi 3 bytes/char in UTF-8).

## Concurrent sessions
- Explicit transactions supported. DDL is NOT allowed inside a transaction.
- TCP: max 8 concurrent uploads per server, 1 per connection. Idle 30s, total 10 min (close + rollback + free pages).
- FK lock works inside one process only.

## Partial unique
- Supported (D2). Partial unique index: only rows matching the predicate are unique-checked.

## Composite max cols
- Composite index: at most 4 columns. Helps unique + leftmost-prefix equality only. No range / ORDER BY on prefix.

## Upsert
- Supported (D1): `ON CONFLICT (cols) DO UPDATE / DO NOTHING` + Table API `upsert()`.

## FK CASCADE
- FK: RESTRICT or ON DELETE CASCADE. Parent column must be PK of same type.
- Cascade delete is NOT atomic. FK / CHECK / DEFAULT enforced by Table/ORM API only — raw SQL writes on such tables are REFUSED.
- Pin-able release: git tag `v0.1.0` (Phase A/B/C/D done).

## WAL Async
Async: normal messages, max 10ms power-crash loss. Sync: payment/important, 0 loss.
## InsertMany
`insert_many_async` batch-500, per-row path, no `kvs` sort, `relieve_wal_pressure` per-64 restored (da7fdf8). Duplicate PK = whole batch rollback.
