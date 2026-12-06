---
title: Table-Backed Caching
description: Keep regular PostgreSQL tables synchronized with pg_flaro using Write-Around, Write-Through, and Write-Behind policies.
---

`pg_flaro` can act as a managed in-memory cache in front of **regular PostgreSQL tables**, where the regular table remains the source of truth. Attached tables map primary keys to Redis keys under a dedicated prefix (`<key_prefix><pk>`) as either a **Redis Hash** (1 column = 1 hash field) or a **JSON String**.

## Caching Policies

| Policy | SQL `INSERT` / `UPDATE` / `DELETE` | RESP Write (`SET` / `HSET` / `HDEL` / `DEL`) | RESP Read Miss (`GET` / `HGET*` / `EXISTS`) |
| --- | --- | --- | --- |
| **`write_around`** | Commits to PG table; invalidates cached key on `COMMIT`. | Rejected as read-only by default (`resp_writes = false`); if `resp_writes = true`, falls back to write-through. | **Read-Through**: single-flight SPI `SELECT` loads the row into memory and replies. |
| **`write_through`** | Commits to PG table; pushes row update/delete on `COMMIT` and waits for worker apply-ack (bounded by `pg_flaro.write_through_timeout_ms`). | Executes parameterized `INSERT ... ON CONFLICT DO UPDATE` / `DELETE` in a `synchronous_commit=on` transaction first, then updates memory and replies `OK` (or `-ERR` on constraint violation without mutating cache). | Optional Read-Through (`read_through = true` by default). |
| **`write_behind`** | Commits to PG table; pushes async update/delete to cache on `COMMIT`. | Updates memory and replies `OK` immediately; coalesces and flushes asynchronously to the regular table. Constraint/type failures are logged to `cache_store.write_behind_dlq` and evicted from cache. | Serves from memory (including pending write-behind updates) before falling back to Read-Through. |

## Transaction & Savepoint Safety

Attached tables install `AFTER INSERT OR UPDATE OR DELETE` and `AFTER TRUNCATE` triggers (`cache_store.sync_row_trigger()` and `cache_store.sync_truncate_trigger()`).

Triggers **never** mutate the in-memory cache directly:

- Changes are staged in backend-local memory using a subtransaction stack registered via `RegisterXactCallback` and `RegisterSubXactCallback`.
- `ROLLBACK` and `ROLLBACK TO SAVEPOINT` discard staged events—uncommitted data never leaks into Redis.
- On `COMMIT`, committed records are written to a PostgreSQL shared-memory ring buffer (`pg_flaro.sync_shmem_mb`) and the `pg_flaro` background worker is woken via `SetLatch`.
- If a bulk update exceeds the shared-memory ring buffer, `pg_flaro` automatically falls back to a namespace invalidation so SQL `COMMIT` never fails and stale entries never remain.
- Writes issued by the `pg_flaro` worker itself (RESP `write_through` / `write_behind`) are ignored by the trigger to prevent echo loops.

## SQL Management API

```sql
-- Write-Around (Hash): SQL commits invalidate cache; RESP misses read-through
SELECT flaro.attach_table(
    relation       => 'public.users'::regclass,
    key_prefix     => 'user:',
    policy         => 'write_around',
    value_format   => 'hash',
    pk_column      => 'id',
    cached_columns => NULL,            -- NULL = all non-dropped columns
    ttl_ms         => 300000,          -- optional default TTL in milliseconds
    read_through   => true,
    resp_writes    => false
);

-- Write-Through (JSON): bidirectional synchronous SQL <-> RESP sync
SELECT flaro.attach_table(
    'public.products'::regclass, 'prod:',
    policy => 'write_through', value_format => 'json', pk_column => 'id'
);

-- Write-Behind (Hash): fast RESP writes coalesced and flushed asynchronously to PG
SELECT flaro.attach_table(
    'public.profiles'::regclass, 'prof:',
    policy => 'write_behind', value_format => 'hash', pk_column => 'id'
);

-- Pre-warm cache from existing rows
SELECT flaro.warm_table('public.profiles'::regclass, max_rows => 100000);

-- Detach triggers, remove mapping, and invalidate cached namespace
SELECT flaro.detach_table('public.profiles'::regclass);
```

### Value Formats

- **`hash`**: Each non-`NULL` column is stored as a Redis Hash field (`HGET user:42 name`, `HGETALL user:42`). RESP writes use `HSET` / `HMSET` (upsert columns), `HDEL` (set non-PK columns to `NULL`), and `DEL` (delete row).
- **`json`**: Each row is stored as a JSON object String (`GET prod:10`). RESP writes use `SET prod:10 '{"title":"Widget","price":25}'` and `DEL prod:10`.

## Eviction & Dead-Letter Queue

- **Sampled LRU/LFU eviction:** Table-backed keys are never duplicated into `cache_store.entries`. When inserting a table-backed entry would exceed `pg_flaro.memory_mb`, `pg_flaro` samples clean table-backed keys and evicts the coldest entry (skipping keys with uncommitted `write_behind` mutations).
- **Write-Behind DLQ:** Inspect failed asynchronous writes in `cache_store.write_behind_dlq`:

```sql
SELECT id, mapping_id, encode(key, 'escape') AS key, op, payload, error_message, failed_at
FROM cache_store.write_behind_dlq
ORDER BY id DESC;
```

## Configuration

See [Configuration & Tuning](../configuration/) for `pg_flaro.sync_shmem_mb` (default `4` MiB, `Postmaster`) and `pg_flaro.write_through_timeout_ms` (default `5000` ms, `Userset`).
