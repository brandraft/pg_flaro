---
title: Operations & Development
description: Lifecycle management, diagnostics, CloudNativePG validation, and local test suites for pg_flaro.
---

## Diagnostics & Monitoring

### `PGFLARO.STATS`

Returns JSON telemetry from the serving background worker:

- `accepted_sequence` and `committed_sequence`: track the ordinary persistence queue’s admitted and committed sequences (sequence numbers reset/reuse uncommitted values across crash recovery).
- `pending_bytes`: current queued mutation accounting footprint.
- Cumulative counters: `flushes`, `persisted_rows`, `native_rows` (tuple-hint updates vs. SQL `MERGE`), `prepare_us`, `sql_us`, `persist_total_us`, `max_flush_us`, `max_sql_us`, and `max_non_sql_us`. These reset on worker restart and report approximate concurrent snapshots rather than latency percentiles.

Mapped write-behind operations use a separate queue. To check a mapped write, query the attached relation and inspect `cache_store.write_behind_dlq` for failures. The ordinary queue sequence counters do not certify a mapped row’s commit.

### Journal Inspection

When running with `pg_flaro.journal = on`, inspect `cache_journal.state` in SQL to compare `materialized` and `committed` sequences and monitor the byte sizes of `cache_journal.segment0` and `cache_journal.segment1`. Because `PGFLARO.STATS.committed_sequence` measures journal durability, SQL queries against `cache_journal.entries` can lag committed RESP writes until the compactor catches up.

### Socket Diagnostics (`io-diagnostics`)

Building with `--features io-diagnostics` enables `PGFLARO.IOSTATS` and shutdown socket-call summaries. It is compiled out of standard and benchmark builds.

## Extension Lifecycle

- **Dropping or altering schema:** Disable `pg_flaro` in `shared_preload_libraries` and restart PostgreSQL before dropping the extension or modifying `cache_store.*` / `cache_journal.*` tables.
- **Upgrades:** Schema revisions currently require a fresh installation (`CREATE EXTENSION` on a clean database); in-place schema upgrades and downgrades after storing typed/field-expiry records are not implemented.
- **Worker role:** The background worker currently runs under the default bootstrap superuser role.

## CloudNativePG Operations

See [`deploy/cnpg/README.md`](https://github.com/justusepostgres/pg_flaro/blob/main/deploy/cnpg/README.md) for full details of the OCI ARM64 CNPG 1.30.1 planned-promotion test:

- PostgreSQL readiness (`Ready` condition) can precede the RESP listener opening while dataset restoration runs; configure client reconnect/backoff.
- Planned promotion requires replica replay (or synchronous replication in `sharded.yaml`) to avoid losing committed writes that had not reached the standby.
- Verify CNI enforcement when relying on Kubernetes `NetworkPolicy` to isolate port `6380`.

## Running Tests Locally

```sh
# Rust unit tests
cargo test --locked

# Isolated local PostgreSQL integration & recovery test (PG 17, 18, or 19; logs kept in .local/)
make integration PG_CONFIG=/path/to/postgresql/bin/pg_config

# After the debug build in make integration, test table triggers and mapped RESP writes
PG_CONFIG=/path/to/postgresql/bin/pg_config python3 scripts/table_sync_integration.py

# Differential suites against a local Redis 8.2.11 binary
PGRX_PG_CONFIG_PATH=/path/to/pg_config cargo build -p pg-flaro --locked --no-default-features --features pg17,journal-prototype
PGRX_PG_CONFIG_PATH=/path/to/pg_config python3 scripts/collections_integration.py --redis-server /path/to/redis-server
PGRX_PG_CONFIG_PATH=/path/to/pg_config python3 scripts/collections_integration.py --protocol 3 --journal --redis-server /path/to/redis-server
PGRX_PG_CONFIG_PATH=/path/to/pg_config python3 scripts/cluster_integration.py --journal
PGRX_PG_CONFIG_PATH=/path/to/pg_config python3 scripts/function_cluster_integration.py --protocol 3 --journal
```
