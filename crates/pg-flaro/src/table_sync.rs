//! PostgreSQL SPI operations for table-backed caching:
//! - Schema management (`cache_store.table_mappings`, `cache_store.write_behind_dlq`)
//! - Loading mappings & resolving column types
//! - Read-Through row loader (Write-Around / optional Read-Through)
//! - Bidirectional Write-Through upserts/deletes
//! - Batched Write-Behind flush with per-row savepoint DLQ fallback
//! - SQL management functions (`pg_flaro.attach_table`, `detach_table`, `warm_table`)
use crate::shmem::{self, ShmemRecord};
use pg_flaro_core::{
    engine::Entry,
    now_ms,
    table_cache::{
        build_hash_entry, build_json_entry, parse_json_object_fields, Policy, TableMapping,
        TableSyncEvent, TableWriteOp, ValueFormat,
    },
};
use pgrx::{bgworkers::BackgroundWorker, prelude::*};
use std::collections::HashMap;

pub fn quote_ident(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}

pub fn ensure_schema() {
    Spi::run("SET LOCAL synchronous_commit=on").unwrap();
    Spi::run(
        "CREATE TABLE IF NOT EXISTS cache_store.table_mappings (
            id bigserial PRIMARY KEY,
            table_oid oid NOT NULL UNIQUE,
            key_prefix text NOT NULL UNIQUE CHECK (length(key_prefix) > 0),
            pk_column text NOT NULL CHECK (length(pk_column) > 0),
            cached_columns text[],
            value_format text NOT NULL CHECK (value_format IN ('hash', 'json')),
            policy text NOT NULL CHECK (policy IN ('write_around', 'write_through', 'write_behind')),
            ttl_ms bigint CHECK (ttl_ms IS NULL OR ttl_ms > 0),
            read_through boolean NOT NULL DEFAULT true,
            resp_writes boolean NOT NULL DEFAULT false,
            enabled boolean NOT NULL DEFAULT true
        )",
    )
    .expect("create cache_store.table_mappings");
    Spi::run(
        "CREATE TABLE IF NOT EXISTS cache_store.write_behind_dlq (
            id bigserial PRIMARY KEY,
            mapping_id bigint NOT NULL,
            key bytea NOT NULL,
            op text NOT NULL,
            payload text,
            error_message text NOT NULL,
            failed_at timestamptz NOT NULL DEFAULT now()
        )",
    )
    .expect("create cache_store.write_behind_dlq");
    Spi::run("REVOKE ALL ON cache_store.table_mappings FROM PUBLIC").unwrap();
    Spi::run("REVOKE ALL ON cache_store.write_behind_dlq FROM PUBLIC").unwrap();
}

/// Load all enabled mappings (only for tables that still exist in `pg_class`).
pub fn load_mappings() -> Vec<TableMapping> {
    BackgroundWorker::transaction(load_mappings_in_tx)
}

pub fn load_mappings_in_tx() -> Vec<TableMapping> {
    let mut out = Vec::new();
    let _ = Spi::connect(|client| {
        let rows = client.select(
            "SELECT m.id,
                    m.table_oid::bigint,
                    n.nspname::text,
                    c.relname::text,
                    m.key_prefix,
                    m.pk_column,
                    m.cached_columns,
                    m.value_format,
                    m.policy,
                    m.ttl_ms,
                    m.read_through,
                    m.resp_writes
               FROM cache_store.table_mappings m
               JOIN pg_catalog.pg_class c ON c.oid = m.table_oid
               JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
              WHERE m.enabled
              ORDER BY m.id",
            None,
            &[],
        );
        if let Ok(table) = rows {
            for row in table {
                let id = row.get::<i64>(1).unwrap().unwrap();
                let table_oid = row.get::<i64>(2).unwrap().unwrap() as u32;
                let schema_name = row.get::<String>(3).unwrap().unwrap();
                let table_name = row.get::<String>(4).unwrap().unwrap();
                let key_prefix = row.get::<String>(5).unwrap().unwrap().into_bytes();
                let pk_column = row.get::<String>(6).unwrap().unwrap();
                let cached_columns = row.get::<Vec<String>>(7).unwrap();
                let value_format = ValueFormat::parse(&row.get::<String>(8).unwrap().unwrap())
                    .expect("valid value_format");
                let policy =
                    Policy::parse(&row.get::<String>(9).unwrap().unwrap()).expect("valid policy");
                let ttl_ms = row.get::<i64>(10).unwrap();
                let read_through = row.get::<bool>(11).unwrap().unwrap();
                let resp_writes = row.get::<bool>(12).unwrap().unwrap();
                out.push(TableMapping {
                    id,
                    table_oid,
                    schema_name,
                    table_name,
                    key_prefix,
                    pk_column,
                    cached_columns,
                    value_format,
                    policy,
                    ttl_ms,
                    read_through,
                    resp_writes,
                });
            }
        }
        Ok::<_, spi::Error>(())
    });
    out
}

/// Look up `column_name -> pg_type` (via `format_type`) for a table OID inside a transaction.
fn column_types_in_tx(table_oid: u32) -> Result<HashMap<String, String>, String> {
    Spi::connect(|client| {
        let mut map = HashMap::new();
        let rows = client
            .select(
                "SELECT attname::text, format_type(atttypid, atttypmod)
                   FROM pg_catalog.pg_attribute
                  WHERE attrelid = $1::oid
                    AND attnum > 0
                    AND NOT attisdropped",
                None,
                &[pg_sys::Oid::from(table_oid).into()],
            )
            .map_err(|e| format!("metadata query failed: {e}"))?;
        for row in rows {
            let name = row.get::<String>(1).unwrap().unwrap();
            let ty = row.get::<String>(2).unwrap().unwrap();
            map.insert(name, ty);
        }
        Ok(map)
    })
}

fn select_columns_sql(mapping: &TableMapping) -> String {
    match &mapping.cached_columns {
        Some(cols) if !cols.is_empty() => cols
            .iter()
            .map(|c| quote_ident(c))
            .collect::<Vec<_>>()
            .join(", "),
        _ => "*".to_string(),
    }
}

fn expires_at(mapping: &TableMapping) -> Option<i64> {
    mapping.ttl_ms.map(|ttl| now_ms().saturating_add(ttl))
}

/// Convert a `ShmemRecord` drained from shared memory into a `TableSyncEvent`.
pub fn shmem_record_to_event(
    rec: ShmemRecord,
    mappings: &[TableMapping],
) -> Option<TableSyncEvent> {
    match rec {
        ShmemRecord::InvalidateKey {
            mapping_id,
            seq,
            key,
        } => Some(TableSyncEvent::InvalidateKey {
            mapping_id,
            key: key.into(),
            seq,
        }),
        ShmemRecord::InvalidateNamespace { mapping_id, seq } => {
            Some(TableSyncEvent::InvalidateNamespace { mapping_id, seq })
        }
        ShmemRecord::DeleteKey {
            mapping_id,
            seq,
            key,
        } => Some(TableSyncEvent::DeleteKey {
            mapping_id,
            key: key.into(),
            seq,
        }),
        ShmemRecord::UpsertJson {
            mapping_id,
            seq,
            key,
            value,
        } => {
            let ttl = mappings
                .iter()
                .find(|m| m.id == mapping_id)
                .and_then(expires_at);
            Some(TableSyncEvent::UpsertKey {
                mapping_id,
                key: key.into(),
                entry: build_json_entry(value, ttl),
                seq,
            })
        }
        ShmemRecord::UpsertHash {
            mapping_id,
            seq,
            key,
            fields,
        } => {
            let ttl = mappings
                .iter()
                .find(|m| m.id == mapping_id)
                .and_then(expires_at);
            Some(TableSyncEvent::UpsertKey {
                mapping_id,
                key: key.into(),
                entry: build_hash_entry(fields, ttl),
                seq,
            })
        }
        ShmemRecord::ReloadMappings { .. } => None,
    }
}

/// Execute a closure inside a PostgreSQL background-worker transaction,
/// catching PostgreSQL `ERROR`s safely and aborting the transaction cleanly
/// without crashing the background worker.
fn run_catchable_tx<T, F>(f: F) -> Result<T, String>
where
    F: FnOnce() -> Result<T, String> + std::panic::UnwindSafe + std::panic::RefUnwindSafe,
{
    PgTryBuilder::new(|| BackgroundWorker::transaction(f))
        .catch_others(|cause| {
            unsafe {
                if pg_sys::IsTransactionState() {
                    pg_sys::AbortCurrentTransaction();
                }
                pg_sys::FlushErrorState();
            }
            let msg = match cause {
                pgrx::pg_sys::panic::CaughtError::PostgresError(report) => {
                    report.message().to_string()
                }
                pgrx::pg_sys::panic::CaughtError::ErrorReport(report) => {
                    report.message().to_string()
                }
                pgrx::pg_sys::panic::CaughtError::RustPanic { ereport, .. } => {
                    ereport.message().to_string()
                }
            };
            Err(msg)
        })
        .execute()
}

/// Phase 2: Read-Through row loader executed on the PG worker thread.
pub fn load_row(mapping: &TableMapping, pk: &[u8]) -> Result<Option<Entry>, String> {
    let pk_str = std::str::from_utf8(pk)
        .map_err(|_| "primary key must be valid UTF-8".to_string())?
        .to_string();
    run_catchable_tx(std::panic::AssertUnwindSafe(|| {
        load_row_in_tx(mapping, &pk_str)
    }))
}

fn load_row_in_tx(mapping: &TableMapping, pk_str: &str) -> Result<Option<Entry>, String> {
    let col_types = column_types_in_tx(mapping.table_oid)?;
    let pk_type = col_types
        .get(&mapping.pk_column)
        .ok_or_else(|| format!("PK column '{}' not found", mapping.pk_column))?;
    let qualified = format!(
        "{}.{}",
        quote_ident(&mapping.schema_name),
        quote_ident(&mapping.table_name)
    );
    let cols = select_columns_sql(mapping);
    let pk_ident = quote_ident(&mapping.pk_column);
    let exp = expires_at(mapping);

    match mapping.value_format {
        ValueFormat::Json => {
            let sql = format!(
                "SELECT to_jsonb(t)::text FROM (SELECT {cols} FROM {qualified} WHERE {pk_ident} = ($1::text)::{pk_type} LIMIT 1) t"
            );
            let json_opt = Spi::get_one_with_args::<String>(&sql, &[pk_str.into()])
                .map_err(|e| format!("read-through query failed: {e}"))?;
            Ok(json_opt.map(|s| build_json_entry(s.into_bytes(), exp)))
        }
        ValueFormat::Hash => {
            let sql = format!(
                "SELECT j.key, j.value
                   FROM (SELECT {cols} FROM {qualified} WHERE {pk_ident} = ($1::text)::{pk_type} LIMIT 1) t
                   CROSS JOIN LATERAL jsonb_each_text(to_jsonb(t)) AS j(key, value)"
            );
            Spi::connect(|client| {
                let rows = client
                    .select(&sql, None, &[pk_str.into()])
                    .map_err(|e| format!("read-through hash query failed: {e}"))?;
                let mut found = false;
                let mut fields = Vec::new();
                for row in rows {
                    found = true;
                    let k = row.get::<String>(1).unwrap().unwrap();
                    if let Some(v) = row.get::<String>(2).unwrap() {
                        fields.push((k.into_bytes(), v.into_bytes()));
                    }
                }
                if !found {
                    Ok(None)
                } else {
                    Ok(Some(build_hash_entry(fields, exp)))
                }
            })
        }
    }
}

/// Phase 3: Synchronous Write-Through executed on the PG worker thread.
pub fn write_through_row(
    mapping: &TableMapping,
    pk: &[u8],
    op: &TableWriteOp,
) -> Result<Option<Entry>, String> {
    let pk_str = std::str::from_utf8(pk)
        .map_err(|_| "primary key must be valid UTF-8".to_string())?
        .to_string();
    run_catchable_tx(std::panic::AssertUnwindSafe(|| {
        Spi::run("SET LOCAL synchronous_commit=on")
            .map_err(|e| format!("synchronous_commit failed: {e}"))?;
        execute_write_op_in_tx(mapping, &pk_str, op, true)
    }))
}

/// Execute a single table upsert/delete inside an active transaction.
/// If `return_entry` is true, reloads/returns the canonical row after upsert.
fn execute_write_op_in_tx(
    mapping: &TableMapping,
    pk_str: &str,
    op: &TableWriteOp,
    return_entry: bool,
) -> Result<Option<Entry>, String> {
    let col_types = column_types_in_tx(mapping.table_oid)?;
    let pk_type = col_types
        .get(&mapping.pk_column)
        .ok_or_else(|| format!("PK column '{}' not found", mapping.pk_column))?
        .clone();
    let qualified = format!(
        "{}.{}",
        quote_ident(&mapping.schema_name),
        quote_ident(&mapping.table_name)
    );
    let pk_ident = quote_ident(&mapping.pk_column);

    match op {
        TableWriteOp::Delete => {
            let sql = format!("DELETE FROM {qualified} WHERE {pk_ident} = ($1::text)::{pk_type}");
            Spi::run_with_args(&sql, &[pk_str.into()])
                .map_err(|e| format!("DELETE failed: {e}"))?;
            Ok(None)
        }
        TableWriteOp::UpsertJson(json_bytes) => {
            let parsed = parse_json_object_fields(json_bytes)?;
            upsert_fields_in_tx(mapping, pk_str, &pk_type, &col_types, parsed, return_entry)
        }
        TableWriteOp::UpsertFields(fields) => {
            upsert_fields_in_tx(
                mapping,
                pk_str,
                &pk_type,
                &col_types,
                fields.clone(),
                return_entry,
            )
        }
    }
}

fn upsert_fields_in_tx(
    mapping: &TableMapping,
    pk_str: &str,
    pk_type: &str,
    col_types: &HashMap<String, String>,
    fields: Vec<(String, Option<String>)>,
    return_entry: bool,
) -> Result<Option<Entry>, String> {
    let qualified = format!(
        "{}.{}",
        quote_ident(&mapping.schema_name),
        quote_ident(&mapping.table_name)
    );
    let pk_ident = quote_ident(&mapping.pk_column);

    let mut cols: Vec<String> = Vec::new();
    let mut placeholders: Vec<String> = Vec::new();
    let mut updates: Vec<String> = Vec::new();
    let mut args: Vec<Option<String>> = Vec::new();

    // Always bind the PK from the Redis key as $1.
    cols.push(pk_ident.clone());
    placeholders.push(format!("($1::text)::{pk_type}"));
    args.push(Some(pk_str.to_string()));

    for (col_name, val_opt) in fields {
        if col_name == mapping.pk_column {
            continue;
        }
        let Some(col_type) = col_types.get(&col_name) else {
            return Err(format!(
                "unknown column '{col_name}' on table {}.{}",
                mapping.schema_name, mapping.table_name
            ));
        };
        let idx = args.len() + 1;
        let qcol = quote_ident(&col_name);
        cols.push(qcol.clone());
        placeholders.push(format!("(${idx}::text)::{col_type}"));
        updates.push(format!("{qcol} = EXCLUDED.{qcol}"));
        args.push(val_opt);
    }

    let conflict_clause = if updates.is_empty() {
        format!("ON CONFLICT ({pk_ident}) DO NOTHING")
    } else {
        format!(
            "ON CONFLICT ({pk_ident}) DO UPDATE SET {}",
            updates.join(", ")
        )
    };
    let sql = format!(
        "INSERT INTO {qualified} ({}) VALUES ({}) {conflict_clause}",
        cols.join(", "),
        placeholders.join(", ")
    );
    let datum_args: Vec<pgrx::datum::DatumWithOid<'_>> =
        args.iter().map(|a| a.as_deref().into()).collect();
    Spi::run_with_args(&sql, &datum_args).map_err(|e| format!("UPSERT failed: {e}"))?;

    if return_entry {
        load_row_in_tx(mapping, pk_str)
    } else {
        Ok(None)
    }
}

/// Phase 4: Batched Write-Behind flush with per-row savepoints and DLQ recording.
/// Returns `(mapping_id, key)` pairs for any items that failed SQL constraints.
pub fn flush_write_behind(
    items: &[(i64, Vec<u8>, Vec<u8>, TableWriteOp)],
    mappings: &[TableMapping],
) -> Vec<(i64, Vec<u8>)> {
    if items.is_empty() {
        return Vec::new();
    }
    let mut failed = Vec::new();
    for (mapping_id, key, pk, op) in items {
        let Some(mapping) = mappings.iter().find(|m| m.id == *mapping_id) else {
            continue;
        };
        let pk_str = match std::str::from_utf8(pk) {
            Ok(s) => s.to_string(),
            Err(_) => {
                record_dlq(*mapping_id, key, op, "invalid UTF-8 primary key");
                failed.push((*mapping_id, key.clone()));
                continue;
            }
        };
        let res = run_catchable_tx(std::panic::AssertUnwindSafe(|| {
            Spi::run("SET LOCAL synchronous_commit=on")
                .map_err(|e| format!("synchronous_commit failed: {e}"))?;
            execute_write_op_in_tx(mapping, &pk_str, op, false)
        }));
        if let Err(err) = res {
            record_dlq(*mapping_id, key, op, &err);
            failed.push((*mapping_id, key.clone()));
        }
    }
    failed
}

fn record_dlq(mapping_id: i64, key: &[u8], op: &TableWriteOp, err_msg: &str) {
    let (op_name, payload) = match op {
        TableWriteOp::Delete => ("delete", None),
        TableWriteOp::UpsertJson(b) => ("upsert_json", Some(String::from_utf8_lossy(b).into_owned())),
        TableWriteOp::UpsertFields(f) => ("upsert_fields", Some(format!("{f:?}"))),
    };
    let _ = run_catchable_tx(std::panic::AssertUnwindSafe(|| {
        Spi::run_with_args(
            "INSERT INTO cache_store.write_behind_dlq (mapping_id, key, op, payload, error_message)
             VALUES ($1, $2, $3, $4, $5)",
            &[
                mapping_id.into(),
                key.into(),
                op_name.into(),
                payload.as_deref().into(),
                err_msg.into(),
            ],
        )
        .map_err(|e| format!("DLQ insert failed: {e}"))
    }));
}

// ============================================================================
// SQL Management Functions
// ============================================================================

#[pg_extern]
fn pg_flaro_attach_table(
    relation: pg_sys::Oid,
    key_prefix: &str,
    policy: default!(&str, "'write_around'"),
    value_format: default!(&str, "'hash'"),
    pk_column: default!(&str, "'id'"),
    cached_columns: default!(Option<Vec<String>>, "NULL"),
    ttl_ms: default!(Option<i64>, "NULL"),
    read_through: default!(bool, "true"),
    resp_writes: default!(Option<bool>, "NULL"),
) -> i64 {
    let parsed_policy = Policy::parse(policy).unwrap_or_else(|| {
        pgrx::error!(
            "invalid policy '{}': expected 'write_around', 'write_through', or 'write_behind'",
            policy
        )
    });
    let _parsed_format = ValueFormat::parse(value_format).unwrap_or_else(|| {
        pgrx::error!(
            "invalid value_format '{}': expected 'hash' or 'json'",
            value_format
        )
    });
    if key_prefix.is_empty() {
        pgrx::error!("key_prefix must not be empty");
    }
    if let Some(ttl) = ttl_ms {
        if ttl <= 0 {
            pgrx::error!("ttl_ms must be > 0");
        }
    }
    let effective_resp_writes = resp_writes.unwrap_or(parsed_policy != Policy::WriteAround);

    // Check overlapping prefixes with existing mappings.
    let overlap = Spi::get_one_with_args::<bool>(
        "SELECT EXISTS(
            SELECT 1 FROM cache_store.table_mappings
             WHERE table_oid <> $1
               AND (key_prefix LIKE $2 || '%' OR $2 LIKE key_prefix || '%')
        )",
        &[relation.into(), key_prefix.into()],
    )
    .unwrap()
    .unwrap_or(false);
    if overlap {
        pgrx::error!(
            "key_prefix '{}' overlaps an existing pg_flaro table mapping",
            key_prefix
        );
    }

    // Verify table and PK column exist.
    let (schema_name, table_name) = Spi::connect(|client| {
        let row = client
            .select(
                "SELECT n.nspname::text, c.relname::text
                   FROM pg_catalog.pg_class c
                   JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                  WHERE c.oid = $1 AND c.relkind IN ('r', 'p')",
                Some(1),
                &[relation.into()],
            )
            .expect("lookup relation")
            .first();
        let schema = row.get::<String>(1).unwrap();
        let table = row.get::<String>(2).unwrap();
        (schema, table)
    });
    let (Some(schema_name), Some(table_name)) = (schema_name, table_name) else {
        pgrx::error!("relation OID {} is not a regular table", u32::from(relation));
    };

    let pk_exists = Spi::get_one_with_args::<bool>(
        "SELECT EXISTS(
            SELECT 1 FROM pg_catalog.pg_attribute
             WHERE attrelid = $1 AND attname = $2 AND attnum > 0 AND NOT attisdropped
        )",
        &[relation.into(), pk_column.into()],
    )
    .unwrap()
    .unwrap_or(false);
    if !pk_exists {
        pgrx::error!(
            "column '{}' does not exist on {}.{}",
            pk_column,
            schema_name,
            table_name
        );
    }

    let mapping_id = Spi::get_one_with_args::<i64>(
        "INSERT INTO cache_store.table_mappings
            (table_oid, key_prefix, pk_column, cached_columns, value_format, policy, ttl_ms, read_through, resp_writes, enabled)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, true)
         ON CONFLICT (table_oid) DO UPDATE SET
            key_prefix = EXCLUDED.key_prefix,
            pk_column = EXCLUDED.pk_column,
            cached_columns = EXCLUDED.cached_columns,
            value_format = EXCLUDED.value_format,
            policy = EXCLUDED.policy,
            ttl_ms = EXCLUDED.ttl_ms,
            read_through = EXCLUDED.read_through,
            resp_writes = EXCLUDED.resp_writes,
            enabled = true
         RETURNING id",
        &[
            relation.into(),
            key_prefix.into(),
            pk_column.into(),
            cached_columns.into(),
            value_format.into(),
            policy.into(),
            ttl_ms.into(),
            read_through.into(),
            effective_resp_writes.into(),
        ],
    )
    .expect("upsert table_mapping")
    .expect("mapping id");

    let qualified = format!("{}.{}", quote_ident(&schema_name), quote_ident(&table_name));
    Spi::run(&format!(
        "DROP TRIGGER IF EXISTS pg_flaro_sync_row_trg ON {qualified}"
    ))
    .expect("drop old row trigger");
    Spi::run(&format!(
        "CREATE TRIGGER pg_flaro_sync_row_trg
         AFTER INSERT OR UPDATE OR DELETE ON {qualified}
         FOR EACH ROW EXECUTE FUNCTION cache_store.sync_row_trigger()"
    ))
    .expect("create row trigger");

    Spi::run(&format!(
        "DROP TRIGGER IF EXISTS pg_flaro_sync_truncate_trg ON {qualified}"
    ))
    .expect("drop old truncate trigger");
    Spi::run(&format!(
        "CREATE TRIGGER pg_flaro_sync_truncate_trg
         AFTER TRUNCATE ON {qualified}
         FOR EACH STATEMENT EXECUTE FUNCTION cache_store.sync_truncate_trigger()"
    ))
    .expect("create truncate trigger");

    // Stage reload notification on commit via trigger module's commit hook.
    crate::trigger::stage_reload_on_commit();
    mapping_id
}

#[pg_extern]
fn pg_flaro_detach_table(relation: pg_sys::Oid) -> bool {
    let info = Spi::connect(|client| {
        let mut rows = client
            .select(
                "SELECT m.id, n.nspname::text, c.relname::text
                   FROM cache_store.table_mappings m
                   JOIN pg_catalog.pg_class c ON c.oid = m.table_oid
                   JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                  WHERE m.table_oid = $1",
                Some(1),
                &[relation.into()],
            )
            .expect("lookup mapping");
        if let Some(row) = rows.next() {
            Some((
                row.get::<i64>(1).unwrap().unwrap(),
                row.get::<String>(2).unwrap().unwrap(),
                row.get::<String>(3).unwrap().unwrap(),
            ))
        } else {
            None
        }
    });
    let Some((mapping_id, schema_name, table_name)) = info else {
        return false;
    };
    let qualified = format!("{}.{}", quote_ident(&schema_name), quote_ident(&table_name));
    Spi::run(&format!(
        "DROP TRIGGER IF EXISTS pg_flaro_sync_row_trg ON {qualified}"
    ))
    .expect("drop row trigger");
    Spi::run(&format!(
        "DROP TRIGGER IF EXISTS pg_flaro_sync_truncate_trg ON {qualified}"
    ))
    .expect("drop truncate trigger");
    Spi::run_with_args(
        "DELETE FROM cache_store.table_mappings WHERE id = $1",
        &[mapping_id.into()],
    )
    .expect("delete mapping");

    crate::trigger::stage_invalidate_namespace_and_reload_on_commit(mapping_id);
    true
}

#[pg_extern]
fn pg_flaro_warm_table(relation: pg_sys::Oid, max_rows: default!(i64, "100000")) -> i64 {
    let mapping = load_mappings_in_tx()
        .into_iter()
        .find(|m| m.table_oid == u32::from(relation))
        .unwrap_or_else(|| pgrx::error!("table OID {} is not attached to pg_flaro", u32::from(relation)));

    let qualified = format!(
        "{}.{}",
        quote_ident(&mapping.schema_name),
        quote_ident(&mapping.table_name)
    );
    let cols = select_columns_sql(&mapping);
    let pk_ident = quote_ident(&mapping.pk_column);
    let sql = format!(
        "SELECT ({pk_ident})::text, to_jsonb(t)::text
           FROM (SELECT {cols} FROM {qualified} LIMIT $1) t"
    );

    let mut records = Vec::new();
    Spi::connect(|client| {
        let rows = client
            .select(&sql, None, &[max_rows.into()])
            .expect("warm_table query");
        for row in rows {
            let Some(pk) = row.get::<String>(1).unwrap() else {
                continue;
            };
            let Some(json_text) = row.get::<String>(2).unwrap() else {
                continue;
            };
            let key = mapping.make_key(pk.as_bytes()).to_vec();
            match mapping.value_format {
                ValueFormat::Json => {
                    records.push(ShmemRecord::UpsertJson {
                        mapping_id: mapping.id,
                        seq: 0,
                        key,
                        value: json_text.into_bytes(),
                    });
                }
                ValueFormat::Hash => {
                    if let Ok(parsed) = parse_json_object_fields(json_text.as_bytes()) {
                        let fields = parsed
                            .into_iter()
                            .filter_map(|(k, v)| v.map(|val| (k.into_bytes(), val.into_bytes())))
                            .collect();
                        records.push(ShmemRecord::UpsertHash {
                            mapping_id: mapping.id,
                            seq: 0,
                            key,
                            fields,
                        });
                    }
                }
            }
        }
    });
    let count = records.len() as i64;
    if let Some(seq) = shmem::push_committed(records, &[mapping.id]) {
        shmem::wait_for_applied(seq, 5000);
    }
    count
}
