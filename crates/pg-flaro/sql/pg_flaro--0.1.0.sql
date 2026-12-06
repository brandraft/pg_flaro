CREATE SCHEMA cache_store;
REVOKE ALL ON SCHEMA cache_store FROM PUBLIC;
CREATE TABLE cache_store.entries (
    key bytea NOT NULL,
    value bytea NOT NULL,
    expires_at_ms bigint,
    data_type smallint NOT NULL DEFAULT 0
);
-- Hash scans recheck the full bytea key and support keys larger than a B-tree
-- index tuple. The private writer serializes MERGE with a table write lock.
CREATE INDEX entries_key_hash_idx ON cache_store.entries USING hash (key);
CREATE TABLE cache_store.checkpoint (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    sequence bigint NOT NULL CHECK (sequence >= 0)
);
INSERT INTO cache_store.checkpoint VALUES (true, 0);

CREATE TABLE cache_store.table_mappings (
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
);

CREATE TABLE cache_store.write_behind_dlq (
    id bigserial PRIMARY KEY,
    mapping_id bigint NOT NULL,
    key bytea NOT NULL,
    op text NOT NULL,
    payload text,
    error_message text NOT NULL,
    failed_at timestamptz NOT NULL DEFAULT now()
);

REVOKE ALL ON ALL TABLES IN SCHEMA cache_store FROM PUBLIC;

CREATE FUNCTION cache_store.sync_row_trigger()
RETURNS trigger
LANGUAGE c
AS 'pg_flaro', 'pg_flaro_sync_row_trigger_wrapper';

CREATE FUNCTION cache_store.sync_truncate_trigger()
RETURNS trigger
LANGUAGE c
AS 'pg_flaro', 'pg_flaro_sync_truncate_trigger_wrapper';

CREATE SCHEMA IF NOT EXISTS flaro;

CREATE FUNCTION flaro.attach_table(
    relation regclass,
    key_prefix text,
    policy text DEFAULT 'write_around',
    value_format text DEFAULT 'hash',
    pk_column text DEFAULT 'id',
    cached_columns text[] DEFAULT NULL,
    ttl_ms bigint DEFAULT NULL,
    read_through boolean DEFAULT true,
    resp_writes boolean DEFAULT NULL
)
RETURNS bigint
LANGUAGE c
AS 'pg_flaro', 'pg_flaro_attach_table_wrapper';

CREATE FUNCTION flaro.detach_table(relation regclass)
RETURNS boolean
LANGUAGE c
AS 'pg_flaro', 'pg_flaro_detach_table_wrapper';

CREATE FUNCTION flaro.warm_table(
    relation regclass,
    max_rows bigint DEFAULT 100000
)
RETURNS bigint
LANGUAGE c
AS 'pg_flaro', 'pg_flaro_warm_table_wrapper';
