//! Table-backed caching abstractions: mapping router, IPC bridge between the
//! PostgreSQL background worker and the RESP network thread, and write ops.
use crate::engine::{Bytes, Entry};
use crate::value::{Collection, Hash, Value};
use polling::Poller;
use std::sync::{
    atomic::{AtomicU64, Ordering},
    mpsc, Arc, Mutex,
};

/// Build a Redis Hash `Entry` from `(field_name, field_value)` byte pairs.
pub fn build_hash_entry(fields: Vec<(Vec<u8>, Vec<u8>)>, expires_at_ms: Option<i64>) -> Entry {
    let mut hash = Hash::default();
    for (k, v) in fields {
        hash.insert(k.into(), v.into());
    }
    let value = Value::from_collection(Collection::Hash(hash))
        .unwrap_or_else(|_| Value::from_collection(Collection::Hash(Hash::default())).unwrap());
    Entry {
        value,
        expires_at_ms,
    }
}

/// Build a Redis String (JSON) `Entry` from raw JSON bytes.
pub fn build_json_entry(json: Vec<u8>, expires_at_ms: Option<i64>) -> Entry {
    Entry {
        value: Value::from(json),
        expires_at_ms,
    }
}

/// Encode `(column_name, optional_text_value)` pairs into a JSON object string.
/// Used by SQL triggers when pushing row tuples without an extra SPI round-trip.
pub fn encode_fields_to_json(fields: &[(String, Option<String>)]) -> Vec<u8> {
    let mut map = serde_json::Map::with_capacity(fields.len());
    for (k, v) in fields {
        let jv = match v {
            Some(s) => serde_json::Value::String(s.clone()),
            None => serde_json::Value::Null,
        };
        map.insert(k.clone(), jv);
    }
    serde_json::to_vec(&serde_json::Value::Object(map)).unwrap_or_else(|_| b"{}".to_vec())
}

/// Parse a JSON object byte slice into `(column_name, optional_text_value)` pairs
/// for SQL upsert parameter binding.
pub fn parse_json_object_fields(json: &[u8]) -> Result<Vec<(String, Option<String>)>, String> {
    let val: serde_json::Value =
        serde_json::from_slice(json).map_err(|e| format!("invalid JSON payload: {e}"))?;
    let Some(obj) = val.as_object() else {
        return Err("JSON payload for table-backed key must be a JSON object".into());
    };
    let mut out = Vec::with_capacity(obj.len());
    for (k, v) in obj {
        let text = match v {
            serde_json::Value::Null => None,
            serde_json::Value::String(s) => Some(s.clone()),
            serde_json::Value::Bool(b) => Some(b.to_string()),
            serde_json::Value::Number(n) => Some(n.to_string()),
            other => Some(other.to_string()),
        };
        out.push((k.clone(), text));
    }
    Ok(out)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Policy {
    WriteAround,
    WriteThrough,
    WriteBehind,
}

impl Policy {
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "write_around" => Some(Self::WriteAround),
            "write_through" => Some(Self::WriteThrough),
            "write_behind" => Some(Self::WriteBehind),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::WriteAround => "write_around",
            Self::WriteThrough => "write_through",
            Self::WriteBehind => "write_behind",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ValueFormat {
    Hash,
    Json,
}

impl ValueFormat {
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "hash" => Some(Self::Hash),
            "json" => Some(Self::Json),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Hash => "hash",
            Self::Json => "json",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableMapping {
    pub id: i64,
    pub table_oid: u32,
    pub schema_name: String,
    pub table_name: String,
    pub key_prefix: Vec<u8>,
    pub pk_column: String,
    pub cached_columns: Option<Vec<String>>,
    pub value_format: ValueFormat,
    pub policy: Policy,
    pub ttl_ms: Option<i64>,
    pub read_through: bool,
    pub resp_writes: bool,
}

impl TableMapping {
    pub fn make_key(&self, pk: &[u8]) -> Bytes {
        let mut buf = Vec::with_capacity(self.key_prefix.len() + pk.len());
        buf.extend_from_slice(&self.key_prefix);
        buf.extend_from_slice(pk);
        buf.into()
    }
}

/// Prefix router for table-backed keys. Prefixes are sorted longest-first so
/// lookups are deterministic and O(mappings).
#[derive(Clone, Debug, Default)]
pub struct TableRouter {
    mappings: Vec<TableMapping>,
}

impl TableRouter {
    pub fn new(mut mappings: Vec<TableMapping>) -> Self {
        mappings.sort_by(|a, b| {
            b.key_prefix
                .len()
                .cmp(&a.key_prefix.len())
                .then_with(|| a.key_prefix.cmp(&b.key_prefix))
        });
        Self { mappings }
    }

    pub fn is_empty(&self) -> bool {
        self.mappings.is_empty()
    }

    pub fn mappings(&self) -> &[TableMapping] {
        &self.mappings
    }

    pub fn match_key<'a>(&self, key: &'a [u8]) -> Option<(&TableMapping, &'a [u8])> {
        for mapping in &self.mappings {
            if let Some(pk) = key.strip_prefix(mapping.key_prefix.as_slice()) {
                if !pk.is_empty() {
                    return Some((mapping, pk));
                }
            }
        }
        None
    }

    pub fn get_by_id(&self, id: i64) -> Option<&TableMapping> {
        self.mappings.iter().find(|m| m.id == id)
    }

    /// Check whether a candidate prefix overlaps an existing mapping prefix.
    pub fn has_overlap(&self, prefix: &[u8]) -> bool {
        self.mappings.iter().any(|m| {
            m.key_prefix.starts_with(prefix) || prefix.starts_with(m.key_prefix.as_slice())
        })
    }
}

/// Operations issued from RESP clients targeting a regular PostgreSQL table.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TableWriteOp {
    /// Full JSON object payload (for `ValueFormat::Json` `SET`).
    UpsertJson(Vec<u8>),
    /// Partial or full field/value pairs (for `ValueFormat::Hash` `HSET`/`HMSET`).
    /// `None` value represents SQL `NULL` (e.g., `HDEL` sets columns to NULL).
    UpsertFields(Vec<(String, Option<String>)>),
    /// Delete the row by primary key (`DEL`/`UNLINK`).
    Delete,
}

/// Events pushed from the PostgreSQL worker (originating from SQL triggers or
/// management functions) into the RESP network thread.
#[derive(Clone, Debug)]
pub enum TableSyncEvent {
    ReloadMappings(Vec<TableMapping>),
    InvalidateKey {
        mapping_id: i64,
        key: Bytes,
        seq: u64,
    },
    InvalidateNamespace {
        mapping_id: i64,
        seq: u64,
    },
    UpsertKey {
        mapping_id: i64,
        key: Bytes,
        entry: Entry,
        seq: u64,
    },
    DeleteKey {
        mapping_id: i64,
        key: Bytes,
        seq: u64,
    },
    SyncMarker {
        seq: u64,
    },
}

/// Requests sent from the RESP network thread to the PostgreSQL worker thread.
#[derive(Clone, Debug)]
pub enum TableWorkerRequest {
    Load {
        req_id: u64,
        mapping_id: i64,
        key: Bytes,
        pk: Vec<u8>,
    },
    WriteThrough {
        req_id: u64,
        mapping_id: i64,
        key: Bytes,
        pk: Vec<u8>,
        op: TableWriteOp,
    },
    WriteBehind {
        mapping_id: i64,
        key: Bytes,
        pk: Vec<u8>,
        op: TableWriteOp,
    },
}

/// Responses sent from the PostgreSQL worker thread back to the RESP network thread.
#[derive(Clone, Debug)]
pub enum TableWorkerResponse {
    Loaded {
        req_id: u64,
        mapping_id: i64,
        key: Bytes,
        result: Result<Option<Entry>, String>,
    },
    WriteThroughDone {
        req_id: u64,
        mapping_id: i64,
        key: Bytes,
        result: Result<Option<Entry>, String>,
    },
    /// Emitted when a write-behind flush fails for a key so the cache can evict
    /// the diverged entry if desired.
    WriteBehindFailed {
        mapping_id: i64,
        key: Bytes,
    },
    /// Emitted when a write-behind flush commits cleanly for these keys so they
    /// are no longer marked dirty for LRU/LFU eviction.
    WriteBehindFlushed(Vec<Bytes>),
}

/// Network-thread side of the table-cache bridge.
pub struct NetworkBridge {
    pub initial_mappings: Vec<TableMapping>,
    pub sync_rx: mpsc::Receiver<TableSyncEvent>,
    pub resp_rx: mpsc::Receiver<TableWorkerResponse>,
    pub req_tx: mpsc::Sender<TableWorkerRequest>,
    pub applied_seq: Arc<AtomicU64>,
    poller_slot: Arc<Mutex<Option<Arc<Poller>>>>,
}

impl NetworkBridge {
    pub fn register_poller(&self, poller: Arc<Poller>) {
        *self.poller_slot.lock().expect("poller slot") = Some(poller);
    }

    pub fn advance_applied(&self, seq: u64) {
        self.applied_seq.fetch_max(seq, Ordering::Release);
    }
}

/// PostgreSQL worker-thread side of the table-cache bridge.
pub struct WorkerBridge {
    pub sync_tx: mpsc::Sender<TableSyncEvent>,
    pub resp_tx: mpsc::Sender<TableWorkerResponse>,
    pub req_rx: mpsc::Receiver<TableWorkerRequest>,
    pub applied_seq: Arc<AtomicU64>,
    poller_slot: Arc<Mutex<Option<Arc<Poller>>>>,
}

impl WorkerBridge {
    pub fn wake_network(&self) {
        if let Some(poller) = self.poller_slot.lock().expect("poller slot").as_ref() {
            let _ = poller.notify();
        }
    }

    pub fn send_sync(&self, event: TableSyncEvent) -> bool {
        let ok = self.sync_tx.send(event).is_ok();
        if ok {
            self.wake_network();
        }
        ok
    }

    pub fn send_response(&self, resp: TableWorkerResponse) -> bool {
        let ok = self.resp_tx.send(resp).is_ok();
        if ok {
            self.wake_network();
        }
        ok
    }

    pub fn applied_seq(&self) -> u64 {
        self.applied_seq.load(Ordering::Acquire)
    }
}

pub fn bridge(initial_mappings: Vec<TableMapping>) -> (NetworkBridge, WorkerBridge) {
    let (sync_tx, sync_rx) = mpsc::channel();
    let (resp_tx, resp_rx) = mpsc::channel();
    let (req_tx, req_rx) = mpsc::channel();
    let applied_seq = Arc::new(AtomicU64::new(0));
    let poller_slot = Arc::new(Mutex::new(None));
    (
        NetworkBridge {
            initial_mappings,
            sync_rx,
            resp_rx,
            req_tx,
            applied_seq: applied_seq.clone(),
            poller_slot: poller_slot.clone(),
        },
        WorkerBridge {
            sync_tx,
            resp_tx,
            req_rx,
            applied_seq,
            poller_slot,
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_mapping(id: i64, prefix: &str, policy: Policy) -> TableMapping {
        TableMapping {
            id,
            table_oid: id as u32,
            schema_name: "public".into(),
            table_name: format!("t{id}"),
            key_prefix: prefix.as_bytes().to_vec(),
            pk_column: "id".into(),
            cached_columns: None,
            value_format: ValueFormat::Hash,
            policy,
            ttl_ms: None,
            read_through: true,
            resp_writes: policy != Policy::WriteAround,
        }
    }

    #[test]
    fn router_matches_prefix_and_extracts_pk() {
        let router = TableRouter::new(vec![
            sample_mapping(1, "user:", Policy::WriteAround),
            sample_mapping(2, "order:", Policy::WriteThrough),
        ]);
        let (m, pk) = router.match_key(b"user:42").expect("match user");
        assert_eq!(m.id, 1);
        assert_eq!(pk, b"42");
        assert!(router.match_key(b"user:").is_none());
        assert!(router.match_key(b"other:1").is_none());
        assert!(router.has_overlap(b"user:profile:"));
        assert!(router.has_overlap(b"us"));
        assert!(!router.has_overlap(b"session:"));
    }
}
