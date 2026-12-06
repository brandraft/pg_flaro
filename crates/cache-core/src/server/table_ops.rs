//! Network-thread runtime for table-backed caching:
//! - Applies SQL-originated `TableSyncEvent`s to `Engine` and advances `applied_seq`
//! - Intercepts RESP read misses for single-flight Read-Through (Write-Around)
//! - Intercepts RESP writes for synchronous Write-Through or async Write-Behind
use crate::{
    engine::{Bytes, Engine},
    protocol::Reply,
    table_cache::{
        build_hash_entry, build_json_entry, parse_json_object_fields, NetworkBridge, Policy,
        TableMapping, TableRouter, TableSyncEvent, TableWorkerRequest, TableWorkerResponse,
        TableWriteOp, ValueFormat,
    },
    value::{Collection, Value},
};
use std::collections::{HashMap, HashSet};

pub(crate) enum Intercept {
    /// Not a table-backed operation (or cache hit / post-load continuation):
    /// let the normal `Engine` command path handle it.
    PassThrough,
    /// Immediately reply to the client (e.g., read-only error, write-behind OK,
    /// or completed write-through reply).
    Reply(Reply),
    /// Park this client until the PG worker finishes the async load/write-through.
    Park,
}

struct PendingWrite {
    token: usize,
    success_reply: Reply,
}

pub(crate) struct TableRuntime {
    router: TableRouter,
    bridge: NetworkBridge,
    next_req_id: u64,
    /// Deduplicates concurrent read-through loads for the same `(mapping_id, pk)`.
    in_flight_loads: HashMap<(i64, Vec<u8>), (u64, Vec<usize>)>,
    /// Reverse lookup `req_id -> (mapping_id, pk)` when `Loaded` arrives.
    load_by_req: HashMap<u64, (i64, Vec<u8>)>,
    /// Clients whose load just completed (so re-dispatching the command doesn't
    /// re-trigger read-through on a non-existent row).
    completed_loads: HashMap<usize, Option<String>>,
    /// In-flight RESP write-through requests `req_id -> PendingWrite`.
    in_flight_writes: HashMap<u64, PendingWrite>,
    /// Completed write-through replies waiting for the unparked client to consume.
    completed_writes: HashMap<usize, Reply>,
    /// Keys with uncommitted write-behind mutations (protected from LRU/LFU eviction).
    dirty_write_behind: HashSet<Bytes>,
}

impl TableRuntime {
    pub(crate) fn new(bridge: NetworkBridge, poll: std::sync::Arc<polling::Poller>) -> Self {
        bridge.register_poller(poll);
        let router = TableRouter::new(bridge.initial_mappings.clone());
        Self {
            router,
            bridge,
            next_req_id: 1,
            in_flight_loads: HashMap::new(),
            load_by_req: HashMap::new(),
            completed_loads: HashMap::new(),
            in_flight_writes: HashMap::new(),
            completed_writes: HashMap::new(),
            dirty_write_behind: HashSet::new(),
        }
    }

    /// Clean up any parked state if a client disconnects mid-request.
    pub(crate) fn remove_client(&mut self, token: usize) {
        self.completed_loads.remove(&token);
        self.completed_writes.remove(&token);
        for (_, waiters) in self.in_flight_loads.values_mut() {
            waiters.retain(|&t| t != token);
        }
        self.in_flight_writes.retain(|_, pw| pw.token != token);
    }

    /// Drain all incoming SQL sync events and PG worker responses.
    /// Returns true if any client was unparked into `deferred`.
    pub(crate) fn drain_events(
        &mut self,
        engine: &mut Engine,
        now: i64,
        deferred: &mut HashSet<usize>,
    ) -> bool {
        let mut woke_any = false;
        let mut max_seq = 0u64;

        while let Ok(ev) = self.bridge.sync_rx.try_recv() {
            match ev {
                TableSyncEvent::ReloadMappings(mappings) => {
                    self.router = TableRouter::new(mappings);
                }
                TableSyncEvent::InvalidateKey { key, seq, .. } => {
                    engine.table_invalidate(&key);
                    self.dirty_write_behind.remove(&key);
                    max_seq = max_seq.max(seq);
                }
                TableSyncEvent::InvalidateNamespace { mapping_id, seq } => {
                    engine.table_invalidate_namespace(mapping_id);
                    max_seq = max_seq.max(seq);
                }
                TableSyncEvent::UpsertKey {
                    mapping_id,
                    key,
                    entry,
                    seq,
                } => {
                    engine.table_upsert(key, entry, mapping_id, now, &self.dirty_write_behind);
                    max_seq = max_seq.max(seq);
                }
                TableSyncEvent::DeleteKey { key, seq, .. } => {
                    engine.table_invalidate(&key);
                    self.dirty_write_behind.remove(&key);
                    max_seq = max_seq.max(seq);
                }
                TableSyncEvent::SyncMarker { seq } => {
                    max_seq = max_seq.max(seq);
                }
            }
        }
        if max_seq > 0 {
            self.bridge.advance_applied(max_seq);
        }

        while let Ok(resp) = self.bridge.resp_rx.try_recv() {
            match resp {
                TableWorkerResponse::Loaded {
                    req_id,
                    mapping_id,
                    key,
                    result,
                } => {
                    let err_msg = match result {
                        Ok(Some(entry)) => {
                            engine.table_upsert(
                                key,
                                entry,
                                mapping_id,
                                now,
                                &self.dirty_write_behind,
                            );
                            None
                        }
                        Ok(None) => None,
                        Err(e) => Some(e),
                    };
                    if let Some(load_key) = self.load_by_req.remove(&req_id) {
                        if let Some((_, waiters)) = self.in_flight_loads.remove(&load_key) {
                            for tok in waiters {
                                self.completed_loads.insert(tok, err_msg.clone());
                                deferred.insert(tok);
                                woke_any = true;
                            }
                        }
                    }
                }
                TableWorkerResponse::WriteThroughDone {
                    req_id,
                    mapping_id,
                    key,
                    result,
                } => {
                    if let Some(pw) = self.in_flight_writes.remove(&req_id) {
                        let reply = match result {
                            Ok(Some(entry)) => {
                                engine.table_upsert(
                                    key,
                                    entry,
                                    mapping_id,
                                    now,
                                    &self.dirty_write_behind,
                                );
                                pw.success_reply
                            }
                            Ok(None) => {
                                engine.table_invalidate(&key);
                                pw.success_reply
                            }
                            Err(msg) => Reply::OwnedError(format!("ERR {msg}")),
                        };
                        self.completed_writes.insert(pw.token, reply);
                        deferred.insert(pw.token);
                        woke_any = true;
                    }
                }
                TableWorkerResponse::WriteBehindFailed { key, .. } => {
                    self.dirty_write_behind.remove(&key);
                    engine.table_invalidate(&key);
                }
                TableWorkerResponse::WriteBehindFlushed(keys) => {
                    for key in keys {
                        self.dirty_write_behind.remove(&key);
                    }
                }
            }
        }
        woke_any
    }

    /// Inspect an incoming RESP command before normal `Engine` dispatch.
    pub(crate) fn intercept(
        &mut self,
        token: usize,
        args: &[&[u8]],
        engine: &mut Engine,
        now: i64,
    ) -> Intercept {
        // 1. If this client was parked for a Write-Through that just finished, deliver reply.
        if let Some(reply) = self.completed_writes.remove(&token) {
            return Intercept::Reply(reply);
        }
        // 2. If this client was parked for a Read-Through that just finished, either return
        //    the SQL error or let normal Engine dispatch serve the now-populated cache (or nil).
        if let Some(err_opt) = self.completed_loads.remove(&token) {
            if let Some(err) = err_opt {
                return Intercept::Reply(Reply::OwnedError(format!("ERR {err}")));
            }
            return Intercept::PassThrough;
        }
        if self.router.is_empty() || args.len() < 2 {
            return Intercept::PassThrough;
        }

        let cmd = args[0];
        let key = args[1];
        let Some((mapping, pk)) = self.router.match_key(key) else {
            return Intercept::PassThrough;
        };
        let mapping = mapping.clone();
        let pk_vec = pk.to_vec();

        // 3. Read-Through on cache miss.
        if is_read_through_cmd(cmd, args.len()) {
            if engine.get(key, now).is_some() || !mapping.read_through {
                return Intercept::PassThrough;
            }
            let load_key = (mapping.id, pk_vec.clone());
            if let Some((_, waiters)) = self.in_flight_loads.get_mut(&load_key) {
                if !waiters.contains(&token) {
                    waiters.push(token);
                }
                return Intercept::Park;
            }
            let req_id = self.next_req_id;
            self.next_req_id += 1;
            self.in_flight_loads.insert(load_key.clone(), (req_id, vec![token]));
            self.load_by_req.insert(req_id, load_key);
            if self
                .bridge
                .req_tx
                .send(TableWorkerRequest::Load {
                    req_id,
                    mapping_id: mapping.id,
                    key: Bytes::from(key),
                    pk: pk_vec,
                })
                .is_err()
            {
                self.in_flight_loads.remove(&(mapping.id, pk.to_vec()));
                self.load_by_req.remove(&req_id);
                return Intercept::Reply(Reply::Error("ERR table-sync worker unavailable"));
            }
            return Intercept::Park;
        }

        // 4. Write commands on mapped keys.
        if !is_table_write_cmd(cmd) {
            return Intercept::PassThrough;
        }
        if !mapping.resp_writes && mapping.policy == Policy::WriteAround {
            return Intercept::Reply(Reply::Error(
                "ERR key is read-only (table policy is write_around)",
            ));
        }

        let (op, success_reply) = match parse_write_op(cmd, args, &mapping) {
            Ok(pair) => pair,
            Err(reply) => return Intercept::Reply(reply),
        };

        match mapping.policy {
            Policy::WriteThrough | Policy::WriteAround => {
                let req_id = self.next_req_id;
                self.next_req_id += 1;
                self.in_flight_writes.insert(
                    req_id,
                    PendingWrite {
                        token,
                        success_reply,
                    },
                );
                if self
                    .bridge
                    .req_tx
                    .send(TableWorkerRequest::WriteThrough {
                        req_id,
                        mapping_id: mapping.id,
                        key: Bytes::from(key),
                        pk: pk_vec,
                        op,
                    })
                    .is_err()
                {
                    self.in_flight_writes.remove(&req_id);
                    return Intercept::Reply(Reply::Error("ERR table-sync worker unavailable"));
                }
                Intercept::Park
            }
            Policy::WriteBehind => {
                let key_bytes: Bytes = Bytes::from(key);
                let exp = mapping.ttl_ms.map(|ttl| now.saturating_add(ttl));
                match &op {
                    TableWriteOp::Delete => {
                        engine.table_invalidate(key);
                    }
                    TableWriteOp::UpsertJson(json_bytes) => {
                        let entry = build_json_entry(json_bytes.clone(), exp);
                        if !engine.table_upsert(
                            key_bytes.clone(),
                            entry,
                            mapping.id,
                            now,
                            &self.dirty_write_behind,
                        ) {
                            return Intercept::Reply(Reply::Error(
                                "OOM command not allowed when used memory > 'maxmemory'",
                            ));
                        }
                    }
                    TableWriteOp::UpsertFields(fields) => {
                        let merged = merge_hash_entry(engine.get(key, now), &mapping, &pk_vec, fields, exp);
                        if !engine.table_upsert(
                            key_bytes.clone(),
                            merged,
                            mapping.id,
                            now,
                            &self.dirty_write_behind,
                        ) {
                            return Intercept::Reply(Reply::Error(
                                "OOM command not allowed when used memory > 'maxmemory'",
                            ));
                        }
                    }
                }
                self.dirty_write_behind.insert(key_bytes.clone());
                if self
                    .bridge
                    .req_tx
                    .send(TableWorkerRequest::WriteBehind {
                        mapping_id: mapping.id,
                        key: key_bytes,
                        pk: pk_vec,
                        op,
                    })
                    .is_err()
                {
                    return Intercept::Reply(Reply::Error("ERR table-sync worker unavailable"));
                }
                Intercept::Reply(success_reply)
            }
        }
    }
}

fn is_read_through_cmd(cmd: &[u8], argc: usize) -> bool {
    (cmd.eq_ignore_ascii_case(b"GET") && argc == 2)
        || (cmd.eq_ignore_ascii_case(b"HGET") && argc == 3)
        || (cmd.eq_ignore_ascii_case(b"HGETALL") && argc == 2)
        || (cmd.eq_ignore_ascii_case(b"HMGET") && argc >= 3)
        || (cmd.eq_ignore_ascii_case(b"HEXISTS") && argc == 3)
        || (cmd.eq_ignore_ascii_case(b"HLEN") && argc == 2)
        || (cmd.eq_ignore_ascii_case(b"HKEYS") && argc == 2)
        || (cmd.eq_ignore_ascii_case(b"HVALS") && argc == 2)
        || (cmd.eq_ignore_ascii_case(b"EXISTS") && argc == 2)
}

fn is_table_write_cmd(cmd: &[u8]) -> bool {
    cmd.eq_ignore_ascii_case(b"SET")
        || cmd.eq_ignore_ascii_case(b"HSET")
        || cmd.eq_ignore_ascii_case(b"HMSET")
        || cmd.eq_ignore_ascii_case(b"HDEL")
        || cmd.eq_ignore_ascii_case(b"DEL")
        || cmd.eq_ignore_ascii_case(b"UNLINK")
}

fn parse_write_op(
    cmd: &[u8],
    args: &[&[u8]],
    mapping: &TableMapping,
) -> Result<(TableWriteOp, Reply), Reply> {
    if cmd.eq_ignore_ascii_case(b"DEL") || cmd.eq_ignore_ascii_case(b"UNLINK") {
        if args.len() != 2 {
            return Err(Reply::Error(
                "ERR multi-key DEL/UNLINK is not supported on table-backed keys",
            ));
        }
        return Ok((TableWriteOp::Delete, Reply::Integer(1)));
    }
    if cmd.eq_ignore_ascii_case(b"SET") {
        if args.len() < 3 {
            return Err(Reply::Error("ERR wrong number of arguments for 'set' command"));
        }
        if mapping.value_format != ValueFormat::Json {
            return Err(Reply::Error(
                "WRONGTYPE table mapping uses 'hash' format; use HSET/HMSET",
            ));
        }
        // Validate JSON object upfront before queuing.
        parse_json_object_fields(args[2]).map_err(|e| Reply::OwnedError(format!("ERR {e}")))?;
        return Ok((TableWriteOp::UpsertJson(args[2].to_vec()), Reply::Simple("OK")));
    }
    if cmd.eq_ignore_ascii_case(b"HSET") || cmd.eq_ignore_ascii_case(b"HMSET") {
        if args.len() < 4 || (args.len() - 2) % 2 != 0 {
            return Err(Reply::Error(
                "ERR wrong number of arguments for 'hset' command",
            ));
        }
        if mapping.value_format != ValueFormat::Hash {
            return Err(Reply::Error(
                "WRONGTYPE table mapping uses 'json' format; use SET",
            ));
        }
        let mut fields = Vec::with_capacity((args.len() - 2) / 2);
        let mut idx = 2;
        while idx < args.len() {
            let f = std::str::from_utf8(args[idx])
                .map_err(|_| Reply::Error("ERR field name must be valid UTF-8"))?
                .to_string();
            let v = std::str::from_utf8(args[idx + 1])
                .map_err(|_| Reply::Error("ERR field value must be valid UTF-8"))?
                .to_string();
            fields.push((f, Some(v)));
            idx += 2;
        }
        let count = fields.len() as i64;
        let reply = if cmd.eq_ignore_ascii_case(b"HMSET") {
            Reply::Simple("OK")
        } else {
            Reply::Integer(count)
        };
        return Ok((TableWriteOp::UpsertFields(fields), reply));
    }
    if cmd.eq_ignore_ascii_case(b"HDEL") {
        if args.len() < 3 {
            return Err(Reply::Error(
                "ERR wrong number of arguments for 'hdel' command",
            ));
        }
        if mapping.value_format != ValueFormat::Hash {
            return Err(Reply::Error(
                "WRONGTYPE table mapping uses 'json' format",
            ));
        }
        let mut fields = Vec::with_capacity(args.len() - 2);
        for &arg in &args[2..] {
            let f = std::str::from_utf8(arg)
                .map_err(|_| Reply::Error("ERR field name must be valid UTF-8"))?
                .to_string();
            if f == mapping.pk_column {
                return Err(Reply::Error("ERR cannot HDEL primary key column"));
            }
            fields.push((f, None));
        }
        let count = fields.len() as i64;
        return Ok((TableWriteOp::UpsertFields(fields), Reply::Integer(count)));
    }
    Err(Reply::Error("ERR unsupported write command on table-backed key"))
}

fn merge_hash_entry(
    existing: Option<&crate::engine::Entry>,
    mapping: &TableMapping,
    pk: &[u8],
    updates: &[(String, Option<String>)],
    expires_at_ms: Option<i64>,
) -> crate::engine::Entry {
    let mut map: HashMap<Vec<u8>, Vec<u8>> = HashMap::new();
    if let Some(entry) = existing {
        if let Value::Collection { data, .. } = &entry.value {
            if let Collection::Hash(h) = data.as_ref() {
                for (k, v) in h.iter() {
                    map.insert(k.to_vec(), v.to_vec());
                }
            }
        }
    }
    // Ensure PK column is present in the hash.
    map.insert(mapping.pk_column.as_bytes().to_vec(), pk.to_vec());
    for (col, val) in updates {
        match val {
            Some(v) => {
                map.insert(col.as_bytes().to_vec(), v.as_bytes().to_vec());
            }
            None => {
                map.remove(col.as_bytes());
            }
        }
    }
    build_hash_entry(map.into_iter().collect(), expires_at_ms)
}
