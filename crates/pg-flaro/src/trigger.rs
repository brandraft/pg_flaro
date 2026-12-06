//! Transaction-safe PostgreSQL triggers for table-backed caching.
//!
//! Row/truncate triggers stage events in backend-local memory using a
//! subtransaction stack. Events are only pushed to shared memory on
//! `XACT_EVENT_COMMIT`, guaranteeing that rolled-back transactions and
//! aborted `SAVEPOINT`s never pollute the in-memory cache.
use crate::shmem::{self, ShmemRecord};
use pg_flaro_core::table_cache::{encode_fields_to_json, Policy, TableMapping, ValueFormat};
use pgrx::prelude::*;
use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::ffi::CStr;

#[derive(Clone, Debug)]
struct StagedItem {
    record: ShmemRecord,
    mapping_id: Option<i64>,
    wait_ack: bool,
}

struct BackendSyncState {
    callbacks_registered: bool,
    cached_epoch: u64,
    mappings_by_oid: HashMap<u32, TableMapping>,
    mappings_loaded: bool,
    /// Stack of frames: index 0 is top-level transaction; each nested
    /// SAVEPOINT pushes a new frame.
    frames: Vec<Vec<StagedItem>>,
}

impl Default for BackendSyncState {
    fn default() -> Self {
        Self {
            callbacks_registered: false,
            cached_epoch: 0,
            mappings_by_oid: HashMap::new(),
            mappings_loaded: false,
            frames: vec![Vec::new()],
        }
    }
}

thread_local! {
    static STATE: RefCell<BackendSyncState> = RefCell::new(BackendSyncState::default());
}

fn ensure_callbacks_registered() {
    STATE.with(|cell| {
        let mut st = cell.borrow_mut();
        if !st.callbacks_registered {
            unsafe {
                pg_sys::RegisterXactCallback(Some(xact_callback), std::ptr::null_mut());
                pg_sys::RegisterSubXactCallback(Some(subxact_callback), std::ptr::null_mut());
            }
            st.callbacks_registered = true;
        }
        if st.frames.is_empty() {
            st.frames.push(Vec::new());
        }
    });
}

unsafe extern "C-unwind" fn xact_callback(
    event: pg_sys::XactEvent::Type,
    _arg: *mut std::ffi::c_void,
) {
    match event {
        pg_sys::XactEvent::XACT_EVENT_COMMIT => {
            let (records, affected, wait_ack) = STATE.with(|cell| {
                let mut st = cell.borrow_mut();
                let mut records = Vec::new();
                let mut affected = HashSet::new();
                let mut wait_ack = false;
                for frame in st.frames.drain(..) {
                    for item in frame {
                        if let Some(mid) = item.mapping_id {
                            affected.insert(mid);
                        }
                        wait_ack |= item.wait_ack;
                        records.push(item.record);
                    }
                }
                st.frames.push(Vec::new());
                let affected_vec: Vec<i64> = affected.into_iter().collect();
                (records, affected_vec, wait_ack)
            });
            if !records.is_empty() {
                if let Some(seq) = shmem::push_committed(records, &affected) {
                    if wait_ack {
                        let timeout = crate::WRITE_THROUGH_TIMEOUT_MS.get() as i64;
                        shmem::wait_for_applied(seq, timeout);
                    }
                }
            }
        }
        pg_sys::XactEvent::XACT_EVENT_ABORT => {
            STATE.with(|cell| {
                let mut st = cell.borrow_mut();
                st.frames.clear();
                st.frames.push(Vec::new());
            });
        }
        _ => {}
    }
}

unsafe extern "C-unwind" fn subxact_callback(
    event: pg_sys::SubXactEvent::Type,
    _my_subid: pg_sys::SubTransactionId,
    _parent_subid: pg_sys::SubTransactionId,
    _arg: *mut std::ffi::c_void,
) {
    STATE.with(|cell| {
        let mut st = cell.borrow_mut();
        match event {
            pg_sys::SubXactEvent::SUBXACT_EVENT_START_SUB => {
                st.frames.push(Vec::new());
            }
            pg_sys::SubXactEvent::SUBXACT_EVENT_COMMIT_SUB => {
                if st.frames.len() > 1 {
                    let top = st.frames.pop().unwrap_or_default();
                    if let Some(parent) = st.frames.last_mut() {
                        parent.extend(top);
                    }
                }
            }
            pg_sys::SubXactEvent::SUBXACT_EVENT_ABORT_SUB => {
                if st.frames.len() > 1 {
                    st.frames.pop();
                } else if let Some(base) = st.frames.first_mut() {
                    base.clear();
                }
            }
            _ => {}
        }
    });
}

fn push_staged(item: StagedItem) {
    ensure_callbacks_registered();
    STATE.with(|cell| {
        let mut st = cell.borrow_mut();
        if st.frames.is_empty() {
            st.frames.push(Vec::new());
        }
        st.frames.last_mut().unwrap().push(item);
    });
}

pub fn stage_reload_on_commit() {
    // Also invalidate this backend's local mapping cache.
    STATE.with(|cell| {
        cell.borrow_mut().mappings_loaded = false;
    });
    push_staged(StagedItem {
        record: ShmemRecord::ReloadMappings { seq: 0 },
        mapping_id: None,
        wait_ack: true,
    });
}

pub fn stage_invalidate_namespace_and_reload_on_commit(mapping_id: i64) {
    STATE.with(|cell| {
        cell.borrow_mut().mappings_loaded = false;
    });
    push_staged(StagedItem {
        record: ShmemRecord::InvalidateNamespace { mapping_id, seq: 0 },
        mapping_id: Some(mapping_id),
        wait_ack: true,
    });
    push_staged(StagedItem {
        record: ShmemRecord::ReloadMappings { seq: 0 },
        mapping_id: None,
        wait_ack: true,
    });
}

fn lookup_mapping_for_oid(oid: u32) -> Option<TableMapping> {
    let current_epoch = shmem::reload_epoch();
    let cached = STATE.with(|cell| {
        let st = cell.borrow();
        if st.mappings_loaded && st.cached_epoch == current_epoch {
            Some(st.mappings_by_oid.get(&oid).cloned())
        } else {
            None
        }
    });
    if let Some(found) = cached {
        return found;
    }
    let loaded = crate::table_sync::load_mappings_in_tx();
    let mut map = HashMap::with_capacity(loaded.len());
    for m in loaded {
        map.insert(m.table_oid, m);
    }
    let result = map.get(&oid).cloned();
    STATE.with(|cell| {
        let mut st = cell.borrow_mut();
        st.mappings_by_oid = map;
        st.cached_epoch = current_epoch;
        st.mappings_loaded = true;
    });
    result
}

/// Read `(column_name, Option<String>)` for all non-dropped columns in `tuple`.
unsafe fn extract_tuple_fields(
    tuple: pg_sys::HeapTuple,
    tupdesc: pg_sys::TupleDesc,
    allowed_cols: Option<&[String]>,
) -> (Option<String>, Vec<(String, Option<String>)>, HashMap<String, String>) {
    let natts = (*tupdesc).natts as i32;
    let mut ordered = Vec::new();
    let mut by_name = HashMap::new();
    for attnum in 1..=natts {
        let attr = (*tupdesc).attrs.as_ptr().offset((attnum - 1) as isize);
        if (*attr).attisdropped {
            continue;
        }
        let name = CStr::from_ptr((*attr).attname.data.as_ptr())
            .to_string_lossy()
            .into_owned();
        let raw_val = pg_sys::SPI_getvalue(tuple, tupdesc, attnum);
        let val = if raw_val.is_null() {
            None
        } else {
            let s = CStr::from_ptr(raw_val).to_string_lossy().into_owned();
            pg_sys::pfree(raw_val as *mut std::ffi::c_void);
            Some(s)
        };
        if let Some(ref v) = val {
            by_name.insert(name.clone(), v.clone());
        }
        let include = match allowed_cols {
            Some(cols) => cols.iter().any(|c| c == &name),
            None => true,
        };
        if include {
            ordered.push((name, val));
        }
    }
    (None, ordered, by_name)
}

unsafe fn extract_pk_only(
    tuple: pg_sys::HeapTuple,
    tupdesc: pg_sys::TupleDesc,
    pk_column: &str,
) -> Option<String> {
    let natts = (*tupdesc).natts as i32;
    for attnum in 1..=natts {
        let attr = (*tupdesc).attrs.as_ptr().offset((attnum - 1) as isize);
        if (*attr).attisdropped {
            continue;
        }
        let name = CStr::from_ptr((*attr).attname.data.as_ptr()).to_string_lossy();
        if name == pk_column {
            let raw_val = pg_sys::SPI_getvalue(tuple, tupdesc, attnum);
            if raw_val.is_null() {
                return None;
            }
            let s = CStr::from_ptr(raw_val).to_string_lossy().into_owned();
            pg_sys::pfree(raw_val as *mut std::ffi::c_void);
            return Some(s);
        }
    }
    None
}

#[pg_trigger]
fn pg_flaro_sync_row_trigger<'a>(
    trigger: &'a PgTrigger<'a>,
) -> Result<Option<PgHeapTuple<'a, AllocatedByPostgres>>, pgrx::trigger_support::PgTriggerError> {
    // Loop prevention: ignore SQL writes issued by the pg_flaro worker itself.
    if shmem::is_worker_backend() {
        return Ok(None);
    }
    let rel_oid = u32::from(trigger.relation()?.oid());
    let Some(mapping) = lookup_mapping_for_oid(rel_oid) else {
        return Ok(None);
    };

    let trig_data = trigger.trigger_data();
    let tupdesc = unsafe { (*(*trig_data).tg_relation).rd_att };
    let old_tuple = (*trig_data).tg_trigtuple;
    let new_tuple = (*trig_data).tg_newtuple;
    let op = trigger.op()?;
    let is_insert = matches!(op, PgTriggerOperation::Insert);
    let is_update = matches!(op, PgTriggerOperation::Update);
    let is_delete = matches!(op, PgTriggerOperation::Delete);
    let wait_ack = mapping.policy == Policy::WriteThrough;

    unsafe {
        if is_delete {
            if let Some(pk) = extract_pk_only(old_tuple, tupdesc, &mapping.pk_column) {
                let key = mapping.make_key(pk.as_bytes()).to_vec();
                let record = match mapping.policy {
                    Policy::WriteAround => ShmemRecord::InvalidateKey {
                        mapping_id: mapping.id,
                        seq: 0,
                        key,
                    },
                    Policy::WriteThrough | Policy::WriteBehind => ShmemRecord::DeleteKey {
                        mapping_id: mapping.id,
                        seq: 0,
                        key,
                    },
                };
                push_staged(StagedItem {
                    record,
                    mapping_id: Some(mapping.id),
                    wait_ack,
                });
            }
            return Ok(None);
        }

        let target_tuple = if is_update { new_tuple } else { old_tuple };
        // If UPDATE changed the PK column, remove the old key too.
        if is_update {
            let old_pk = extract_pk_only(old_tuple, tupdesc, &mapping.pk_column);
            let new_pk = extract_pk_only(new_tuple, tupdesc, &mapping.pk_column);
            if let (Some(opk), Some(npk)) = (old_pk, new_pk) {
                if opk != npk {
                    let old_key = mapping.make_key(opk.as_bytes()).to_vec();
                    push_staged(StagedItem {
                        record: ShmemRecord::DeleteKey {
                            mapping_id: mapping.id,
                            seq: 0,
                            key: old_key,
                        },
                        mapping_id: Some(mapping.id),
                        wait_ack,
                    });
                }
            }
        }

        match mapping.policy {
            Policy::WriteAround => {
                if is_update || is_insert {
                    if let Some(pk) = extract_pk_only(target_tuple, tupdesc, &mapping.pk_column) {
                        let key = mapping.make_key(pk.as_bytes()).to_vec();
                        push_staged(StagedItem {
                            record: ShmemRecord::InvalidateKey {
                                mapping_id: mapping.id,
                                seq: 0,
                                key,
                            },
                            mapping_id: Some(mapping.id),
                            wait_ack: false,
                        });
                    }
                }
            }
            Policy::WriteThrough | Policy::WriteBehind => {
                let (_, ordered, by_name) = extract_tuple_fields(
                    target_tuple,
                    tupdesc,
                    mapping.cached_columns.as_deref(),
                );
                let Some(pk) = by_name.get(&mapping.pk_column) else {
                    return Ok(None);
                };
                let key = mapping.make_key(pk.as_bytes()).to_vec();
                let record = match mapping.value_format {
                    ValueFormat::Json => {
                        let value = encode_fields_to_json(&ordered);
                        ShmemRecord::UpsertJson {
                            mapping_id: mapping.id,
                            seq: 0,
                            key,
                            value,
                        }
                    }
                    ValueFormat::Hash => {
                        let fields = ordered
                            .into_iter()
                            .filter_map(|(k, v)| v.map(|val| (k.into_bytes(), val.into_bytes())))
                            .collect();
                        ShmemRecord::UpsertHash {
                            mapping_id: mapping.id,
                            seq: 0,
                            key,
                            fields,
                        }
                    }
                };
                push_staged(StagedItem {
                    record,
                    mapping_id: Some(mapping.id),
                    wait_ack,
                });
            }
        }
    }
    Ok(None)
}

#[pg_trigger]
fn pg_flaro_sync_truncate_trigger<'a>(
    trigger: &'a PgTrigger<'a>,
) -> Result<Option<PgHeapTuple<'a, AllocatedByPostgres>>, pgrx::trigger_support::PgTriggerError> {
    if shmem::is_worker_backend() {
        return Ok(None);
    }
    let rel_oid = u32::from(trigger.relation()?.oid());
    let Some(mapping) = lookup_mapping_for_oid(rel_oid) else {
        return Ok(None);
    };
    push_staged(StagedItem {
        record: ShmemRecord::InvalidateNamespace {
            mapping_id: mapping.id,
            seq: 0,
        },
        mapping_id: Some(mapping.id),
        wait_ack: mapping.policy == Policy::WriteThrough,
    });
    Ok(None)
}
