mod acl_store;
mod cluster_store;
mod function_store;
mod heap;
#[cfg(feature = "journal-prototype")]
mod journal_copy;
#[cfg(feature = "journal-prototype")]
mod journal_store;
#[cfg(feature = "journal-prototype")]
mod journal_worker;
mod point_lookup;
mod shmem;
mod storage;
mod table_sync;
mod trigger;
use pg_flaro_core::{
    engine::{Engine, Entry},
    now_ms,
    server::{self, PendingWrites},
};
use pgrx::{
    bgworkers::{BackgroundWorker, BackgroundWorkerBuilder, SignalWakeFlags},
    guc::{GucContext, GucFlags, GucRegistry, GucSetting},
    prelude::*,
};
use std::{
    ffi::CString,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};
pgrx::pg_module_magic!();

#[cfg(feature = "journal-prototype")]
static JOURNAL_PENDING_MB: GucSetting<i32> = GucSetting::<i32>::new(16);
#[cfg(feature = "journal-prototype")]
static JOURNAL: GucSetting<bool> = GucSetting::<bool>::new(false);

static CLUSTER_CONFIG: GucSetting<Option<CString>> = GucSetting::<Option<CString>>::new(None);

static DATABASE: GucSetting<Option<CString>> =
    GucSetting::<Option<CString>>::new(Some(c"postgres"));
static LISTEN_ADDRESS: GucSetting<Option<CString>> =
    GucSetting::<Option<CString>>::new(Some(c"127.0.0.1"));
static PORT: GucSetting<i32> = GucSetting::<i32>::new(6380);
static MEMORY_MB: GucSetting<i32> = GucSetting::<i32>::new(64);
static FLUSH_MS: GucSetting<i32> = GucSetting::<i32>::new(100);
static SYNC_SHMEM_MB: GucSetting<i32> = GucSetting::<i32>::new(4);
pub(crate) static WRITE_THROUGH_TIMEOUT_MS: GucSetting<i32> = GucSetting::<i32>::new(5000);

#[pg_guard]
pub extern "C-unwind" fn _PG_init() {
    GucRegistry::define_string_guc(
        c"pg_flaro.cluster_config",
        c"Redis Cluster bootstrap JSON",
        c"Requires restart; persisted slot ownership takes precedence",
        &CLUSTER_CONFIG,
        GucContext::Postmaster,
        GucFlags::default(),
    );
    #[cfg(feature = "journal-prototype")]
    GucRegistry::define_int_guc(
        c"pg_flaro.journal_pending_mb",
        c"Experimental journal pending accounting limit",
        c"Requires restart; must fit one journal segment",
        &JOURNAL_PENDING_MB,
        16,
        128,
        GucContext::Postmaster,
        GucFlags::default(),
    );
    #[cfg(feature = "journal-prototype")]
    GucRegistry::define_bool_guc(
        c"pg_flaro.journal",
        c"Experimental journal persistence",
        c"Requires restart and prototype schema",
        &JOURNAL,
        GucContext::Postmaster,
        GucFlags::default(),
    );
    GucRegistry::define_string_guc(
        c"pg_flaro.database",
        c"Persistence database",
        c"Requires restart",
        &DATABASE,
        GucContext::Postmaster,
        GucFlags::default(),
    );
    GucRegistry::define_string_guc(
        c"pg_flaro.listen_address",
        c"IP address for the RESP listener",
        c"Requires restart; defaults to loopback",
        &LISTEN_ADDRESS,
        GucContext::Postmaster,
        GucFlags::default(),
    );
    for (name, description, setting, default_min, max) in [
        (c"pg_flaro.port", c"RESP port", &PORT, 1024, 65535),
        (
            c"pg_flaro.memory_mb",
            c"Cache accounting limit in MiB",
            &MEMORY_MB,
            1,
            16384,
        ),
        (
            c"pg_flaro.flush_ms",
            c"Target write-behind flush interval",
            &FLUSH_MS,
            1,
            60000,
        ),
        (
            c"pg_flaro.sync_shmem_mb",
            c"Shared-memory ring buffer size in MiB for table-backed sync",
            &SYNC_SHMEM_MB,
            1,
            256,
        ),
    ] {
        GucRegistry::define_int_guc(
            name,
            description,
            c"Requires restart",
            setting,
            default_min,
            max,
            GucContext::Postmaster,
            GucFlags::default(),
        );
    }
    GucRegistry::define_int_guc(
        c"pg_flaro.write_through_timeout_ms",
        c"Max wait in ms for SQL write-through cache ack on COMMIT",
        c"Bounded wait before returning on COMMIT",
        &WRITE_THROUGH_TIMEOUT_MS,
        1,
        60000,
        GucContext::Userset,
        GucFlags::default(),
    );
    if unsafe { pg_sys::process_shared_preload_libraries_in_progress } {
        shmem::install_hooks(SYNC_SHMEM_MB.get() as usize * 1024 * 1024);
        #[cfg(feature = "journal-prototype")]
        if JOURNAL.get() {
            BackgroundWorkerBuilder::new("pg_flaro_compactor")
                .set_library("pg_flaro")
                .set_function("pg_flaro_compactor_main")
                .enable_spi_access()
                .set_restart_time(Some(Duration::from_secs(5)))
                .load();
        }
        BackgroundWorkerBuilder::new("pg_flaro")
            .set_library("pg_flaro")
            .set_function("pg_flaro_main")
            .enable_spi_access()
            .set_restart_time(Some(Duration::from_secs(5)))
            .load();
    }
}

#[pg_guard]
#[no_mangle]
pub extern "C-unwind" fn pg_flaro_main(_arg: pg_sys::Datum) {
    BackgroundWorker::attach_signal_handlers(SignalWakeFlags::SIGTERM);
    let database = DATABASE.get().expect("database");
    BackgroundWorker::connect_worker_to_spi(Some(database.to_str().expect("database UTF8")), None);
    // CREATE EXTENSION can be issued after preload; do not open the Redis port until schema exists.
    loop {
        let ready = BackgroundWorker::transaction(|| {
            if Spi::get_one::<bool>("SELECT pg_is_in_recovery()")
                .unwrap()
                .unwrap()
            {
                return false;
            }
            #[cfg(feature = "journal-prototype")]
            if JOURNAL.get() {
                return journal_worker::schema_ready();
            }
            Spi::get_one::<bool>("SELECT to_regclass('cache_store.checkpoint') IS NOT NULL")
                .unwrap()
                .unwrap()
        });
        if ready {
            break;
        }
        if !BackgroundWorker::wait_latch(Some(Duration::from_secs(1))) {
            return;
        }
    }
    BackgroundWorker::transaction(storage::ensure_value_types);
    BackgroundWorker::transaction(table_sync::ensure_schema);
    shmem::register_worker();
    let (engine, sequence) = BackgroundWorker::transaction(|| {
        #[cfg(feature = "journal-prototype")]
        if JOURNAL.get() {
            return journal_store::restore(
                MEMORY_MB.get() as usize * 1024 * 1024,
                JOURNAL_PENDING_MB.get() as usize * 1024 * 1024,
            );
        }
        let mut engine = Engine::new(MEMORY_MB.get() as usize * 1024 * 1024);
        let now = now_ms();
        Spi::connect(|client| {
            let mut cursor = client.open_cursor(
                "SELECT key,value,expires_at_ms,data_type FROM cache_store.entries",
                &[],
            );
            loop {
                let rows = cursor.fetch(256).expect("restore cursor");
                if rows.is_empty() {
                    break;
                }
                for row in rows {
                    engine
                        .restore(
                            row.get::<Vec<u8>>(1).unwrap().unwrap(),
                            Entry {
                                value: pg_flaro_core::value::Value::from_stored(
                                    row.get::<i16>(4)
                                        .unwrap()
                                        .unwrap()
                                        .try_into()
                                        .expect("value type"),
                                    &row.get::<Vec<u8>>(2).unwrap().unwrap(),
                                )
                                .expect("decode stored value"),
                                expires_at_ms: row.get::<i64>(3).unwrap(),
                            },
                            now,
                        )
                        .expect("restore cache");
                }
            }
        });
        let sequence =
            Spi::get_one::<i64>("SELECT sequence FROM cache_store.checkpoint WHERE singleton")
                .unwrap()
                .expect("checkpoint") as u64;
        (engine, sequence)
    });
    #[cfg(feature = "journal-prototype")]
    let (sink, rx) = server::channel_with_limit(
        sequence,
        JOURNAL.get(),
        if JOURNAL.get() {
            JOURNAL_PENDING_MB.get() as usize * 1024 * 1024
        } else {
            server::MAX_PENDING_BYTES
        },
    );
    #[cfg(not(feature = "journal-prototype"))]
    let (sink, rx) = server::channel(sequence);
    if CLUSTER_CONFIG.get().is_none() {
        let has_cluster_state = BackgroundWorker::transaction(|| {
            Spi::get_one::<bool>("SELECT to_regclass('cache_store.cluster_state') IS NOT NULL")
                .unwrap()
                .unwrap()
        });
        assert!(
            !has_cluster_state,
            "pg_flaro.cluster_config is required for a database with persisted cluster state"
        );
    }
    let (cluster_tx, cluster_rx) = std::sync::mpsc::sync_channel(1);
    let (functions, functions_rx) = pg_flaro_core::function_store::channel(function_store::load());
    let (acl, acl_rx) = pg_flaro_core::acl_store::channel(acl_store::load());
    let mut table_mappings = table_sync::load_mappings();
    let (table_net, table_worker) = pg_flaro_core::table_cache::bridge(table_mappings.clone());
    let cluster = CLUSTER_CONFIG.get().map(|json| {
        let config =
            pg_flaro_core::cluster::Config::parse(json.to_str().expect("cluster config UTF8"))
                .expect("invalid cluster config");
        let topology = cluster_store::load(config);
        engine
            .validate_cluster_ownership(&topology)
            .expect("dataset does not match cluster slot ownership");
        pg_flaro_core::cluster::Cluster::new(topology, cluster_tx)
    });
    let committed = sink.committed.clone();
    let metrics = sink.metrics.clone();
    let stop = Arc::new(AtomicBool::new(false));
    let network_stop = stop.clone();
    let listen_address = LISTEN_ADDRESS.get().expect("listen address");
    let ip: std::net::IpAddr = listen_address
        .to_str()
        .expect("listen address UTF8")
        .parse()
        .expect("pg_flaro.listen_address must be an IPv4 or IPv6 address");
    let address = std::net::SocketAddr::new(ip, PORT.get() as u16);
    // Inherit a blocked signal mask in the Rust thread. PostgreSQL's asynchronous
    // signal handlers must run on the worker's main thread, never the network thread.
    let mut sink = sink;
    sink.set_collection_delay(Duration::from_millis(FLUSH_MS.get() as u64));
    let pending_limit = sink.pending_limit();
    let network = unsafe {
        let mut blocked: libc::sigset_t = std::mem::zeroed();
        let mut previous: libc::sigset_t = std::mem::zeroed();
        libc::sigfillset(&mut blocked);
        for signal in [libc::SIGSEGV, libc::SIGBUS, libc::SIGILL, libc::SIGFPE] {
            libc::sigdelset(&mut blocked, signal);
        }
        assert_eq!(
            libc::pthread_sigmask(libc::SIG_BLOCK, &blocked, &mut previous),
            0
        );
        let result = std::thread::Builder::new()
            .name("pg-flaro-resp".into())
            .spawn(move || {
                server::serve_catalogs(
                    address,
                    engine,
                    sink,
                    network_stop,
                    cluster,
                    server::Catalogs {
                        functions: Some(functions),
                        acl: Some(acl),
                        table_cache: Some(table_net),
                    },
                )
            });
        assert_eq!(
            libc::pthread_sigmask(libc::SIG_SETMASK, &previous, std::ptr::null_mut()),
            0
        );
        result.expect("spawn network thread")
    };
    let interval = Duration::from_millis(FLUSH_MS.get() as u64);
    let mut store = storage::Store::default();
    let mut writes = PendingWrites::default();
    let mut pending_table_wb: std::collections::HashMap<
        (i64, Vec<u8>),
        (Vec<u8>, pg_flaro_core::table_cache::TableWriteOp),
    > = std::collections::HashMap::new();
    let mut last_flush = std::time::Instant::now();
    let mut cleanup = std::time::Instant::now();
    let mut stats_report = std::time::Instant::now();
    while BackgroundWorker::wait_latch(Some(Duration::ZERO)) {
        if network.is_finished() {
            break;
        }
        if let Ok(request) = cluster_rx.try_recv() {
            cluster_store::save(request);
        }
        if let Ok(request) = acl_rx.try_recv() {
            acl_store::save(request, &mut store, &metrics, &committed);
        }
        if let Ok(request) = functions_rx.try_recv() {
            function_store::save(request, &mut store, &metrics, &committed);
        }
        // Drain SQL-originated table sync events from shared memory.
        {
            let (records, overflowed) = shmem::drain_records();
            if overflowed {
                for m in &table_mappings {
                    table_worker.send_sync(
                        pg_flaro_core::table_cache::TableSyncEvent::InvalidateNamespace {
                            mapping_id: m.id,
                            seq: 0,
                        },
                    );
                }
            }
            for rec in records {
                let seq = rec.seq();
                if matches!(rec, shmem::ShmemRecord::ReloadMappings { .. }) {
                    table_mappings = table_sync::load_mappings();
                    table_worker.send_sync(
                        pg_flaro_core::table_cache::TableSyncEvent::ReloadMappings(
                            table_mappings.clone(),
                        ),
                    );
                    if seq > 0 {
                        table_worker.send_sync(
                            pg_flaro_core::table_cache::TableSyncEvent::SyncMarker { seq },
                        );
                    }
                } else if let Some(ev) = table_sync::shmem_record_to_event(rec, &table_mappings) {
                    table_worker.send_sync(ev);
                }
            }
            let applied = table_worker.applied_seq();
            if applied > 0 {
                shmem::publish_applied(applied);
            }
        }
        // Service RESP-originated Read-Through, Write-Through, and Write-Behind requests.
        while let Ok(req) = table_worker.req_rx.try_recv() {
            match req {
                pg_flaro_core::table_cache::TableWorkerRequest::Load {
                    req_id,
                    mapping_id,
                    key,
                    pk,
                } => {
                    let result = match table_mappings.iter().find(|m| m.id == mapping_id) {
                        Some(mapping) => table_sync::load_row(mapping, &pk),
                        None => Err("table mapping no longer active".into()),
                    };
                    table_worker.send_response(
                        pg_flaro_core::table_cache::TableWorkerResponse::Loaded {
                            req_id,
                            mapping_id,
                            key,
                            result,
                        },
                    );
                }
                pg_flaro_core::table_cache::TableWorkerRequest::WriteThrough {
                    req_id,
                    mapping_id,
                    key,
                    pk,
                    op,
                } => {
                    let result = match table_mappings.iter().find(|m| m.id == mapping_id) {
                        Some(mapping) => table_sync::write_through_row(mapping, &pk, &op),
                        None => Err("table mapping no longer active".into()),
                    };
                    table_worker.send_response(
                        pg_flaro_core::table_cache::TableWorkerResponse::WriteThroughDone {
                            req_id,
                            mapping_id,
                            key,
                            result,
                        },
                    );
                }
                pg_flaro_core::table_cache::TableWorkerRequest::WriteBehind {
                    mapping_id,
                    key,
                    pk,
                    op,
                } => {
                    coalesce_table_write_behind(&mut pending_table_wb, mapping_id, key.to_vec(), pk, op);
                }
            }
        }
        // The channel wakes the writer immediately under load. Keep idle wait short
        // (1 ms) when table mappings are active so read-through and write-through stay snappy.
        let idle_cap = if table_mappings.is_empty() {
            Duration::from_millis(10)
        } else {
            Duration::from_millis(1)
        };
        let wait = if writes.is_empty() && pending_table_wb.is_empty() {
            idle_cap
        } else {
            interval
                .saturating_sub(last_flush.elapsed())
                .min(idle_cap)
        };
        if let Ok(batch) = rx.recv_timeout(wait) {
            writes.push(batch);
        }
        for batch in rx.try_iter().take(1024) {
            writes.push(batch);
            if writes.len() >= 8192
                || writes.accounted_bytes() >= writes.flush_threshold(pending_limit)
            {
                break;
            }
        }
        if writes.len() >= 8192
            || writes.accounted_bytes() >= writes.flush_threshold(pending_limit)
            || pending_table_wb.len() >= 1024
            || last_flush.elapsed() >= interval
        {
            store.persist(&writes, &metrics);
            if let Some(sequence) = writes.sequence() {
                committed.store(sequence, Ordering::Release);
            }
            writes.clear();
            flush_pending_table_wb(&mut pending_table_wb, &table_mappings, &table_worker);
            last_flush = std::time::Instant::now();
        }
        if stats_report.elapsed() >= Duration::from_secs(1) {
            // Background workers must publish their local table counters themselves.
            unsafe {
                pg_sys::pgstat_report_stat(true);
            }
            stats_report = std::time::Instant::now();
        }
        if cleanup.elapsed() >= Duration::from_secs(60) {
            store.expire(now_ms());
            cleanup = std::time::Instant::now();
        }
    }
    stop.store(true, Ordering::Release);
    // An in-flight migration may be waiting for this thread to commit its
    // import/deletion or metadata. Keep servicing those barriers until the
    // network thread observes stop; joining first would deadlock clean shutdown.
    while !network.is_finished() {
        if let Ok(request) = cluster_rx.try_recv() {
            cluster_store::save(request);
        }
        if let Ok(request) = acl_rx.try_recv() {
            acl_store::save(request, &mut store, &metrics, &committed);
        }
        if let Ok(request) = functions_rx.try_recv() {
            function_store::save(request, &mut store, &metrics, &committed);
        }
        while let Ok(req) = table_worker.req_rx.try_recv() {
            if let pg_flaro_core::table_cache::TableWorkerRequest::WriteBehind {
                mapping_id,
                key,
                pk,
                op,
            } = req
            {
                coalesce_table_write_behind(&mut pending_table_wb, mapping_id, key.to_vec(), pk, op);
            }
        }
        if let Ok(batch) = rx.recv_timeout(Duration::from_millis(10)) {
            writes.push(batch);
        }
        for batch in rx.try_iter().take(1024) {
            writes.push(batch);
        }
        store.persist(&writes, &metrics);
        if let Some(sequence) = writes.sequence() {
            committed.store(sequence, Ordering::Release);
        }
        writes.clear();
        flush_pending_table_wb(&mut pending_table_wb, &table_mappings, &table_worker);
    }
    network
        .join()
        .expect("network thread panic")
        .expect("network server");
    // No new commands can enter; flush everything accepted before clean shutdown.
    for batch in rx.try_iter() {
        writes.push(batch);
    }
    while let Ok(req) = table_worker.req_rx.try_recv() {
        if let pg_flaro_core::table_cache::TableWorkerRequest::WriteBehind {
            mapping_id,
            key,
            pk,
            op,
        } = req
        {
            coalesce_table_write_behind(&mut pending_table_wb, mapping_id, key.to_vec(), pk, op);
        }
    }
    store.persist(&writes, &metrics);
    flush_pending_table_wb(&mut pending_table_wb, &table_mappings, &table_worker);
    shmem::unregister_worker();
}

fn coalesce_table_write_behind(
    pending: &mut std::collections::HashMap<
        (i64, Vec<u8>),
        (Vec<u8>, pg_flaro_core::table_cache::TableWriteOp),
    >,
    mapping_id: i64,
    key: Vec<u8>,
    pk: Vec<u8>,
    op: pg_flaro_core::table_cache::TableWriteOp,
) {
    use pg_flaro_core::table_cache::TableWriteOp;
    let map_key = (mapping_id, key);
    if let Some((_, existing_op)) = pending.get_mut(&map_key) {
        if let (TableWriteOp::UpsertFields(existing_fields), TableWriteOp::UpsertFields(new_fields)) =
            (existing_op, &op)
        {
            for (col, val) in new_fields {
                if let Some(slot) = existing_fields.iter_mut().find(|(c, _)| c == col) {
                    slot.1 = val.clone();
                } else {
                    existing_fields.push((col.clone(), val.clone()));
                }
            }
            return;
        }
    }
    pending.insert(map_key, (pk, op));
}

fn flush_pending_table_wb(
    pending: &mut std::collections::HashMap<
        (i64, Vec<u8>),
        (Vec<u8>, pg_flaro_core::table_cache::TableWriteOp),
    >,
    mappings: &[pg_flaro_core::table_cache::TableMapping],
    table_worker: &pg_flaro_core::table_cache::WorkerBridge,
) {
    if pending.is_empty() {
        return;
    }
    let items: Vec<(i64, Vec<u8>, Vec<u8>, pg_flaro_core::table_cache::TableWriteOp)> = pending
        .drain()
        .map(|((mapping_id, key), (pk, op))| (mapping_id, key, pk, op))
        .collect();
    let failed = table_sync::flush_write_behind(&items, mappings);
    let failed_set: std::collections::HashSet<(i64, Vec<u8>)> = failed.iter().cloned().collect();
    let mut succeeded_keys = Vec::new();
    for (mapping_id, key, _, _) in items {
        if !failed_set.contains(&(mapping_id, key.clone())) {
            succeeded_keys.push(pg_flaro_core::engine::Bytes::from(key));
        }
    }
    if !succeeded_keys.is_empty() {
        table_worker.send_response(
            pg_flaro_core::table_cache::TableWorkerResponse::WriteBehindFlushed(succeeded_keys),
        );
    }
    for (mapping_id, key) in failed {
        table_worker.send_response(
            pg_flaro_core::table_cache::TableWorkerResponse::WriteBehindFailed {
                mapping_id,
                key: key.into(),
            },
        );
    }
}
