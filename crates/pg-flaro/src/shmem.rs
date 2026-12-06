//! PostgreSQL shared-memory ring buffer and latch coordination for table-backed
//! cache synchronization between SQL backends and the `pg_flaro` worker.
use pgrx::pg_sys;
use std::sync::atomic::{AtomicI32, AtomicU64, AtomicUsize, Ordering};

const RING_MAGIC: u64 = 0x5047_464C_4152_4F02;
const MAX_WAITERS: usize = 64;
const TRANCHE_NAME: &std::ffi::CStr = c"pg_flaro_sync";
const SHMEM_NAME: &std::ffi::CStr = c"pg_flaro_sync_state";

const TAG_INVALIDATE_KEY: u8 = 1;
const TAG_INVALIDATE_NAMESPACE: u8 = 2;
const TAG_UPSERT_JSON: u8 = 3;
const TAG_UPSERT_HASH: u8 = 4;
const TAG_DELETE_KEY: u8 = 5;
const TAG_RELOAD_MAPPINGS: u8 = 6;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ShmemRecord {
    InvalidateKey {
        mapping_id: i64,
        seq: u64,
        key: Vec<u8>,
    },
    InvalidateNamespace {
        mapping_id: i64,
        seq: u64,
    },
    UpsertJson {
        mapping_id: i64,
        seq: u64,
        key: Vec<u8>,
        value: Vec<u8>,
    },
    UpsertHash {
        mapping_id: i64,
        seq: u64,
        key: Vec<u8>,
        fields: Vec<(Vec<u8>, Vec<u8>)>,
    },
    DeleteKey {
        mapping_id: i64,
        seq: u64,
        key: Vec<u8>,
    },
    ReloadMappings {
        seq: u64,
    },
}

impl ShmemRecord {
    pub fn set_seq(&mut self, new_seq: u64) {
        match self {
            Self::InvalidateKey { seq, .. }
            | Self::InvalidateNamespace { seq, .. }
            | Self::UpsertJson { seq, .. }
            | Self::UpsertHash { seq, .. }
            | Self::DeleteKey { seq, .. }
            | Self::ReloadMappings { seq } => *seq = new_seq,
        }
    }

    pub fn seq(&self) -> u64 {
        match self {
            Self::InvalidateKey { seq, .. }
            | Self::InvalidateNamespace { seq, .. }
            | Self::UpsertJson { seq, .. }
            | Self::UpsertHash { seq, .. }
            | Self::DeleteKey { seq, .. }
            | Self::ReloadMappings { seq } => *seq,
        }
    }

    fn encode(&self, out: &mut Vec<u8>) {
        let start = out.len();
        out.extend_from_slice(&0u32.to_le_bytes()); // placeholder for record length
        match self {
            Self::InvalidateKey {
                mapping_id,
                seq,
                key,
            } => {
                out.push(TAG_INVALIDATE_KEY);
                out.extend_from_slice(&mapping_id.to_le_bytes());
                out.extend_from_slice(&seq.to_le_bytes());
                out.extend_from_slice(&(key.len() as u32).to_le_bytes());
                out.extend_from_slice(key);
            }
            Self::InvalidateNamespace { mapping_id, seq } => {
                out.push(TAG_INVALIDATE_NAMESPACE);
                out.extend_from_slice(&mapping_id.to_le_bytes());
                out.extend_from_slice(&seq.to_le_bytes());
            }
            Self::UpsertJson {
                mapping_id,
                seq,
                key,
                value,
            } => {
                out.push(TAG_UPSERT_JSON);
                out.extend_from_slice(&mapping_id.to_le_bytes());
                out.extend_from_slice(&seq.to_le_bytes());
                out.extend_from_slice(&(key.len() as u32).to_le_bytes());
                out.extend_from_slice(&(value.len() as u32).to_le_bytes());
                out.extend_from_slice(key);
                out.extend_from_slice(value);
            }
            Self::UpsertHash {
                mapping_id,
                seq,
                key,
                fields,
            } => {
                out.push(TAG_UPSERT_HASH);
                out.extend_from_slice(&mapping_id.to_le_bytes());
                out.extend_from_slice(&seq.to_le_bytes());
                out.extend_from_slice(&(key.len() as u32).to_le_bytes());
                out.extend_from_slice(&(fields.len() as u32).to_le_bytes());
                out.extend_from_slice(key);
                for (k, v) in fields {
                    out.extend_from_slice(&(k.len() as u32).to_le_bytes());
                    out.extend_from_slice(&(v.len() as u32).to_le_bytes());
                    out.extend_from_slice(k);
                    out.extend_from_slice(v);
                }
            }
            Self::DeleteKey {
                mapping_id,
                seq,
                key,
            } => {
                out.push(TAG_DELETE_KEY);
                out.extend_from_slice(&mapping_id.to_le_bytes());
                out.extend_from_slice(&seq.to_le_bytes());
                out.extend_from_slice(&(key.len() as u32).to_le_bytes());
                out.extend_from_slice(key);
            }
            Self::ReloadMappings { seq } => {
                out.push(TAG_RELOAD_MAPPINGS);
                out.extend_from_slice(&seq.to_le_bytes());
            }
        }
        let payload_len = (out.len() - start - 4) as u32;
        out[start..start + 4].copy_from_slice(&payload_len.to_le_bytes());
    }

    fn decode(payload: &[u8]) -> Option<Self> {
        let mut cur = payload;
        let read_u8 = |c: &mut &[u8]| -> Option<u8> {
            let (&b, rest) = c.split_first()?;
            *c = rest;
            Some(b)
        };
        let read_u32 = |c: &mut &[u8]| -> Option<u32> {
            if c.len() < 4 {
                return None;
            }
            let (head, rest) = c.split_at(4);
            *c = rest;
            Some(u32::from_le_bytes(head.try_into().ok()?))
        };
        let read_i64 = |c: &mut &[u8]| -> Option<i64> {
            if c.len() < 8 {
                return None;
            }
            let (head, rest) = c.split_at(8);
            *c = rest;
            Some(i64::from_le_bytes(head.try_into().ok()?))
        };
        let read_u64 = |c: &mut &[u8]| -> Option<u64> {
            if c.len() < 8 {
                return None;
            }
            let (head, rest) = c.split_at(8);
            *c = rest;
            Some(u64::from_le_bytes(head.try_into().ok()?))
        };
        let read_bytes = |c: &mut &[u8], len: usize| -> Option<Vec<u8>> {
            if c.len() < len {
                return None;
            }
            let (head, rest) = c.split_at(len);
            *c = rest;
            Some(head.to_vec())
        };
        let tag = read_u8(&mut cur)?;
        match tag {
            TAG_INVALIDATE_KEY => {
                let mapping_id = read_i64(&mut cur)?;
                let seq = read_u64(&mut cur)?;
                let klen = read_u32(&mut cur)? as usize;
                let key = read_bytes(&mut cur, klen)?;
                Some(Self::InvalidateKey {
                    mapping_id,
                    seq,
                    key,
                })
            }
            TAG_INVALIDATE_NAMESPACE => {
                let mapping_id = read_i64(&mut cur)?;
                let seq = read_u64(&mut cur)?;
                Some(Self::InvalidateNamespace { mapping_id, seq })
            }
            TAG_UPSERT_JSON => {
                let mapping_id = read_i64(&mut cur)?;
                let seq = read_u64(&mut cur)?;
                let klen = read_u32(&mut cur)? as usize;
                let vlen = read_u32(&mut cur)? as usize;
                let key = read_bytes(&mut cur, klen)?;
                let value = read_bytes(&mut cur, vlen)?;
                Some(Self::UpsertJson {
                    mapping_id,
                    seq,
                    key,
                    value,
                })
            }
            TAG_UPSERT_HASH => {
                let mapping_id = read_i64(&mut cur)?;
                let seq = read_u64(&mut cur)?;
                let klen = read_u32(&mut cur)? as usize;
                let fcount = read_u32(&mut cur)? as usize;
                let key = read_bytes(&mut cur, klen)?;
                let mut fields = Vec::with_capacity(fcount);
                for _ in 0..fcount {
                    let flen = read_u32(&mut cur)? as usize;
                    let vlen = read_u32(&mut cur)? as usize;
                    let fk = read_bytes(&mut cur, flen)?;
                    let fv = read_bytes(&mut cur, vlen)?;
                    fields.push((fk, fv));
                }
                Some(Self::UpsertHash {
                    mapping_id,
                    seq,
                    key,
                    fields,
                })
            }
            TAG_DELETE_KEY => {
                let mapping_id = read_i64(&mut cur)?;
                let seq = read_u64(&mut cur)?;
                let klen = read_u32(&mut cur)? as usize;
                let key = read_bytes(&mut cur, klen)?;
                Some(Self::DeleteKey {
                    mapping_id,
                    seq,
                    key,
                })
            }
            TAG_RELOAD_MAPPINGS => {
                let seq = read_u64(&mut cur)?;
                Some(Self::ReloadMappings { seq })
            }
            _ => None,
        }
    }
}

#[repr(C)]
struct ShmemHeader {
    magic: u64,
    worker_pid: AtomicI32,
    worker_procno: AtomicI32,
    reload_epoch: AtomicU64,
    next_seq: AtomicU64,
    applied_seq: AtomicU64,
    waiter_procnos: [AtomicI32; MAX_WAITERS],
    waiter_seqs: [AtomicU64; MAX_WAITERS],
    // Ring fields protected by the named LWLock:
    capacity: usize,
    head: usize,
    tail: usize,
    used: usize,
    overflow_count: u64,
}

static REQUESTED_RING_BYTES: AtomicUsize = AtomicUsize::new(4 * 1024 * 1024);
static mut PREV_SHMEM_REQUEST_HOOK: pg_sys::shmem_request_hook_type = None;
static mut PREV_SHMEM_STARTUP_HOOK: pg_sys::shmem_startup_hook_type = None;
static mut SHMEM_PTR: *mut ShmemHeader = std::ptr::null_mut();
static mut LOCK_PTR: *mut pg_sys::LWLock = std::ptr::null_mut();

fn total_shmem_size(ring_bytes: usize) -> usize {
    std::mem::size_of::<ShmemHeader>() + ring_bytes
}

unsafe extern "C-unwind" fn pg_flaro_shmem_request() {
    if let Some(prev) = PREV_SHMEM_REQUEST_HOOK {
        prev();
    }
    let ring_bytes = REQUESTED_RING_BYTES.load(Ordering::Relaxed);
    pg_sys::RequestAddinShmemSpace(total_shmem_size(ring_bytes));
    pg_sys::RequestNamedLWLockTranche(TRANCHE_NAME.as_ptr(), 1);
}

unsafe fn addin_shmem_init_lock() -> *mut pg_sys::LWLock {
    // Entry 21 of MainLWLockArray is AddinShmemInitLock in PG 17-19 (matches pgrx::lwlock).
    &raw mut (*pg_sys::MainLWLockArray.add(21)).lock
}

unsafe extern "C-unwind" fn pg_flaro_shmem_startup() {
    if let Some(prev) = PREV_SHMEM_STARTUP_HOOK {
        prev();
    }
    let ring_bytes = REQUESTED_RING_BYTES.load(Ordering::Relaxed);
    let total = total_shmem_size(ring_bytes);
    let init_lock = addin_shmem_init_lock();
    pg_sys::LWLockAcquire(init_lock, pg_sys::LWLockMode::LW_EXCLUSIVE);
    let mut found = false;
    let ptr = pg_sys::ShmemInitStruct(SHMEM_NAME.as_ptr(), total, &mut found) as *mut ShmemHeader;
    if !found {
        std::ptr::write_bytes(ptr as *mut u8, 0, total);
        (*ptr).magic = RING_MAGIC;
        (*ptr).worker_pid = AtomicI32::new(0);
        (*ptr).worker_procno = AtomicI32::new(-1);
        (*ptr).reload_epoch = AtomicU64::new(0);
        (*ptr).next_seq = AtomicU64::new(0);
        (*ptr).applied_seq = AtomicU64::new(0);
        for i in 0..MAX_WAITERS {
            (*ptr).waiter_procnos[i] = AtomicI32::new(-1);
            (*ptr).waiter_seqs[i] = AtomicU64::new(0);
        }
        (*ptr).capacity = ring_bytes;
        (*ptr).head = 0;
        (*ptr).tail = 0;
        (*ptr).used = 0;
        (*ptr).overflow_count = 0;
    }
    SHMEM_PTR = ptr;
    let tranche = pg_sys::GetNamedLWLockTranche(TRANCHE_NAME.as_ptr());
    if !tranche.is_null() {
        LOCK_PTR = &mut (*tranche).lock;
    }
    pg_sys::LWLockRelease(init_lock);
}

pub fn install_hooks(ring_bytes: usize) {
    REQUESTED_RING_BYTES.store(ring_bytes.max(256 * 1024), Ordering::Relaxed);
    unsafe {
        PREV_SHMEM_REQUEST_HOOK = pg_sys::shmem_request_hook;
        pg_sys::shmem_request_hook = Some(pg_flaro_shmem_request);
        PREV_SHMEM_STARTUP_HOOK = pg_sys::shmem_startup_hook;
        pg_sys::shmem_startup_hook = Some(pg_flaro_shmem_startup);
    }
}

fn ensure_attached() -> Option<(*mut ShmemHeader, *mut pg_sys::LWLock)> {
    unsafe {
        if !SHMEM_PTR.is_null() && !LOCK_PTR.is_null() {
            return Some((SHMEM_PTR, LOCK_PTR));
        }
        if !pg_sys::IsUnderPostmaster {
            return None;
        }
        let ring_bytes = REQUESTED_RING_BYTES.load(Ordering::Relaxed);
        let total = total_shmem_size(ring_bytes);
        let init_lock = addin_shmem_init_lock();
        pg_sys::LWLockAcquire(init_lock, pg_sys::LWLockMode::LW_EXCLUSIVE);
        let mut found = false;
        let ptr =
            pg_sys::ShmemInitStruct(SHMEM_NAME.as_ptr(), total, &mut found) as *mut ShmemHeader;
        if found && !ptr.is_null() && (*ptr).magic == RING_MAGIC {
            SHMEM_PTR = ptr;
            let tranche = pg_sys::GetNamedLWLockTranche(TRANCHE_NAME.as_ptr());
            if !tranche.is_null() {
                LOCK_PTR = &mut (*tranche).lock;
            }
        }
        pg_sys::LWLockRelease(init_lock);
        if !SHMEM_PTR.is_null() && !LOCK_PTR.is_null() {
            Some((SHMEM_PTR, LOCK_PTR))
        } else {
            None
        }
    }
}

pub fn register_worker() {
    if let Some((hdr, _)) = ensure_attached() {
        unsafe {
            (*hdr).worker_pid.store(pg_sys::MyProcPid, Ordering::Release);
            (*hdr)
                .worker_procno
                .store(pg_sys::MyProcNumber, Ordering::Release);
        }
    }
}

pub fn unregister_worker() {
    if let Some((hdr, _)) = ensure_attached() {
        unsafe {
            (*hdr).worker_pid.store(0, Ordering::Release);
            (*hdr).worker_procno.store(-1, Ordering::Release);
        }
    }
}

pub fn is_worker_backend() -> bool {
    let Some((hdr, _)) = ensure_attached() else {
        return false;
    };
    unsafe {
        let pid = (*hdr).worker_pid.load(Ordering::Acquire);
        pid != 0 && pid == pg_sys::MyProcPid
    }
}

unsafe fn wake_procno(procno: i32) {
    if procno >= 0 && !pg_sys::ProcGlobal.is_null() {
        let all_procs = (*pg_sys::ProcGlobal).allProcs;
        if !all_procs.is_null() {
            let proc = all_procs.offset(procno as isize);
            pg_sys::SetLatch(&mut (*proc).procLatch);
        }
    }
}

unsafe fn ring_data_ptr(hdr: *mut ShmemHeader) -> *mut u8 {
    (hdr as *mut u8).add(std::mem::size_of::<ShmemHeader>())
}

unsafe fn ring_write(hdr: *mut ShmemHeader, bytes: &[u8]) -> bool {
    let cap = (*hdr).capacity;
    if bytes.len() > cap.saturating_sub((*hdr).used) {
        return false;
    }
    let data = ring_data_ptr(hdr);
    let tail = (*hdr).tail;
    let first = (cap - tail).min(bytes.len());
    std::ptr::copy_nonoverlapping(bytes.as_ptr(), data.add(tail), first);
    if first < bytes.len() {
        std::ptr::copy_nonoverlapping(bytes.as_ptr().add(first), data, bytes.len() - first);
    }
    (*hdr).tail = (tail + bytes.len()) % cap;
    (*hdr).used += bytes.len();
    true
}

unsafe fn ring_read_all(hdr: *mut ShmemHeader) -> Vec<u8> {
    let used = (*hdr).used;
    if used == 0 {
        return Vec::new();
    }
    let cap = (*hdr).capacity;
    let head = (*hdr).head;
    let data = ring_data_ptr(hdr);
    let mut out = vec![0u8; used];
    let first = (cap - head).min(used);
    std::ptr::copy_nonoverlapping(data.add(head), out.as_mut_ptr(), first);
    if first < used {
        std::ptr::copy_nonoverlapping(data, out.as_mut_ptr().add(first), used - first);
    }
    (*hdr).head = (head + used) % cap;
    (*hdr).used = 0;
    out
}

/// Push a committed transaction's records into shared memory.
/// Returns `Some(commit_seq)` if the worker is active and records were queued.
/// On ring overflow, falls back to per-mapping `InvalidateNamespace` records
/// (or global `overflow_count`) so SQL COMMIT never fails.
pub fn push_committed(mut records: Vec<ShmemRecord>, affected_mappings: &[i64]) -> Option<u64> {
    if records.is_empty() {
        return None;
    }
    let (hdr, lock) = ensure_attached()?;
    unsafe {
        if (*hdr).worker_pid.load(Ordering::Acquire) == 0 {
            return None;
        }
        pg_sys::LWLockAcquire(lock, pg_sys::LWLockMode::LW_EXCLUSIVE);
        let seq = (*hdr).next_seq.fetch_add(1, Ordering::AcqRel) + 1;
        let mut encoded = Vec::new();
        let mut saw_reload = false;
        for rec in &mut records {
            if matches!(rec, ShmemRecord::ReloadMappings { .. }) {
                saw_reload = true;
            }
            rec.set_seq(seq);
            rec.encode(&mut encoded);
        }
        if saw_reload {
            (*hdr).reload_epoch.fetch_add(1, Ordering::AcqRel);
        }
        if !ring_write(hdr, &encoded) {
            let mut fallback = Vec::new();
            for &mapping_id in affected_mappings {
                ShmemRecord::InvalidateNamespace { mapping_id, seq }.encode(&mut fallback);
            }
            if fallback.is_empty() || !ring_write(hdr, &fallback) {
                (*hdr).overflow_count += 1;
            }
        }
        let worker_procno = (*hdr).worker_procno.load(Ordering::Acquire);
        pg_sys::LWLockRelease(lock);
        wake_procno(worker_procno);
        Some(seq)
    }
}

pub fn reload_epoch() -> u64 {
    let Some((hdr, _)) = ensure_attached() else {
        return 0;
    };
    unsafe { (*hdr).reload_epoch.load(Ordering::Acquire) }
}

/// Drain all pending records from the shared-memory ring buffer.
/// Returns `(records, overflowed_all)`.
pub fn drain_records() -> (Vec<ShmemRecord>, bool) {
    let Some((hdr, lock)) = ensure_attached() else {
        return (Vec::new(), false);
    };
    unsafe {
        pg_sys::LWLockAcquire(lock, pg_sys::LWLockMode::LW_EXCLUSIVE);
        let raw = ring_read_all(hdr);
        let overflowed = (*hdr).overflow_count > 0;
        (*hdr).overflow_count = 0;
        pg_sys::LWLockRelease(lock);

        let mut records = Vec::new();
        let mut cur = raw.as_slice();
        while cur.len() >= 4 {
            let len = u32::from_le_bytes(cur[..4].try_into().unwrap()) as usize;
            cur = &cur[4..];
            if cur.len() < len {
                break;
            }
            if let Some(rec) = ShmemRecord::decode(&cur[..len]) {
                records.push(rec);
            }
            cur = &cur[len..];
        }
        (records, overflowed)
    }
}

/// Publish the highest sequence applied by the RESP engine and wake any
/// SQL `write_through` backends waiting for it.
pub fn publish_applied(seq: u64) {
    let Some((hdr, _)) = ensure_attached() else {
        return;
    };
    unsafe {
        let prev = (*hdr).applied_seq.fetch_max(seq, Ordering::Release);
        if seq <= prev {
            return;
        }
        for i in 0..MAX_WAITERS {
            let procno = (*hdr).waiter_procnos[i].load(Ordering::Acquire);
            if procno >= 0 && (*hdr).waiter_seqs[i].load(Ordering::Acquire) <= seq {
                wake_procno(procno);
            }
        }
    }
}

/// Wait on `MyLatch` until the RESP engine has applied `target_seq` or `timeout_ms` elapses.
pub fn wait_for_applied(target_seq: u64, timeout_ms: i64) -> bool {
    let Some((hdr, _)) = ensure_attached() else {
        return false;
    };
    unsafe {
        if (*hdr).applied_seq.load(Ordering::Acquire) >= target_seq {
            return true;
        }
        if timeout_ms <= 0 {
            return false;
        }
        let my_procno = pg_sys::MyProcNumber;
        let mut slot = None;
        for i in 0..MAX_WAITERS {
            if (*hdr).waiter_procnos[i]
                .compare_exchange(-1, my_procno, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                (*hdr).waiter_seqs[i].store(target_seq, Ordering::Release);
                slot = Some(i);
                break;
            }
        }
        let deadline =
            std::time::Instant::now() + std::time::Duration::from_millis(timeout_ms as u64);
        let mut applied = false;
        loop {
            if (*hdr).applied_seq.load(Ordering::Acquire) >= target_seq {
                applied = true;
                break;
            }
            if (*hdr).worker_pid.load(Ordering::Acquire) == 0 {
                break;
            }
            let now = std::time::Instant::now();
            if now >= deadline {
                break;
            }
            let remaining = (deadline - now).as_millis().clamp(1, 50) as i64;
            pg_sys::ResetLatch(pg_sys::MyLatch);
            if (*hdr).applied_seq.load(Ordering::Acquire) >= target_seq {
                applied = true;
                break;
            }
            let rc = pg_sys::WaitLatch(
                pg_sys::MyLatch,
                (pg_sys::WL_LATCH_SET | pg_sys::WL_TIMEOUT | pg_sys::WL_POSTMASTER_DEATH) as i32,
                remaining,
                0,
            );
            if (rc as u32 & pg_sys::WL_POSTMASTER_DEATH) != 0 {
                break;
            }
        }
        if let Some(i) = slot {
            (*hdr).waiter_seqs[i].store(0, Ordering::Release);
            (*hdr).waiter_procnos[i].store(-1, Ordering::Release);
        }
        applied
    }
}
