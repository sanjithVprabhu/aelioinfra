use std::collections::HashMap;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

const GLOBAL_INFLIGHT: u32 = 32;
const TENANT_INFLIGHT: u32 = 4;
const DECODE_BUDGET: u64 = 1024 * 1024 * 1024;
pub const INBOX_SOFT_CAP: u64 = 10 * 1024 * 1024 * 1024;

pub struct Admission {
    inflight: AtomicU32,
    bytes: AtomicU64,
    tenants: Mutex<HashMap<[u8; 16], u32>>,
}

pub struct Hold {
    admission: Arc<Admission>,
    tenant: [u8; 16],
    bytes: u64,
}

impl Admission {
    pub fn new() -> Self {
        Self {
            inflight: AtomicU32::new(0),
            bytes: AtomicU64::new(0),
            tenants: Mutex::new(HashMap::new()),
        }
    }

    pub fn try_acquire(self: &Arc<Self>, tenant: [u8; 16], bytes: u64) -> Result<Hold, ()> {
        if !reserve_u64(&self.bytes, DECODE_BUDGET, bytes) {
            return Err(());
        }
        if !reserve_u32(&self.inflight, GLOBAL_INFLIGHT, 1) {
            release_u64(&self.bytes, bytes);
            return Err(());
        }
        if !reserve_tenant(&self.tenants, tenant, TENANT_INFLIGHT) {
            release_u32(&self.inflight, 1);
            release_u64(&self.bytes, bytes);
            return Err(());
        }
        Ok(Hold {
            admission: Arc::clone(self),
            tenant,
            bytes,
        })
    }
}

impl Hold {
    pub fn grow(&mut self, total: u64) -> Result<(), ()> {
        if total <= self.bytes {
            return Ok(());
        }
        let extra = total - self.bytes;
        if !reserve_u64(&self.admission.bytes, DECODE_BUDGET, extra) {
            return Err(());
        }
        self.bytes = total;
        Ok(())
    }
}

impl Drop for Hold {
    fn drop(&mut self) {
        release_tenant(&self.admission.tenants, self.tenant);
        release_u32(&self.admission.inflight, 1);
        release_u64(&self.admission.bytes, self.bytes);
    }
}

pub struct QuerySlots {
    inflight: AtomicU32,
    tenants: Mutex<HashMap<[u8; 16], u32>>,
    global_limit: u32,
    tenant_limit: u32,
}

pub struct QueryHold {
    slots: Arc<QuerySlots>,
    tenant: [u8; 16],
}

impl QuerySlots {
    pub fn new(global_limit: u32, tenant_limit: u32) -> Self {
        Self {
            inflight: AtomicU32::new(0),
            tenants: Mutex::new(HashMap::new()),
            global_limit: global_limit.max(1),
            tenant_limit: tenant_limit.max(1),
        }
    }

    pub fn try_acquire(self: &Arc<Self>, tenant: [u8; 16]) -> Result<QueryHold, ()> {
        if !reserve_u32(&self.inflight, self.global_limit, 1) {
            return Err(());
        }
        if !reserve_tenant(&self.tenants, tenant, self.tenant_limit) {
            release_u32(&self.inflight, 1);
            return Err(());
        }
        Ok(QueryHold {
            slots: Arc::clone(self),
            tenant,
        })
    }
}

impl Drop for QueryHold {
    fn drop(&mut self) {
        release_tenant(&self.slots.tenants, self.tenant);
        release_u32(&self.slots.inflight, 1);
    }
}

pub fn writes_stopped(free_ratio: Option<f64>, stop_pct: u8, catalog_bytes: u64) -> bool {
    if catalog_bytes >= INBOX_SOFT_CAP {
        return true;
    }
    free_ratio.is_some_and(|ratio| ratio * 100.0 < f64::from(stop_pct))
}

fn reserve_u64(slot: &AtomicU64, limit: u64, n: u64) -> bool {
    let mut current = slot.load(Ordering::Relaxed);
    loop {
        let Some(next) = current.checked_add(n) else {
            return false;
        };
        if next > limit {
            return false;
        }
        match slot.compare_exchange_weak(current, next, Ordering::AcqRel, Ordering::Relaxed) {
            Ok(_) => return true,
            Err(seen) => current = seen,
        }
    }
}

fn reserve_u32(slot: &AtomicU32, limit: u32, n: u32) -> bool {
    let mut current = slot.load(Ordering::Relaxed);
    loop {
        let Some(next) = current.checked_add(n) else {
            return false;
        };
        if next > limit {
            return false;
        }
        match slot.compare_exchange_weak(current, next, Ordering::AcqRel, Ordering::Relaxed) {
            Ok(_) => return true,
            Err(seen) => current = seen,
        }
    }
}

fn release_u64(slot: &AtomicU64, n: u64) {
    slot.fetch_sub(n, Ordering::AcqRel);
}

fn release_u32(slot: &AtomicU32, n: u32) {
    slot.fetch_sub(n, Ordering::AcqRel);
}

fn reserve_tenant(map: &Mutex<HashMap<[u8; 16], u32>>, tenant: [u8; 16], limit: u32) -> bool {
    let mut map = map.lock().unwrap_or_else(|err| err.into_inner());
    let count = map.get(&tenant).copied().unwrap_or(0);
    if count >= limit {
        return false;
    }
    map.insert(tenant, count + 1);
    true
}

fn release_tenant(map: &Mutex<HashMap<[u8; 16], u32>>, tenant: [u8; 16]) {
    let mut map = map.lock().unwrap_or_else(|err| err.into_inner());
    let Some(count) = map.get_mut(&tenant) else {
        return;
    };
    *count = count.saturating_sub(1);
    if *count == 0 {
        map.remove(&tenant);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_tenant_stops_at_four_and_the_process_stops_at_thirty_two() {
        let admission = Arc::new(Admission::new());
        let mut holds = Vec::new();
        for tenant in 0..8u8 {
            for _ in 0..4 {
                holds.push(admission.try_acquire([tenant; 16], 100).expect("slot"));
            }
            assert!(admission.try_acquire([tenant; 16], 100).is_err());
        }
        assert!(admission.try_acquire([9; 16], 100).is_err());
        drop(holds.pop());
        assert!(admission.try_acquire([0; 16], 100).is_err());
        assert!(admission.try_acquire([9; 16], 100).is_ok());
    }

    #[test]
    fn decode_bytes_are_reserved_before_the_body_is_parsed() {
        let admission = Arc::new(Admission::new());
        assert!(admission.try_acquire([1; 16], DECODE_BUDGET + 1).is_err());
        let mut hold = admission.try_acquire([1; 16], 10).unwrap();
        assert!(hold.grow(DECODE_BUDGET).is_ok());
        assert!(admission.try_acquire([2; 16], 1).is_err());
        drop(hold);
        assert!(admission.try_acquire([2; 16], 1).is_ok());
    }

    #[test]
    fn disk_reserve_and_the_catalog_cap_stop_writes() {
        assert!(!writes_stopped(Some(0.25), 20, 100));
        assert!(writes_stopped(Some(0.19), 20, 100));
        assert!(writes_stopped(None, 20, INBOX_SOFT_CAP));
        assert!(!writes_stopped(None, 20, INBOX_SOFT_CAP - 1));
    }

    #[test]
    fn queries_stop_at_the_tenant_and_global_caps() {
        let slots = Arc::new(QuerySlots::new(3, 2));
        let a = slots.try_acquire([1; 16]).unwrap();
        let _b = slots.try_acquire([1; 16]).unwrap();
        assert!(slots.try_acquire([1; 16]).is_err());
        let _c = slots.try_acquire([2; 16]).unwrap();
        assert!(slots.try_acquire([3; 16]).is_err());
        drop(a);
        assert!(slots.try_acquire([3; 16]).is_ok());
    }
}
