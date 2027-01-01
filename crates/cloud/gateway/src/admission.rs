//! No waiting lists. Only live reservations own entries in these maps.
use std::collections::BTreeMap;
use std::num::NonZeroU16;
use std::sync::{Arc, Mutex};

use ahadb_decision::{Id, Scope};

/// Every slot reserves the maximum input and output, irrespective of actual size.
#[derive(Clone, Copy)]
pub struct Capacity {
    pub node: NonZeroU16,
    pub tenant: NonZeroU16,
    pub database: NonZeroU16,
}

#[derive(Default)]
struct Live {
    total: u16,
    tenants: BTreeMap<Id, u16>,
    databases: BTreeMap<(Id, Id), u16>,
}

pub(crate) struct Pool {
    limits: Capacity,
    live: Mutex<Live>,
}

pub(crate) struct Ticket {
    pool: Arc<Pool>,
    key: (Id, Id),
}

impl Pool {
    pub(crate) fn new(limits: Capacity) -> Arc<Self> {
        Arc::new(Self {
            limits,
            live: Mutex::default(),
        })
    }

    pub(crate) fn used(&self) -> u16 {
        self.live.lock().expect("admission state").total
    }

    pub(crate) fn reserve(self: &Arc<Self>, scope: Scope) -> Option<Ticket> {
        let mut live = self.live.lock().expect("admission state");
        let key = (scope.tenant, scope.database);
        if live.total >= self.limits.node.get()
            || live.tenants.get(&key.0).copied().unwrap_or(0) >= self.limits.tenant.get()
            || live.databases.get(&key).copied().unwrap_or(0) >= self.limits.database.get()
        {
            return None;
        }
        live.total += 1;
        *live.tenants.entry(key.0).or_default() += 1;
        *live.databases.entry(key).or_default() += 1;
        Some(Ticket {
            pool: self.clone(),
            key,
        })
    }
}

fn release<K: Ord>(counts: &mut BTreeMap<K, u16>, key: K) {
    let count = counts.get_mut(&key).expect("live reservation");
    *count -= 1;
    if *count == 0 {
        counts.remove(&key);
    }
}

impl Drop for Ticket {
    fn drop(&mut self) {
        let mut live = self.pool.live.lock().expect("admission state");
        live.total -= 1;
        release(&mut live.tenants, self.key.0);
        release(&mut live.databases, self.key);
    }
}
