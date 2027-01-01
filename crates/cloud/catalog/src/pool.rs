//! Bounded weighted deficit round-robin across tenants. A tenant's branches
//! share database limits. Empty tenants retain neither memory nor credits.
use std::collections::{BTreeMap, VecDeque};
use std::num::{NonZeroU8, NonZeroU16};
use std::sync::{Arc, Mutex};

use ahadb_decision::Id;
use tokio::sync::Notify;

use crate::Reject;

#[derive(Clone, Copy)]
pub struct Capacity {
    pub node: NonZeroU16,
    pub tenant: NonZeroU16,
    pub database: NonZeroU16,
}

#[derive(Clone, Copy)]
pub struct Budget {
    pub running: Capacity,
    /// Includes running reservations. No waiting room exists outside this cap.
    pub outstanding: Capacity,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Usage {
    pub outstanding: u16,
    pub running: u16,
}

struct Waiting {
    wake: Arc<Notify>,
    cost: NonZeroU8,
}

#[derive(Default)]
struct Database {
    running: u16,
    queue: VecDeque<Waiting>,
}

struct Tenant {
    weight: NonZeroU8,
    balance: u16,
    usage: Usage,
    databases: BTreeMap<Id, Database>,
    turn: VecDeque<Id>,
}

impl Tenant {
    fn new(weight: NonZeroU8) -> Self {
        Self {
            weight,
            balance: 0,
            usage: Usage::default(),
            databases: BTreeMap::new(),
            turn: VecDeque::new(),
        }
    }

    fn next(&mut self, running: Capacity) -> Option<Id> {
        if self.usage.running >= running.tenant.get() {
            return None;
        }
        for _ in 0..self.turn.len() {
            let id = self.turn[0];
            if self.databases[&id].running < running.database.get() {
                return Some(id);
            }
            self.turn.rotate_left(1);
        }
        None
    }

    fn start(&mut self, database: Id) -> Arc<Notify> {
        let db = self.databases.get_mut(&database).expect("queued database");
        let item = db.queue.pop_front().expect("queued item");
        self.balance -= u16::from(item.cost.get());
        db.running += 1;
        self.usage.running += 1;
        self.turn.pop_front();
        if !db.queue.is_empty() {
            self.turn.push_back(database);
        }
        item.wake
    }
}

#[derive(Default)]
struct State {
    usage: Usage,
    tenants: BTreeMap<Id, Tenant>,
    turn: VecDeque<Id>,
}

impl State {
    fn add(
        &mut self,
        limits: Capacity,
        tenant: Id,
        db: Id,
        weight: NonZeroU8,
        item: Waiting,
    ) -> Result<(), Reject> {
        if self.usage.outstanding >= limits.node.get() {
            return Err(Reject::Full);
        }
        let owner = self
            .tenants
            .entry(tenant)
            .or_insert_with(|| Tenant::new(weight));
        if owner.usage.outstanding >= limits.tenant.get() {
            return Err(Reject::Full);
        }
        let database = owner.databases.entry(db).or_default();
        if database.queue.len() + usize::from(database.running)
            >= usize::from(limits.database.get())
        {
            return Err(Reject::Full);
        }
        if owner.turn.is_empty() {
            self.turn.push_back(tenant);
        }
        if database.queue.is_empty() {
            owner.turn.push_back(db);
        }
        database.queue.push_back(item);
        self.usage.outstanding += 1;
        owner.usage.outstanding += 1;
        Ok(())
    }

    fn remove(&mut self, ticket: &Ticket) {
        let owner = self
            .tenants
            .get_mut(&ticket.tenant)
            .expect("reserved tenant");
        let db = owner
            .databases
            .get_mut(&ticket.database)
            .expect("reserved database");
        if let Some(i) = db
            .queue
            .iter()
            .position(|item| Arc::ptr_eq(&item.wake, &ticket.wake))
        {
            db.queue.remove(i);
            if db.queue.is_empty() {
                owner.turn.retain(|id| *id != ticket.database);
            }
            if owner.turn.is_empty() {
                self.turn.retain(|id| *id != ticket.tenant);
                owner.balance = 0;
            }
        } else {
            db.running -= 1;
            owner.usage.running -= 1;
            self.usage.running -= 1;
        }
        self.usage.outstanding -= 1;
        owner.usage.outstanding -= 1;
        if db.running == 0 && db.queue.is_empty() {
            owner.databases.remove(&ticket.database);
        }
        if owner.usage.outstanding == 0 {
            self.tenants.remove(&ticket.tenant);
        }
    }

    fn schedule(&mut self, limits: Capacity) -> Vec<Arc<Notify>> {
        let mut ready = Vec::new();
        let mut blocked = 0;
        while self.usage.running < limits.node.get() && blocked < self.turn.len() {
            let tenant = self.turn.pop_front().expect("eligible turn");
            let owner = self.tenants.get_mut(&tenant).expect("queued tenant");
            let Some(db) = owner.next(limits) else {
                self.turn.push_back(tenant);
                blocked += 1;
                continue;
            };
            blocked = 0;
            let cost = u16::from(owner.databases[&db].queue[0].cost.get());
            if owner.balance < cost {
                // A full pass with no eligible work stops. Each eligible pass
                // gains at least one unit and the largest cost is 255.
                owner.balance += u16::from(owner.weight.get());
                self.turn.push_back(tenant);
                continue;
            }
            ready.push(owner.start(db));
            self.usage.running += 1;
            if owner.turn.is_empty() {
                owner.balance = 0;
            } else {
                self.turn.push_front(tenant);
            }
        }
        ready
    }
}

pub(crate) struct Pool {
    budget: Budget,
    state: Mutex<State>,
}

impl Pool {
    pub(crate) fn new(budget: Budget) -> Result<Arc<Self>, Reject> {
        let a = budget.running;
        let b = budget.outstanding;
        if a.node > b.node || a.tenant > b.tenant || a.database > b.database {
            return Err(Reject::Invalid);
        }
        Ok(Arc::new(Self {
            budget,
            state: Mutex::default(),
        }))
    }

    pub(crate) fn usage(&self) -> Usage {
        self.state.lock().expect("pool state").usage
    }

    pub(crate) fn enqueue(
        self: &Arc<Self>,
        tenant: Id,
        database: Id,
        weight: NonZeroU8,
        cost: NonZeroU8,
    ) -> Result<Ticket, Reject> {
        let wake = Arc::new(Notify::new());
        let item = Waiting {
            wake: wake.clone(),
            cost,
        };
        let ready = {
            let mut state = self.state.lock().expect("pool state");
            state.add(self.budget.outstanding, tenant, database, weight, item)?;
            state.schedule(self.budget.running)
        };
        // Do not call arbitrary task wakers under the scheduler mutex.
        let ticket = Ticket {
            pool: self.clone(),
            tenant,
            database,
            wake,
        };
        notify(ready);
        Ok(ticket)
    }
}

fn notify(ready: Vec<Arc<Notify>>) {
    for wake in ready {
        wake.notify_one();
    }
}

pub(crate) struct Ticket {
    pool: Arc<Pool>,
    tenant: Id,
    database: Id,
    pub(crate) wake: Arc<Notify>,
}

impl Drop for Ticket {
    fn drop(&mut self) {
        let ready = {
            let mut state = self.pool.state.lock().expect("pool state");
            state.remove(self);
            state.schedule(self.pool.budget.running)
        };
        notify(ready);
    }
}
