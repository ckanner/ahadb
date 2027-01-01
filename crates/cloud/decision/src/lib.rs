//! Deterministic, per-database state transitions for already committed commands.
//!
//! The group driver owns ordered log progress and durable atomic application.
//! Neither proposal admission nor an application decision is a client ACK.
//! The caller verifies credentials, frame structure and chain integrity before
//! applying a command. A malformed committed record must stop that replica.

mod batch;
mod snapshot;
pub use snapshot::Retention;

use std::collections::BTreeMap;
use std::num::{NonZeroU32, NonZeroU128};

pub use batch::{Batch, Member, Operation, ReceiptMetadata};

pub type Id = NonZeroU128;
pub type Digest = [u8; 32];

/// The same names in another deployment or after a restore have distinct IDs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Scope {
    pub deployment: Id,
    pub tenant: Id,
    pub database: Id,
    pub branch: Id,
    pub incarnation: Id,
    pub generation: Id,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Authority {
    pub scope: Scope,
    pub group: Id,
    pub group_incarnation: Id,
    pub placement_epoch: u64,
    pub owner: Id,
    pub owner_epoch: u64,
    pub policy_epoch: u64,
    pub acl_version: u64,
    pub schema_version: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Head {
    pub authority: Authority,
    pub cut: u64,
    /// Exact recovery identity, including predecessor and sealed member bytes.
    pub root: Digest,
}

/// Scope is supplied by the enclosing authority. Fingerprint is deliberately
/// not part of the map key: changing an input cannot grant a second attempt.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Key {
    pub subject: Id,
    pub epoch: u64,
    pub request: Id,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Request {
    pub key: Key,
    pub fingerprint: Digest,
}

/// Separate cancellation capacity is reserved even when normal writes are full.
/// Payload bytes count unmaterialized deltas, all replies and event envelopes.
/// Fixed per-member metadata is bounded independently by the request count.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limits {
    pub max_members: NonZeroU32,
    pub max_entries: NonZeroU32,
    pub max_cancellations: NonZeroU32,
    pub max_batch_bytes: u64,
    pub max_retained_bytes: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reject {
    Fenced,
    Inactive,
    StaleBase,
    Denied,
    WrongWindow,
    IdentityMismatch,
    Cancelled,
    AlreadyCommitted,
    DuplicateRequest,
    OperationConflict,
    GuardConflict,
    Empty,
    Capacity,
    Exhausted,
}

#[derive(PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub enum Status<'a> {
    Unknown,
    Cancelled,
    PendingApply,
    Committed {
        cut: u64,
        ordinal: u32,
        result: &'a [u8],
    },
}

#[derive(PartialEq, Eq)]
#[cfg_attr(test, derive(Clone, Debug))]
enum Terminal {
    Cancelled,
    Receipt {
        cut: u64,
        ordinal: u32,
        frame_bytes: u64,
        event_bytes: u64,
        result: Box<[u8]>,
    },
}

/// A business reference does not grant access to a different request's reply.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Resolution {
    Unknown,
    PendingApply,
    Existing { cut: u64, ordinal: u32 },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Completed {
    subject: Id,
    semantics: Digest,
    cut: u64,
    ordinal: u32,
}

/// One open request window per authenticated subject. This first slice never
/// evicts a terminal or reopens a window. Capacity exhaustion rejects work.
#[derive(PartialEq, Eq)]
#[cfg_attr(test, derive(Clone, Debug))]
pub struct Ledger {
    head: Head,
    active: bool,
    limits: Limits,
    identity: Digest,
    closed: u64,
    origin: u64,
    offset: u64,
    event_bytes: u64,
    windows: BTreeMap<Id, u64>,
    terminals: BTreeMap<Key, (Digest, Terminal)>,
    operations: BTreeMap<Id, Completed>,
    guards: BTreeMap<Id, u64>,
    used: u64,
    committed: u32,
    cancelled: u32,
}

impl Ledger {
    /// Start only at a verified bootstrap root. Restore requires the entire
    /// decided prefix, never just a recent data root with an empty ledger.
    pub fn bootstrap(
        authority: Authority,
        root: Digest,
        windows: BTreeMap<Id, u64>,
        limits: Limits,
    ) -> Self {
        Self {
            head: Head {
                authority,
                cut: 0,
                root,
            },
            active: true,
            limits,
            identity: snapshot::identity(authority, root, &windows, limits),
            closed: 0,
            origin: 0,
            offset: 0,
            event_bytes: 0,
            windows,
            terminals: BTreeMap::new(),
            operations: BTreeMap::new(),
            guards: BTreeMap::new(),
            used: 0,
            committed: 0,
            cancelled: 0,
        }
    }

    pub fn head(&self) -> Head {
        self.head
    }

    fn authority(&self, expected: Authority) -> Result<(), Reject> {
        if expected != self.head.authority {
            return Err(Reject::Fenced);
        }
        Ok(())
    }

    fn check(&self, expected: Head) -> Result<(), Reject> {
        self.authority(expected.authority)?;
        if self.head != expected {
            return Err(Reject::StaleBase);
        }
        Ok(())
    }

    /// Authorize a current data projection under a new read barrier. The
    /// caller authenticates the principal and checks the operation privilege.
    pub fn authorize(&self, head: Head, subject: Id) -> Result<(), Reject> {
        self.check(head)?;
        if !self.active {
            return Err(Reject::Inactive);
        }
        if !self.windows.contains_key(&subject) {
            return Err(Reject::Denied);
        }
        Ok(())
    }

    fn find(&self, request: Request) -> Result<Option<&Terminal>, Reject> {
        let epoch = self
            .windows
            .get(&request.key.subject)
            .ok_or(Reject::Denied)?;
        if request.key.epoch != *epoch {
            return Err(Reject::WrongWindow);
        }
        let Some((fingerprint, terminal)) = self.terminals.get(&request.key) else {
            return Ok(None);
        };
        if request.fingerprint != *fingerprint {
            return Err(Reject::IdentityMismatch);
        }
        Ok(Some(terminal))
    }

    /// Use only under a fresh read barrier. The caller supplies the authenticated
    /// subject and its independently verified local view. Stale data stays hidden.
    pub fn lookup(
        &self,
        current: Authority,
        subject: Id,
        request: Request,
        adopted: Option<Head>,
    ) -> Result<Status<'_>, Reject> {
        self.authority(current)?;
        if subject != request.key.subject {
            return Err(Reject::Denied);
        }
        Ok(match self.find(request)? {
            None => Status::Unknown,
            Some(Terminal::Cancelled) => Status::Cancelled,
            Some(Terminal::Receipt {
                cut,
                ordinal,
                result,
                ..
            }) => {
                if !self.active || adopted != Some(self.head) {
                    return Ok(Status::PendingApply);
                }
                Status::Committed {
                    cut: *cut,
                    ordinal: *ordinal,
                    result,
                }
            }
        })
    }

    /// Read a business reference under the same fresh barrier as lookup.
    /// Only a currently authorized original subject can resolve a reference.
    /// Another attempt cannot write any second event even after an Unknown.
    pub fn resolve(
        &self,
        current: Authority,
        subject: Id,
        operation: Operation,
        adopted: Option<Head>,
    ) -> Result<Resolution, Reject> {
        self.authority(current)?;
        if !self.windows.contains_key(&subject) {
            return Err(Reject::Denied);
        }
        let Some(done) = self.operations.get(&operation.id) else {
            return Ok(Resolution::Unknown);
        };
        if subject != done.subject {
            return Ok(Resolution::Unknown);
        }
        if operation.semantics != done.semantics {
            return Err(Reject::OperationConflict);
        }
        if !self.active || adopted != Some(self.head) {
            return Ok(Resolution::PendingApply);
        }
        Ok(Resolution::Existing {
            cut: done.cut,
            ordinal: done.ordinal,
        })
    }

    /// Apply a cancellation ordered by the same data group. Never disclose a
    /// previous reply here. An already committed request must use lookup.
    pub fn cancel(
        &mut self,
        current: Authority,
        subject: Id,
        request: Request,
    ) -> Result<(), Reject> {
        self.authority(current)?;
        if subject != request.key.subject {
            return Err(Reject::Denied);
        }
        match self.find(request)? {
            Some(Terminal::Cancelled) => return Ok(()),
            Some(Terminal::Receipt { .. }) => return Err(Reject::AlreadyCommitted),
            None => {}
        }
        if self.cancelled >= self.limits.max_cancellations.get() {
            return Err(Reject::Capacity);
        }
        self.terminals
            .insert(request.key, (request.fingerprint, Terminal::Cancelled));
        self.cancelled += 1;
        Ok(())
    }

    /// Only the trusted control state machine applies these transitions.
    /// Revoke immediately blocks lookup of old results and unsealed writes.
    pub fn revoke(&mut self, current: Authority, subject: Id) -> Result<(), Reject> {
        self.authority(current)?;
        let next = current
            .acl_version
            .checked_add(1)
            .ok_or(Reject::Exhausted)?;
        self.windows.remove(&subject).ok_or(Reject::Denied)?;
        self.head.authority.acl_version = next;
        Ok(())
    }

    /// Fence before attempting takeover, even when transferring to the same ID.
    pub fn fence(&mut self, current: Authority, owner: Id) -> Result<Head, Reject> {
        self.authority(current)?;
        let next = current
            .owner_epoch
            .checked_add(1)
            .ok_or(Reject::Exhausted)?;
        self.head.authority.owner_epoch = next;
        self.head.authority.owner = owner;
        self.active = false;
        Ok(self.head)
    }

    /// Activation is conditional on the complete current cut and authority.
    pub fn activate(&mut self, verified: Head) -> Result<(), Reject> {
        self.check(verified)?;
        self.active = true;
        Ok(())
    }
}

mod tests;
