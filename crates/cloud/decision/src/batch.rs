//! The committed order of complete members is immutable. Validation cannot
//! publish a prefix or remove a duplicate and apply the other members.
use super::{Completed, Digest, Head, Id, Ledger, Reject, Request, Terminal};
use sha2::{Digest as _, Sha256};
use std::collections::BTreeSet;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Operation {
    pub id: Id,
    pub semantics: Digest,
}

/// One complete, authenticated request. Empty delta is an explicit completion.
/// The executor supplies a validated contiguous engine segment per member.
/// Event and result bytes are canonical opaque envelopes, never re-evaluated.
#[derive(PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub struct Member {
    pub request: Request,
    pub operation: Option<Operation>,
    /// One optional scope-wide exclusion key and its previous cut (0 if new).
    pub guard: Option<(Id, u64)>,
    pub delta: Box<[u8]>,
    pub result: Box<[u8]>,
    pub events: Box<[u8]>,
}

#[derive(PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub struct Batch {
    base: Head,
    members: Box<[Member]>,
}

impl Batch {
    pub fn new(base: Head, members: Vec<Member>) -> Self {
        Self {
            base,
            members: members.into_boxed_slice(),
        }
    }

    pub fn members(&self) -> &[Member] {
        &self.members
    }

    /// Versioned commitment, not a disk format or proof of database execution.
    /// All integers have fixed widths; variable fields have byte lengths.
    pub fn commitment(&self) -> Digest {
        let mut h = Sha256::new();
        h.update(b"ahadb/decision/1\0");
        let a = self.base.authority;
        let s = a.scope;
        for id in [
            s.deployment,
            s.tenant,
            s.database,
            s.branch,
            s.incarnation,
            s.generation,
            a.group,
            a.group_incarnation,
            a.owner,
        ] {
            h.update(id.get().to_be_bytes());
        }
        for n in [
            a.placement_epoch,
            a.owner_epoch,
            a.policy_epoch,
            a.acl_version,
            a.schema_version,
            self.base.cut,
        ] {
            h.update(n.to_be_bytes());
        }
        h.update(self.base.root);
        h.update((self.members.len() as u64).to_be_bytes());
        for m in &self.members {
            let key = m.request.key;
            h.update(key.subject.get().to_be_bytes());
            h.update(key.epoch.to_be_bytes());
            h.update(key.request.get().to_be_bytes());
            h.update(m.request.fingerprint);
            if let Some(op) = m.operation {
                h.update([1]);
                h.update(op.id.get().to_be_bytes());
                h.update(op.semantics);
            } else {
                h.update([0]);
            }
            if let Some((id, version)) = m.guard {
                h.update([1]);
                h.update(id.get().to_be_bytes());
                h.update(version.to_be_bytes());
            } else {
                h.update([0]);
            }
            for field in [&m.delta, &m.result, &m.events] {
                h.update((field.len() as u64).to_be_bytes());
                h.update(field);
            }
        }
        h.finalize().into()
    }
}

impl Ledger {
    fn validate(&self, batch: &Batch) -> Result<u64, Reject> {
        self.check(batch.base)?;
        if !self.active {
            return Err(Reject::Inactive);
        }
        if batch.members.is_empty() {
            return Err(Reject::Empty);
        }
        let slots = self.limits.max_entries.get() - self.committed;
        if batch.members.len() > slots.min(self.limits.max_members.get()) as usize {
            return Err(Reject::Capacity);
        }
        let mut keys = BTreeSet::new();
        let mut ops = BTreeSet::new();
        let mut guards = BTreeSet::new();
        let mut remaining = self
            .limits
            .max_batch_bytes
            .min(self.limits.max_retained_bytes - self.used);
        let initial = remaining;
        let mut end = self.offset;
        for m in &batch.members {
            match self.find(m.request)? {
                Some(Terminal::Receipt { .. }) => return Err(Reject::AlreadyCommitted),
                Some(Terminal::Cancelled) => return Err(Reject::Cancelled),
                None => {}
            }
            if !keys.insert(m.request.key) {
                return Err(Reject::DuplicateRequest);
            }
            if let Some(op) = m.operation
                && (self.operations.contains_key(&op.id) || !ops.insert(op.id))
            {
                return Err(Reject::OperationConflict);
            }
            if let Some((guard, expected)) = m.guard {
                let current = self.guards.get(&guard).copied().unwrap_or(0);
                if expected != current || !guards.insert(guard) {
                    return Err(Reject::GuardConflict);
                }
            }
            end = end
                .checked_add(m.delta.len() as u64)
                .ok_or(Reject::Exhausted)?;
            for field in [&m.delta, &m.result, &m.events] {
                remaining = remaining
                    .checked_sub(field.len() as u64)
                    .ok_or(Reject::Capacity)?;
            }
        }
        Ok(initial - remaining)
    }

    /// Decide one ordered entry. Rejection leaves every business field intact.
    /// The driver must advance its log cursor even for a semantic rejection.
    /// Persist the entry (including event envelopes) and applied state before
    /// advertising progress. A fresh authorization and view check precede reply.
    pub fn apply(&mut self, batch: &Batch) -> Result<Head, Reject> {
        let cost = self.validate(batch)?;
        let cut = self.head.cut.checked_add(1).ok_or(Reject::Exhausted)?;
        let root = batch.commitment();
        // No fallible protocol steps below this line. All counters and ordinals
        // are bounded by the validated per-scope and per-batch limits.
        for (ordinal, m) in batch.members.iter().enumerate() {
            if let Some(op) = m.operation {
                self.operations.insert(
                    op.id,
                    Completed {
                        subject: m.request.key.subject,
                        semantics: op.semantics,
                        cut,
                        ordinal: ordinal as u32,
                    },
                );
            }
            if let Some((guard, _)) = m.guard {
                self.guards.insert(guard, cut);
            }
            let frame_bytes = m.delta.len() as u64;
            let event_bytes = m.events.len() as u64;
            self.offset += frame_bytes;
            self.event_bytes += event_bytes;
            let receipt = Terminal::Receipt {
                cut,
                ordinal: ordinal as u32,
                frame_bytes,
                event_bytes,
                result: m.result.clone(),
            };
            self.terminals
                .insert(m.request.key, (m.request.fingerprint, receipt));
        }
        self.used += cost;
        self.committed += batch.members.len() as u32;
        self.head = Head {
            cut,
            root,
            ..self.head
        };
        Ok(self.head)
    }
}
