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

/// Metadata retained by a *certified* recovery image. Physical frames may
/// already be folded into the database image, never make substitute frames.
#[derive(Clone, Copy)]
pub struct ReceiptMetadata<'a> {
    pub request: Request,
    pub operation: Option<Operation>,
    pub guard: Option<(Id, u64)>,
    pub frame_bytes: u64,
    pub result: &'a [u8],
    pub event_bytes: u64,
}

impl<'a> From<&'a Member> for ReceiptMetadata<'a> {
    fn from(m: &'a Member) -> Self {
        Self {
            request: m.request,
            operation: m.operation,
            guard: m.guard,
            frame_bytes: m.delta.len() as u64,
            result: &m.result,
            event_bytes: m.events.len() as u64,
        }
    }
}

#[derive(Clone, Copy)]
enum Source<'a> {
    Live(&'a Batch),
    Certified(&'a [ReceiptMetadata<'a>], Digest),
}

impl<'a> Source<'a> {
    fn len(self) -> usize {
        match self {
            Self::Live(b) => b.members.len(),
            Self::Certified(m, _) => m.len(),
        }
    }

    fn at(self, index: usize) -> ReceiptMetadata<'a> {
        match self {
            Self::Live(b) => ReceiptMetadata::from(&b.members[index]),
            Self::Certified(m, _) => m[index],
        }
    }

    fn root(self) -> Digest {
        match self {
            Self::Live(b) => b.commitment(),
            Self::Certified(_, root) => root,
        }
    }
}

impl Ledger {
    fn validate(&self, base: Head, batch: Source<'_>) -> Result<u64, Reject> {
        self.check(base)?;
        if !self.active {
            return Err(Reject::Inactive);
        }
        if batch.len() == 0 {
            return Err(Reject::Empty);
        }
        let slots = self.limits.max_entries.get() - self.committed;
        if batch.len() > slots.min(self.limits.max_members.get()) as usize {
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
        for index in 0..batch.len() {
            let m = batch.at(index);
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
            end = end.checked_add(m.frame_bytes).ok_or(Reject::Exhausted)?;
            for size in [m.frame_bytes, m.result.len() as u64, m.event_bytes] {
                remaining = remaining.checked_sub(size).ok_or(Reject::Capacity)?;
            }
        }
        Ok(initial - remaining)
    }

    /// Decide one ordered entry. Rejection leaves every business field intact.
    /// The driver must advance its log cursor even for a semantic rejection.
    /// Persist the entry (including event envelopes) and applied state before
    /// advertising progress. A fresh authorization and view check precede reply.
    pub fn apply(&mut self, batch: &Batch) -> Result<Head, Reject> {
        self.commit(batch.base, Source::Live(batch))
    }

    /// Reconstruct one already authenticated cut in an isolated projection.
    /// Only the trusted recovery driver may supply the certified commitment.
    /// The caller verifies the exact physical generation before publication.
    /// This method neither recomputes the retired frames nor grants authority
    /// to replace a live decision.
    pub fn restore_members(
        &mut self,
        base: Head,
        approved: Digest,
        members: &[ReceiptMetadata<'_>],
    ) -> Result<Head, Reject> {
        self.commit(base, Source::Certified(members, approved))
    }

    fn commit(&mut self, base: Head, batch: Source<'_>) -> Result<Head, Reject> {
        let cost = self.validate(base, batch)?;
        let cut = self.head.cut.checked_add(1).ok_or(Reject::Exhausted)?;
        let root = batch.root();
        // No fallible protocol steps below this line. All counters and ordinals
        // are bounded by the validated per-scope and per-batch limits.
        for ordinal in 0..batch.len() {
            let m = batch.at(ordinal);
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
            let frame_bytes = m.frame_bytes;
            let event_bytes = m.event_bytes;
            self.offset += frame_bytes;
            self.event_bytes += event_bytes;
            let receipt = Terminal::Receipt {
                cut,
                ordinal: ordinal as u32,
                frame_bytes,
                event_bytes,
                result: m.result.into(),
            };
            self.terminals
                .insert(m.request.key, (m.request.fingerprint, receipt));
        }
        self.used += cost;
        self.committed += batch.len() as u32;
        self.head = Head {
            cut,
            root,
            ..self.head
        };
        Ok(self.head)
    }
}
