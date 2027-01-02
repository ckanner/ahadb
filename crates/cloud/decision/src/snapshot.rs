//! A complete decision image. Receipt, operation and cancellation history
//! survives the retirement of local physical frame bytes.

use super::*;
use ahadb_snapshot::{Error, Reader, Result, Writer};
use sha2::{Digest as _, Sha256};

const FORMAT: &[u8; 8] = b"AHALGR01";

pub(super) fn identity(
    a: Authority,
    root: Digest,
    windows: &BTreeMap<Id, u64>,
    limits: Limits,
) -> Digest {
    let s = a.scope;
    let mut h = Sha256::new()
        .chain_update(b"ahadb/ledger-seed/1\0")
        .chain_update(root);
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
        limits.max_batch_bytes,
        limits.max_retained_bytes,
        windows.len() as u64,
    ] {
        h.update(n.to_be_bytes());
    }
    for n in [
        limits.max_members,
        limits.max_entries,
        limits.max_cancellations,
    ] {
        h.update(n.get().to_be_bytes());
    }
    for (id, window) in windows {
        h.update(id.get().to_be_bytes());
        h.update(window.to_be_bytes());
    }
    h.finalize().into()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Retention {
    pub materialized_cut: u64,
    pub materialized_offset: u64,
    pub offset: u64,
    pub event_bytes: u64,
    pub committed: u32,
}

impl Ledger {
    pub fn active(&self) -> bool {
        self.active
    }

    pub fn retention(&self) -> Retention {
        Retention {
            materialized_cut: self.closed,
            materialized_offset: self.origin,
            offset: self.offset,
            event_bytes: self.event_bytes,
            committed: self.committed,
        }
    }

    /// Trusted local adoption only. The driver must first verify and reopen
    /// the physical image at this exact cut and offset. This never grants
    /// permission to compact a durable log or retire an application receipt.
    pub fn materialize(&mut self, head: Head, offset: u64) -> std::result::Result<(), Reject> {
        self.check(head)?;
        if !self.active {
            return Err(Reject::Inactive);
        }
        if self.offset != offset {
            return Err(Reject::StaleBase);
        }
        self.used -= self.offset - self.origin;
        self.closed = head.cut;
        self.origin = self.offset;
        Ok(())
    }

    /// Cross-check a claimed event against an already authenticated recovery
    /// image, including receipts that have since been revoked. The caller
    /// supplies all original fields. Never use this as a public read API.
    pub fn attests(
        &self,
        request: Request,
        operation: Operation,
        cut: u64,
        ordinal: u32,
        bytes: &[u8],
        envelope: u64,
    ) -> bool {
        let Some((
            hash,
            Terminal::Receipt {
                cut: c,
                ordinal: n,
                result,
                event_bytes,
                ..
            },
        )) = self.terminals.get(&request.key)
        else {
            return false;
        };
        let completed = Completed {
            subject: request.key.subject,
            semantics: operation.semantics,
            cut,
            ordinal,
        };
        (
            *hash,
            *c,
            *n,
            result.as_ref(),
            *event_bytes,
            self.operations.get(&operation.id),
        ) == (
            request.fingerprint,
            cut,
            ordinal,
            bytes,
            envelope,
            Some(&completed),
        )
    }

    /// Exact canonical length without encoding or scanning historical rows.
    /// For trusted proposal admission, not an allocation hint during recovery.
    pub fn snapshot_size(&self) -> u128 {
        let result_bytes = self.used - self.event_bytes - (self.offset - self.origin);
        137 + 16 * self.windows.len() as u128
            + 73 * self.terminals.len() as u128
            + 32 * u128::from(self.committed)
            + u128::from(result_bytes)
            + 60 * self.operations.len() as u128
            + 24 * self.guards.len() as u128
    }

    pub fn snapshot(&self) -> Result<Vec<u8>> {
        let mut w = Writer::new(FORMAT);
        w.put(&self.identity);
        w.put(&self.head.cut.to_be_bytes());
        w.put(&self.head.root);
        let a = self.head.authority;
        w.put(&a.owner.get().to_be_bytes());
        w.put(&a.owner_epoch.to_be_bytes());
        w.put(&a.acl_version.to_be_bytes());
        w.put(&[u8::from(self.active)]);
        w.put(&self.closed.to_be_bytes());
        w.put(&(self.windows.len() as u32).to_be_bytes());
        for id in self.windows.keys() {
            w.put(&id.get().to_be_bytes());
        }
        w.put(&(self.terminals.len() as u32).to_be_bytes());
        for (key, (hash, terminal)) in &self.terminals {
            w.put(&key.subject.get().to_be_bytes());
            w.put(&key.epoch.to_be_bytes());
            w.put(&key.request.get().to_be_bytes());
            w.put(hash);
            match terminal {
                Terminal::Cancelled => w.put(&[0]),
                Terminal::Receipt {
                    cut,
                    ordinal,
                    frame_bytes,
                    event_bytes,
                    result,
                } => {
                    w.put(&[1]);
                    w.put(&cut.to_be_bytes());
                    w.put(&ordinal.to_be_bytes());
                    w.put(&frame_bytes.to_be_bytes());
                    w.put(&event_bytes.to_be_bytes());
                    w.blob(result);
                }
            }
        }
        w.put(&(self.operations.len() as u32).to_be_bytes());
        for (id, op) in &self.operations {
            w.put(&id.get().to_be_bytes());
            w.put(&op.semantics);
            w.put(&op.cut.to_be_bytes());
            w.put(&op.ordinal.to_be_bytes());
        }
        w.put(&(self.guards.len() as u32).to_be_bytes());
        for (id, cut) in &self.guards {
            w.put(&id.get().to_be_bytes());
            w.put(&cut.to_be_bytes());
        }
        w.finish()
    }

    /// Use a fresh independently authenticated genesis for the same scope.
    /// Build a new ledger in isolation, leaving the receiver untouched.
    pub fn restore(&self, bytes: &[u8], approved: Digest) -> Result<Self> {
        let mut r = Reader::open(bytes, approved, FORMAT)?;
        let initial = self.head.authority;
        let mut next = Self::bootstrap(initial, self.head.root, self.windows.clone(), self.limits);
        if &next != self || r.fixed::<32>()? != self.identity {
            return Err(Error::Invalid);
        }
        next.head.cut = r.u64()?;
        next.head.root = r.fixed()?;
        let a = &mut next.head.authority;
        a.owner = r.id()?;
        a.owner_epoch = r.u64()?;
        a.acl_version = r.u64()?;
        next.active = match r.fixed()? {
            [0] => false,
            [1] => true,
            _ => return Err(Error::Invalid),
        };
        next.closed = r.u64()?;
        if next.closed > next.head.cut
            || (next.head.cut == 0 && next.head.root != self.head.root)
            || a.owner_epoch < initial.owner_epoch
            || (a.owner_epoch == initial.owner_epoch && (a.owner != initial.owner || !next.active))
        {
            return Err(Error::Invalid);
        }
        next.windows.clear();
        for _ in 0..r.u32()? {
            let id = r.id()?;
            let epoch = *self.windows.get(&id).ok_or(Error::Invalid)?;
            next.windows.insert(id, epoch);
        }
        let revoked = (self.windows.len() - next.windows.len()) as u64;
        if initial.acl_version.checked_add(revoked) != Some(a.acl_version) {
            return Err(Error::Invalid);
        }
        let mut slots = BTreeMap::new();
        for _ in 0..r.u32()? {
            let key = Key {
                subject: r.id()?,
                epoch: r.u64()?,
                request: r.id()?,
            };
            if self.windows.get(&key.subject) != Some(&key.epoch) {
                return Err(Error::Invalid);
            }
            let hash = r.fixed()?;
            let terminal = match r.fixed()? {
                [0] => {
                    if next.cancelled >= self.limits.max_cancellations.get() {
                        return Err(Error::Capacity);
                    }
                    next.cancelled += 1;
                    Terminal::Cancelled
                }
                [1] => next.receipt(&mut r, &mut slots, key.subject)?,
                _ => return Err(Error::Invalid),
            };
            next.terminals.insert(key, (hash, terminal));
        }
        let mut counts = next.validate_slots(&slots)?;
        for _ in 0..r.u32()? {
            let id = r.id()?;
            let semantics = r.fixed()?;
            let cut = r.u64()?;
            let ordinal = r.u32()?;
            let (subject, _) = slots.remove(&(cut, ordinal)).ok_or(Error::Invalid)?;
            next.operations.insert(
                id,
                Completed {
                    subject,
                    semantics,
                    cut,
                    ordinal,
                },
            );
        }
        for _ in 0..r.u32()? {
            let id = r.id()?;
            let cut = r.u64()?;
            let left = counts.get_mut(&cut).ok_or(Error::Invalid)?;
            *left = left.checked_sub(1).ok_or(Error::Invalid)?;
            next.guards.insert(id, cut);
        }
        r.finish()?;
        // Also detects duplicate and out-of-order map keys.
        if next.snapshot().as_deref() != Ok(bytes) {
            return Err(Error::Invalid);
        }
        Ok(next)
    }

    fn receipt(&mut self, r: &mut Reader<'_>, slots: &mut Slots, subject: Id) -> Result<Terminal> {
        if self.committed >= self.limits.max_entries.get() {
            return Err(Error::Capacity);
        }
        let cut = r.u64()?;
        let ordinal = r.u32()?;
        let frame_bytes = r.u64()?;
        let event_bytes = r.u64()?;
        let result = r.blob()?;
        let persistent = add(event_bytes, result.len() as u64)?;
        let cost = add(frame_bytes, persistent)?;
        if slots.insert((cut, ordinal), (subject, cost)).is_some() {
            return Err(Error::Invalid);
        }
        self.offset = add(self.offset, frame_bytes)?;
        let retained = if cut <= self.closed {
            // A subset of the checked total offset.
            self.origin += frame_bytes;
            persistent
        } else {
            cost
        };
        self.used = add(self.used, retained)?;
        if self.used > self.limits.max_retained_bytes {
            return Err(Error::Capacity);
        }
        // Event envelopes are a subset of the checked retained charge.
        self.event_bytes += event_bytes;
        self.committed += 1;
        Ok(Terminal::Receipt {
            cut,
            ordinal,
            frame_bytes,
            event_bytes,
            result: result.into(),
        })
    }

    fn validate_slots(&self, slots: &Slots) -> Result<BTreeMap<u64, u32>> {
        let mut counts = BTreeMap::new();
        let mut last = 0;
        let mut remaining = 0u64;
        for (&(cut, ordinal), &(_, cost)) in slots {
            if cut == 0 || cut > last + 1 {
                return Err(Error::Invalid);
            }
            if cut != last {
                last = cut;
                remaining = self.limits.max_batch_bytes;
            }
            let count = counts.entry(cut).or_insert(0);
            if ordinal != *count || ordinal >= self.limits.max_members.get() {
                return Err(Error::Invalid);
            }
            *count += 1;
            remaining = remaining.checked_sub(cost).ok_or(Error::Capacity)?;
        }
        if last != self.head.cut {
            return Err(Error::Invalid);
        }
        Ok(counts)
    }
}

type Slots = BTreeMap<(u64, u32), (Id, u64)>;

fn add(a: u64, b: u64) -> Result<u64> {
    a.checked_add(b).ok_or(Error::Capacity)
}
