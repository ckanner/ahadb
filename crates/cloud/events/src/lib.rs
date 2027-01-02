//! Deterministic projection of Turso claim receipts in the same decision batch.
//! The caller verifies SQL frames and log authority, applies the exact candidate
//! and withholds all reads until the entire replica has adopted this decision.

mod change;
mod inbox;
mod snapshot;
mod watch;

use ahadb_decision::{
    Batch, Digest, Head, Id, Ledger, Operation, ReceiptMetadata, Reject, Request, Scope,
};
use sha2::{Digest as _, Sha256};
use std::collections::BTreeMap;
use std::num::{NonZeroU32, NonZeroU64};

pub use change::{Change, MAX_CHANGE_BYTES};
use change::{Reader, components, magnitude};
pub use inbox::{Delivery, Inbox, MAX_BYTES as MAX_INBOX_BYTES};
pub use watch::{CURSOR_BYTES, Page};

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Decision(Reject),
    Invalid,
    Inconsistent,
    Capacity,
    Conflict,
    Denied,
    Cursor,
    Storage(std::io::ErrorKind),
    Quarantined,
}

impl From<Reject> for Error {
    fn from(value: Reject) -> Self {
        Self::Decision(value)
    }
}

#[derive(Clone, Copy)]
pub struct Limits {
    pub max_cuts: NonZeroU32,
    pub max_events: NonZeroU32,
    pub max_bytes: NonZeroU64,
}

/// The host supplies the fresh read barrier and adopted head, plus the
/// authenticated subject's verified project grant. Never accept wire claims.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Access {
    pub head: Head,
    pub subject: Id,
    pub project: Id,
    pub dispatch: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Position {
    pub cut: u64,
    pub member: u32,
    pub event: u32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Event {
    pub position: Position,
    pub request: Request,
    pub operation: Operation,
    pub task: u16,
    pub revision: u32,
    pub stamp: i64,
    pub change: Change,
}

impl Event {
    fn visible(&self, access: Access) -> bool {
        self.request.key.subject == access.subject && self.change.project() == access.project
    }
}

#[derive(Clone, Copy)]
pub struct Search<'a> {
    pub model: Id,
    pub tag: Option<Id>,
    pub embedding: &'a [u8],
    pub k: u16,
}

#[derive(Debug)]
pub struct Hit<'a> {
    pub score: f64,
    pub row: &'a Event,
}

pub struct Projection {
    scope: Scope,
    limits: Limits,
    roots: Vec<Digest>,
    physical: Option<Digest>,
    next_offset: u64,
    versions: BTreeMap<u16, u32>,
    models: BTreeMap<(Id, Id, Id), usize>,
    events: Vec<Event>,
    latest: BTreeMap<u16, usize>,
    used: u64,
}

#[derive(Default)]
struct Staged {
    versions: BTreeMap<u16, u32>,
    models: BTreeMap<(Id, Id, Id), usize>,
    effects: Vec<Event>,
    offset: u64,
    used: u64,
}

impl Projection {
    /// Only for a trusted bootstrap with task versions at zero. Rebuild from
    /// the complete committed prefix. Never initialize over a later cut.
    pub fn new(head: Head, limits: Limits) -> Result<Self> {
        if head.cut != 0 {
            return Err(Error::Inconsistent);
        }
        Ok(Self {
            scope: head.authority.scope,
            limits,
            roots: vec![head.root],
            physical: None,
            next_offset: 0,
            versions: BTreeMap::new(),
            models: BTreeMap::new(),
            events: Vec::new(),
            latest: BTreeMap::new(),
            used: 0,
        })
    }

    fn check(&self, head: Head) -> Result<()> {
        // Controls can change authority without advancing the published cut.
        if head.authority.scope != self.scope
            || head.cut != (self.roots.len() - 1) as u64
            || self.roots.last() != Some(&head.root)
        {
            return Err(Error::Inconsistent);
        }
        Ok(())
    }

    /// Whether the ordered data prefix matches the supplied scope, cut and
    /// root. The host still needs a fresh authorization and read barrier.
    pub fn at_head(&self, head: Head) -> bool {
        self.check(head).is_ok()
    }

    fn authorize(&self, ledger: &Ledger, access: Access) -> Result<()> {
        ledger.authorize(access.head, access.subject)?;
        self.check(access.head)
    }

    /// Only the trusted committed-log applicator may call this method. Failure
    /// leaves both projections unchanged. The host independently verifies the
    /// physical root, delta, original reply and exact published member order.
    pub fn apply(&mut self, ledger: &mut Ledger, batch: &Batch) -> Result<Head> {
        let head = ledger.head();
        let members = batch.members();
        let mut next = self.begin(head, members.len())?;
        let mut physical = None;
        for (ordinal, member) in members.iter().enumerate() {
            ledger.authorize(head, member.request.key.subject)?;
            let mut input = Reader(&member.events);
            let root = input.fixed::<32>()?;
            if physical.replace(root).is_some_and(|prior| prior != root)
                || u64::from_be_bytes(input.fixed()?) != next.offset
            {
                return Err(Error::Inconsistent);
            }
            self.stage_receipt(
                &mut next,
                head,
                ordinal,
                ReceiptMetadata::from(member),
                input,
            )?;
        }
        let approved = ledger.apply(batch)?;
        // No additional protocol failure is possible below this line.
        self.roots.push(approved.root);
        self.physical = physical;
        self.install(next);
        Ok(approved)
    }

    fn begin(&self, head: Head, count: usize) -> Result<Staged> {
        self.check(head)?;
        if self.roots.len() > self.limits.max_cuts.get() as usize || count > 16 {
            return Err(Error::Capacity);
        }
        Ok(Staged {
            offset: self.next_offset,
            used: self.used,
            ..Staged::default()
        })
    }

    fn stage_receipt(
        &self,
        next: &mut Staged,
        head: Head,
        ordinal: usize,
        member: ReceiptMetadata<'_>,
        input: Reader<'_>,
    ) -> Result<()> {
        next.offset = next
            .offset
            .checked_add(member.frame_bytes)
            .ok_or(Error::Capacity)?;
        let mut reply = Reader(member.result);
        match reply.fixed()? {
            [0] => {
                // A real no-op still has an exact original random nonce.
                reply.take(8)?;
                reply.finish()?;
                input.finish()?;
                if member.frame_bytes != 0 {
                    return Err(Error::Inconsistent);
                }
            }
            [1] => {
                let task = u16::from_be_bytes(reply.fixed()?);
                let revision = u32::from_be_bytes(reply.fixed()?);
                let stamp = i64::from_be_bytes(reply.fixed()?);
                reply.finish()?;
                let prior = self.versions.get(&task).copied().unwrap_or_default();
                if member.frame_bytes == 0
                    || !(1..=256).contains(&task)
                    || prior.checked_add(1) != Some(revision)
                    || next.versions.insert(task, revision).is_some()
                {
                    return Err(Error::Inconsistent);
                }
                if input.0.is_empty() {
                    // Once attached, even a tombstone owns its task.
                    if self.latest.contains_key(&task) {
                        return Err(Error::Conflict);
                    }
                    return Ok(());
                }
                let event = Event {
                    position: Position {
                        cut: head.cut + 1,
                        member: ordinal as u32,
                        event: 0,
                    },
                    request: member.request,
                    operation: member.operation.ok_or(Error::Invalid)?,
                    task,
                    revision,
                    stamp,
                    change: Change::decode(input.0)?,
                };
                self.stage(next, event, input.0)?;
            }
            _ => return Err(Error::Invalid),
        }
        Ok(())
    }

    fn install(&mut self, next: Staged) {
        self.next_offset = next.offset;
        self.used = next.used;
        self.versions.extend(next.versions);
        self.models.extend(next.models);
        for item in next.effects {
            self.latest.insert(item.task, self.events.len());
            self.events.push(item);
        }
    }

    fn stage(&self, next: &mut Staged, item: Event, encoded: &[u8]) -> Result<()> {
        let principal = item.request.key.subject;
        let operation = item.operation;
        let expected = Change::digest(item.task, item.revision - 1, operation.id, encoded);
        if operation.semantics != expected || item.request.fingerprint != expected {
            // A verified log driver reconstructs both bindings from the same
            // command. A mismatch is structural corruption, not a user retry.
            return Err(Error::Inconsistent);
        }
        let old = self
            .latest
            .get(&item.task)
            .map(|&index| &self.events[index]);
        if let Some(prior) = old
            && (prior.request.key.subject != principal
                || prior.change.project() != item.change.project())
        {
            return Err(Error::Denied);
        }
        match &item.change {
            Change::Put {
                model, embedding, ..
            } => {
                let len = embedding.len();
                let model_key = (principal, item.change.project(), *model);
                if self.models.get(&model_key).is_some_and(|n| *n != len)
                    || next.models.insert(model_key, len).is_some_and(|n| n != len)
                {
                    return Err(Error::Conflict);
                }
            }
            Change::Content { .. } => {}
            Change::Delete { .. } => {
                if !matches!(
                    old.map(|event| &event.change),
                    Some(Change::Put { .. } | Change::Content { .. })
                ) {
                    return Err(Error::Conflict);
                }
            }
        }
        next.used = next
            .used
            .checked_add(encoded.len() as u64)
            .ok_or(Error::Capacity)?;
        if next.used > self.limits.max_bytes.get()
            || self.events.len() + next.effects.len() >= self.limits.max_events.get() as usize
        {
            return Err(Error::Capacity);
        }
        next.effects.push(item);
        Ok(())
    }

    /// Trusted admission check. A binding survives a tombstone. The old
    /// task-only API must pass None and never disclose a bound row.
    pub fn allows_claim(&self, task: u16, subject: Id, project: Option<Id>) -> bool {
        self.latest.get(&task).is_none_or(|&i| {
            let prior = &self.events[i];
            prior.request.key.subject == subject && Some(prior.change.project()) == project
        })
    }

    /// Read the exact attachment at the same current head as the relation row.
    pub fn row<'a>(
        &'a self,
        ledger: &'a Ledger,
        access: Access,
        task: u16,
    ) -> Result<Option<&'a Event>> {
        self.authorize(ledger, access)?;
        Ok(self
            .latest
            .get(&task)
            .map(|&i| &self.events[i])
            .filter(|item| {
                item.visible(access)
                    && matches!(item.change, Change::Put { .. } | Change::Content { .. })
            }))
    }

    /// Exact cosine scan, with all authorization and metadata filters before
    /// scoring. Floating-point scores never participate in log commitments.
    pub fn search<'a>(
        &'a self,
        ledger: &'a Ledger,
        access: Access,
        query: Search<'_>,
    ) -> Result<Vec<Hit<'a>>> {
        self.authorize(ledger, access)?;
        if !(1..=256).contains(&query.k)
            || self
                .models
                .get(&(access.subject, access.project, query.model))
                .copied()
                != Some(query.embedding.len())
        {
            return Err(Error::Invalid);
        }
        let norm = magnitude(query.embedding)?;
        let mut hits = Vec::new();
        for &index in self.latest.values() {
            let row = &self.events[index];
            let Change::Put {
                model,
                tag,
                embedding,
                ..
            } = &row.change
            else {
                continue;
            };
            if !row.visible(access) || *model != query.model || query.tag.is_some_and(|t| *tag != t)
            {
                continue;
            }
            let dot: f64 = components(embedding)
                .zip(components(query.embedding))
                .map(|(a, b)| a * b)
                .sum();
            hits.push(Hit {
                score: dot / (norm * magnitude(embedding)?),
                row,
            });
        }
        hits.sort_by(|a, b| {
            b.score
                .total_cmp(&a.score)
                .then(a.row.task.cmp(&b.row.task))
        });
        hits.truncate(usize::from(query.k));
        Ok(hits)
    }
}

/// An isolated reconstruction of the event index. No row can be read or
/// delivered while this builder lacks its certified final physical root.
pub struct Restorer(Projection);

/// A sealed result plus the exact, visible attachment. Miss attachments are
/// always empty. Request identities still carry their original fingerprint.
pub struct Recorded<'a> {
    pub task: u16,
    pub expected: u32,
    pub request: Request,
    pub operation: Operation,
    pub frame_bytes: u16,
    pub result: Vec<u8>,
    pub change: &'a [u8],
}

impl Restorer {
    pub fn new(head: Head, limits: Limits) -> Result<Self> {
        Projection::new(head, limits).map(Self)
    }

    /// The caller owns a private ledger seeded at the same genesis. It applies
    /// all intervening controls at their original positions. The outer image
    /// must independently authenticate each cut root and all receipt metadata.
    pub fn append(
        &mut self,
        ledger: &mut Ledger,
        root: Digest,
        records: &[Recorded<'_>],
    ) -> Result<Head> {
        let head = ledger.head();
        let mut next = self.0.begin(head, records.len())?;
        let mut receipts = Vec::with_capacity(records.len());
        for (i, r) in records.iter().enumerate() {
            let current = self.0.versions.get(&r.task).copied().unwrap_or_default();
            let updated = r.result.first() == Some(&1);
            if updated != (r.expected == current)
                || (updated && r.result.get(1..3) != Some(&r.task.to_be_bytes()))
                || records[..i].iter().any(|prior| prior.task == r.task)
            {
                return Err(Error::Inconsistent);
            }
            let m = ReceiptMetadata {
                request: r.request,
                operation: Some(r.operation),
                guard: None,
                frame_bytes: u64::from(r.frame_bytes),
                result: &r.result,
                event_bytes: 40 + r.change.len() as u64,
            };
            self.0
                .stage_receipt(&mut next, head, i, m, Reader(r.change))?;
            receipts.push(m);
        }
        let approved = ledger.restore_members(head, root, &receipts)?;
        self.0.roots.push(root);
        self.0.install(next);
        Ok(approved)
    }

    /// The caller verifies this root against the native image before exposing
    /// the rebuilt ledger, physical and event state as one atomic projection.
    pub fn finish(mut self, physical: Digest) -> Projection {
        self.0.physical = (self.0.roots.len() > 1).then_some(physical);
        self.0
    }
}

mod tests;
