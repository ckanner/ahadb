//! AHATXS02 retains decided facts once, in log order. Authorization, tickets,
//! the operation and event indexes and exact replies are derived on recovery.
//! The external certificate authenticates the complete ordered representation.
//! A stored digest alone never authorizes replacement of a previous prefix.

use super::*;
use ahadb_snapshot::{MAX_BYTES, Reader, Writer, digest};
use snapshot::REJECTIONS;
use std::sync::Arc;

pub(super) const FORMAT: &[u8; 8] = b"AHATXS02";
// Magic, genesis, group, index, native length, final roots and record count.
pub(super) const HEADER: usize = 80 + 4 + 64 + 4;
const PAGE: usize = 32 * 1024;
const MAX_HISTORY: usize = MAX_BYTES - HEADER - sql::MAX_IMAGE_BYTES;
const CANCEL: u8 = 33;
const REVOKE: u8 = 34;
const FENCE: u8 = 35;
const ACTIVATE: u8 = 36;
const FREEZE: u8 = 37;
const REJECT: u8 = 64;
const GAP: u8 = 128;
type Outcome = std::result::Result<Head, Reject>;

/// Once sealed, a page never changes. Preparing another image touches no
/// receipt or event indexes. The current host still requires a flat buffer.
pub(super) struct Journal {
    roster: Arc<[(Id, u64)]>,
    limits: Limits,
    // Only approved data batches advance the cut. An event batch may be
    // entirely Miss, so the event index alone cannot classify its receipts.
    // One bool per data cut, derived from the certified journal, never stored.
    original: Vec<bool>,
    pages: Vec<Arc<[u8]>>,
    tail: Vec<u8>,
    last: u64,
}

impl Journal {
    pub(super) fn new(seed: &Seed) -> Self {
        Self {
            roster: seed
                .windows
                .iter()
                .map(|(&id, &window)| (id, window))
                .collect(),
            limits: seed.limits,
            original: vec![true],
            pages: Vec::new(),
            tail: Vec::new(),
            last: 0,
        }
    }

    // Slot zero is the non-data genesis. Unknown or legacy cuts fail closed.
    pub(super) fn requires_original(&self, cut: u64) -> bool {
        usize::try_from(cut)
            .ok()
            .and_then(|i| self.original.get(i))
            .copied()
            .unwrap_or(true)
    }

    fn index(&mut self, kind: u8) {
        if (1..=32).contains(&kind) {
            self.original.push(kind > 16);
        }
    }

    pub(super) fn len(&self) -> usize {
        self.pages.len() * PAGE + self.tail.len()
    }

    fn put(&mut self, mut raw: &[u8]) -> Result<()> {
        if raw.len() > MAX_HISTORY - self.len() {
            return Err(Reject::Capacity.into());
        }
        while !raw.is_empty() {
            let (part, rest) = raw.split_at(raw.len().min(PAGE - self.tail.len()));
            self.tail.extend_from_slice(part);
            if self.tail.len() == PAGE {
                self.pages.push(Arc::from(self.tail.as_slice()));
                self.tail.clear();
            }
            raw = rest;
        }
        Ok(())
    }

    pub(super) fn write(
        &self,
        w: &mut Writer,
        logical: Digest,
        physical: Digest,
        count: usize,
        native: &[u8],
    ) {
        w.reserve(72 + self.len() + native.len());
        w.put(&(native.len() as u32).to_be_bytes());
        w.put(&logical);
        w.put(&physical);
        w.put(&(count as u32).to_be_bytes());
        for page in &self.pages {
            w.put(page);
        }
        w.put(&self.tail);
        // Keep changing native files after all append-only bytes. Fixed page
        // boundaries in the immutable history now survive every SQL rotation.
        w.put(native);
    }

    fn slot(&self, subject: Id) -> [u8; 2] {
        // The live ledger admits only windows present at bootstrap. Revoke
        // cannot renumber the immutable roster, add a window or reuse a key.
        let slot = self
            .roster
            .binary_search_by_key(&subject, |p| p.0)
            .expect("approved principal");
        (slot as u16).to_be_bytes()
    }

    fn member(
        &self,
        out: &mut Vec<u8>,
        key: Key,
        m: &sql::Member,
        attachment: Option<&EventWrite>,
    ) {
        out.extend(self.slot(key.subject));
        out.extend(key.request.get().to_be_bytes());
        out.extend(m.claim.token.get().to_be_bytes());
        out.extend(m.claim.task.to_be_bytes());
        out.extend(m.claim.expected.to_be_bytes());
        // Live batch_charge limits the whole group to 64 KiB including
        // nonempty headers, so an individual frame length fits in u16.
        out.extend((m.delta.len() as u16).to_be_bytes());
        match m.reply {
            sql::Reply::Updated(row) => {
                out.push(1);
                out.extend(row.stamp.to_be_bytes());
                if let Some(write) = attachment {
                    let change = write.change_bytes();
                    out.extend((change.len() as u32).to_be_bytes());
                    out.extend(change);
                }
            }
            sql::Reply::Miss(nonce) => {
                out.push(0);
                out.extend(nonce.to_be_bytes());
                // A Miss commits to the v2 input without publishing an event.
                if let Some(write) = attachment {
                    out.extend(write.request().fingerprint);
                }
            }
        }
    }

    pub(super) fn append(
        &mut self,
        ticket: Ticket,
        action: &Action,
        outcome: Outcome,
    ) -> Result<()> {
        let kind = match outcome {
            Err(rejection) => {
                REJECT
                    + REJECTIONS
                        .iter()
                        .position(|r| *r == rejection)
                        .expect("known rejection") as u8
            }
            Ok(_) => match action {
                Action::Write(keys, _) => keys.len() as u8,
                Action::Events(items, _) => 16 + items.len() as u8,
                Action::Cancel(..) => CANCEL,
                Action::Change(Control::Revoke(_)) => REVOKE,
                Action::Change(Control::Fence(_)) => FENCE,
                Action::Change(Control::Activate) => ACTIVATE,
                Action::Change(Control::Freeze(_)) => FREEZE,
            },
        };
        let mut out = Vec::with_capacity(128);
        // Runs of empty term slots need no per-slot storage. The absolute
        // applied index in the header covers a final run, including genesis.
        let skipped = ticket.index - self.last - 1;
        if skipped > 0 {
            out.push(kind | GAP);
            out.extend(skipped.to_be_bytes());
        } else {
            out.push(kind);
        }
        out.extend(ticket.digest);
        if let Ok(head) = outcome {
            match action {
                Action::Write(keys, candidate) => {
                    out.extend(head.root);
                    for (&key, m) in keys.iter().zip(&candidate.members) {
                        self.member(&mut out, key, m, None);
                    }
                }
                Action::Events(items, candidate) => {
                    out.extend(head.root);
                    for (item, m) in items.iter().zip(&candidate.members) {
                        self.member(&mut out, item.request().key, m, Some(item));
                    }
                }
                Action::Cancel(subject, r) => {
                    out.extend(self.slot(*subject));
                    out.extend(r.key.request.get().to_be_bytes());
                    out.extend(r.fingerprint);
                }
                Action::Change(Control::Revoke(id)) => out.extend(self.slot(*id)),
                Action::Change(Control::Fence(id)) => out.push(id.get() as u8),
                Action::Change(Control::Activate) => {}
                Action::Change(Control::Freeze(id)) => out.extend(id.get().to_be_bytes()),
            }
        }
        self.put(&out)?;
        self.index(kind);
        self.last = ticket.index;
        Ok(())
    }

    fn principal(&self, r: &mut Reader<'_>) -> Result<(Id, u64)> {
        self.roster
            .get(usize::from(r.u16()?))
            .copied()
            .ok_or(Error::Inconsistent)
    }

    fn key(&self, r: &mut Reader<'_>) -> Result<Key> {
        let (subject, epoch) = self.principal(r)?;
        Ok(Key {
            subject,
            epoch,
            request: r.id()?,
        })
    }

    fn decode_member<'a>(
        &self,
        r: &mut Reader<'a>,
        attached: bool,
        stamps: &mut [i64],
    ) -> Result<events::Recorded<'a>> {
        let key = self.key(r)?;
        let operation = r.id()?;
        let task = r.u16()?;
        let expected = r.u32()?;
        let claim = Claim {
            operation,
            task,
            expected,
        };
        let frame_bytes = r.u16()?;
        let [which] = r.fixed()?;
        let random = i64::from_be_bytes(r.fixed()?);
        if !(1..=stamps.len()).contains(&usize::from(task)) {
            return Err(Error::Inconsistent);
        }
        let reply = match which {
            0 => sql::Reply::Miss(random),
            1 => {
                stamps[usize::from(task - 1)] = random;
                sql::Reply::Updated(Row {
                    task,
                    version: expected.checked_add(1).ok_or(Error::Inconsistent)?,
                    stamp: random,
                })
            }
            _ => return Err(Error::Inconsistent),
        };
        let mut change: &[u8] = &[];
        let fingerprint = if !attached {
            claim.fingerprint()
        } else if which == 0 {
            r.fixed()?
        } else {
            change = r.blob()?;
            EventWrite::from_change(key, claim, change)?
                .request()
                .fingerprint
        };
        Ok(events::Recorded {
            task,
            expected,
            request: Request { key, fingerprint },
            operation: Operation {
                id: operation,
                semantics: fingerprint,
            },
            frame_bytes,
            result: reply.bytes(),
            change,
        })
    }
}

/// This state remains unreachable to clients until all records, the exact
/// native image, materialization offsets and the two final roots agree.
struct Rebuild {
    seed: Digest,
    journal: Journal,
    frozen: Option<Freeze>,
    ledger: state::Ledger,
    events: events::Restorer,
    outcomes: BTreeMap<u64, (Digest, Outcome)>,
    charged: usize,
    stamps: Vec<i64>,
}

impl Rebuild {
    fn data(&mut self, kind: u8, r: &mut Reader<'_>) -> Result<Head> {
        let root = r.fixed()?;
        let count = usize::from((kind - 1) % 16 + 1);
        let mut members = Vec::with_capacity(count);
        for _ in 0..count {
            members.push(self.journal.decode_member(r, kind > 16, &mut self.stamps)?);
        }
        self.charged += sql::batch_charge(members.iter().map(|m| usize::from(m.frame_bytes)))?;
        let head = self
            .events
            .append(&mut self.ledger, root, &members)
            .map_err(event_error)?;
        let retained = self.ledger.retention();
        if sql::generation_due(head.cut - retained.materialized_cut, self.charged) {
            self.charged = 0;
            return self
                .ledger
                .materialize(head, retained.offset)
                .map(|()| head)
                .map_err(Error::from);
        }
        Ok(head)
    }

    fn control(&mut self, kind: u8, r: &mut Reader<'_>, ticket: Ticket) -> Result<Head> {
        let head = self.ledger.head();
        let a = head.authority;
        let (action, decision) = match kind {
            CANCEL => {
                let key = self.journal.key(r)?;
                let request = Request {
                    key,
                    fingerprint: r.fixed()?,
                };
                (
                    Action::Cancel(key.subject, request),
                    self.ledger.cancel(a, key.subject, request),
                )
            }
            REVOKE => {
                let (subject, _) = self.journal.principal(r)?;
                (
                    Action::Change(Control::Revoke(subject)),
                    self.ledger.revoke(a, subject),
                )
            }
            FENCE => {
                let [n] = r.fixed()?;
                if !(1..=3).contains(&n) {
                    return Err(Error::Inconsistent);
                }
                let owner = Id::new(n.into()).expect("validated member");
                (
                    Action::Change(Control::Fence(owner)),
                    self.ledger.fence(a, owner).map(|_| ()),
                )
            }
            FREEZE => {
                let id = r.id()?;
                self.frozen = Some(Freeze {
                    id,
                    index: ticket.index,
                });
                (Action::Change(Control::Freeze(id)), Ok(()))
            }
            ACTIVATE => (
                Action::Change(Control::Activate),
                self.ledger.activate(head),
            ),
            _ => return Err(Error::Inconsistent),
        };
        decision?;
        // Control commands retain every original field. Data commands no
        // longer have the historical frames required to recompute tickets.
        let bytes = action.encode(self.seed, head);
        if ticket != Ticket::new(ticket.index, &bytes) {
            return Err(Error::Inconsistent);
        }
        Ok(self.ledger.head())
    }

    fn record(&mut self, r: &mut Reader<'_>, applied: u64) -> Result<()> {
        let [tag] = r.fixed()?;
        let kind = tag & !GAP;
        let mut prior = self.journal.last;
        if tag & GAP != 0 {
            let n = r.u64()?;
            if n == 0 {
                return Err(Error::Inconsistent);
            }
            prior = prior.checked_add(n).ok_or(Error::Inconsistent)?;
        }
        if prior >= applied {
            return Err(Error::Inconsistent);
        }
        let ticket = Ticket {
            index: prior + 1,
            digest: r.fixed()?,
        };
        let outcome = match kind {
            1..=32 | CANCEL | FREEZE if self.frozen.is_some() => return Err(Error::Inconsistent),
            1..=32 => Ok(self.data(kind, r)?),
            REJECT.. => Err(*REJECTIONS
                .get(usize::from(kind - REJECT))
                .ok_or(Error::Inconsistent)?),
            _ => Ok(self.control(kind, r, ticket)?),
        };
        self.journal.index(kind);
        self.journal.last = ticket.index;
        self.outcomes.insert(ticket.index, (ticket.digest, outcome));
        Ok(())
    }
}

impl Projection {
    /// Legacy snapshots contain no per-cut format. An all-Miss event
    /// transaction is indistinguishable there without the original evidence.
    pub(super) fn requires_original(&self, cut: u64) -> bool {
        self.history
            .as_ref()
            .is_none_or(|h| h.requires_original(cut))
    }

    pub(super) fn load_journal(
        &self,
        index: u64,
        physical: &[u8],
        mut r: Reader<'_>,
    ) -> Result<Self> {
        let logical = r.fixed::<32>()?;
        let seal = r.fixed()?;
        let count = r.u32()?;
        let encoded = r.remaining();
        let original = self.history.as_ref().ok_or(Error::Inconsistent)?;
        let baseline = self.local.borrow().owner.baseline().clone();
        let mut restored = Rebuild {
            seed: self.seed,
            frozen: None,
            journal: Journal {
                roster: original.roster.clone(),
                limits: original.limits,
                original: vec![true],
                pages: Vec::new(),
                tail: Vec::new(),
                last: 0,
            },
            ledger: state::Ledger::bootstrap(
                self.genesis.authority,
                self.genesis.root,
                original.roster.iter().copied().collect(),
                original.limits,
            ),
            events: events::Restorer::new(self.genesis, self.limits).map_err(event_error)?,
            outcomes: BTreeMap::new(),
            charged: 0,
            stamps: vec![0; usize::from(baseline.tasks)],
        };
        restored.journal.put(encoded)?;
        for _ in 0..count {
            restored.record(&mut r, index)?;
        }
        r.finish()?;
        let head = restored.ledger.head();
        if head.root != logical {
            return Err(Error::Inconsistent);
        }
        let owner = sql::Runtime::default().restore(baseline, physical, digest(physical))?;
        if owner.generation_bytes() != Ok(restored.charged)
            || !owner.rows().is_ok_and(|rows| {
                rows.iter()
                    .zip(restored.stamps)
                    .all(|(row, stamp)| row.stamp == stamp)
            })
        {
            return Err(Error::Inconsistent);
        }
        Ok(Self {
            group: self.group,
            seed: self.seed,
            genesis: self.genesis,
            limits: self.limits,
            control_reserve: self.control_reserve,
            active: restored.ledger.active(),
            frozen: restored.frozen,
            ledger: restored.ledger,
            events: restored.events.finish(seal),
            adopted: sql::Head {
                cut: head.cut,
                root: seal,
            },
            local: RefCell::new(Local {
                owner,
                pinned: None,
            }),
            applied: index,
            outcomes: restored.outcomes,
            history: Some(restored.journal),
        })
    }
}
