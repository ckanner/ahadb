//! Volatile requests, private proofs and dispatch handles are not recovery
//! state. The outer certified image authenticates the exact ordered sections.

use super::*;
use ahadb_snapshot::{Error as FrameError, MAX_BYTES, Reader, Writer, digest};

const FORMAT: &[u8; 8] = b"AHATXS01";
// Leave both old encodings intact until the first successful freeze.
const FROZEN_JOURNAL: &[u8; 8] = b"AHATXS03";
const FROZEN_LEGACY: &[u8; 8] = b"AHATXS04";
const STOP: u8 = 128;
const HEADER: u128 = 96;
const OUTCOME: u128 = 113;
const CANCELLATION: u128 = 73 + OUTCOME;
const MEMBER: u128 = 105 + 15 + 60 + 6 + 118;
const CUT: u128 = 32 + 32 + OUTCOME;
const UNAPPLIED: u128 = CUT + MEMBER * sql::MAX_MEMBERS as u128 + raft::MAX_COMMAND as u128;

pub(super) const REJECTIONS: [Reject; 14] = [
    Reject::Fenced,
    Reject::Inactive,
    Reject::StaleBase,
    Reject::Denied,
    Reject::WrongWindow,
    Reject::IdentityMismatch,
    Reject::Cancelled,
    Reject::AlreadyCommitted,
    Reject::DuplicateRequest,
    Reject::OperationConflict,
    Reject::GuardConflict,
    Reject::Empty,
    Reject::Capacity,
    Reject::Exhausted,
];

impl From<FrameError> for Error {
    fn from(error: FrameError) -> Self {
        match error {
            FrameError::Capacity => Self::Rejected(Reject::Capacity),
            FrameError::Invalid => Self::Inconsistent,
        }
    }
}

/// Keep headroom for each configured cancellation, each principal's
/// revocation, an orderly fence and activation, and one migration freeze. Administrative spam can
/// exhaust the image and never authorizes eviction of an old outcome.
pub(super) fn reserve_controls(windows: usize, limits: Limits) -> u128 {
    (windows as u128 + 3) * OUTCOME + u128::from(limits.max_cancellations.get()) * CANCELLATION
}

impl Projection {
    fn reserve(&self, growth: u128) -> Result<()> {
        let logical = match &self.history {
            Some(h) => (history::HEADER + h.len()) as u128,
            None => {
                HEADER
                    + self.ledger.snapshot_size()
                    + self.events.snapshot_size()
                    + OUTCOME * self.outcomes.len() as u128
            }
        };
        let occupied = logical + sql::MAX_IMAGE_BYTES as u128;
        if occupied + growth > MAX_BYTES as u128 {
            return Err(Reject::Capacity.into());
        }
        Ok(())
    }

    pub(super) fn reserve_write(&self, count: usize, attachments: usize) -> Result<()> {
        // Only the executor with no uncommitted tail can start private SQL.
        self.reserve(self.control_reserve + CUT + MEMBER * count as u128 + attachments as u128)
    }

    pub(super) fn reserve_control(&self, outstanding: u64) -> Result<()> {
        // Cancellation may race a previously admitted write. Include every
        // earlier unresolved slot at its conservative maximum expansion.
        self.reserve(CANCELLATION + UNAPPLIED * u128::from(outstanding))
    }

    fn verify_image(&self) -> Result<()> {
        let local = self.local.borrow();
        let rows: Vec<_> = local
            .owner
            .rows()?
            .iter()
            .map(|r| (r.task, r.version, r.stamp))
            .collect();
        let r = self.ledger.retention();
        if local.pinned.is_some()
            || self.adopted_head().is_none()
            || self.active != self.ledger.active()
            || local.owner.offset() != Ok(r.offset)
            || local.owner.materialized() != Ok((r.materialized_cut, r.materialized_offset))
            || !self.events.matches_rows(&rows)
        {
            return Err(Error::Inconsistent);
        }
        Ok(())
    }

    pub(super) fn image(&self, group: Group, index: u64) -> Result<Vec<u8>> {
        if self.group != group || self.applied != index || index == 0 {
            return Err(Error::Inconsistent);
        }
        self.verify_image()?;
        let mut w = Writer::new(match (self.history.is_some(), self.frozen.is_some()) {
            (true, false) => history::FORMAT,
            (false, false) => FORMAT,
            (true, true) => FROZEN_JOURNAL,
            (false, true) => FROZEN_LEGACY,
        });
        w.put(&self.seed);
        w.put(&group.group.get().to_be_bytes());
        w.put(&group.group_incarnation.get().to_be_bytes());
        w.put(&index.to_be_bytes());
        if let Some(h) = &self.history {
            let physical = self.local.borrow().owner.snapshot()?;
            h.write(
                &mut w,
                self.head().root,
                self.adopted.root,
                self.outcomes.len(),
                &physical,
            );
            return w.finish().map_err(Error::from);
        }
        let (Ok(physical), Ok(logical), Ok(history)) = (
            self.local.borrow().owner.snapshot(),
            self.ledger.snapshot(),
            self.events.snapshot(),
        ) else {
            return Err(Error::Inconsistent);
        };
        w.blob(&physical);
        w.blob(&logical);
        w.blob(&history);
        w.put(&(self.outcomes.len() as u32).to_be_bytes());
        for (&at, (ticket, outcome)) in &self.outcomes {
            w.put(&at.to_be_bytes());
            w.put(ticket);
            if let Some(freeze) = self.frozen
                && at == freeze.index
            {
                w.put(&[STOP]);
                w.put(&freeze.id.get().to_be_bytes());
                continue;
            }
            match outcome {
                Ok(head) => {
                    w.put(&[0]);
                    w.put(&head.cut.to_be_bytes());
                    w.put(&head.root);
                    let auth = head.authority;
                    w.put(&auth.owner.get().to_be_bytes());
                    w.put(&auth.owner_epoch.to_be_bytes());
                    w.put(&auth.acl_version.to_be_bytes());
                }
                Err(rejection) => {
                    let code = REJECTIONS
                        .iter()
                        .position(|r| r == rejection)
                        .expect("known rejection");
                    w.put(&[code as u8 + 1]);
                }
            }
        }
        w.finish().map_err(Error::from)
    }

    pub(super) fn install(&mut self, group: Group, index: u64, bytes: &[u8]) -> Result<()> {
        if self.applied != 0
            || self.local.get_mut().pinned.is_some()
            || self.group != group
            || index == 0
        {
            return Err(Error::Inconsistent);
        }
        // The private Machine callback runs only after the host has certified
        // the complete image and its index. Child digests refer to those exact
        // authenticated slices. They are not independent sources of authority.
        let (format, compact, sealed) = match bytes.first_chunk::<8>() {
            Some(history::FORMAT) => (history::FORMAT, true, false),
            Some(FROZEN_JOURNAL) => (FROZEN_JOURNAL, true, true),
            Some(FROZEN_LEGACY) => (FROZEN_LEGACY, false, true),
            _ => (FORMAT, false, false),
        };
        let mut r = Reader::open(bytes, digest(bytes), format)?;
        if r.fixed::<32>()? != self.seed
            || r.id()? != group.group
            || r.id()? != group.group_incarnation
            || r.u64()? != index
        {
            return Err(Error::Inconsistent);
        }
        if compact {
            let native = r.u32()? as usize;
            let (prefix, physical) = r.split_suffix(native)?;
            let next = self.load_journal(index, physical, prefix)?;
            return self.install_verified(next, sealed);
        }
        let physical = r.blob()?;
        let logical = r.blob()?;
        let history = r.blob()?;
        let ledger = self.ledger.restore(logical, digest(logical))?;
        let events = events::Projection::restore(
            self.genesis,
            self.limits,
            &ledger,
            history,
            digest(history),
        )
        .map_err(event_error)?;
        let adopted = sql::Head {
            cut: ledger.head().cut,
            root: events.physical_root().unwrap_or(self.adopted.root),
        };
        let mut next = Self {
            group,
            seed: self.seed,
            genesis: self.genesis,
            limits: self.limits,
            control_reserve: self.control_reserve,
            active: ledger.active(),
            frozen: None,
            ledger,
            events,
            // The recovered native head must match the independently sealed
            // attachment root even when all members returned a Miss.
            adopted,
            local: RefCell::new(Local {
                owner: sql::Runtime::default().restore(
                    self.local.get_mut().owner.baseline().clone(),
                    physical,
                    digest(physical),
                )?,
                pinned: None,
            }),
            applied: index,
            history: None,
            outcomes: BTreeMap::new(),
        };
        next.load_outcomes(&mut r)?;
        r.finish()?;
        self.install_verified(next, sealed)
    }

    fn install_verified(&mut self, next: Self, sealed: bool) -> Result<()> {
        if next.frozen.is_some() != sealed {
            return Err(Error::Inconsistent);
        }
        next.verify_image()?;
        *self = next;
        Ok(())
    }

    fn load_outcomes(&mut self, r: &mut Reader<'_>) -> Result<()> {
        let mut previous = 0;
        let mut prior = self.genesis;
        for _ in 0..r.u32()? {
            let at = r.u64()?;
            if at <= previous || at > self.applied {
                return Err(Error::Inconsistent);
            }
            let digest = r.fixed()?;
            let [kind] = r.fixed()?;
            let outcome = if kind == STOP {
                let id = r.id()?;
                let bytes = Action::Change(Control::Freeze(id)).encode(self.seed, prior);
                if self.frozen.is_some() || Ticket::new(at, &bytes).digest != digest {
                    return Err(Error::Inconsistent);
                }
                self.frozen = Some(Freeze { id, index: at });
                Ok(prior)
            } else if kind == 0 {
                let cut = r.u64()?;
                let root = r.fixed()?;
                let owner = r.id()?;
                let owner_epoch = r.u64()?;
                let acl_version = r.u64()?;
                let before = prior.authority;
                let authority = Authority {
                    owner,
                    owner_epoch,
                    acl_version,
                    ..before
                };
                let head = Head {
                    cut,
                    root,
                    authority,
                };
                let changes = [
                    cut.checked_sub(prior.cut),
                    owner_epoch.checked_sub(before.owner_epoch),
                    acl_version.checked_sub(before.acl_version),
                ];
                // A successful entry can change at most one of the data cut,
                // the fenced owner epoch or the authorization generation.
                if !matches!(
                    changes,
                    [Some(0), Some(0), Some(0)]
                        | [Some(1), Some(0), Some(0)]
                        | [Some(0), Some(1), Some(0)]
                        | [Some(0), Some(0), Some(1)]
                ) || !matches!(owner.get(), 1..=3)
                    || (owner != before.owner && owner_epoch == before.owner_epoch)
                    || !self.events.includes(head)
                {
                    return Err(Error::Inconsistent);
                }
                if self.frozen.is_some() {
                    // Post-freeze no-ops must prove activation. Cancellation
                    // would otherwise leave this same head unchanged.
                    let activate = Action::Change(Control::Activate).encode(self.seed, prior);
                    if head.cut != prior.cut
                        || (head == prior && Ticket::new(at, &activate).digest != digest)
                    {
                        return Err(Error::Inconsistent);
                    }
                }
                prior = head;
                Ok(head)
            } else {
                Err(*REJECTIONS
                    .get(usize::from(kind - 1))
                    .ok_or(Error::Inconsistent)?)
            };
            self.outcomes.insert(at, (digest, outcome));
            previous = at;
        }
        if prior != self.head() {
            return Err(Error::Inconsistent);
        }
        Ok(())
    }
}
