//! The committed log is the durable authority. This projection is rebuilt
//! from the exact common seed and committed bytes on every cold start.
use super::*;
use std::{cell::RefCell, collections::BTreeSet};
use wire::Action;

#[path = "driver.rs"]
mod driver;
pub use driver::{Node, Open};

struct Local {
    owner: sql::Owner,
    pinned: Option<(Ticket, sql::Head)>,
}

pub(super) struct Projection {
    group: Group,
    seed: Digest,
    ledger: state::Ledger,
    active: bool,
    adopted: sql::Head,
    local: RefCell<Local>,
    outcomes: BTreeMap<u64, (Digest, std::result::Result<Head, Reject>)>,
    applied: u64,
}

fn op(claim: Claim) -> state::Operation {
    state::Operation {
        id: claim.operation,
        semantics: claim.fingerprint(),
    }
}

fn batch(
    head: Head,
    keys: Vec<Key>,
    candidate: &sql::Candidate,
    physical: sql::Head,
) -> state::Batch {
    let members = keys
        .into_iter()
        .zip(&candidate.members)
        .map(|(key, member)| {
            let claim = Claim {
                task: member.claim.task,
                expected: member.claim.expected,
                operation: member.claim.token,
            };
            // Bind the exact physical transition, including all offset and frame
            // boundaries, to each member's logical receipt. No external delivery.
            let mut event = Vec::from(physical.root);
            event.extend(member.offset.to_be_bytes());
            state::Member {
                request: claim.bind(key).request,
                operation: Some(op(claim)),
                guard: None,
                delta: member.delta.clone(),
                result: member.reply.bytes().into_boxed_slice(),
                events: event.into_boxed_slice(),
            }
        })
        .collect();
    state::Batch::new(head, members)
}

impl Projection {
    pub(super) fn open(seed: Seed) -> Result<Self> {
        let group = seed.group();
        let adopted = seed.baseline.head()?;
        let owner = sql::Owner::recover(seed.baseline, &[], adopted)?;
        Ok(Self {
            group,
            seed: seed.digest,
            ledger: state::Ledger::bootstrap(
                seed.authority,
                seed.digest,
                seed.windows,
                seed.limits,
            ),
            adopted,
            active: true,
            local: RefCell::new(Local {
                owner,
                pinned: None,
            }),
            outcomes: BTreeMap::new(),
            applied: 0,
        })
    }

    pub(super) fn head(&self) -> Head {
        self.ledger.head()
    }

    pub(super) fn prepare(
        &self,
        node: Id,
        index: u64,
        base: Head,
        writes: &[Write],
    ) -> Result<Vec<u8>> {
        if !self.active || node != self.head().authority.owner || base != self.head() {
            return Err(Error::Unavailable);
        }
        if !(1..=sql::MAX_MEMBERS).contains(&writes.len()) {
            return Err(Error::Invalid);
        }
        let mut claims = Vec::with_capacity(writes.len());
        let mut keys = BTreeSet::new();
        for &Write { request, claim } in writes {
            let key = request.key;
            if !keys.insert(key) || request.fingerprint != claim.fingerprint() {
                return Err(Error::Invalid);
            }
            // No private SQL retry for either an existing attempt or a
            // business id. This local hint can only refuse, never ACK.
            if !matches!(
                self.ledger
                    .lookup(base.authority, key.subject, request, None)?,
                state::Status::Unknown
            ) || self
                .ledger
                .resolve(base.authority, key.subject, op(claim), None)?
                != state::Resolution::Unknown
            {
                return Err(Error::LookupRequired);
            }
            claims.push(sql::Claim {
                token: claim.operation,
                task: claim.task,
                expected: claim.expected,
            });
        }
        let mut local = self.local.borrow_mut();
        let (candidate, physical) = local.owner.prepare_sealed(&claims)?;
        let action = Action::Write(writes.iter().map(|w| w.request.key).collect(), candidate);
        let data = action.encode(self.seed, base);
        local.pinned = Some((Ticket::new(index, &data), physical));
        Ok(data)
    }

    fn decide(&mut self, basis: Digest, action: Action) -> Result<Head> {
        let head = self.head();
        if action.basis(head) != basis {
            return Err(Reject::Fenced.into());
        }
        match action {
            Action::Change(Control::Revoke(id)) => self.ledger.revoke(head.authority, id)?,
            Action::Change(Control::Fence(id)) => {
                if !matches!(id.get(), 1..=3) {
                    return Err(Error::Invalid);
                }
                self.ledger.fence(head.authority, id)?;
                self.active = false;
            }
            Action::Change(Control::Activate) => {
                let verified = self.adopted_head().ok_or(Error::Inconsistent)?;
                return self
                    .ledger
                    .activate(verified)
                    .map(|()| {
                        self.active = true;
                        head
                    })
                    .map_err(Error::from);
            }
            Action::Cancel(subject, r) => self.ledger.cancel(head.authority, subject, r)?,
            Action::Write(keys, candidate) => {
                let approved = candidate.commitment()?;
                let data = batch(head, keys, &candidate, approved);
                self.ledger.apply(&data)?;
                // If this fails the Raft host isolates the entire projection.
                // No reply, subsequent state or peer message can escape.
                self.local.get_mut().owner.apply(&candidate, approved)?;
                self.adopted = approved;
            }
        }
        Ok(self.head())
    }

    fn apply_entry(&mut self, group: Group, entry: &raft::Entry) -> Result<()> {
        if self.group != group || entry.index != self.applied + 1 {
            return Err(Error::Inconsistent);
        }
        let data = entry.data.as_ref();
        let ticket = Ticket::new(entry.index, data);
        let mut pending = None;
        if let Some((ours, proof)) = self.local.get_mut().pinned.take() {
            if ours.index != ticket.index {
                return Err(Error::Inconsistent);
            }
            if ours != ticket {
                // A different command in this *committed* slot rules out
                // adoption of the previous private pending transaction.
                self.local.get_mut().owner.discard_rejected(proof)?;
            } else {
                pending = Some(proof);
            }
        }
        if !data.is_empty() {
            let (basis, action) = wire::decode(data, self.seed)?;
            let outcome = match self.decide(basis, action) {
                Ok(head) => Ok(head),
                Err(Error::Rejected(reject)) => {
                    if let Some(proof) = pending {
                        self.local.get_mut().owner.discard_rejected(proof)?;
                    }
                    Err(reject)
                }
                Err(error) => return Err(error),
            };
            self.outcomes.insert(entry.index, (ticket.digest, outcome));
        }
        self.applied = entry.index;
        Ok(())
    }

    pub(super) fn read(&self, query: Query) -> std::result::Result<Answer, Reject> {
        let head = self.head();
        let a = head.authority;
        match query {
            Query::Inspect => Ok(Answer::View {
                head,
                active: self.active,
            }),
            Query::Outcome(ticket) => {
                if ticket.index > self.applied {
                    return Ok(Answer::Unknown);
                }
                Ok(match self.outcomes.get(&ticket.index) {
                    Some((hash, outcome)) if *hash == ticket.digest => Answer::Applied(*outcome),
                    _ => Answer::Superseded,
                })
            }
            Query::Task { scope, .. }
            | Query::Lookup { scope, .. }
            | Query::Resolve { scope, .. }
                if scope != a.scope =>
            {
                Err(Reject::Denied)
            }
            Query::Task { subject, task, .. } => {
                self.ledger.authorize(head, subject)?;
                let local = self.local.borrow();
                let rows = local.owner.rows().map_err(|_| Reject::Inactive)?;
                if self.adopted_head().is_none() {
                    return Ok(Answer::PendingApply);
                }
                let row = task
                    .checked_sub(1)
                    .and_then(|index| rows.get(usize::from(index)))
                    .copied();
                Ok(Answer::Task { cut: head.cut, row })
            }
            Query::Resolve { subject, claim, .. } => Ok(Answer::Operation(self.ledger.resolve(
                a,
                subject,
                op(claim),
                self.adopted_head(),
            )?)),
            Query::Lookup {
                subject, request, ..
            } => Ok(
                match self
                    .ledger
                    .lookup(a, subject, request, self.adopted_head())?
                {
                    state::Status::Unknown => Answer::Unknown,
                    state::Status::Cancelled => Answer::Cancelled,
                    state::Status::PendingApply => Answer::PendingApply,
                    state::Status::Committed {
                        cut,
                        ordinal,
                        result,
                    } => Answer::Committed(Receipt {
                        cut,
                        ordinal,
                        result: result.into(),
                    }),
                },
            ),
        }
    }

    fn adopted_head(&self) -> Option<Head> {
        let head = self.head();
        (self.adopted.cut == head.cut && self.local.borrow().owner.head() == Ok(self.adopted))
            .then_some(head)
    }
}

impl raft::Machine for Projection {
    fn apply(&mut self, group: Group, entry: &raft::Entry) -> raft::Result<()> {
        self.apply_entry(group, entry)
            .map_err(|_| raft::Error::Application)
    }
}

impl Ticket {
    pub(super) fn new(index: u64, data: &[u8]) -> Self {
        Self {
            index,
            digest: Sha256::digest(data).into(),
        }
    }
}
