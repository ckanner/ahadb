//! The committed log is the durable authority. This projection is rebuilt
//! from an authenticated seed, a certified image if present and a committed tail.
use super::*;
use std::{cell::RefCell, collections::BTreeSet};
use wire::Action;

#[path = "driver.rs"]
mod driver;
pub use driver::{Certified, Installer, Node, Open, Recovery, Transfer};
#[path = "history.rs"]
mod history;
#[path = "snapshot.rs"]
mod snapshot;

struct Local {
    owner: sql::Owner,
    pinned: Option<(Ticket, sql::Head)>,
}

pub(super) struct Projection {
    group: Group,
    seed: Digest,
    ledger: state::Ledger,
    genesis: Head,
    limits: events::Limits,
    control_reserve: u128,
    events: events::Projection,
    active: bool,
    frozen: Option<Freeze>,
    adopted: sql::Head,
    local: RefCell<Local>,
    outcomes: BTreeMap<u64, (Digest, std::result::Result<Head, Reject>)>,
    applied: u64,
    history: Option<history::Journal>,
}

fn op(claim: Claim) -> state::Operation {
    state::Operation {
        id: claim.operation,
        semantics: claim.fingerprint(),
    }
}

fn batch(
    head: Head,
    keys: &[Key],
    candidate: &sql::Candidate,
    physical: sql::Head,
) -> state::Batch {
    let items = keys
        .iter()
        .copied()
        .zip(&candidate.members)
        .map(|(key, member)| {
            let claim = Claim {
                task: member.claim.task,
                expected: member.claim.expected,
                operation: member.claim.token,
            };
            (claim.bind(key).request, op(claim), None)
        });
    complete(head, candidate, physical, items)
}

fn complete<'a>(
    head: Head,
    candidate: &sql::Candidate,
    physical: sql::Head,
    items: impl Iterator<Item = (Request, Operation, Option<&'a [u8]>)>,
) -> state::Batch {
    let members = items
        .zip(&candidate.members)
        .map(|((request, operation, change), member)| {
            let mut events = Vec::from(physical.root);
            events.extend(member.offset.to_be_bytes());
            // The request still commits to the full input for a Miss, but an
            // unsuccessful conditional update must never create a visible effect.
            if let (sql::Reply::Updated(_), Some(bytes)) = (member.reply, change) {
                events.extend(bytes);
            }
            state::Member {
                request,
                operation: Some(operation),
                guard: None,
                delta: member.delta.clone(),
                result: member.reply.bytes().into(),
                events: events.into(),
            }
        })
        .collect();
    state::Batch::new(head, members)
}

fn event_error(error: EventError) -> Error {
    match error {
        EventError::Decision(reject) => reject.into(),
        EventError::Denied => Reject::Denied.into(),
        EventError::Conflict => Reject::OperationConflict.into(),
        EventError::Capacity => Reject::Capacity.into(),
        _ => Error::Inconsistent,
    }
}

impl Projection {
    pub(super) fn open(seed: Seed) -> Result<Self> {
        let group = seed.group();
        let history = Some(history::Journal::new(&seed));
        let adopted = seed.baseline.head()?;
        let owner = sql::Owner::recover(seed.baseline, &[], adopted)?;
        let control_reserve = snapshot::reserve_controls(seed.windows.len(), seed.limits);
        let ledger =
            state::Ledger::bootstrap(seed.authority, seed.digest, seed.windows, seed.limits);
        // No node-local choice may change which decisions fit. A zero ledger
        // budget already forbids every write, including the 40-byte envelope.
        let limits = events::Limits {
            // A published data cut always contains at least one receipt.
            max_cuts: seed.limits.max_entries,
            max_events: seed.limits.max_entries,
            max_bytes: std::num::NonZeroU64::new(seed.limits.max_retained_bytes)
                .unwrap_or(std::num::NonZeroU64::MIN),
        };
        let events =
            events::Projection::new(ledger.head(), limits).expect("fresh ledger at genesis");
        Ok(Self {
            group,
            seed: seed.digest,
            genesis: ledger.head(),
            limits,
            control_reserve,
            ledger,
            events,
            adopted,
            active: true,
            frozen: None,
            local: RefCell::new(Local {
                owner,
                pinned: None,
            }),
            outcomes: BTreeMap::new(),
            applied: 0,
            history,
        })
    }

    pub(super) fn head(&self) -> Head {
        self.ledger.head()
    }

    fn writable(&self) -> Result<()> {
        match self.frozen {
            None => Ok(()),
            Some(_) => Err(Reject::Fenced.into()),
        }
    }

    // Apply this both before proposing and again in log order. A freeze
    // changes neither the data cut nor the owner epoch, so an old command
    // can still match the exact same basis after the fence.
    fn admit(&self, action: &Action) -> Result<()> {
        match action {
            Action::Change(Control::Revoke(_) | Control::Activate | Control::Fence(_)) => Ok(()),
            _ => self.writable(),
        }
    }

    pub(super) fn prepare(
        &self,
        node: Id,
        index: u64,
        base: Head,
        writes: &[Write],
    ) -> Result<Vec<u8>> {
        self.prepare_group(node, index, base, writes, None)
    }

    pub(super) fn prepare_events(
        &self,
        node: Id,
        index: u64,
        base: Head,
        events: &[EventWrite],
    ) -> Result<Vec<u8>> {
        wire::reserve(events)?;
        let writes: Vec<_> = events
            .iter()
            .map(|w| Write {
                claim: w.claim(),
                request: w.request(),
            })
            .collect();
        self.prepare_group(node, index, base, &writes, Some(events))
    }

    fn prepare_group(
        &self,
        node: Id,
        index: u64,
        base: Head,
        writes: &[Write],
        events: Option<&[EventWrite]>,
    ) -> Result<Vec<u8>> {
        self.writable()?;
        if !self.active || node != self.head().authority.owner || base != self.head() {
            return Err(Error::Unavailable);
        }
        if !(1..=sql::MAX_MEMBERS).contains(&writes.len()) {
            return Err(Error::Invalid);
        }
        let attachments = events
            .into_iter()
            .flatten()
            .map(|e| e.change_bytes().len())
            .sum();
        let mut claims = Vec::with_capacity(writes.len());
        let mut keys = BTreeSet::new();
        for (ordinal, &Write { request, claim }) in writes.iter().enumerate() {
            let key = request.key;
            if !keys.insert(key) || (events.is_none() && request.fingerprint != claim.fingerprint())
            {
                return Err(Error::Invalid);
            }
            let project = events.map(|items| items[ordinal].project());
            if !self.events.allows_claim(claim.task, key.subject, project) {
                return Err(Reject::Denied.into());
            }
            let operation = Operation {
                id: claim.operation,
                semantics: request.fingerprint,
            };
            // No private SQL retry for either an existing attempt or a
            // business id. This local hint can only refuse, never ACK.
            if !matches!(
                self.ledger
                    .lookup(base.authority, key.subject, request, None)?,
                state::Status::Unknown
            ) || self
                .ledger
                .resolve(base.authority, key.subject, operation, None)?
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
        // Prior identities and authorization retain their exact semantics
        // even after the journal has stopped admitting new requests.
        self.reserve_write(writes.len(), attachments)?;
        let mut local = self.local.borrow_mut();
        let (candidate, physical) = local.owner.prepare_sealed(&claims)?;
        let action = match events {
            None => Action::Write(writes.iter().map(|w| w.request.key).collect(), candidate),
            Some(items) => Action::Events(items.to_vec(), candidate),
        };
        let data = action.encode(self.seed, base);
        local.pinned = Some((Ticket::new(index, &data), physical));
        Ok(data)
    }

    fn adopt(
        &mut self,
        candidate: &sql::Candidate,
        approved: sql::Head,
        data: state::Batch,
    ) -> Result<()> {
        self.events
            .apply(&mut self.ledger, &data)
            .map_err(event_error)?;
        // No read, reply or packet may escape if physical adoption fails.
        self.local.get_mut().owner.apply(candidate, approved)?;
        self.adopted = approved;
        self.release_frames()
    }

    fn release_frames(&mut self) -> Result<()> {
        let (cut, offset) = self.local.get_mut().owner.materialized()?;
        if cut == self.adopted.cut {
            // Any mismatch after an approved SQL adoption is structural.
            // Returning a semantic rejection here would publish a partial cut.
            self.ledger
                .materialize(self.head(), offset)
                .map_err(|_| Error::Inconsistent)?;
        }
        Ok(())
    }

    fn decide(&mut self, basis: Digest, action: &Action) -> Result<Head> {
        let head = self.head();
        if action.basis(head) != basis {
            return Err(Reject::Fenced.into());
        }
        self.admit(action)?;
        match action {
            Action::Change(Control::Freeze(id)) => {
                self.frozen = Some(Freeze {
                    id: *id,
                    index: self.applied + 1,
                });
            }
            Action::Change(Control::Revoke(id)) => self.ledger.revoke(head.authority, *id)?,
            Action::Change(Control::Fence(id)) => {
                if !matches!(id.get(), 1..=3) {
                    return Err(Error::Invalid);
                }
                self.ledger.fence(head.authority, *id)?;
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
            Action::Cancel(subject, r) => self.ledger.cancel(head.authority, *subject, *r)?,
            Action::Write(keys, candidate) => {
                let approved = candidate.commitment()?;
                let data = batch(head, keys, candidate, approved);
                self.adopt(candidate, approved, data)?;
            }
            Action::Events(writes, candidate) => {
                let approved = candidate.commitment()?;
                let items = writes
                    .iter()
                    .map(|w| (w.request(), w.operation(), Some(w.change_bytes())));
                let data = complete(head, candidate, approved, items);
                self.adopt(candidate, approved, data)?;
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
            let outcome = match self.decide(basis, &action) {
                Ok(head) => Ok(head),
                Err(Error::Rejected(reject)) => {
                    if let Some(proof) = pending {
                        self.local.get_mut().owner.discard_rejected(proof)?;
                    }
                    Err(reject)
                }
                Err(error) => return Err(error),
            };
            if let Some(history) = &mut self.history {
                history.append(ticket, &action, outcome)?;
            }
            self.outcomes.insert(entry.index, (ticket.digest, outcome));
        }
        self.applied = entry.index;
        Ok(())
    }

    pub(super) fn read(&self, query: Query) -> std::result::Result<Answer, Reject> {
        let head = self.head();
        let a = head.authority;
        match query {
            Query::FreezeStatus => Ok(Answer::FreezeStatus {
                head,
                frozen: self.frozen,
            }),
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
                if !self.events.allows_claim(task, subject, None) {
                    return Err(Reject::Denied);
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

    fn read_events(&self, query: EventQuery) -> events::Result<EventAnswer> {
        let head = self.adopted_head().ok_or(EventError::Inconsistent)?;
        let ledger = &self.ledger;
        let events = &self.events;
        Ok(match query {
            EventQuery::Row { access, task } => {
                EventAnswer::Row(events.row(ledger, access, task)?.cloned().map(Box::new))
            }
            EventQuery::Search {
                access,
                model,
                tag,
                embedding,
                k,
            } => {
                let hits = events.search(
                    ledger,
                    access,
                    events::Search {
                        model,
                        tag,
                        embedding: &embedding,
                        k,
                    },
                )?;
                EventAnswer::Hits(
                    hits.into_iter()
                        .map(|h| EventHit {
                            task: h.row.task,
                            revision: h.row.revision,
                            stamp: h.row.stamp,
                            score: h.score,
                        })
                        .collect(),
                )
            }
            EventQuery::Watch {
                access,
                previous,
                limit,
            } => {
                let page = events.page(
                    ledger,
                    access,
                    previous.as_ref().map(|v| v.as_slice()),
                    limit,
                )?;
                return page.events(ledger).map(|rows| EventAnswer::Page {
                    snapshot_cut: page.snapshot_cut(),
                    covered_through: page.covered_through(),
                    resume: page.resume().try_into().expect("fixed cursor"),
                    events: rows.iter().copied().cloned().collect(),
                });
            }
            EventQuery::Resolve { access, write } => {
                ledger.authorize(access.head, access.subject)?;
                if access.subject != write.request().key.subject
                    || access.project != write.project()
                {
                    return Err(EventError::Denied);
                }
                EventAnswer::Operation(ledger.resolve(
                    head.authority,
                    access.subject,
                    write.operation(),
                    Some(head),
                )?)
            }
            EventQuery::Install { access, path } => {
                let inbox = events::Inbox::create(&path, ledger, access)?;
                return inbox.checkpoint().map(EventAnswer::Installed);
            }
            EventQuery::Deliver {
                access,
                path,
                minimum,
                limit,
            } => {
                let mut inbox = events::Inbox::recover(&path, ledger, access, minimum)?;
                let page = inbox
                    .resume()
                    .and_then(|cursor| events.page(ledger, access, cursor, limit))?;
                let receipt = page.deliver(ledger, access, &mut inbox)?;
                return inbox.count().map(|count| EventAnswer::Delivered {
                    receipt,
                    resume: page.resume().try_into().expect("fixed cursor"),
                    count,
                });
            }
        })
    }

    fn adopted_head(&self) -> Option<Head> {
        let head = self.head();
        (self.adopted.cut == head.cut
            && self.local.borrow().owner.head() == Ok(self.adopted)
            && self.events.at_head(head)
            && (head.cut == 0 || self.events.physical_root() == Some(self.adopted.root)))
        .then_some(head)
    }
}

impl raft::Machine for Projection {
    fn apply(&mut self, group: Group, entry: &raft::Entry) -> raft::Result<()> {
        self.apply_entry(group, entry)
            .map_err(|_| raft::Error::Application)
    }

    fn snapshot(&self, group: Group, index: u64) -> raft::Result<Vec<u8>> {
        self.image(group, index)
            .map_err(|_| raft::Error::Application)
    }

    fn restore(&mut self, group: Group, index: u64, bytes: &[u8]) -> raft::Result<()> {
        self.install(group, index, bytes)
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
