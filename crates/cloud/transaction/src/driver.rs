//! Expose only authenticated replica inputs and typed proposals. A client
//! receipt can only leave the node with an operation-specific read barrier.
use super::*;
use std::path::Path;

#[path = "transfer.rs"]
mod transfer;
pub use transfer::{Certified, Installer, Transfer};

enum Pending {
    Ordinary(Query),
    Receipts(Box<[ReceiptCheck]>),
    Events(Box<EventQuery>),
}

pub struct Node {
    host: raft::Host<Projection>,
    group: Group,
    seed: Digest,
    node: Id,
    pending: Option<(ReadId, Pending)>,
}

#[derive(Clone, Copy, Debug)]
pub enum Open {
    Create,
    Fenced,
    Exact(Progress),
}

/// The caller authenticates each voter using the frozen roster and retains
/// the certified transition separately from the volume being recovered.
pub enum Recovery<'a> {
    Compacted(&'a [Proof; 3]),
    Transition {
        previous: Option<&'a [Proof; 3]>,
        next: &'a [Proof; 3],
    },
}

enum Start<'a> {
    Original(Open),
    Rolling(Progress, Recovery<'a>),
    Certified(Progress, Certified<'a>),
}

impl Node {
    pub fn open(
        path: &Path,
        identity: Identity,
        boot: Id,
        seed: Seed,
        expected: Digest,
        mode: Open,
    ) -> Result<Self> {
        Self::start(path, identity, boot, seed, expected, Start::Original(mode))
    }

    /// Reopen at an independently witnessed exact tip. A certified historical
    /// cut alone cannot determine the latest committed suffix.
    pub fn recover_at(
        path: &Path,
        identity: Identity,
        boot: Id,
        seed: Seed,
        expected: Digest,
        tip: Progress,
        recovery: Recovery<'_>,
    ) -> Result<Self> {
        Self::start(
            path,
            identity,
            boot,
            seed,
            expected,
            Start::Rolling(tip, recovery),
        )
    }

    fn start(
        path: &Path,
        identity: Identity,
        boot: Id,
        seed: Seed,
        expected: Digest,
        mode: Start<'_>,
    ) -> Result<Self> {
        let group = seed.group();
        let machine = Self::machine(identity, seed, expected)?;
        let host = match mode {
            Start::Original(Open::Create) => {
                raft::Host::create(path, identity, &[group], boot, machine)?
            }
            Start::Original(Open::Fenced) => {
                raft::Host::recover(path, identity, &[group], boot, machine)?
            }
            Start::Original(Open::Exact(progress)) => {
                raft::Host::recover_exact(path, identity, &[(group, progress)], boot, machine)?
            }
            Start::Rolling(tip, Recovery::Compacted(proofs)) => {
                raft::Host::recover_compacted(path, identity, (group, tip), proofs, boot, machine)?
            }
            Start::Rolling(tip, Recovery::Transition { previous, next }) => {
                raft::Host::reconcile(path, identity, (group, tip), previous, next, boot, machine)?
            }
            Start::Certified(tip, Certified::Compacted(votes)) => {
                raft::Host::recover_certified(path, identity, (group, tip), votes, boot, machine)?
            }
            Start::Certified(tip, Certified::Transition { previous, next }) => {
                raft::Host::reconcile_certified(
                    path,
                    identity,
                    (group, tip),
                    previous,
                    next,
                    boot,
                    machine,
                )?
            }
        };
        Ok(Self::from_host(identity, group, expected, host))
    }

    fn machine(identity: Identity, seed: Seed, expected: Digest) -> Result<Projection> {
        if seed.digest() != expected || identity.deployment != seed.authority.scope.deployment {
            return Err(Error::Inconsistent);
        }
        Projection::open(seed)
    }

    fn from_host(
        identity: Identity,
        group: Group,
        expected: Digest,
        host: raft::Host<Projection>,
    ) -> Self {
        Self {
            host,
            group,
            seed: expected,
            node: identity.node,
            pending: None,
        }
    }

    /// Freeze a certified-cut candidate. Does not publish any new read lease.
    pub fn prove(&mut self) -> Result<Proof> {
        self.host.prove(self.group).map_err(Error::from)
    }

    /// Rebuild a lost candidate from a fresh, independent installation.
    pub fn rebuild_candidate(&mut self, proofs: &[Proof; 3], seed: Seed) -> Result<()> {
        let fresh = self.fresh(seed)?;
        self.host
            .rebuild_candidate(self.group, proofs, fresh)
            .map_err(Error::from)
    }

    fn fresh(&self, seed: Seed) -> Result<Projection> {
        if seed.digest() != self.seed {
            return Err(Error::Inconsistent);
        }
        Projection::open(seed)
    }

    pub fn compact(&mut self, proofs: &[Proof; 3]) -> Result<()> {
        self.host.compact(self.group, proofs).map_err(Error::from)
    }

    /// Export only a certified historical image to an authenticated archive
    /// worker. It conveys no live read grant or current-tip guarantee.
    pub fn export_snapshot(&mut self, votes: &raft::Certificate) -> Result<Vec<u8>> {
        self.host
            .export_snapshot(self.group, votes)
            .map_err(Error::from)
    }

    /// The archive worker additionally authenticates both endpoint witnesses
    /// before using this internal entry or exposing any derived data.
    pub fn committed_entry(&mut self, index: u64) -> Result<raft::Entry> {
        self.host
            .committed_entry(self.group, index)
            .map_err(Error::from)
    }

    /// Diagnostics only. Never use a ready flag as a read lease.
    pub fn status(&self) -> Result<raft::Status> {
        self.host.status(self.group).map_err(Error::from)
    }

    pub fn campaign(&mut self) -> Result<Output> {
        self.step(raft::Event::Campaign, None)
    }
    pub fn tick(&mut self) -> Result<Output> {
        self.step(raft::Event::Tick, None)
    }

    pub fn receive(&mut self, from: u64, envelope: Envelope) -> Result<Output> {
        if self.seed != envelope.seed {
            return Err(Error::Inconsistent);
        }
        self.step(
            raft::Event::Receive {
                from,
                packet: Box::new(envelope.packet),
            },
            None,
        )
    }

    /// One outstanding read per group. Disconnected callers must not rebind
    /// the response to a new request. A new term disposes of the waiter.
    pub fn read(&mut self, query: Query) -> Result<Output> {
        self.step(raft::Event::Read, Some(Pending::Ordinary(query)))
    }

    /// Freeze the complete set before starting ReadIndex. Later arrivals must
    /// use a new barrier, even when the current confirmation has not arrived.
    pub fn read_receipts(&mut self, lookups: &[Lookup]) -> Result<Output> {
        self.check_batch(lookups.iter().map(|&lookup| ReceiptCheck {
            lookup,
            attempted: None,
        }))
    }

    /// Trusted caller supplies only targets from the already verified write
    /// payloads. Recheck their project bindings at the lookup's ReadIndex.
    pub fn read_attempts(&mut self, checks: &[ReceiptCheck]) -> Result<Output> {
        self.check_batch(checks.iter().copied())
    }

    fn check_batch(
        &mut self,
        items: impl ExactSizeIterator<Item = ReceiptCheck>,
    ) -> Result<Output> {
        if !(1..=sql::MAX_MEMBERS).contains(&items.len()) {
            return Err(Error::Invalid);
        }
        self.step(raft::Event::Read, Some(Pending::Receipts(items.collect())))
    }

    /// Shares the same single outstanding read and quorum barrier as read().
    /// Reject unbounded buffers before reserving the waiter.
    pub fn read_events(&mut self, query: EventQuery) -> Result<Output> {
        if !query.bounded() {
            return Err(Error::Invalid);
        }
        // Election alone cannot activate dispatch. The immutable grant must
        // name this owner and still match the adopted head at the barrier.
        if let EventQuery::Install { access, .. } | EventQuery::Deliver { access, .. } = &query
            && access.head.authority.owner != self.node
        {
            return Err(Error::Unavailable);
        }
        self.step(raft::Event::Read, Some(Pending::Events(Box::new(query))))
    }

    /// Caller must have verified the subject, scope, request epoch, and
    /// write permission for each key. Only the designated elected executor
    /// may stage SQL, with no earlier undecided slot in front of it.
    pub fn write(&mut self, base: Head, writes: &[Write]) -> Result<Output> {
        let (index, machine) = self.executor()?;
        let data = machine.prepare(self.node, index, base, writes)?;
        self.step(raft::Event::Propose(data), None)
    }

    /// The host checks each subject's project permission before admission.
    /// All event inputs, even missed updates, are bound in the proposal.
    pub fn write_events(&mut self, base: Head, writes: &[EventWrite]) -> Result<Output> {
        let (index, machine) = self.executor()?;
        let data = machine.prepare_events(self.node, index, base, writes)?;
        self.step(raft::Event::Propose(data), None)
    }

    fn executor(&self) -> Result<(u64, &Projection)> {
        let (status, machine) = self.host.inspect(self.group)?;
        if !status.ready
            || status.applied != status.progress.last_index
            || !matches!(self.host.can_propose(self.group), Ok(true))
        {
            return Err(Error::Unavailable);
        }
        Ok((status.applied + 1, machine))
    }

    pub fn cancel(
        &mut self,
        authority: Authority,
        subject: Id,
        request: Request,
    ) -> Result<Output> {
        let current = self.host.local()?.head();
        self.propose(
            Head {
                authority,
                ..current
            },
            Action::Cancel(subject, request),
        )
    }

    /// Trusted, separately authorized control plane. A fence and activation
    /// are distinct decisions. Activation needs the post-fence exact head.
    pub fn control(&mut self, base: Head, change: Control) -> Result<Output> {
        if let Control::Fence(owner) = change
            && !matches!(owner.get(), 1..=3)
        {
            return Err(Error::Invalid);
        }
        if change == Control::Activate && self.node != base.authority.owner {
            return Err(Error::Unavailable);
        }
        self.propose(base, Action::Change(change))
    }

    fn propose(&mut self, base: Head, action: Action) -> Result<Output> {
        let (status, machine) = self.host.inspect(self.group)?;
        machine.admit(&action)?;
        machine.reserve_control(status.progress.last_index - status.applied)?;
        self.step(raft::Event::Propose(action.encode(self.seed, base)), None)
    }

    fn step(&mut self, event: raft::Event, query: Option<Pending>) -> Result<Output> {
        let digest = match &event {
            raft::Event::Propose(bytes) => Some(Ticket::new(0, bytes).digest),
            _ => None,
        };
        let result = self.host.drive(self.group, event)?;
        self.finish(result, digest, query)
    }

    fn finish(
        &mut self,
        result: raft::Output,
        digest: Option<Digest>,
        query: Option<Pending>,
    ) -> Result<Output> {
        let (status, machine) = self.host.inspect(self.group)?;
        if let Some(read) = result.read {
            self.pending = Some((read, query.ok_or(Error::Inconsistent)?));
        }
        let admission = match result.proposed {
            Some(index) => Some(Ticket {
                index,
                digest: digest.ok_or(Error::Inconsistent)?,
            }),
            None => None,
        };
        let mut receipts = None;
        let mut answer = None;
        let mut events = None;
        if let Some(barrier) = result.barrier {
            let (id, query) = self.pending.take().ok_or(Error::Inconsistent)?;
            if id != barrier.read {
                return Err(Error::Inconsistent);
            }
            match query {
                Pending::Ordinary(q) => answer = Some((id, machine.read(q))),
                Pending::Receipts(items) => {
                    let decisions = items
                        .iter()
                        .map(|&ReceiptCheck { lookup, attempted }| {
                            let Lookup {
                                scope,
                                subject,
                                request,
                            } = lookup;
                            let mut result = machine.read(Query::Lookup {
                                scope,
                                subject,
                                request,
                            });
                            // Never hide an existing receipt, cancellation, or
                            // mismatch because the task was subsequently bound.
                            if result == Ok(Answer::Unknown)
                                && let Some(target) = attempted
                                && !machine.events.allows_claim(
                                    target.task,
                                    subject,
                                    target.project,
                                )
                            {
                                result = Err(Reject::Denied);
                            }
                            if machine.frozen.is_some() && result == Ok(Answer::Unknown) {
                                result = Ok(Answer::FrozenAbsent);
                            }
                            let requires_original = matches!(&result, Ok(Answer::Committed(r))
                                if machine.requires_original(r.cut));
                            Decision {
                                lookup,
                                result,
                                requires_original,
                            }
                        })
                        .collect();
                    receipts = Some(Receipts {
                        read: id,
                        head: machine.head(),
                        active: machine.active,
                        decisions,
                    });
                }
                Pending::Events(q) => events = Some((id, machine.read_events(*q))),
            }
        }
        if !status.ready {
            self.pending = None;
        }
        let packets = result
            .packets
            .into_iter()
            .map(|packet| Envelope {
                seed: self.seed,
                packet,
            })
            .collect();
        Ok(Output {
            packets,
            read: result.read,
            admission,
            answer,
            events,
            receipts,
        })
    }
}

#[path = "tests.rs"]
mod tests;
