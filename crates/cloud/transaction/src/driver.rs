//! Expose only authenticated replica inputs and typed proposals. A client
//! receipt can only leave the node with an operation-specific read barrier.
use super::*;
use std::path::Path;

enum Pending {
    Ordinary(Query),
    Receipts(Box<[Lookup]>),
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

impl Node {
    pub fn open(
        path: &Path,
        identity: Identity,
        boot: Id,
        seed: Seed,
        expected: Digest,
        mode: Open,
    ) -> Result<Self> {
        if seed.digest() != expected || identity.deployment != seed.authority.scope.deployment {
            return Err(Error::Inconsistent);
        }
        let group = seed.group();
        let machine = Projection::open(seed)?;
        let host = match mode {
            Open::Create => raft::Host::create(path, identity, &[group], boot, machine)?,
            Open::Fenced => raft::Host::recover(path, identity, &[group], boot, machine)?,
            Open::Exact(progress) => {
                raft::Host::recover_exact(path, identity, &[(group, progress)], boot, machine)?
            }
        };
        Ok(Self {
            host,
            group,
            seed: expected,
            node: identity.node,
            pending: None,
        })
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
        if !(1..=sql::MAX_MEMBERS).contains(&lookups.len()) {
            return Err(Error::Invalid);
        }
        self.step(raft::Event::Read, Some(Pending::Receipts(lookups.into())))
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
            || status.applied >= raft::PROPOSAL_LIMIT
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
                        .map(|&lookup| {
                            let Lookup {
                                scope,
                                subject,
                                request,
                            } = lookup;
                            let result = machine.read(Query::Lookup {
                                scope,
                                subject,
                                request,
                            });
                            Decision { lookup, result }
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
