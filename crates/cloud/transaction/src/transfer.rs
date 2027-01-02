//! Narrow adapter over the authenticated, offline transfer protocol. Only the
//! allocator may construct plans. A transport must authenticate every source.
use super::*;

/// A successful checkpoint needs two identical votes and an independent
/// trusted roster. Old three-voter recovery remains available via Recovery.
pub enum Certified<'a> {
    Compacted(&'a raft::Certificate),
    Transition {
        previous: Option<&'a raft::Certificate>,
        next: &'a raft::Certificate,
    },
}

impl Node {
    /// Bound to the current committed prefix, independently of any read waiter.
    pub fn segment(&mut self, through: u64) -> Result<raft::Segment> {
        self.host.segment(self.group, through).map_err(Error::from)
    }

    /// Accept only the background projection of the same verified seed and
    /// current local boot. A certificate is still required before publication.
    pub fn stage(&mut self, prepared: raft::Prepared) -> Result<Proof> {
        self.host.stage(prepared).map_err(Error::from)
    }

    pub fn recover_certified(
        path: &Path,
        identity: Identity,
        boot: Id,
        seed: Seed,
        expected: Digest,
        tip: Progress,
        recovery: Certified<'_>,
    ) -> Result<Self> {
        Self::start(
            path,
            identity,
            boot,
            seed,
            expected,
            Start::Certified(tip, recovery),
        )
    }

    pub fn rebuild_certified(&mut self, votes: &raft::Certificate, seed: Seed) -> Result<()> {
        let fresh = self.fresh(seed)?;
        self.host
            .rebuild_certified(self.group, votes, fresh)
            .map_err(Error::from)
    }

    pub fn compact_certified(&mut self, votes: &raft::Certificate) -> Result<()> {
        self.host
            .compact_certified(self.group, votes)
            .map_err(Error::from)
    }

    /// Precondition: the exact old and new cuts are independently durable.
    pub fn prepare_certified(&mut self, votes: &raft::Certificate) -> Result<raft::RollJob> {
        self.host
            .prepare_certified(self.group, votes)
            .map_err(Error::from)
    }

    /// The same permit is returned intact while a strong read is pending.
    pub fn try_publish(
        &mut self,
        prepared: raft::PreparedRoll,
    ) -> Result<Option<raft::PreparedRoll>> {
        self.host.try_publish(prepared).map_err(Error::from)
    }

    /// A scheduling hint, never proof of the latest committed position.
    pub fn floor(&self) -> Result<u64> {
        self.host.floor(self.group).map_err(Error::from)
    }

    pub fn follows(&self, ticket: raft::Ticket) -> Result<bool> {
        self.host.follows(ticket).map_err(Error::from)
    }

    pub fn install_rejoin(
        &mut self,
        plan: raft::Rejoin,
        data: raft::Downloaded,
        seed: Seed,
    ) -> Result<(raft::Receipt, raft::Certificate)> {
        let machine = self.fresh(seed)?;
        self.pending = None;
        self.host
            .install_rejoin(plan, data, machine, &mut |_| {})
            .map_err(Error::from)
    }

    pub fn recover_rejoin(
        path: &Path,
        plan: raft::Rejoin,
        boot: Id,
        seed: Seed,
        expected: Digest,
    ) -> Result<(Self, Option<raft::Certificate>)> {
        if seed.group() != plan.group() {
            return Err(Error::Inconsistent);
        }
        let machine = Self::machine(plan.identity(), seed, expected)?;
        let (host, votes) = raft::Host::recover_rejoin(path, plan, boot, machine)?;
        Ok((
            Self::from_host(plan.identity(), plan.group(), expected, host),
            votes,
        ))
    }

    pub fn snapshot_requests(&self) -> Result<Vec<raft::Request>> {
        self.host.snapshot_requests(self.group).map_err(Error::from)
    }

    pub fn open_snapshot(
        &mut self,
        request: raft::Request,
        votes: &raft::Certificate,
    ) -> Result<raft::Sender> {
        self.host.open_snapshot(request, votes).map_err(Error::from)
    }

    /// Caller is the installed local signing authority. The read and
    /// proposal paths keep their independent current-term readiness gate.
    pub fn open_attested_snapshot(
        &mut self,
        request: raft::Request,
        votes: &raft::Certificate,
        authorize: &dyn Fn(Identity, &raft::Certificate) -> bool,
    ) -> Result<raft::Sender> {
        self.host
            .open_attested_snapshot(request, votes, authorize)
            .map_err(Error::from)
    }

    pub fn snapshot_accepted(&mut self, receipt: raft::Receipt) -> Result<()> {
        self.host.snapshot_accepted(receipt).map_err(Error::from)
    }

    pub fn snapshot_failed(&mut self, request: raft::Request) -> Result<()> {
        self.host.snapshot_failed(request).map_err(Error::from)
    }

    pub fn confirm_snapshot(
        &mut self,
        source: Identity,
        votes: &raft::Certificate,
        ticket: raft::Ticket,
    ) -> Result<raft::Receipt> {
        self.host
            .confirm_snapshot(source, votes, ticket)
            .map_err(Error::from)
    }
}

/// Retain the authenticated inputs outside the volume before calling begin.
/// Target identity is immutable across staging and crash reconciliation.
#[derive(Clone, Copy)]
pub struct Transfer {
    target: Identity,
    group: Group,
    plan: raft::InstallPlan,
}

impl Transfer {
    pub fn new(
        target: Identity,
        prior: (Group, Progress),
        previous: Option<&raft::Certificate>,
        source: Identity,
        next: &raft::Certificate,
        ticket: raft::Ticket,
    ) -> Result<Self> {
        Ok(Self {
            target,
            group: prior.0,
            plan: raft::InstallPlan::new(target, prior, previous, source, next, ticket)?,
        })
    }

    pub fn progress(&self) -> Progress {
        self.plan.progress()
    }

    pub fn begin(&self, path: &Path) -> Result<Installer> {
        Ok(Installer {
            transfer: *self,
            incoming: self.plan.begin(path)?,
        })
    }

    fn fresh(&self, seed: Seed, expected: Digest) -> Result<Projection> {
        if self.group != seed.group() {
            return Err(Error::Inconsistent);
        }
        Node::machine(self.target, seed, expected)
    }

    /// A pre-publication crash leaves the old volume offline. Never advertise
    /// readiness or issue a successful receipt in this case.
    pub fn reconcile(
        &self,
        path: &Path,
        boot: Id,
        seed: Seed,
        expected: Digest,
    ) -> Result<Option<(Node, raft::Receipt)>> {
        let machine = self.fresh(seed, expected)?;
        let (host, installed) = raft::Host::reconcile_install(path, &self.plan, boot, machine)?;
        Ok(installed.map(|receipt| {
            (
                Node::from_host(self.target, self.group, expected, host),
                receipt,
            )
        }))
    }
}

/// Holds the exclusive volume lock until publication or failure.
pub struct Installer {
    transfer: Transfer,
    incoming: raft::Receiver,
}

impl Installer {
    pub fn push(&mut self, source: Identity, chunk: raft::Fragment<'_>) -> Result<()> {
        self.incoming.push(source, chunk).map_err(Error::from)
    }

    pub fn finish(self, boot: Id, seed: Seed, expected: Digest) -> Result<(Node, raft::Receipt)> {
        let plan = self.transfer;
        let machine = plan.fresh(seed, expected)?;
        let (host, receipt) = self.incoming.finish(boot, machine)?;
        Ok((
            Node::from_host(plan.target, plan.group, expected, host),
            receipt,
        ))
    }
}
