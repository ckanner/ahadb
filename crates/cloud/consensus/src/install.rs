//! Fenced, offline installation. No active RawNode can hold the target
//! volume while a replacement is being assembled or made reachable.
use crate::rolling::restore;
use crate::transfer::Assembly;
use crate::*;
use ahadb_checkpoint::{Recovery, Replacement};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Receipt {
    pub(super) ticket: Ticket,
    progress: Progress,
}

impl Receipt {
    pub fn statement(&self) -> (Ticket, Progress) {
        (self.ticket, self.progress)
    }

    /// Import a response only after the trusted catch-up adapter has
    /// authenticated the sender and the complete acknowledgment body.
    pub fn authenticated(source: Identity, ticket: Ticket, progress: Progress) -> Result<Self> {
        if source != ticket.target {
            return Err(Error::Identity);
        }
        if progress.vote > 3
            || progress.term != ticket.term
            || progress.commit < ticket.index
            || progress.commit > progress.last_index
            || progress.last_term < ticket.cut_term
            || progress.last_term > progress.term
        {
            return Err(Error::Inconsistent);
        }
        if progress.last_index == ticket.index
            && (progress.digest != ticket.digest || progress.last_term != ticket.cut_term)
        {
            return Err(Error::Inconsistent);
        }
        Ok(Self { ticket, progress })
    }
}

/// The caller retains this exact plan outside the target volume before
/// starting transfer. It names two distinct admissible restart records.
#[derive(Clone, Copy, Debug)]
pub struct InstallPlan {
    ticket: Ticket,
    change: Replacement,
    after: Progress,
}

impl InstallPlan {
    /// Local identity, expected progress and certificates come from the
    /// trusted allocator. Source comes from the authenticated connection.
    pub fn new(
        target: Identity,
        expected: (Group, Progress),
        previous: Option<&Certificate>,
        source: Identity,
        next: &Certificate,
        ticket: Ticket,
    ) -> Result<Self> {
        if ticket.group != expected.0 {
            return Err(Error::Identity);
        }
        let cut = ticket.validate(source, target, next)?;
        let previous = previous
            .map(|cert| cert.check(target, expected.0))
            .transpose()?;
        let change = Replacement {
            previous,
            prior: expected.1,
            next: cut,
            leader_term: ticket.term,
        };
        let after = change.progress()?;
        Ok(Self {
            ticket,
            change,
            after,
        })
    }

    pub fn progress(&self) -> Progress {
        self.after
    }

    fn receipt(&self) -> Receipt {
        Receipt {
            ticket: self.ticket,
            progress: self.after,
        }
    }

    /// The root lock permits only one active consumer or installer. A
    /// missing or damaged prior volume is not implicitly provisioned.
    pub fn begin(&self, root: &Path) -> Result<Receiver> {
        let id = self.ticket.target;
        let expected = (self.ticket.group, self.change.prior);
        let volume = match self.change.previous {
            Some(cut) => Volume::recover_roll(root, id, expected, cut, Recovery::Strict)?.0,
            None => Volume::recover_exact(root, id, &[expected])?,
        };
        Ok(Receiver {
            plan: *self,
            assembly: Assembly::new(self.ticket, self.change.next),
            volume,
        })
    }
}

pub struct Receiver {
    plan: InstallPlan,
    assembly: Assembly,
    volume: Volume,
}

impl Receiver {
    pub fn push(&mut self, source: Identity, chunk: Fragment<'_>) -> Result<()> {
        self.assembly.push(source, chunk)
    }

    pub fn finish<M: Machine>(self, boot: Id, machine: M) -> Result<(Host<M>, Receipt)> {
        self.finish_with(boot, machine, &mut |_| {})
    }

    pub fn finish_with<M: Machine>(
        mut self,
        boot: Id,
        mut machine: M,
        observe: &mut dyn FnMut(RollPhase),
    ) -> Result<(Host<M>, Receipt)> {
        let ticket = self.plan.ticket;
        let image = self.assembly.finish()?;
        restore(&mut machine, ticket.group, Some(&image))?;
        self.volume
            .replace(ticket.group, self.plan.change, &image.bytes, observe)?;
        Host::start(self.volume, ticket.target, &[ticket.group], boot, machine)
            .map(|host| (host, self.plan.receipt()))
    }
}

impl<M: Machine> Host<M> {
    /// After a lost receipt, revalidate the exact installed image and
    /// retained log against a fresh request. Never reinstall or truncate
    /// an already installed prefix to manufacture a new acknowledgment.
    pub fn confirm_snapshot(
        &mut self,
        source: Identity,
        votes: &Certificate,
        ticket: Ticket,
    ) -> Result<Receipt> {
        let peer = self.peer(ticket.group)?;
        let target = peer.identity;
        let status = peer.status();
        ticket.validate(source, target, votes)?;
        if status.applied < ticket.index {
            return Err(Error::Unavailable);
        }
        let image = self.export_snapshot(ticket.group, votes)?;
        if image.len() != ticket.length as usize {
            return Err(Error::Inconsistent);
        }
        Receipt::authenticated(target, ticket, status.progress)
    }

    /// A reachable old generation means the replacement did not publish.
    /// Keep the old host offline and retry under a fresh authorization.
    /// A receipt is returned only for a fully verified replacement.
    pub fn reconcile_install(
        root: &Path,
        plan: &InstallPlan,
        boot: Id,
        mut machine: M,
    ) -> Result<(Self, Option<Receipt>)> {
        let t = plan.ticket;
        let (volume, image) = Volume::recover_replacement(root, t.target, t.group, plan.change)?;
        restore(&mut machine, t.group, image.as_ref())?;
        let installed = volume.anchor() == Some(plan.change.next);
        Self::start(volume, t.target, &[t.group], boot, machine)
            .map(|host| (host, installed.then(|| plan.receipt())))
    }
}
