//! Persist a remote-majority transition before transferring the local log.
//! Only live direct transport proof pairs are admitted by the host. No old
//! receipt or transport session survives restart.
use super::*;
use raft::{Downloaded, Receipt, Rejoin, Ticket};

pub(super) struct Restart {
    pub seed: Seed,
    pub wake: Arc<Notify>,
}

impl Workspace {
    /// Require two independently authenticated remote attestations to move a
    /// lagging follower. Never infer consent from a Raft message or a timeout.
    pub fn with_rejoin(mut self) -> Self {
        self.rejoin = true;
        self
    }
}

impl Record {
    pub(super) fn incoming(self, profile: Profile) -> Option<Certificate> {
        self.next
            .filter(|votes| votes.proofs()[profile.local.node.get() as usize - 1].is_none())
    }

    pub(super) fn resume(
        &mut self,
        profile: Profile,
        authority: &mut Registry,
        path: &Path,
        boot: &Boot,
        votes: Certificate,
    ) -> Result<Node> {
        let plan = Rejoin::new(
            profile.local,
            profile.group,
            self.tip,
            self.active.as_ref(),
            votes,
        )?;
        let (node, new) =
            Node::recover_rejoin(path, plan, boot.boot, boot.seed.clone(), boot.expected)?;
        if let Some(votes) = new {
            authority.adopted(votes, profile)?;
        }
        node.status().map_err(Error::from).and_then(|status| {
            let settled = Record {
                tip: status.progress,
                active: new.or(self.active),
                next: None,
                ..*self
            };
            self.publish(profile, authority, settled).map(|()| node)
        })
    }
}

impl Rotation {
    pub fn rejoining(&self) -> bool {
        self.restart.is_some()
    }

    /// Verify current authority and exact durable tip again on completion.
    /// Active log replication may make an earlier offer obsolete.
    pub fn accepts(&self, node: &Node, ticket: Ticket) -> Result<bool> {
        self.within_budget()?;
        let t = self.record.tip;
        let eligible = self.rejoining()
            && self.record.next.is_none()
            && ticket.group == self.profile.group
            && self.profile.members.contains(&ticket.leader)
            && ticket.index > t.last_index
            && (ticket.index - 1).is_multiple_of(WINDOW)
            && ticket.cut_term >= t.last_term;
        if !eligible {
            return Ok(false);
        }
        let follows = node.follows(ticket)?;
        node.status()
            .map(|status| follows && status.progress == t)
            .map_err(Error::from)
    }

    /// A lost receipt can be replaced for a fresh manifest at the same
    /// installed cut. No earlier or partially installed cut can qualify.
    pub fn confirm(
        &self,
        node: &mut Node,
        source: Identity,
        ticket: Ticket,
        votes: &Certificate,
    ) -> Result<Option<Receipt>> {
        if self.attestation().is_some() {
            return Err(Error::Invalid);
        }
        self.confirm_installed(node, source, ticket, votes)
    }

    pub(super) fn confirm_installed(
        &self,
        node: &mut Node,
        source: Identity,
        ticket: Ticket,
        votes: &Certificate,
    ) -> Result<Option<Receipt>> {
        let Some(active) = self.record.active else {
            return Ok(None);
        };
        if !self.rejoining()
            || active.anchor() != votes.anchor()
            || active.group() != votes.group()
            || !node.follows(ticket)?
        {
            return Ok(None);
        }
        node.confirm_snapshot(source, votes, ticket)
            .map(Some)
            .map_err(Error::from)
    }

    /// Call only on the storage thread after rechecking both peer sessions.
    /// No receipt may escape until the new tip and local endorsement have
    /// replaced the independent durable intent and stale replay is retired.
    pub fn install(&mut self, node: &mut Node, data: Downloaded) -> Result<Option<Receipt>> {
        if self.attestation().is_some() {
            return Err(Error::Invalid);
        }
        if !self.accepts(node, data.ticket())? {
            return Ok(None);
        }
        self.replace(node, data)
    }

    pub(super) fn replace(&mut self, node: &mut Node, data: Downloaded) -> Result<Option<Receipt>> {
        let votes = data.votes();
        if votes.members() != self.profile.members {
            return Err(Error::Invalid);
        }
        let restart = self.restart.as_ref().expect("rejoin enabled");
        let prior = self.record;
        let plan = Rejoin::new(
            self.profile.local,
            self.profile.group,
            prior.tip,
            prior.active.as_ref(),
            votes,
        )?;
        self.record.publish(
            self.profile,
            &mut self.authority,
            Record {
                next: Some(votes),
                ..prior
            },
        )?;
        let (receipt, active) = node.install_rejoin(plan, data, restart.seed.clone())?;
        self.authority.adopted(active, self.profile)?;
        self.worker.stop();
        let fresh = node
            .export_snapshot(&active)
            .map_err(Error::from)
            .and_then(|image| {
                worker::Worker::start(
                    restart.seed.clone(),
                    self.profile.seed,
                    Some((active, image)),
                    restart.wake.clone(),
                )
                .map_err(Error::from)
            });
        fresh.and_then(|worker| self.complete_rejoin(worker, active, receipt))
    }

    fn complete_rejoin(
        &mut self,
        worker: worker::Worker,
        active: Certificate,
        receipt: Receipt,
    ) -> Result<Option<Receipt>> {
        self.worker = worker;
        self.proofs = [None; 3];
        self.retry = 0;
        self.busy = false;
        let committed = Record {
            tip: receipt.statement().1,
            active: Some(active),
            next: None,
            ..self.record
        };
        self.record
            .publish(self.profile, &mut self.authority, committed)?;
        Ok(Some(receipt))
    }
}
