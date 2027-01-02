//! Online follower catch-up over a separately authenticated lane.
//! Accumulation has no access to either Raft or the target volume. A new
//! handle takes over the held volume only during the final fenced turn.
use crate::{rolling::restore, transfer::Assembly, *};
use ahadb_checkpoint::{Image, Replacement};

/// Only the configured two other voters may authorize replacement. Callers
/// bind the sender to the live session. Both proofs require independent
/// authentication via direct sessions or the signed checkpoint authority.
pub struct Download {
    ticket: Ticket,
    votes: Certificate,
    assembly: Assembly,
}

/// A complete, verified image. Neither this value nor its ticket alone
/// establishes that a replacement is still admissible.
pub struct Downloaded {
    ticket: Ticket,
    votes: Certificate,
    image: Image,
}

impl Download {
    pub fn new(
        source: Identity,
        target: Identity,
        ticket: Ticket,
        votes: Certificate,
    ) -> Result<Self> {
        let cut = ticket.validate(source, target, &votes)?;
        if ticket.length == 0 || votes.proofs()[slot(target)].is_some() {
            return Err(Error::Invalid);
        }
        Ok(Self {
            ticket,
            votes,
            assembly: Assembly::new(ticket, cut),
        })
    }

    pub fn push(&mut self, source: Identity, part: Fragment<'_>) -> Result<()> {
        self.assembly.push(source, part)
    }

    pub fn finish(self) -> Result<Downloaded> {
        self.assembly.finish().map(|image| Downloaded {
            ticket: self.ticket,
            votes: self.votes,
            image,
        })
    }
}

impl Downloaded {
    pub fn ticket(&self) -> Ticket {
        self.ticket
    }
    pub fn votes(&self) -> Certificate {
        self.votes
    }
}

fn slot(id: Identity) -> usize {
    id.node.get() as usize - 1
}

impl Certificate {
    /// Lost-receipt optimization only. A current source must already be
    /// a signer of this exact installed cut. No bytes are admitted here.
    pub fn covers(&self, source: Identity, target: Identity, ticket: Ticket) -> bool {
        ticket.length > 0 && ticket.validate(source, target, self).is_ok()
    }
}

/// Trusted, restartable record independent of the ephemeral connection.
/// Same-term installation leaves the target's existing vote unchanged.
#[derive(Clone, Copy)]
pub struct Rejoin {
    identity: Identity,
    group: Group,
    change: Replacement,
    votes: Certificate,
}

impl Rejoin {
    pub fn new(
        identity: Identity,
        group: Group,
        prior: Progress,
        active: Option<&Certificate>,
        votes: Certificate,
    ) -> Result<Self> {
        let next = votes.check(identity, group)?;
        if votes.proofs()[slot(identity)].is_some() {
            return Err(Error::Identity);
        }
        let previous = active
            .map(|c| c.signer(identity, group).map(|(a, _)| a))
            .transpose()?;
        let change = Replacement {
            previous,
            prior,
            next,
            leader_term: prior.term,
        };
        change.progress()?;
        Ok(Self {
            identity,
            group,
            change,
            votes,
        })
    }

    pub fn identity(&self) -> Identity {
        self.identity
    }

    pub fn group(&self) -> Group {
        self.group
    }

    // Called only after durable publication and exact machine roundtrip.
    fn endorse(self) -> Result<Certificate> {
        let mut proofs = self.votes.proofs();
        let cut = self.change.next;
        let local = Proof::authenticated(
            self.identity,
            Statement {
                identity: self.identity,
                group: self.group,
                index: cut.index,
                term: cut.term,
                digest: cut.digest,
                state: cut.state,
            },
        );
        local.and_then(|proof| {
            proofs[slot(self.identity)] = Some(proof);
            Certificate::new(self.votes.members(), &proofs.map(Option::unwrap))
        })
    }
}

impl<M: Machine> Host<M> {
    /// A hint to avoid requesting data from a superseded leader. The
    /// installation path repeats this test just before switching generations.
    pub fn follows(&self, ticket: Ticket) -> Result<bool> {
        self.following(ticket).map(|tip| tip.is_some())
    }

    fn following(&self, ticket: Ticket) -> Result<Option<Progress>> {
        let peer = self.peer(ticket.group)?;
        Ok(
            (self.peers.len() == 1 && self.preparing.is_none() && peer.follows(ticket))
                .then(|| peer.status().progress),
        )
    }

    /// Only call after independently persisting this exact rejoin intent.
    /// The old RawNode, pending reads and stale candidate all retire before
    /// the new volume becomes reachable. On any failure discard the host.
    pub fn install_rejoin(
        &mut self,
        plan: Rejoin,
        data: Downloaded,
        mut machine: M,
        observe: &mut dyn FnMut(RollPhase),
    ) -> Result<(Receipt, Certificate)> {
        let t = data.ticket;
        if self.following(t)? != Some(plan.change.prior)
            || data.votes != plan.votes
            || self.volume.anchor() != plan.change.previous
        {
            return Err(Error::Unavailable);
        }
        self.isolated = true;
        let counters = self
            .peers
            .remove(&t.group)
            .expect("checked follower")
            .retire();
        self.candidate = None;
        restore(&mut machine, t.group, Some(&data.image))?;
        self.volume
            .replace(t.group, plan.change, &data.image.bytes, observe)?;
        let loaded = Peer::load(
            &mut self.volume,
            plan.identity,
            t.group,
            counters.0,
            &mut machine,
        );
        // Keep the replacement fenced until all checks succeed. No partial
        // machine or transport receipt is visible on error.
        loaded.and_then(|mut peer| {
            let progress = peer.status().progress;
            let receipt = Receipt::authenticated(plan.identity, t, progress);
            receipt
                .and_then(|receipt| plan.endorse().map(|active| (receipt, active)))
                .inspect(|_| {
                    peer.resume(counters);
                    self.machine = machine;
                    self.peers.insert(t.group, peer);
                    self.isolated = false;
                })
        })
    }

    /// Only a selector matching one of the two independently authorized
    /// progress records may be resumed. Never reconstruct a transfer receipt
    /// using a new boot or stale session.
    pub fn recover_rejoin(
        path: &Path,
        plan: Rejoin,
        boot: Id,
        mut machine: M,
    ) -> Result<(Self, Option<Certificate>)> {
        let (volume, image) =
            Volume::recover_replacement(path, plan.identity, plan.group, plan.change)?;
        restore(&mut machine, plan.group, image.as_ref())?;
        let installed = volume.anchor() == Some(plan.change.next);
        let host = Self::start(volume, plan.identity, &[plan.group], boot, machine)?;
        installed
            .then(|| plan.endorse())
            .transpose()
            .map(|active| (host, active))
    }
}
