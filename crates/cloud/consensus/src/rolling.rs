//! All fixed voters must attest the same committed prefix, including
//! application state. Only the local engine changes during a roll.
use crate::*;
use ahadb_checkpoint::{Anchor, Image, Recovery, image_digest};

/// Wire fields alone confer no authority. The control plane must bind the
/// entire statement to the live, authenticated voter and its allocated volume.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Statement {
    pub identity: Identity,
    pub group: Group,
    pub index: u64,
    pub term: u64,
    pub digest: [u8; 32],
    pub state: [u8; 32],
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Proof(Statement);

impl Proof {
    pub fn statement(&self) -> Statement {
        self.0
    }

    /// For trusted control-plane adapters only. Supply the independently
    /// authenticated source from current membership, never a packet field.
    /// The adapter must already have verified the integrity of every field.
    /// A packet on the ordinary Raft transport cannot create a proof.
    pub fn authenticated(source: Identity, statement: Statement) -> Result<Self> {
        policy::host(source, 1)?;
        if source != statement.identity {
            return Err(Error::Identity);
        }
        // The entire next bounded window needs representable exclusive
        // end indexes in both the native log and raft-rs.
        if !(1..u64::MAX - MAX_SLOTS).contains(&statement.index) || statement.term == 0 {
            return Err(Error::Invalid);
        }
        Ok(Self(statement))
    }
}

fn certified(identity: Identity, group: Group, proofs: &[Proof; 3]) -> Result<Anchor> {
    policy::host(identity, 1)?;
    let mut ordered = *proofs;
    ordered.sort_by_key(|p| p.0.identity.node);
    let cut = ordered[identity.node.get() as usize - 1].0;
    if cut.identity != identity || cut.group != group {
        return Err(Error::Identity);
    }
    for (n, proof) in ordered.iter().enumerate() {
        let voter = proof.0.identity;
        if voter.node.get() != n as u128 + 1 || voter.deployment != identity.deployment {
            return Err(Error::Identity);
        }
        let expected = Statement {
            identity: voter,
            ..cut
        };
        if expected != proof.0 {
            return Err(Error::Inconsistent);
        }
    }
    Ok(Anchor {
        index: cut.index,
        term: cut.term,
        digest: cut.digest,
        state: cut.state,
        voters: ordered.map(|p| p.0.identity.volume_incarnation),
    })
}

fn same_roster(previous: Option<Anchor>, next: Anchor) -> Result<()> {
    if previous.is_some_and(|p| p.voters != next.voters) {
        return Err(Error::Identity);
    }
    Ok(())
}

fn restore(machine: &mut dyn Machine, group: Group, image: Option<Image>) -> Result<()> {
    if let Some(image) = image {
        let index = image.anchor.index;
        machine.restore(group, index, &image.bytes)?;
        if machine.snapshot(group, index)? != image.bytes {
            return Err(Error::Application);
        }
    }
    Ok(())
}

fn capture(machine: &dyn Machine, group: Group, index: u64) -> Result<Vec<u8>> {
    let bytes = machine.snapshot(group, index)?;
    if bytes.len() > MAX_SNAPSHOT_BYTES {
        return Err(Error::Limit);
    }
    Ok(bytes)
}

pub(super) fn rebuild(
    fresh: &mut dyn Machine,
    group: Group,
    floor: u64,
    cut: Anchor,
    fetch: &mut dyn FnMut(u64) -> ahadb_checkpoint::Result<Option<Entry>>,
) -> Result<Vec<u8>> {
    for index in floor + 1..=cut.index {
        let entry = fetch(index)?.ok_or(Error::Inconsistent)?;
        fresh.apply(group, &entry)?;
    }
    let bytes = capture(fresh, group, cut.index)?;
    if image_digest(&bytes) != cut.state {
        return Err(Error::Application);
    }
    Ok(bytes)
}

impl<M: Machine> Host<M> {
    fn peer(&self, group: Group) -> Result<&Peer> {
        self.local()?;
        self.peers.get(&group).ok_or(Error::Identity)
    }

    /// Local capacity only. Leadership, application admission and agreement
    /// remain necessary. The uncommitted tail also occupies slots.
    pub fn can_propose(&self, group: Group) -> Result<bool> {
        Ok(self.peer(group)?.can_propose())
    }

    pub fn floor(&self, group: Group) -> Result<u64> {
        Ok(self.peer(group)?.floor)
    }

    fn quiet(&self, group: Group) -> Result<&Peer> {
        let peer = self.peer(group)?;
        if self.peers.len() != 1 {
            return Err(Error::Limit);
        }
        if peer.pending.is_some() {
            return Err(Error::Busy);
        }
        Ok(peer)
    }

    /// Capture an image at an applied, committed tip. A new proof replaces
    /// this handle's previous candidate. Distribute only over an authenticated
    /// path and retain the complete certificate outside this volume.
    pub fn prove(&mut self, group: Group) -> Result<Proof> {
        let peer = self.quiet(group)?;
        let status = peer.status();
        let p = status.progress;
        if status.applied != p.commit || p.commit != p.last_index || p.commit <= peer.floor {
            return Err(Error::Unavailable);
        }
        let bytes = capture(&self.machine, group, p.commit)?;
        let proof = Proof::authenticated(
            peer.identity,
            Statement {
                identity: peer.identity,
                group,
                index: p.commit,
                term: p.last_term,
                digest: p.digest,
                state: image_digest(&bytes),
            },
        )?;
        self.candidate = Some((proof, bytes));
        Ok(proof)
    }

    /// Rebuild a previously certified candidate after process loss, even
    /// with an outstanding uncommitted suffix. Use a fresh, independent
    /// scratch projection; never change the live machine or issue a new vote.
    pub fn rebuild_candidate(
        &mut self,
        group: Group,
        proofs: &[Proof; 3],
        mut fresh: M,
    ) -> Result<()> {
        let peer = self.quiet(group)?;
        let id = peer.identity;
        let cut = certified(id, group, proofs)?;
        same_roster(self.volume.anchor(), cut)?;
        let floor = peer.floor;
        if cut.index <= floor || cut.index > peer.status().applied {
            return Err(Error::Unavailable);
        }
        self.isolated = true;
        let image = self.volume.basis(group, cut)?;
        restore(&mut fresh, group, image)?;
        let bytes = rebuild(&mut fresh, group, floor, cut, &mut |index| {
            self.volume.entry(group, index)
        })?;
        let local = proofs
            .iter()
            .find(|p| p.0.identity == id)
            .expect("certified local voter");
        self.candidate = Some((*local, bytes));
        self.isolated = false;
        Ok(())
    }

    /// Compact a locally retained certified image. The tip may have moved
    /// since proof collection. Even its uncommitted suffix is retained.
    pub fn compact(&mut self, group: Group, proofs: &[Proof; 3]) -> Result<()> {
        self.compact_with(group, proofs, &mut |_| {})
    }

    /// Synchronous lifecycle observations. Never infer a business decision
    /// from a durability phase. Unwinding leaves this host isolated.
    pub fn compact_with(
        &mut self,
        group: Group,
        proofs: &[Proof; 3],
        observe: &mut dyn FnMut(RollPhase),
    ) -> Result<()> {
        let peer = self.quiet(group)?;
        let cut = certified(peer.identity, group, proofs)?;
        same_roster(self.volume.anchor(), cut)?;
        let (local, bytes) = self.candidate.as_ref().ok_or(Error::Unavailable)?;
        if !proofs.contains(local) {
            return Err(Error::Inconsistent);
        }
        self.isolated = true;
        self.volume.compact(group, cut, bytes, observe)?;
        self.peers
            .get_mut(&group)
            .expect("validated peer")
            .roll(cut)?;
        self.candidate = None;
        self.isolated = false;
        Ok(())
    }

    /// Require both a trusted exact tip and all voters' authenticated cut.
    pub fn recover_compacted(
        root: &Path,
        identity: Identity,
        expected: (Group, Progress),
        proofs: &[Proof; 3],
        boot: Id,
        machine: M,
    ) -> Result<Self> {
        let cut = certified(identity, expected.0, proofs)?;
        Self::resume(
            root,
            identity,
            expected,
            cut,
            Recovery::Strict,
            boot,
            machine,
        )
    }

    /// Resolve one interrupted, independently recorded transition. The old
    /// certificate is required for v2; None is reserved for the v1 origin.
    pub fn reconcile(
        root: &Path,
        identity: Identity,
        expected: (Group, Progress),
        previous: Option<&[Proof; 3]>,
        next: &[Proof; 3],
        boot: Id,
        machine: M,
    ) -> Result<Self> {
        let cut = certified(identity, expected.0, next)?;
        let previous = previous
            .map(|p| certified(identity, expected.0, p))
            .transpose()?;
        same_roster(previous, cut)?;
        Self::resume(
            root,
            identity,
            expected,
            cut,
            Recovery::Transition { previous },
            boot,
            machine,
        )
    }

    fn resume(
        root: &Path,
        identity: Identity,
        expected: (Group, Progress),
        cut: Anchor,
        mode: Recovery,
        boot: Id,
        mut machine: M,
    ) -> Result<Self> {
        let (volume, image) = Volume::recover_roll(root, identity, expected, cut, mode)?;
        let group = expected.0;
        restore(&mut machine, group, image)?;
        Self::start(volume, identity, &[group], boot, machine)
    }
}
