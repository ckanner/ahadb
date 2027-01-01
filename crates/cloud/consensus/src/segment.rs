//! A bounded copy of the retained log as of one event. The worker verifies
//! the whole chain, including the unstable suffix, but only replays committed
//! records at or below the selected cut.
use crate::*;
use ahadb_checkpoint::{Anchor, image_digest};

pub struct Segment {
    pub(super) identity: Identity,
    pub(super) boot: Id,
    group: Group,
    pub(super) base: Option<Anchor>,
    pub(super) tip: Progress,
    pub(super) through: u64,
    pub(super) entries: Vec<Entry>,
}

pub struct Prepared {
    pub(super) boot: Id,
    pub(super) base: Option<Anchor>,
    proof: Proof,
    bytes: Vec<u8>,
}

impl Segment {
    /// Use a private deterministic projection of this installation, advanced
    /// only by earlier verified segments. Discard it after any failure.
    pub fn replay(self, detached: &mut dyn Machine) -> Result<Prepared> {
        let (last_index, last_term, digest) = self
            .base
            .map(|a| (a.index, a.term, a.digest))
            .unwrap_or_default();
        let mut p = Progress {
            last_index,
            last_term,
            digest,
            ..self.tip
        };
        let mut cut = None;
        for entry in &self.entries {
            p = p.extend_verified(entry).map_err(|_| Error::Inconsistent)?;
            if p.last_index == self.through {
                cut = Some(p);
            }
        }
        if p != self.tip {
            return Err(Error::Inconsistent);
        }
        let cut = cut.ok_or(Error::Inconsistent)?;
        for entry in &self.entries[..(cut.last_index - last_index) as usize] {
            detached.apply(self.group, entry)?;
        }
        let bytes = detached.snapshot(self.group, cut.last_index)?;
        if bytes.len() > MAX_SNAPSHOT_BYTES {
            return Err(Error::Limit);
        }
        let proof = Proof::authenticated(
            self.identity,
            Statement {
                identity: self.identity,
                group: self.group,
                index: cut.last_index,
                term: cut.last_term,
                digest: cut.digest,
                state: image_digest(&bytes),
            },
        )?;
        Ok(Prepared {
            boot: self.boot,
            base: self.base,
            proof,
            bytes,
        })
    }
}

impl<M: Machine> Host<M> {
    /// No quiet-point requirement. This is an immutable read of the current
    /// sealed prefix; an outstanding strong read is neither moved nor reused.
    pub fn segment(&mut self, group: Group, through: u64) -> Result<Segment> {
        let peer = self.peer(group)?;
        let status = peer.status();
        if self.peers.len() != 1
            || through <= peer.floor
            || through > status.applied.min(status.progress.commit)
        {
            return Err(Error::Unavailable);
        }
        let mut segment = Segment {
            identity: peer.identity,
            boot: peer.boot,
            group,
            base: self.volume.anchor(),
            tip: status.progress,
            through,
            entries: Vec::with_capacity((status.progress.last_index - peer.floor) as usize),
        };
        let first = peer.floor + 1;
        self.isolated = true;
        for i in first..=status.progress.last_index {
            segment
                .entries
                .push(self.volume.entry(group, i)?.ok_or(Error::Inconsistent)?);
        }
        self.isolated = false;
        Ok(segment)
    }

    /// The original boot still owns the volume. The cut was committed at
    /// capture, so even a leadership change cannot replace that prefix.
    pub fn stage(&mut self, prepared: Prepared) -> Result<Proof> {
        let s = prepared.proof.statement();
        let peer = self.peer(s.group)?;
        if peer.identity != s.identity
            || peer.boot != prepared.boot
            || self.volume.anchor() != prepared.base
            || peer.status().applied < s.index
        {
            return Err(Error::Identity);
        }
        self.candidate = Some((prepared.proof, prepared.bytes));
        Ok(prepared.proof)
    }
}
