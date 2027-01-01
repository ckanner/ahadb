//! Format v1. The log digest includes every field of a recognized Entry.
//! Explicit byte lengths keep the digest independent of protobuf wire order.
use crate::{Entry, Error, Group, HardState, Id, Identity, Result};
use protobuf::Message;
use sha2::{Digest, Sha256};

/// Bounds for one native write. The driver must also bound outstanding
/// work, total retained log and disk capacity before admitting proposals.
pub const MAX_ENTRY_BYTES: usize = 1_152 * 1024;
pub const MAX_BATCH_BYTES: usize = 8 * 1024 * 1024;
pub const MAX_BATCH_ENTRIES: usize = 4096;

/// The exact log prefix and application image covered by a checkpoint.
/// Term here is the term of the last included entry, not the current term.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Anchor {
    pub index: u64,
    pub term: u64,
    pub digest: [u8; 32],
    pub state: [u8; 32],
    /// Volume incarnation for fixed voter 1, 2 and 3 in that order.
    pub voters: [Id; 3],
}

impl Anchor {
    pub const SIZE: usize = 128;

    pub fn encode(self) -> [u8; Self::SIZE] {
        let mut bytes = [0; Self::SIZE];
        bytes[..8].copy_from_slice(&self.index.to_be_bytes());
        bytes[8..16].copy_from_slice(&self.term.to_be_bytes());
        bytes[16..48].copy_from_slice(&self.digest);
        bytes[48..80].copy_from_slice(&self.state);
        for (volume, out) in self
            .voters
            .into_iter()
            .zip(bytes[80..].as_chunks_mut::<16>().0)
        {
            out.copy_from_slice(&volume.get().to_be_bytes());
        }
        bytes
    }

    pub(super) fn prefix(self, tip: Progress) -> Result<Progress> {
        if self.index == 0
            || self.index > tip.commit
            || tip.commit > tip.last_index
            || tip.last_index == u64::MAX
            || self.term == 0
            || self.term > tip.term
        {
            return Err(Error::Mismatch);
        }
        Ok(Progress {
            last_index: self.index,
            last_term: self.term,
            digest: self.digest,
            ..tip
        })
    }
}

/// Per-group, externally retained exact restart expectation. Only the prefix
/// through commit has a local commit record. Even that says nothing about
/// application, caller authorization, or the eligibility to acknowledge SQL.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Progress {
    pub term: u64,
    pub vote: u64,
    pub commit: u64,
    pub last_index: u64,
    pub last_term: u64,
    pub digest: [u8; 32],
}

impl Progress {
    /// Recompute one authenticated chain step for a detached replay. Start
    /// at a trusted prefix, with term set to the final trusted upper bound.
    /// This only advances last_index/last_term/digest, never commit or vote.
    pub fn extend_verified(mut self, entry: &Entry) -> Result<Self> {
        self.extend(entry).map(|_| self)
    }

    pub fn hard_state(self) -> HardState {
        HardState {
            term: self.term,
            vote: self.vote,
            commit: self.commit,
            ..HardState::default()
        }
    }

    pub(super) fn header(self, id: Identity, group: Group) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(152);
        for number in [
            id.deployment,
            id.node,
            id.volume_incarnation,
            group.group,
            group.group_incarnation,
        ] {
            bytes.extend_from_slice(&number.get().to_be_bytes());
        }
        for number in [
            self.term,
            self.vote,
            self.commit,
            self.last_index,
            self.last_term,
        ] {
            bytes.extend_from_slice(&number.to_be_bytes());
        }
        bytes.extend_from_slice(&self.digest);
        bytes
    }

    fn set_hard(&mut self, next: &HardState) -> Result<()> {
        if next.get_unknown_fields().iter().next().is_some()
            || next.term < self.term
            || next.commit < self.commit
            || (next.term == 0 && next.vote != 0)
            || (next.term == self.term && self.vote != 0 && next.vote != self.vote)
        {
            return Err(Error::HardState);
        }
        self.term = next.term;
        self.vote = next.vote;
        self.commit = next.commit;
        Ok(())
    }

    /// During cold validation and after suffix replacement, reconstruct the
    /// prefix from disk instead of carrying a per-entry digest map in KV.
    pub(super) fn base(self) -> Self {
        Self {
            term: self.term,
            vote: self.vote,
            commit: self.commit,
            ..Self::default()
        }
    }

    pub(super) fn extend(&mut self, entry: &Entry) -> Result<usize> {
        if self.last_index.checked_add(1) != Some(entry.index)
            || entry.index == u64::MAX
            || entry.term == 0
            || entry.term < self.last_term
            || entry.term > self.term
            || entry.get_unknown_fields().iter().next().is_some()
        {
            return Err(Error::Entry);
        }
        // Bound raw buffers before asking protobuf to compute a u32 size.
        if entry.data.len().saturating_add(entry.context.len()) > MAX_ENTRY_BYTES {
            return Err(Error::Capacity);
        }
        let bytes = entry.compute_size() as usize;
        if bytes > MAX_ENTRY_BYTES {
            return Err(Error::Capacity);
        }

        let mut hash = Sha256::new();
        hash.update(b"ahadb/raft-io/entry/v1\0");
        hash.update(self.digest);
        hash.update(entry.index.to_be_bytes());
        hash.update(entry.term.to_be_bytes());
        hash.update((entry.entry_type as i32).to_be_bytes());
        hash.update([u8::from(entry.sync_log)]);
        for field in [&entry.data, &entry.context] {
            hash.update((field.len() as u64).to_be_bytes());
            hash.update(field);
        }
        self.digest = hash.finalize().into();
        self.last_index = entry.index;
        self.last_term = entry.term;
        Ok(bytes)
    }

    pub(super) fn advance(mut self, entries: &[Entry], hard: Option<&HardState>) -> Result<Self> {
        let before = self;
        if let Some(state) = hard {
            self.set_hard(state)?;
        }
        if entries.is_empty() && self == before {
            return Err(Error::Empty);
        }
        let mut bytes = 0;
        for entry in entries {
            bytes += self.extend(entry)?;
            if bytes > MAX_BATCH_BYTES {
                return Err(Error::Capacity);
            }
        }
        if self.commit > self.last_index {
            return Err(Error::HardState);
        }
        Ok(self)
    }
}
