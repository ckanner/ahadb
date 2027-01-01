//! Typed candidate supplied to the trusted decision driver. These types expose
//! private data and are deliberately separate from the public read projection.
use super::{Error, Result};
use sha2::{Digest as _, Sha256};
use std::{collections::BTreeSet, num::NonZeroU128};

pub const MAX_TASKS: u16 = 256;
pub const MAX_MEMBERS: usize = 16;
pub const MAX_BASE_BYTES: usize = 256 * 1024;
pub const MAX_BATCH_BYTES: usize = 64 * 1024;
pub const MAX_RETAINED_BYTES: usize = 1024 * 1024;
/// Upper bound per physical generation and for cold replay from genesis.
pub const MAX_CUT: u64 = 64;

pub type Digest = [u8; 32];
const PROFILE: &[u8] = b"ahadb/owner/1/turso-0.8.4/mvcc-full/task-cas\0";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Head {
    pub cut: u64,
    pub root: Digest,
}

#[derive(Clone)]
pub struct Baseline {
    /// A stable, authenticated scope digest. A distinct incarnation must use
    /// a different scope even if all initial rows are identical.
    pub scope: Digest,
    pub tasks: u16,
    pub image: Box<[u8]>,
}

impl Baseline {
    pub fn head(&self) -> Result<Head> {
        check_tasks(self.tasks)?;
        if self.image.is_empty() || self.image.len() > MAX_BASE_BYTES {
            return Err(Error::Limit);
        }
        let mut h = Sha256::new();
        h.update(PROFILE);
        h.update(b"base");
        h.update(self.scope);
        h.update(self.tasks.to_be_bytes());
        h.update(&self.image);
        Ok(Head {
            cut: 0,
            root: h.finalize().into(),
        })
    }
}

pub(super) fn check_tasks(tasks: u16) -> Result<()> {
    if !(1..=MAX_TASKS).contains(&tasks) {
        return Err(Error::Limit);
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Claim {
    /// Opaque binding assigned by the driver for this generation. The
    /// decision state machine owns authorization and cross-batch deduplication.
    pub token: NonZeroU128,
    pub task: u16,
    pub expected: u32,
}

pub(super) fn validate_claims(tasks: u16, claims: &[Claim]) -> Result<()> {
    if !(1..=MAX_MEMBERS).contains(&claims.len()) {
        return Err(Error::Limit);
    }
    let mut tokens = BTreeSet::new();
    let mut seen = BTreeSet::new();
    for claim in claims {
        if !(1..=tasks).contains(&claim.task)
            || !tokens.insert(claim.token)
            || !seen.insert(claim.task)
        {
            return Err(Error::InvalidClaim);
        }
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Row {
    pub task: u16,
    pub version: u32,
    pub stamp: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reply {
    Updated(Row),
    /// No UPDATE row. A separate SQL random() read still has an original
    /// result that must survive recovery, even though there is no frame.
    Miss(i64),
}

impl Reply {
    pub fn bytes(self) -> Vec<u8> {
        match self {
            Self::Updated(row) => {
                let mut out = vec![1];
                out.extend_from_slice(&row.task.to_be_bytes());
                out.extend_from_slice(&row.version.to_be_bytes());
                out.extend_from_slice(&row.stamp.to_be_bytes());
                out
            }
            Self::Miss(nonce) => {
                let mut out = vec![0];
                out.extend_from_slice(&nonce.to_be_bytes());
                out
            }
        }
    }
}

#[derive(Clone)]
pub struct Member {
    pub claim: Claim,
    pub reply: Reply,
    pub offset: u64,
    pub delta: Box<[u8]>,
}

impl Member {
    /// Only validated task numbers address the projection.
    pub(super) fn project(&self, rows: &mut [Row], offset: u64) -> Result<()> {
        offset
            .checked_add(self.delta.len() as u64)
            .ok_or(Error::Limit)?;
        if self.offset != offset {
            return Err(Error::Inconsistent);
        }
        let row = &mut rows[usize::from(self.claim.task - 1)];
        match self.reply {
            Reply::Updated(after) => {
                if self.delta.is_empty()
                    || self.claim.expected != row.version
                    || after.task != row.task
                    || Some(after.version) != row.version.checked_add(1)
                {
                    return Err(Error::Inconsistent);
                }
                *row = after;
            }
            Reply::Miss(_) => {
                if !self.delta.is_empty() || self.claim.expected == row.version {
                    return Err(Error::Inconsistent);
                }
            }
        }
        Ok(())
    }
}

/// Transfer only to the trusted proposal driver. A candidate's own digest
/// authenticates no decision. Obtain the approved head independently.
#[derive(Clone)]
pub struct Candidate {
    pub base: Head,
    pub members: Box<[Member]>,
}

impl Candidate {
    pub fn commitment(&self) -> Result<Head> {
        self.charge()?;
        if self.base.cut == u64::MAX {
            return Err(Error::Limit);
        }
        let mut h = Sha256::new();
        h.update(PROFILE);
        h.update(b"group");
        h.update(self.base.cut.to_be_bytes());
        h.update(self.base.root);
        h.update((self.members.len() as u64).to_be_bytes());
        for member in &self.members {
            h.update(member.claim.token.get().to_be_bytes());
            h.update(member.claim.task.to_be_bytes());
            h.update(member.claim.expected.to_be_bytes());
            h.update(member.reply.bytes());
            h.update(member.offset.to_be_bytes());
            h.update((member.delta.len() as u64).to_be_bytes());
            h.update(&member.delta);
        }
        Ok(Head {
            cut: self.base.cut + 1,
            root: h.finalize().into(),
        })
    }

    /// Conservative fixed envelopes cover all non-delta fields. Do not
    /// allocate a second copy or hash a caller-sized group before this check.
    pub(super) fn charge(&self) -> Result<usize> {
        batch_charge(self.members.iter().map(|m| m.delta.len()))
    }
}

/// The same member and byte limits apply when reconstructing a certified
/// generation from lengths after its physical frames are already materialized.
pub fn batch_charge(frames: impl ExactSizeIterator<Item = usize>) -> Result<usize> {
    if !(1..=MAX_MEMBERS).contains(&frames.len()) {
        return Err(Error::Limit);
    }
    let mut remaining = MAX_BATCH_BYTES - 128 - 96 * frames.len();
    for bytes in frames {
        remaining = remaining.checked_sub(bytes).ok_or(Error::Limit)?;
    }
    Ok(MAX_BATCH_BYTES - remaining)
}

/// Generation boundaries are part of the durable projection contract.
pub fn generation_due(cuts: u64, charged: usize) -> bool {
    cuts >= MAX_CUT || charged > MAX_RETAINED_BYTES - MAX_BATCH_BYTES
}
