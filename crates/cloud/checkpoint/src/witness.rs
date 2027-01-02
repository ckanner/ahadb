//! The caller chooses every identity. Decode only progress fields at known
//! offsets, then require byte equality with a canonical, checksummed image.
use crate::{Anchor, Error, Group, Identity, MAX_GROUPS, Progress, Result};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

const MAGIC: &[u8] = b"ahadb/checkpoint/v1\0";
const ROLLED: &[u8] = b"ahadb/checkpoint/v2\0";
const HEADER: usize = MAGIC.len() + 3 * 16 + 8;
const DIGEST: usize = 32;
const ROW: usize = 2 * 16 + 5 * 8 + DIGEST;

pub(super) struct Witness {
    pub(super) identity: Identity,
    pub(super) slots: BTreeMap<Group, Progress>,
    pub(super) anchor: Option<Anchor>,
}

impl Witness {
    pub(super) fn new(
        identity: Identity,
        expected: impl ExactSizeIterator<Item = (Group, Progress)>,
    ) -> Result<Self> {
        let count = expected.len();
        if count > MAX_GROUPS {
            return Err(Error::Capacity);
        }
        let slots: BTreeMap<_, _> = expected.collect();
        if count == 0 || slots.len() != count {
            return Err(Error::Roster);
        }
        Ok(Self {
            identity,
            slots,
            anchor: None,
        })
    }

    pub(super) fn size(&self) -> usize {
        HEADER + self.slots.len() * ROW + DIGEST + Anchor::SIZE * usize::from(self.anchor.is_some())
    }

    pub(super) fn encode(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(self.size());
        bytes.extend_from_slice(self.anchor.map_or(MAGIC, |_| ROLLED));
        let id = self.identity;
        for field in [id.deployment, id.node, id.volume_incarnation] {
            bytes.extend_from_slice(&field.get().to_be_bytes());
        }
        bytes.extend_from_slice(&(self.slots.len() as u64).to_be_bytes());
        for (group, p) in &self.slots {
            for field in [group.group, group.group_incarnation] {
                bytes.extend_from_slice(&field.get().to_be_bytes());
            }
            for word in [p.term, p.vote, p.commit, p.last_index, p.last_term] {
                bytes.extend_from_slice(&word.to_be_bytes());
            }
            bytes.extend_from_slice(&p.digest);
        }
        if let Some(anchor) = self.anchor {
            bytes.extend_from_slice(&anchor.encode());
        }
        let checksum = Sha256::digest(&bytes);
        bytes.extend_from_slice(&checksum);
        bytes
    }

    pub(super) fn verify(&self, bytes: &[u8]) -> Result<()> {
        if self.encode() != bytes {
            return Err(Error::Mismatch);
        }
        Ok(())
    }

    pub(super) fn restore(&mut self, bytes: &[u8], exact: bool) -> Result<()> {
        if bytes.len() != self.size() {
            return Err(Error::Mismatch);
        }
        let (rows, _) = bytes[HEADER..bytes.len() - DIGEST].as_chunks::<ROW>();
        for (progress, row) in self.slots.values_mut().zip(rows) {
            let decoded = progress_from_row(row);
            if decoded.commit > decoded.last_index
                || (decoded.term == 0 && decoded.vote != 0)
                || (exact && *progress != decoded)
            {
                return Err(Error::Mismatch);
            }
            *progress = decoded;
        }
        self.verify(bytes)
    }
}

// Only called for exact 104-byte rows, independent of on-disk counts.
// Log recovery separately verifies every entry, term and chain digest.
fn progress_from_row(row: &[u8; ROW]) -> Progress {
    let word = |offset| u64::from_be_bytes(row[offset..offset + 8].try_into().expect("fixed word"));
    Progress {
        term: word(32),
        vote: word(40),
        commit: word(48),
        last_index: word(56),
        last_term: word(64),
        digest: row[72..].try_into().expect("fixed digest"),
    }
}
