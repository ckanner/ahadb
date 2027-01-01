//! Bounded state transfer on an independently authenticated catch-up lane.
use crate::*;
use ahadb_checkpoint::{Anchor, Image, image_digest};

/// Leaves room for the envelope on the 256 KiB catch-up lane.
pub const CHUNK_BYTES: usize = 128 * 1024;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Request {
    pub group: Group,
    pub target: u64,
    pub boot: Id,
    pub sequence: u64,
    pub term: u64,
    pub index: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Ticket {
    pub leader: Identity,
    pub target: Identity,
    pub group: Group,
    pub boot: Id,
    pub sequence: u64,
    pub term: u64,
    pub index: u64,
    pub cut_term: u64,
    pub digest: [u8; 32],
    pub state: [u8; 32],
    pub length: u32,
}

#[derive(Clone, Copy, Debug)]
pub struct Fragment<'a> {
    pub ticket: Ticket,
    pub offset: u32,
    pub bytes: &'a [u8],
    pub checksum: [u8; 32],
}

pub struct Sender {
    pub(super) ticket: Ticket,
    pub(super) image: Image,
}

impl Sender {
    pub fn ticket(&self) -> Ticket {
        self.ticket
    }

    pub fn fragments(&self) -> impl ExactSizeIterator<Item = Fragment<'_>> {
        self.image
            .bytes
            .chunks(CHUNK_BYTES)
            .enumerate()
            .map(|(slot, bytes)| Fragment {
                ticket: self.ticket,
                offset: (slot * CHUNK_BYTES) as u32,
                bytes,
                checksum: image_digest(bytes),
            })
    }
}

impl Ticket {
    pub(super) fn validate(
        self,
        source: Identity,
        target: Identity,
        cert: &Certificate,
    ) -> Result<Anchor> {
        let (cut, _) = cert.signer(source, self.group)?;
        cert.check(target, self.group)?;
        if source != self.leader || target != self.target || source == target {
            return Err(Error::Identity);
        }
        if self.sequence == 0
            || self.term < cut.term
            || self.index != cut.index
            || self.cut_term != cut.term
            || self.digest != cut.digest
            || self.state != cut.state
        {
            return Err(Error::Inconsistent);
        }
        if self.length as usize > MAX_SNAPSHOT_BYTES {
            return Err(Error::Limit);
        }
        Ok(cut)
    }
}

/// A single ordered stream, bounded by the authenticated image length.
/// Any malformed fragment invalidates the attempt before it reaches disk.
pub(super) struct Assembly {
    ticket: Ticket,
    cut: Anchor,
    bytes: Vec<u8>,
    failed: bool,
}

impl Assembly {
    pub(super) fn new(ticket: Ticket, cut: Anchor) -> Self {
        Self {
            ticket,
            cut,
            bytes: Vec::with_capacity(ticket.length as usize),
            failed: false,
        }
    }

    pub(super) fn push(&mut self, source: Identity, fragment: Fragment<'_>) -> Result<()> {
        if self.failed {
            return Err(Error::Isolated);
        }
        self.failed = true;
        if source != self.ticket.leader || fragment.ticket != self.ticket {
            return Err(Error::Identity);
        }
        let offset = self.bytes.len();
        let remaining = self.ticket.length as usize - offset;
        if remaining == 0
            || fragment.offset as usize != offset
            || fragment.bytes.len() != remaining.min(CHUNK_BYTES)
            || fragment.checksum != image_digest(fragment.bytes)
        {
            return Err(Error::Invalid);
        }
        self.bytes.extend_from_slice(fragment.bytes);
        self.failed = false;
        Ok(())
    }

    pub(super) fn finish(self) -> Result<Image> {
        if self.failed
            || self.bytes.len() != self.ticket.length as usize
            || image_digest(&self.bytes) != self.cut.state
        {
            return Err(Error::Inconsistent);
        }
        Ok(Image {
            anchor: self.cut,
            bytes: self.bytes,
        })
    }
}
