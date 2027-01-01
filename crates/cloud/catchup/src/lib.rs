//! An independently certified physical snapshot and its contiguous Raft tail.
//! Storage never supplies voter identities, the trusted cut or permission to
//! activate it. Run on a background worker with an isolated, fresh machine.
mod frame;
mod tests;

use ahadb_archive::{Create, Digest, Get, ObjectKind, Reference, Stream};
use ahadb_checkpoint::{Anchor, image_digest};
use ahadb_consensus::{
    Certificate, Entry, Group, Id, Identity, MAX_COMMAND, MAX_SLOTS, MAX_SNAPSHOT_BYTES, Machine,
    Progress,
};
use sha2::{Digest as _, Sha256};

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    Identity,
    Range,
    Source,
    Invalid,
    Commitment,
    Replay,
    Archive(ahadb_archive::Error),
}
impl From<ahadb_archive::Error> for Error {
    fn from(error: ahadb_archive::Error) -> Self {
        Self::Archive(error)
    }
}

/// Equality is independent of which two or three voters signed each cut.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Window {
    stream: Stream,
    deployment: Id,
    base: Anchor,
    tip: Anchor,
}

/// A read-verified archive candidate. The ordered catalog must still recheck
/// authorization and protect the complete inventory before retiring any pin.
#[derive(Debug, PartialEq, Eq)]
pub struct Verified {
    window: Window,
    marker: [u8; MARKER_BYTES],
    references: Vec<Reference>,
}

pub const MARKER_BYTES: usize = 76;
const MARKER: &[u8; 8] = b"AHACMK01";

impl Verified {
    pub fn window(&self) -> Window {
        self.window
    }
    pub fn encode(&self) -> [u8; MARKER_BYTES] {
        self.marker
    }
    pub fn commitment(&self) -> Digest {
        image_digest(&self.marker)
    }
    pub fn references(&self) -> &[Reference] {
        &self.references
    }

    /// The initial watermark requires a separately authorized bootstrap.
    /// Later windows must start at the exact previous signed endpoint.
    pub fn follows(&self, previous: &Self) -> bool {
        self.marker == previous.marker
            || (self.window.stream == previous.window.stream
                && self.window.deployment == previous.window.deployment
                && self.window.base == previous.window.tip
                && self.window.tip.index > previous.window.tip.index)
    }
}

/// A detached, user-invisible sandbox. Never install its contents directly
/// into a live voter, publish service permissions or emit outbox effects.
pub struct Recovered<M> {
    pub proof: Verified,
    pub machine: M,
}

impl Window {
    /// Supply the live expected stream and roster independently of both
    /// certificates. The authority must also bind the application profile,
    /// deployment, scope and key generation to that stream.
    pub fn new(
        stream: Stream,
        members: [Identity; 3],
        base: &Certificate,
        tip: &Certificate,
    ) -> Result<Self> {
        let group = Group {
            group: stream.group,
            group_incarnation: stream.incarnation,
        };
        if base.group() != group
            || tip.group() != group
            || base.members() != members
            || tip.members() != members
        {
            return Err(Error::Identity);
        }
        let (base, tip) = (base.anchor(), tip.anchor());
        if tip.index < base.index
            || tip.index - base.index > MAX_SLOTS
            || tip.term < base.term
            || (tip.index == base.index && tip != base)
        {
            return Err(Error::Range);
        }
        Ok(Self {
            stream,
            deployment: members[0].deployment,
            base,
            tip,
        })
    }

    pub fn base(self) -> Anchor {
        self.base
    }
    pub fn tip(self) -> Anchor {
        self.tip
    }
    pub fn stream(self) -> Stream {
        self.stream
    }

    fn binding(self) -> Digest {
        Sha256::new()
            .chain_update(b"ahadb/certified-window/1\0")
            .chain_update(self.stream.digest())
            .chain_update(self.deployment.get().to_be_bytes())
            .chain_update(self.base.encode())
            .chain_update(self.tip.encode())
            .finalize()
            .into()
    }

    fn count(self) -> usize {
        (self.tip.index - self.base.index) as usize
    }

    /// Check every entry, including empty term fences. A canonical frame is
    /// only available for the current fixed-membership normal-entry profile.
    fn validate(self, image: &[u8], entries: &[Entry]) -> Result<()> {
        if !(1..=MAX_SNAPSHOT_BYTES).contains(&image.len()) || entries.len() != self.count() {
            return Err(Error::Range);
        }
        if image_digest(image) != self.base.state {
            return Err(Error::Source);
        }
        let mut chain = Progress {
            term: self.tip.term,
            last_index: self.base.index,
            last_term: self.base.term,
            digest: self.base.digest,
            ..Progress::default()
        };
        for entry in entries {
            if entry.entry_type != Default::default()
                || !entry.context.is_empty()
                || entry.data.len() > MAX_COMMAND
            {
                return Err(Error::Source);
            }
            chain = chain.extend_verified(entry).map_err(|_| Error::Source)?;
        }
        if chain.last_term != self.tip.term || chain.digest != self.tip.digest {
            return Err(Error::Source);
        }
        Ok(())
    }

    /// Input bytes must come from a trusted snapshot and exact committed
    /// entries, never from current SQL rows or reconstructed commands.
    pub fn archive(
        self,
        image: &[u8],
        entries: &[Entry],
        writer: &mut dyn Create,
        reader: &mut dyn Get,
        mut fresh: impl Machine,
    ) -> Result<Verified> {
        self.validate(image, entries)?;
        let (digest, size) = frame::write(self, image, entries, writer, reader)?;
        self.read(digest, size, reader, &mut fresh)
    }

    /// Caller supplies an independent catalog commitment and both cuts.
    /// On any failure the partially rebuilt machine is dropped here.
    pub fn recover<M: Machine>(
        self,
        marker: &[u8],
        trusted: Digest,
        reader: &mut dyn Get,
        mut fresh: M,
    ) -> Result<Recovered<M>> {
        if marker.len() != MARKER_BYTES
            || image_digest(marker) != trusted
            || &marker[..8] != MARKER
            || marker[8..40] != self.binding()
        {
            return Err(Error::Commitment);
        }
        let digest = marker[40..72].try_into().expect("checked marker");
        let size = u32::from_be_bytes(marker[72..].try_into().expect("checked marker")) as usize;
        let proof = self.read(digest, size, reader, &mut fresh)?;
        Ok(Recovered {
            proof,
            machine: fresh,
        })
    }

    fn read(
        self,
        digest: Digest,
        size: usize,
        reader: &mut dyn Get,
        machine: &mut dyn Machine,
    ) -> Result<Verified> {
        let loaded = frame::read(self, digest, size, reader)?;
        self.validate(&loaded.image, &loaded.entries)?;
        self.replay(machine, &loaded.image, &loaded.entries)?;
        let mut marker = [0; MARKER_BYTES];
        marker[..8].copy_from_slice(MARKER);
        marker[8..40].copy_from_slice(&self.binding());
        marker[40..72].copy_from_slice(&digest);
        marker[72..].copy_from_slice(&(size as u32).to_be_bytes());
        Ok(Verified {
            window: self,
            marker,
            references: loaded.references,
        })
    }

    fn replay(self, machine: &mut dyn Machine, image: &[u8], entries: &[Entry]) -> Result<()> {
        let group = Group {
            group: self.stream.group,
            group_incarnation: self.stream.incarnation,
        };
        machine
            .restore(group, self.base.index, image)
            .map_err(|_| Error::Replay)?;
        if machine
            .snapshot(group, self.base.index)
            .map_err(|_| Error::Replay)?
            != image
        {
            return Err(Error::Replay);
        }
        for entry in entries {
            machine.apply(group, entry).map_err(|_| Error::Replay)?;
        }
        let state = machine
            .snapshot(group, self.tip.index)
            .map_err(|_| Error::Replay)?;
        if !(1..=MAX_SNAPSHOT_BYTES).contains(&state.len())
            || image_digest(&state) != self.tip.state
        {
            return Err(Error::Replay);
        }
        Ok(())
    }
}
