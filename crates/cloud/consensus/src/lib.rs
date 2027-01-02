//! Synchronous, bounded, fixed-voter groups sharing one durable log volume.
//!
//! A proposal index is not a decision. Only ordered application after durable
//! Raft commit can create a business receipt. Callers must fence the old
//! volume, authenticate the envelope and peer, and supply a unique boot ID.
//! Single-group volumes may roll at a majority-certified cut. A fenced
//! follower can install a higher certified cut over a separate trusted
//! catch-up lane. No object fallback or membership change.
mod certificate;
mod driver;
mod install;
mod mirror;
mod policy;
mod rejoin;
mod rolling;
mod segment;
mod transfer;

use ahadb_checkpoint::Volume;
pub use ahadb_checkpoint::{
    Entry, Group, Id, Identity, MAX_SNAPSHOT_BYTES, PreparedRoll, Progress, RollJob, RollPhase,
};
pub use certificate::Certificate;
use driver::Peer;
pub use install::{InstallPlan, Receipt, Receiver};
pub use policy::envelope as verify_packet;
pub use raft::eraftpb::Message;
pub use rejoin::{Download, Downloaded, Rejoin};
pub use rolling::{Proof, Statement};
pub use segment::{Prepared, Segment};
use std::{collections::BTreeMap, path::Path};
pub use transfer::{CHUNK_BYTES, Fragment, Request, Sender, Ticket};

pub const ELECTION_TICKS: usize = 10;
pub const HEARTBEAT_TICKS: usize = 1;
pub const MAX_COMMAND: usize = 128 * 1024;
pub const MAX_SLOTS: u64 = 256;
pub const PROPOSAL_LIMIT: u64 = MAX_SLOTS - 16;
pub const GROUP_LIMIT: usize = 8;
pub const MAX_WIRE_BYTES: usize = 768 * 1024;

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("unknown node, group or incarnation")]
    Identity,
    #[error("invalid or unsupported network message")]
    Invalid,
    #[error("bounded history or input size exhausted")]
    Limit,
    #[error("current term is not ready for requests")]
    Unavailable,
    #[error("another read is pending")]
    Busy,
    #[error("inconsistent ready, log or application position")]
    Inconsistent,
    #[error("application failed")]
    Application,
    #[error("host isolated until verified restart")]
    Isolated,
    #[error(transparent)]
    Storage(#[from] ahadb_checkpoint::Error),
    #[error(transparent)]
    Raft(#[from] raft::Error),
}

/// Must be deterministic, side-effect free outside the local projection and
/// able to rebuild from the empty initial state. Empty entries are term fences.
pub trait Machine {
    fn apply(&mut self, group: Group, entry: &Entry) -> Result<()>;

    /// Complete, deterministic state at this exact applied index. Include
    /// every decision, receipt and fence needed to interpret any suffix.
    fn snapshot(&self, _group: Group, _index: u64) -> Result<Vec<u8>> {
        Err(Error::Application)
    }

    /// Rebuild from a verified image into a fresh machine. Validate its
    /// schema, group and index before accepting any subsequent entries.
    fn restore(&mut self, _group: Group, _index: u64, _bytes: &[u8]) -> Result<()> {
        Err(Error::Application)
    }
}

#[derive(Clone, Debug)]
pub struct Packet {
    pub deployment: Id,
    pub group: Group,
    pub message: Message,
}

#[derive(Debug)]
pub enum Event {
    Tick,
    Campaign,
    Propose(Vec<u8>),
    Read,
    /// from is the independently authenticated peer ID, never a body field.
    Receive {
        from: u64,
        packet: Box<Packet>,
    },
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct ReadId {
    pub boot: Id,
    pub sequence: u64,
    pub term: u64,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct Barrier {
    pub read: ReadId,
    pub index: u64,
}

#[derive(Default, Debug)]
pub struct Output {
    pub packets: Vec<Packet>,
    /// Admission only. This slot may still be overwritten after leadership loss.
    pub proposed: Option<u64>,
    /// Match responses within the exact deployment, group and local node.
    pub read: Option<ReadId>,
    /// One completion, never a lease or a reusable read result.
    pub barrier: Option<Barrier>,
}

#[derive(Debug, Clone, Copy)]
pub struct Status {
    pub leader: bool,
    pub ready: bool,
    pub applied: u64,
    pub progress: Progress,
}

/// One event loop per volume. No other owner gets a mutable volume handle.
pub struct Host<M> {
    machine: M,
    peers: BTreeMap<Group, Peer>,
    volume: Volume,
    isolated: bool,
    candidate: Option<(Proof, Vec<u8>)>,
    preparing: Option<Group>,
}

impl<M: Machine> Host<M> {
    /// Explicit initial installation. No path is reused to recreate a replica.
    pub fn create(
        root: &Path,
        identity: Identity,
        groups: &[Group],
        boot: Id,
        machine: M,
    ) -> Result<Self> {
        policy::host(identity, groups.len())?;
        let volume = Volume::create(root, identity, groups)?;
        Self::start(volume, identity, groups, boot, machine)
    }

    /// Reopen a fenced, non-rolled-back volume and its local witness.
    pub fn recover(
        root: &Path,
        identity: Identity,
        groups: &[Group],
        boot: Id,
        machine: M,
    ) -> Result<Self> {
        policy::host(identity, groups.len())?;
        let volume = Volume::recover(root, identity, groups)?;
        Self::start(volume, identity, groups, boot, machine)
    }

    /// When the disk image may have been replaced, require an independent
    /// exact record of term, vote, commit, log extent and digest for all groups.
    pub fn recover_exact(
        root: &Path,
        identity: Identity,
        expected: &[(Group, Progress)],
        boot: Id,
        machine: M,
    ) -> Result<Self> {
        policy::host(identity, expected.len())?;
        let volume = Volume::recover_exact(root, identity, expected)?;
        let groups: Vec<_> = expected.iter().map(|(g, _)| *g).collect();
        Self::start(volume, identity, &groups, boot, machine)
    }

    fn start(
        mut volume: Volume,
        identity: Identity,
        groups: &[Group],
        boot: Id,
        mut machine: M,
    ) -> Result<Self> {
        let mut peers = BTreeMap::new();
        for &group in groups {
            let peer = Peer::load(&mut volume, identity, group, boot, &mut machine)?;
            peers.insert(group, peer);
        }
        Ok(Self {
            machine,
            peers,
            volume,
            isolated: false,
            candidate: None,
            preparing: None,
        })
    }

    /// A diagnostic view, possibly stale. To serve a read use a fresh barrier
    /// for this operation and check current permissions at that position.
    pub fn local(&self) -> Result<&M> {
        if self.isolated {
            return Err(Error::Isolated);
        }
        // A failed background job may have released its permit since the
        // last turn. Check the held volume even before a read-only event.
        if let Some(group) = self.preparing {
            self.volume.progress(group).map_err(|_| Error::Isolated)?;
        }
        Ok(&self.machine)
    }

    pub fn status(&self, group: Group) -> Result<Status> {
        self.inspect(group).map(|(status, _)| status)
    }

    /// Inspect both fields at one event position. Requires the same
    /// operation-specific read barrier as local() for any client answer.
    pub fn inspect(&self, group: Group) -> Result<(Status, &M)> {
        let machine = self.local()?;
        Ok((
            self.peers.get(&group).ok_or(Error::Identity)?.status(),
            machine,
        ))
    }

    /// Invalid input fails before dispatch. Once a transition begins a failure
    /// leaves all groups isolated. No messages or read confirmations escape.
    pub fn drive(&mut self, group: Group, event: Event) -> Result<Output> {
        self.local()?;
        let peer = self.peers.get_mut(&group).ok_or(Error::Identity)?;
        peer.check(&event)?;
        self.isolated = true;
        let out = peer.drive(event, &mut self.volume, &mut self.machine)?;
        self.isolated = false;
        Ok(out)
    }
}
