//! Two independent, immutable, local recovery sources and one asynchronous
//! transport slot. Neither local staging nor transport can authorize SQL ACK.
mod segment;
mod source;
mod tests;
mod transfer;
mod worker;

use ahadb_archive::{Create, Creation, Digest, Fault, Get, MAX_PAYLOAD, ObjectKind, Stream};
pub use ahadb_catchup::MAX_WINDOWS;
use ahadb_catchup::{Inherited, MARKER_BYTES, Recovered, Verified, Window};
use ahadb_checkpoint::image_digest;
use ahadb_consensus::{Certificate, Entry, Identity, Machine};
pub use segment::recover_chain;
pub use source::{Budget, Occupancy, Source};
pub use worker::{Agent, Backend, Completion, Installation, Position, Start};

pub type Result<T> = std::result::Result<T, Error>;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Identity,
    Directory,
    Capacity,
    Source,
    Busy,
    Offline,
    Revoked,
    Order,
    Corrupt,
    Dependency,
    Local(ahadb_catchup::Error),
    Object(ahadb_archive::Error),
    Window(ahadb_catchup::Error),
}
impl From<ahadb_catchup::Error> for Error {
    fn from(value: ahadb_catchup::Error) -> Self {
        Self::Window(value)
    }
}
impl From<ahadb_archive::Error> for Error {
    fn from(value: ahadb_archive::Error) -> Self {
        Self::Object(value)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Plan {
    window: Window,
    members: [Identity; 3],
    required: Option<[u8; 2]>,
}
impl Plan {
    pub fn new(
        stream: Stream,
        members: [Identity; 3],
        base: &Certificate,
        tip: &Certificate,
    ) -> Result<Self> {
        Ok(Self {
            window: Window::new(stream, members, base, tip)?,
            members,
            required: None,
        })
    }
    pub fn window(self) -> Window {
        self.window
    }

    /// Omit this window's image only if the exact prior pair is pinned.
    /// Otherwise start a new standalone window using Plan::new explicitly.
    pub fn after(mut self, previous: Pair) -> Result<Self> {
        if !self.next(previous.plan) {
            return Err(Error::Dependency);
        }
        self.window = self
            .window
            .after(previous.plan.window, &previous.marker, previous.digest())
            .map_err(|_| Error::Dependency)?;
        self.required = Some(previous.holders.map(|member| member.node.get() as u8));
        Ok(self)
    }

    pub fn depth(self) -> u8 {
        self.window.depth()
    }

    fn allows(self, origin: Identity) -> bool {
        self.members.contains(&origin)
            && self
                .required
                .is_none_or(|ids| ids.contains(&(origin.node.get() as u8)))
    }

    fn next(self, prior: Self) -> bool {
        self.members == prior.members
            && self.window.stream() == prior.window.stream()
            && self.window.base() == prior.window.tip()
            && self.window.tip().index > prior.window.tip().index
    }
}

/// Body counts only. Unknown creates are reported separately, even if their
/// independent readback subsequently succeeds.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Cost {
    pub puts: u32,
    pub gets: u32,
    pub submitted: u64,
    pub created: u64,
    pub reused: u64,
    pub uncertain: u64,
    pub requested: u64,
}

#[derive(Debug)]
pub struct Retained {
    origin: Identity,
    plan: Plan,
    proof: Verified,
    cost: Cost,
}
impl Retained {
    pub fn cost(&self) -> Cost {
        self.cost
    }
    pub fn origin(&self) -> Identity {
        self.origin
    }
    pub fn verified(&self) -> &Verified {
        &self.proof
    }
    fn holder(&self) -> Holder {
        Holder {
            plan: self.plan,
            origin: self.origin,
            marker: self.proof.encode(),
        }
    }
    /// Only send in the current authenticated voter session. The body
    /// checksum binds the cuts, but it is not a voter signature.
    pub fn attest(&self) -> [u8; HOLDER_BYTES] {
        let mut bytes = [0; HOLDER_BYTES];
        bytes[..8].copy_from_slice(ATTEST);
        bytes[8] = self.origin.node.get() as u8;
        bytes[9..CHECKSUM].copy_from_slice(&self.proof.encode());
        let seal = bind(b"ahadb/source-holder/1\0", self.plan, &bytes[..CHECKSUM]);
        bytes[CHECKSUM..].copy_from_slice(&seal);
        bytes
    }
}

const ATTEST: &[u8; 8] = b"AHAACT01";
const CHECKSUM: usize = 9 + MARKER_BYTES;
pub const HOLDER_BYTES: usize = CHECKSUM + 32;

/// Authentication of the sender, freshness of its round, and durable
/// pinning of every holder are external obligations of the controller.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Holder {
    origin: Identity,
    plan: Plan,
    marker: [u8; MARKER_BYTES],
}

impl Holder {
    pub fn authenticated(source: Identity, plan: Plan, bytes: &[u8]) -> Result<Self> {
        if !plan.allows(source) {
            return Err(Error::Identity);
        }
        if bytes.len() != HOLDER_BYTES
            || &bytes[..8] != ATTEST
            || u128::from(bytes[8]) != source.node.get()
            || bind(b"ahadb/source-holder/1\0", plan, &bytes[..CHECKSUM]) != bytes[CHECKSUM..]
            || !plan.window.accepts(&bytes[9..CHECKSUM])
        {
            return Err(Error::Corrupt);
        }
        Ok(Self {
            origin: source,
            plan,
            marker: bytes[9..CHECKSUM].try_into().expect("checked width"),
        })
    }
}

const MAGIC: &[u8; 8] = b"AHAPAIR1";
pub const PAIR_BYTES: usize = MARKER_BYTES + 42;

/// A compact, independently witnessed custody record. The durable catalog
/// must order this together with the plan and pin before releasing the log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Pair {
    plan: Plan,
    holders: [Identity; 2],
    marker: [u8; MARKER_BYTES],
    commitment: Digest,
}
impl Pair {
    pub fn new(first: &Retained, second: &Retained) -> Result<Self> {
        Self::from_holders(first.holder(), second.holder())
    }
    pub fn from_holders(first: Holder, second: Holder) -> Result<Self> {
        if first.plan != second.plan
            || first.origin.node == second.origin.node
            || first.marker != second.marker
        {
            return Err(Error::Identity);
        }
        let mut holders = [first.origin, second.origin];
        holders.sort_by_key(|x| x.node);
        Ok(Self {
            plan: first.plan,
            holders,
            marker: first.marker,
            commitment: image_digest(&first.marker),
        })
    }
    pub fn plan(self) -> Plan {
        self.plan
    }
    pub fn holders(self) -> [Identity; 2] {
        self.holders
    }

    pub fn encode(self) -> [u8; PAIR_BYTES] {
        let mut data = [0u8; PAIR_BYTES];
        data[..8].copy_from_slice(MAGIC);
        data[8..10].copy_from_slice(&self.holders.map(|h| h.node.get() as u8));
        data[10..42].copy_from_slice(&self.commitment);
        data[42..].copy_from_slice(&self.marker);
        data
    }
    pub fn digest(self) -> Digest {
        binding(self.plan, &self.encode())
    }

    /// The trusted digest must be obtained independently of both source
    /// directories, the object service, and the serialized custody record.
    pub fn decode(plan: Plan, bytes: &[u8], trusted: Digest) -> Result<Self> {
        if bytes.len() != PAIR_BYTES
            || &bytes[..8] != MAGIC
            || binding(plan, bytes) != trusted
            || image_digest(&bytes[42..]) != bytes[10..42]
            || !plan.window.accepts(&bytes[42..])
            || bytes[8] == 0
            || bytes[8] >= bytes[9]
            || bytes[9] > 3
        {
            return Err(Error::Corrupt);
        }
        if plan.required.is_some_and(|ids| ids != bytes[8..10]) {
            return Err(Error::Identity);
        }
        let holders = [bytes[8], bytes[9]].map(|i| plan.members[i as usize - 1]);
        Ok(Self {
            plan,
            holders,
            marker: bytes[42..].try_into().expect("checked width"),
            commitment: bytes[10..42].try_into().expect("checked width"),
        })
    }

    /// The signed endpoint and the exact preceding pin must both match.
    pub fn follows(self, prior: Self) -> bool {
        self.plan.next(prior.plan)
            && self
                .plan
                .window
                .predecessor()
                .is_none_or(|pin| pin == prior.digest())
    }

    fn reopen<M: Machine>(
        self,
        reader: &mut dyn Get,
        fresh: M,
        parent: Option<Inherited<'_>>,
    ) -> ahadb_catchup::Result<Recovered<M>> {
        self.plan
            .window
            .recover_from(&self.marker, self.commitment, reader, fresh, parent)
    }
}

fn binding(plan: Plan, bytes: &[u8]) -> Digest {
    bind(b"ahadb/source-pair/1\0", plan, bytes)
}

fn bind(domain: &[u8], plan: Plan, bytes: &[u8]) -> Digest {
    let mut body = domain.to_vec();
    body.extend(plan.window.stream().digest());
    body.extend(plan.members[0].deployment.get().to_be_bytes());
    body.extend(plan.window.base().encode());
    body.extend(plan.window.tip().encode());
    body.extend_from_slice(bytes);
    image_digest(&body)
}
