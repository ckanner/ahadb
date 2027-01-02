//! Protect committed rotation windows before releasing their original log.
//! The authority, each source and the bucket are separate failure domains.
//! Only an independently fenced supervisor may create a session.
mod custody;
mod journal;
mod local;
mod tests;
mod voter;

use ahadb_archive::{Digest, MAX_PAYLOAD, Stream};
use ahadb_archiver::{Budget, MAX_WINDOWS, Pair, Plan, Retained};
use ahadb_checkpoint::image_digest;
use ahadb_consensus::{
    Certificate, Entry, Identity, MAX_COMMAND, MAX_SNAPSHOT_BYTES, Progress, Proof, Statement,
};
use ahadb_rotation::WINDOW;
pub use custody::{Capture, Keeper};
pub use journal::{Authority, Expectation, Register};
pub use local::Local;
pub use voter::{Event, Failure, Gate, Placement, Proposal, Voter, Witness};

pub type Result<T> = std::result::Result<T, Error>;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Profile,
    Capacity,
    Order,
    Evidence,
    Fenced,
    Storage,
    Source(ahadb_archiver::Error),
}

// Reserve the full v1 layout even when using linked segments. A page holds
// seven worst-size entries. Never round up the number that fit on a page.
const ENTRY: usize = 21 + MAX_COMMAND;
const PAGES: usize =
    MAX_SNAPSHOT_BYTES.div_ceil(MAX_PAYLOAD) + (WINDOW as usize).div_ceil(MAX_PAYLOAD / ENTRY);
const MANIFEST: usize = 44 + 36 * PAGES;
const MAX_FILES: u32 = 65_536;
pub const PER_WINDOW: Budget = Budget {
    files: PAGES as u32 + 1,
    bytes: (MAX_SNAPSHOT_BYTES + WINDOW as usize * ENTRY + MANIFEST) as u64,
};
pub const CONTROL_RESERVE: u64 = 16;
const MAX_PINS: usize = (MAX_FILES / PER_WINDOW.files) as usize;

/// A dedicated, already reserved source partition. Budget is file count and
/// raw payload only. The allocator must separately cover metadata, working
/// space, the control journal, and each voter volume.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Reservation {
    pub origin: Identity,
    pub budget: Budget,
}

/// The installer binds the physical stream to one trusted roster, one
/// application seed and a fixed pair of custody voters. Each must have a
/// separate volume and independently accounted allocation for the lifetime
/// of this profile. A reinstalled voter cannot inherit an old reservation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Profile {
    stream: Stream,
    genesis: Certificate,
    holders: [Reservation; 2],
    windows: usize,
    binding: Digest,
}

impl Profile {
    pub fn new(
        stream: Stream,
        members: [Identity; 3],
        genesis: Certificate,
        holders: [Reservation; 2],
    ) -> Result<Self> {
        Plan::new(stream, members, &genesis, &genesis).map_err(|_| Error::Profile)?;
        if genesis.index() != 1 || holders[0].origin.node >= holders[1].origin.node {
            return Err(Error::Profile);
        }
        // Exactly the first empty Raft entry may precede the first pin.
        let at = genesis.anchor();
        if ![false, true].into_iter().any(|sync_log| {
            Progress {
                term: at.term,
                ..Progress::default()
            }
            .extend_verified(&Entry {
                index: 1,
                term: at.term,
                sync_log,
                ..Entry::default()
            })
            .expect("one canonical empty entry at the certified nonzero term")
            .digest
                == at.digest
        }) {
            return Err(Error::Profile);
        }
        let mut data = b"ahadb/reserved-sources/1\0".to_vec();
        data.extend(stream.digest());
        data.extend(members[0].deployment.get().to_be_bytes());
        data.extend(genesis.anchor().encode());
        data.extend(WINDOW.to_be_bytes());
        data.extend(PER_WINDOW.bytes.to_be_bytes());
        data.extend(PER_WINDOW.files.to_be_bytes());
        data.extend(CONTROL_RESERVE.to_be_bytes());
        let mut windows = MAX_PINS;
        for Reservation { origin, budget } in holders {
            if !members.contains(&origin) {
                return Err(Error::Profile);
            }
            if budget.files > MAX_FILES {
                return Err(Error::Capacity);
            }
            windows = windows
                .min((budget.files / PER_WINDOW.files) as usize)
                .min((budget.bytes / PER_WINDOW.bytes).min(MAX_PINS as u64) as usize);
            data.extend(origin.node.get().to_be_bytes());
            data.extend(budget.files.to_be_bytes());
            data.extend(budget.bytes.to_be_bytes());
        }
        if windows == 0 {
            return Err(Error::Capacity);
        }
        Ok(Self {
            stream,
            genesis,
            holders,
            windows,
            binding: image_digest(&data),
        })
    }
    pub fn windows(self) -> usize {
        self.windows
    }
    pub fn limit(self) -> u64 {
        self.genesis.index() + self.windows as u64 * WINDOW
    }
    pub fn stream(self) -> Stream {
        self.stream
    }
    pub fn genesis(self) -> Certificate {
        self.genesis
    }
    pub fn holders(self) -> [Reservation; 2] {
        self.holders
    }
    pub fn binding(self) -> Digest {
        self.binding
    }

    fn certify(self, proofs: [Proof; 2]) -> Result<Certificate> {
        let tip = Certificate::new(self.genesis.members(), &proofs).map_err(|_| Error::Evidence)?;
        if self
            .holders
            .iter()
            .any(|h| tip.proofs()[h.origin.node.get() as usize - 1].is_none())
        {
            return Err(Error::Evidence);
        }
        Ok(tip)
    }
}

/// A successful admission consumes one *log index*, regardless of the
/// number of members. A caller must serialize this check and proposal on
/// the storage thread and always use the actual (including uncommitted)
/// log tail. No credit is ever minted by a receipt or an object response.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Admission {
    Business,
    Control,
}

/// Short final windows require a prior independent write fence. Neither a
/// failed upload nor a failed local decision can re-open such a profile.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Boundary {
    Rotation,
    Stopped,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Pending {
    plan: Plan,
    tip: Certificate,
}
impl Pending {
    pub fn plan(self) -> Plan {
        self.plan
    }
    pub fn tip(self) -> Certificate {
        self.tip
    }
}

#[derive(Clone)]
struct History {
    tip: Certificate,
    pairs: Vec<Pair>,
    pending: Option<Pending>,
}

impl History {
    fn empty(profile: Profile) -> Self {
        Self {
            tip: profile.genesis,
            pairs: Vec::new(),
            pending: None,
        }
    }
    fn stopped(&self) -> bool {
        let terminal = self.pending.map_or(self.tip, |next| next.tip);
        !(terminal.index() - 1).is_multiple_of(WINDOW)
    }

    fn propose(&self, profile: Profile, tip: Certificate) -> Result<Pending> {
        if self.pairs.len() >= profile.windows {
            return Err(Error::Capacity);
        }
        if self.stopped()
            || tip.index() <= self.tip.index()
            || tip.index() > self.tip.index() + WINDOW
        {
            return Err(Error::Order);
        }
        let mut plan = Plan::new(profile.stream, profile.genesis.members(), &self.tip, &tip)
            .map_err(|_| Error::Evidence)?;
        if !self.pairs.len().is_multiple_of(MAX_WINDOWS) {
            plan = plan
                .after(*self.pairs.last().unwrap())
                .map_err(Error::Source)?;
        }
        Ok(Pending { plan, tip })
    }

    fn approve(&mut self, profile: Profile, pair: Pair) -> Result<()> {
        let current = self.pending.ok_or(Error::Order)?;
        if pair.plan() != current.plan || pair.holders() != profile.holders.map(|r| r.origin) {
            return Err(Error::Evidence);
        }
        self.pairs.push(pair);
        self.tip = current.tip;
        self.pending = None;
        Ok(())
    }
}

/// An ordered, independently durable custody register. A public slot is
/// granted only after the exact approved state is durable and read back.
pub struct Catalog {
    profile: Profile,
    history: History,
    register: Register,
}
impl Catalog {
    pub fn bootstrap(profile: Profile) -> Expectation {
        Expectation::exact(&History::empty(profile).encode(profile))
    }

    pub fn create(profile: Profile, authority: impl Authority) -> Result<Self> {
        let history = History::empty(profile);
        let register = Register::create(authority, history.encode(profile))?;
        Ok(Self {
            profile,
            history,
            register,
        })
    }
    pub fn resume(
        profile: Profile,
        authority: impl Authority,
        expected: Expectation,
    ) -> Result<Self> {
        let register = Register::resume(authority, expected)?;
        let history = register
            .bytes()
            .and_then(|bytes| History::decode(profile, bytes))?;
        Ok(Self {
            profile,
            history,
            register,
        })
    }
    pub fn expectation(&self) -> Expectation {
        self.register.expectation()
    }
    pub fn profile(&self) -> Profile {
        self.profile
    }
    pub fn pending(&self) -> Result<Option<Pending>> {
        self.register.bytes()?;
        Ok(self.history.pending)
    }
    pub fn pins(&self) -> Result<&[Pair]> {
        self.register.bytes()?;
        Ok(&self.history.pairs)
    }
    pub fn tip(&self) -> Result<Certificate> {
        self.register.bytes()?;
        Ok(self.history.tip)
    }

    pub fn remaining(&self, last_index: u64, class: Admission) -> Result<u64> {
        let approved = self.tip()?.index();
        if self.history.stopped() {
            return Err(Error::Fenced);
        }
        let limit = self.profile.limit()
            - match class {
                Admission::Business => CONTROL_RESERVE,
                Admission::Control => 0,
            };
        Ok(limit.saturating_sub(last_index.max(approved)))
    }

    /// Freeze the only admissible pair of endpoints *before* creating any
    /// local files. An interrupted attempt can be resumed byte-for-byte.
    pub fn begin(&mut self, proofs: [Proof; 2], boundary: Boundary) -> Result<Pending> {
        let tip = self.profile.certify(proofs)?;
        let expected = self.tip()?.index() + WINDOW;
        if (boundary == Boundary::Rotation) != (tip.index() == expected) {
            return Err(Error::Order);
        }
        if let Some(prior) = self.history.pending {
            if prior.tip == tip {
                return Ok(prior);
            }
            return Err(Error::Order);
        }
        let intent = self.history.propose(self.profile, tip)?;
        let mut next = self.history.clone();
        next.pending = Some(intent);
        self.install(next)?;
        Ok(intent)
    }

    /// Only two actual checked local copies can complete a plan. A
    /// duplicate of the most recent successful approval is idempotent.
    fn approve(&mut self, a: &Retained, b: &Retained) -> Result<Pair> {
        let pair = Pair::new(a, b).map_err(Error::Source)?;
        if self.pins()?.last() != Some(&pair) || self.history.pending.is_some() {
            let mut next = self.history.clone();
            next.approve(self.profile, pair)?;
            self.install(next)?;
        }
        Ok(pair)
    }

    fn install(&mut self, next: History) -> Result<()> {
        self.register.replace(next.encode(self.profile))?;
        self.history = next;
        Ok(())
    }
}
