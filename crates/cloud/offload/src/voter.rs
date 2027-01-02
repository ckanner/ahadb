//! One protected voter. No public mutable Node, direct proposal, raw
//! compaction or unapproved remote rotation vote escapes this boundary.
use super::*;
use ahadb_consensus::Status;
use ahadb_rotation::{self as rotation, Boot, Rotation, Workspace};
use ahadb_transaction::{self as tx, Node, Output};
use std::{
    num::NonZeroU32,
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio::sync::Notify;

#[derive(Debug)]
pub enum Failure {
    Custody(Error),
    Rotation(rotation::Error),
    Transaction(tx::Error),
}
pub type Gate<T> = std::result::Result<T, Failure>;

/// Only authenticated voter traffic and trusted supervisor events.
pub enum Event<'a> {
    Campaign,
    Tick,
    Receive { from: u64, envelope: tx::Envelope },
    Query(tx::Query),
    Receipts(&'a [tx::Lookup]),
    Events(Box<tx::EventQuery>),
}

/// Credentials, project access, operational limits and owner fencing are
/// checked by the surrounding server before it submits a typed proposal.
pub enum Proposal<'a> {
    Write(tx::Head, &'a [tx::Write]),
    Append(tx::Head, &'a [tx::EventWrite]),
    Cancel(tx::Authority, tx::Id, tx::Request),
    Change(tx::Head, tx::Control),
}

#[derive(Clone, Copy)]
struct Observed {
    profile: Digest,
    revision: usize,
    decision: Expectation,
}

impl Catalog {
    // A terminal fragment can be replayed but can never release a regular
    // rotation boundary. Restore proof identity only from our verified pins.
    pub(super) fn permission(&self, target: u64) -> Result<Option<Certificate>> {
        if target == 1 {
            return Ok(Some(self.profile.genesis));
        }
        self.anchor(target)
            .map(|tip| History::certificate(self.profile, &tip.encode()[..80]))
            .transpose()
    }

    fn anchor(&self, index: u64) -> Option<ahadb_checkpoint::Anchor> {
        if index == 1 {
            return Some(self.profile.genesis.anchor());
        }
        let slot = ((index - 1) / WINDOW).saturating_sub(1) as usize;
        self.history
            .pairs
            .get(slot)
            .map(|pair| pair.plan().window().tip())
            .filter(|tip| tip.index == index)
    }
}

/// Per-voter progress authority, independent of the source approval ledger.
pub enum Witness {
    Local(PathBuf),
    Separate(Box<dyn rotation::Authority>),
}

/// Only original local rollover is permitted. Remote reinstallation needs a
/// fresh custody handoff and is intentionally absent from this configuration.
pub struct Placement {
    pub members: [Identity; 3],
    pub witness: Witness,
    pub prepare_ms: Option<NonZeroU32>,
}

pub struct Voter {
    node: Node,
    rotation: Rotation,
    group: tx::Group,
    observed: Option<Observed>,
    failed: bool,
    stopped: bool,
}

impl Voter {
    /// A fresh installation starts without any custody history. Recovery
    /// requires the latest independently fenced history and a workspace
    /// managed by this gate from its creation. Never adopt an ordinary
    /// rolling volume with a possibly unapproved transition in progress.
    pub fn open(
        placement: Placement,
        root: &Path,
        boot: Boot,
        wake: Arc<Notify>,
        current: Option<&Catalog>,
    ) -> Gate<Self> {
        if matches!(boot.open, tx::Open::Create) != current.is_none() {
            return Err(Failure::Custody(Error::Profile));
        }
        let group = boot.seed.group();
        let mut workspace = match placement.witness {
            Witness::Local(path) => Workspace::local(path, placement.members),
            Witness::Separate(authority) => Workspace::external(placement.members, authority),
        };
        if let Some(ms) = placement.prepare_ms {
            workspace = workspace.with_preparation(ms);
        }
        workspace
            .open(root, boot, wake)
            .map_err(Failure::Rotation)
            .and_then(|(node, rotation)| {
                let mut voter = Self {
                    node,
                    rotation,
                    group,
                    observed: None,
                    failed: false,
                    stopped: false,
                };
                if let Some(book) = current {
                    voter.authorize(book).map_err(Failure::Custody)?;
                }
                Ok(voter)
            })
    }

    pub fn local(&self) -> Identity {
        self.rotation.local()
    }
    pub fn current(&self) -> Option<Certificate> {
        self.rotation.current()
    }

    fn healthy(&self) -> Gate<()> {
        if self.failed {
            return Err(Failure::Custody(Error::Fenced));
        }
        Ok(())
    }

    pub fn status(&self) -> Gate<Status> {
        self.healthy()
            .and_then(|()| self.node.status().map_err(Failure::Transaction))
    }

    fn authorize(&mut self, book: &Catalog) -> Result<()> {
        book.register.bytes()?;
        let p = book.profile;
        if self.rotation.members() != p.genesis.members()
            || self.rotation.seed() != p.stream.profile
            || self.group != p.genesis.group()
        {
            return Err(Error::Profile);
        }
        let seen = Observed {
            profile: p.binding,
            revision: book.history.pairs.len() * 2 + usize::from(book.history.pending.is_some()),
            decision: book.expectation(),
        };
        if let Some(old) = self.observed
            && (old.profile != seen.profile
                || seen.revision < old.revision
                || (seen.revision == old.revision && seen.decision != old.decision))
        {
            return Err(Error::Evidence);
        }
        // An interrupted rotation may have durable intent before selector
        // publication. Recheck it too before allowing the worker to finish.
        for cut in [self.current(), self.rotation.intent()]
            .into_iter()
            .flatten()
        {
            if book.anchor(cut.index()) != Some(cut.anchor()) {
                return Err(Error::Evidence);
            }
        }
        self.observed = Some(seen);
        Ok(())
    }

    /// Observe every storage event before returning any packets or client
    /// responses. An uncertain witness or an isolated volume fences the
    /// voter, including read barriers and all further compaction attempts.
    fn apply(&mut self, step: impl FnOnce(&mut Node) -> tx::Result<Output>) -> Gate<Output> {
        self.healthy()?;
        let out = step(&mut self.node);
        self.failed = true;
        self.node
            .status()
            .map_err(Failure::Transaction)
            .and_then(|status| {
                self.rotation
                    .observe(status.progress)
                    .map_err(Failure::Rotation)
            })?;
        self.failed = false;
        out.map_err(Failure::Transaction)
    }

    pub fn event(&mut self, event: Event<'_>) -> Gate<Output> {
        self.apply(|node| match event {
            Event::Campaign => node.campaign(),
            Event::Tick => node.tick(),
            Event::Receive { from, envelope } => node.receive(from, envelope),
            Event::Query(q) => node.read(q),
            Event::Receipts(lookups) => node.read_receipts(lookups),
            Event::Events(q) => node.read_events(*q),
        })
    }

    /// One synchronous gate on the voter thread. The actual last index is
    /// re-read for *every* call. No transferable or reusable ticket exists.
    pub fn propose(&mut self, book: &Catalog, action: Proposal<'_>) -> Gate<Output> {
        let status = self.status()?;
        self.authorize(book).map_err(Failure::Custody)?;
        if self.stopped || self.current().is_none() {
            return Err(Failure::Custody(Error::Fenced));
        }
        let class = match action {
            Proposal::Write(..) | Proposal::Append(..) => Admission::Business,
            Proposal::Cancel(..) | Proposal::Change(..) => Admission::Control,
        };
        if book
            .remaining(status.progress.last_index, class)
            .map_err(Failure::Custody)?
            == 0
        {
            return Err(Failure::Custody(Error::Capacity));
        }
        self.apply(|node| match action {
            Proposal::Write(base, writes) => node.write(base, writes),
            Proposal::Append(base, writes) => node.write_events(base, writes),
            Proposal::Cancel(authority, subject, request) => {
                node.cancel(authority, subject, request)
            }
            Proposal::Change(base, action) => node.control(base, action),
        })
    }

    /// Supply None only for collecting the initial empty-entry proofs.
    /// Once installed, the authority issues permission only for the exact
    /// next cut, including on a voter catching up from an earlier position.
    pub fn poll(&mut self, book: Option<&Catalog>, tick: bool) -> Gate<Option<Proof>> {
        self.healthy()?;
        let approved = match book {
            Some(book) => {
                let target = self.current().map_or(1, |c| c.index() + WINDOW);
                self.authorize(book)
                    .and_then(|()| book.permission(target))
                    .map_err(Failure::Custody)?
            }
            None if self.observed.is_none() => None,
            None => return Err(Failure::Custody(Error::Fenced)),
        };
        self.failed = true;
        let local = self.local();
        let send = approved
            .into_iter()
            .flat_map(|cert| cert.proofs())
            .flatten()
            .filter(|proof| proof.statement().identity != local)
            .try_for_each(|proof| self.rotation.receive(proof))
            .and_then(|()| self.rotation.poll(&mut self.node, tick))
            .map_err(Failure::Rotation)?;
        self.failed = false;
        Ok(send[1])
    }

    pub fn capture(&mut self, book: &Catalog) -> Gate<Capture> {
        self.healthy()?;
        self.authorize(book)
            .and_then(|()| book.capture(&mut self.node, &self.rotation))
            .map_err(Failure::Custody)
    }

    /// Trusted supervisor only. First stop writers for the entire group
    /// and drain in-flight decisions. This closes proposal admission on
    /// this voter even while the terminal custody CAS is in progress.
    pub fn stop(&mut self, book: &Catalog) -> Gate<Proof> {
        let status = self.status()?;
        self.authorize(book).map_err(Failure::Custody)?;
        let at = status.progress.last_index;
        let floor = book.history.tip.index();
        if self.current().map(|c| c.index()) != Some(floor) || at <= floor || at >= floor + WINDOW {
            return Err(Failure::Custody(Error::Order));
        }
        self.stopped = true;
        self.node.prove().map_err(Failure::Transaction)
    }
}
