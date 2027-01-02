//! Coordinated log rollover for one statically installed database.
//! All mutable driver state stays on the storage thread. The background
//! machine only replays sealed local log prefixes, never client requests.
mod local;
mod preparation;
mod record;
mod rejoin;
mod tests;
mod worker;

use ahadb_consensus::{self as raft, Certificate, Group, Id, Identity, Progress, Proof};
use ahadb_transaction::{self as tx, Certified, Digest, Node, Open, Seed};
pub use local::Store as Local;
use preparation::Preparation;
pub use record::Seal;
use record::{Profile, Record};
use std::{
    num::NonZeroU32,
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio::sync::Notify;
use worker::Finished;

/// Reserve 128 more client proposal slots for concurrent foreground writes.
pub const WINDOW: u64 = 112;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("independent rotation record mismatch")]
    Invalid,
    #[error("rotation worker stopped")]
    Stopped,
    #[error("rotation preparation deadline exceeded")]
    Expired,
    #[error("independent rotation authority error: {0}")]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Transaction(#[from] tx::Error),
    #[error(transparent)]
    Consensus(#[from] raft::Error),
}

pub type Result<T> = std::result::Result<T, Error>;

/// A trusted independent one-key store under an exclusive process fence.
/// A successful CAS must be durable. An uncertain outcome is terminal.
pub trait Authority: Send {
    fn load(&mut self) -> Result<Option<Seal>>;
    fn compare_exchange(&mut self, prior: Option<&Seal>, next: &Seal) -> Result<()>;
}

enum Provider {
    Local(PathBuf),
    External(Box<dyn Authority>),
}

pub struct Workspace {
    members: [Identity; 3],
    provider: Provider,
    preparation: Option<NonZeroU32>,
    rejoin: bool,
}

pub struct Boot {
    pub identity: Identity,
    pub boot: Id,
    pub seed: Seed,
    pub expected: Digest,
    pub open: Open,
}

impl Workspace {
    pub fn local(root: PathBuf, members: [Identity; 3]) -> Self {
        Self {
            members,
            provider: Provider::Local(root),
            preparation: None,
            rejoin: false,
        }
    }

    pub fn external(members: [Identity; 3], authority: Box<dyn Authority>) -> Self {
        Self {
            members,
            provider: Provider::External(authority),
            preparation: None,
            rejoin: false,
        }
    }

    /// Opt in to preparing the next generation on the single replay worker.
    /// A deadline is a fence, never permission to reuse a live worker's paths.
    pub fn with_preparation(mut self, timeout_ms: NonZeroU32) -> Self {
        self.preparation = Some(timeout_ms);
        self
    }

    pub fn open(self, path: &Path, boot: Boot, wake: Arc<Notify>) -> Result<(Node, Rotation)> {
        let profile = Profile::new(
            self.members,
            boot.identity,
            boot.seed.group(),
            boot.expected,
        )?;
        let authority = match self.provider {
            Provider::Local(root) => Box::new(local::Store::open(
                root,
                path,
                matches!(boot.open, Open::Create),
            )?) as Box<dyn Authority>,
            Provider::External(a) => a,
        };
        Rotation::start(
            path,
            profile,
            boot,
            wake,
            authority,
            self.preparation,
            self.rejoin,
        )
    }
}

/// Each instance belongs to exactly one Node for its lifetime. Stop on any
/// error. In particular never send the output of a failed observe call.
pub struct Rotation {
    profile: Profile,
    record: Record,
    // Join and release any outstanding generation before the external fence.
    worker: worker::Worker,
    preparation: Option<Preparation>,
    restart: Option<rejoin::Restart>,
    authority: Box<dyn Authority>,
    busy: bool,
    proofs: [Option<Proof>; 3],
    retry: u8,
}

impl Rotation {
    fn start(
        path: &Path,
        profile: Profile,
        boot: Boot,
        wake: Arc<Notify>,
        mut authority: Box<dyn Authority>,
        preparation: Option<NonZeroU32>,
        rejoin: bool,
    ) -> Result<(Node, Self)> {
        let stored = authority.load()?;
        let create = matches!(boot.open, Open::Create);
        if stored.is_some() == create {
            return Err(Error::Invalid);
        }
        let mut record = match stored {
            Some(bytes) => Record::decode(profile, &bytes)?,
            None => Record::default(),
        };
        if let Open::Exact(tip) = boot.open
            && tip != record.tip
        {
            return Err(Error::Invalid);
        }
        let selected = match (&record.active, &record.next) {
            (previous, Some(next)) => Some(Certified::Transition {
                previous: previous.as_ref(),
                next,
            }),
            (Some(c), None) => Some(Certified::Compacted(c)),
            (None, None) => None,
        };
        let restart = rejoin.then(|| rejoin::Restart {
            seed: boot.seed.clone(),
            wake: wake.clone(),
        });
        let mut node = if let Some(votes) = record.incoming(profile) {
            if !rejoin {
                return Err(Error::Invalid);
            }
            record.resume(profile, &mut *authority, path, &boot, votes)?
        } else {
            match selected {
                None => Node::open(
                    path,
                    boot.identity,
                    boot.boot,
                    boot.seed.clone(),
                    boot.expected,
                    if create {
                        Open::Create
                    } else {
                        Open::Exact(record.tip)
                    },
                ),
                Some(mode) => Node::recover_certified(
                    path,
                    boot.identity,
                    boot.boot,
                    boot.seed.clone(),
                    boot.expected,
                    record.tip,
                    mode,
                ),
            }?
        };
        if create {
            node.status().map_err(Error::from).and_then(|status| {
                record.tip = status.progress;
                authority.compare_exchange(None, &record.encode(profile))
            })?;
        }
        if let Some(next) = record.next {
            node.floor().map_err(Error::from).and_then(|floor| {
                if floor == next.index() {
                    record.publish(profile, &mut *authority, record.complete(next))
                } else {
                    Ok(())
                }
            })?;
        }
        record
            .active
            .map(|votes| node.export_snapshot(&votes).map(|bytes| (votes, bytes)))
            .transpose()
            .map_err(Error::from)
            .and_then(|base| {
                worker::Worker::start(boot.seed, boot.expected, base, wake).map_err(Error::from)
            })
            .map(|worker| {
                (
                    node,
                    Self {
                        profile,
                        authority,
                        record,
                        worker,
                        preparation: preparation.map(Preparation::new),
                        restart,
                        busy: false,
                        proofs: [None; 3],
                        retry: 0,
                    },
                )
            })
    }

    pub fn members(&self) -> [Identity; 3] {
        self.profile.members
    }
    pub fn local(&self) -> Identity {
        self.profile.local
    }
    pub fn seed(&self) -> Digest {
        self.profile.seed
    }
    pub fn current(&self) -> Option<Certificate> {
        self.record.active
    }
    /// Locally durable intent. It does not establish that the new generation
    /// is published or that another member has finished its own transition.
    pub fn intent(&self) -> Option<Certificate> {
        self.record.next
    }

    /// Invoke after each Node event, before releasing its packets or
    /// completing any client waiter, including when an event changed only
    /// the vote, the term, or the uncommitted suffix.
    pub fn observe(&mut self, tip: Progress) -> Result<()> {
        self.within_budget()?;
        if tip != self.record.tip {
            let next = Record { tip, ..self.record };
            self.record
                .publish(self.profile, &mut *self.authority, next)?;
        }
        Ok(())
    }

    /// Source identity has already been checked by the trusted transport.
    /// Keep one slot per peer, and never count a replay as a new vote.
    pub fn receive(&mut self, proof: Proof) -> Result<()> {
        let s = proof.statement();
        if s.group != self.profile.group
            || s.identity == self.profile.local
            || !self.profile.members.contains(&s.identity)
        {
            return Err(Error::Invalid);
        }
        if s.index == self.record.target() {
            let at = s.identity.node.get() as usize - 1;
            if let Some(pending) = self.record.next {
                let cut = pending.anchor();
                if (s.term, s.digest, s.state) != (cut.term, cut.digest, cut.state) {
                    return Err(Error::Invalid);
                }
            }
            if self.proofs[at].is_some_and(|old| old != proof) {
                return Err(Error::Invalid);
            }
            self.proofs[at] = Some(proof);
        }
        Ok(())
    }

    fn ready(&mut self, node: &mut Node) -> Result<bool> {
        let votes = if let Some(pending) = self.record.next {
            pending
        } else {
            let proofs: Vec<_> = self.proofs.iter().flatten().copied().collect();
            if proofs.len() < 2 {
                return Ok(false);
            }
            let certificate = Certificate::new(self.profile.members, &proofs)?;
            let pending = Record {
                next: Some(certificate),
                ..self.record
            };
            self.record
                .publish(self.profile, &mut *self.authority, pending)?;
            certificate
        };
        if let Some(p) = &mut self.preparation {
            if !p.advance(node, &self.worker, &votes)? {
                return Ok(false);
            }
        } else {
            match node.compact_certified(&votes) {
                Err(tx::Error::Raft(raft::Error::Busy)) => return Ok(false),
                outcome => outcome?,
            }
        }
        let ready = self.record.complete(votes);
        self.record
            .publish(self.profile, &mut *self.authority, ready)?;
        self.proofs = [None; 3];
        Ok(true)
    }

    /// One bounded turn. Send both returned local proofs to each other
    /// configured member. Retrying the active cut lets peers finish an
    /// earlier handoff after an asymmetric packet loss.
    pub fn poll(&mut self, node: &mut Node, tick: bool) -> Result<[Option<Proof>; 2]> {
        self.within_budget()?;
        let at = self.profile.local.node.get() as usize - 1;
        let mut send = false;
        match self.worker.poll()? {
            Some(Finished::Projected(done)) => {
                let local = node.stage(*done)?;
                self.proofs[at] = Some(local);
                self.busy = false;
                send = true;
            }
            Some(Finished::Prepared(token)) => {
                self.preparation
                    .as_mut()
                    .ok_or(Error::Invalid)?
                    .accept(token)?;
            }
            None => (),
        }
        if self.proofs[at].is_some() {
            send |= self.ready(node)?;
        }
        let target = self.record.target();
        if !self.busy && self.proofs[at].is_none() && self.record.tip.commit >= target {
            node.segment(target)
                .map_err(Error::from)
                .and_then(|work| self.worker.submit(work))?;
            self.busy = true;
        }
        if tick {
            self.retry = (self.retry + 1) % 5;
            send |= self.retry == 0;
        }
        if !send {
            return Ok([None; 2]);
        }
        Ok([
            self.record.active.and_then(|c| c.proofs()[at]),
            self.proofs[at],
        ])
    }

    fn within_budget(&self) -> Result<()> {
        if self.preparation.as_ref().is_some_and(Preparation::expired) {
            return Err(Error::Expired);
        }
        Ok(())
    }
}
