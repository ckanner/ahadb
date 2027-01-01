//! Ordered, bounded retention decisions for already authenticated commands.
//! The caller commits each command with its resulting state. Object reads,
//! copies, SQL verification and physical deletion never run in apply().

mod copy;
mod tests;

use ahadb_archive::{Checkpoint, Digest, Fault, Stream};
pub use copy::{
    Backup, Destination, Image, Inventory, Prepared, Profile, Source, inspect, open_backup,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU128,
};

pub type Id = NonZeroU128;
pub type Result<T> = std::result::Result<T, Error>;
pub const MAX_ROOTS: usize = 64;
pub const MAX_JOBS: usize = 128;
pub const MAX_LEASES: usize = 256;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Archive(ahadb_archive::Error),
    Storage(Fault),
    Unconfirmed(Fault),
    Corrupt,
    Missing,
    Conflict,
    Protected,
    Stale,
    Limit,
}

impl From<ahadb_archive::Error> for Error {
    fn from(error: ahadb_archive::Error) -> Self {
        Self::Archive(error)
    }
}

/// The same checkpoint copied into a different authorization domain is a
/// different physical root. Never calculate reachability across vaults.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Root {
    pub vault: Id,
    pub digest: Digest,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    Primary,
    Sandbox,
    Historical,
    Backup,
    Retired,
    Claimed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Target {
    Branch(Stream),
    Backup,
    Restore(Stream),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Request {
    pub id: Id,
    pub source: Root,
    pub target: Target,
    pub retain_until: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Status {
    Pending,
    Stopping,
    Cancelled,
    Complete(Root),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Lease {
    id: Id,
    root: Root,
    epoch: u64,
    until: u64,
}

/// A read reference is only valid while protected. Recheck the current
/// generation, role and authorization at installation or before exposure.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Access {
    pub mode: Mode,
    pub checkpoint: Checkpoint,
    pub parent: Option<Root>,
    pub backup: Option<Backup>,
}

/// A frozen source for an isolated build. It conveys no write or dispatch right.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Work {
    request: Request,
    epoch: u64,
    source: Checkpoint,
    inventory: Inventory,
    ticket: Option<Backup>,
    destination: Id,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Plan {
    root: Root,
    revision: u64,
}

/// An irreversible claim, not proof that the objects have been deleted.
/// Keep the identity retired even after a timed-out or successful delete.
#[derive(Debug, PartialEq, Eq)]
pub struct Claim {
    pub root: Root,
    pub revision: u64,
    pub keys: BTreeSet<String>,
}

pub enum Command<'a> {
    Tick(u64),
    Advance {
        previous: Root,
        next: &'a Image,
        retain_until: u64,
    },
    Start(&'a Request),
    Complete(&'a Prepared),
    Stop(Id),
    /// Only after the worker is fenced and all source reads have stopped.
    ConfirmStopped(Id),
    Acquire {
        id: Id,
        root: Root,
        until: u64,
    },
    Renew(Lease, u64),
    /// Only after the actual reader has stopped. Expiry alone is not release.
    Release(Lease),
    /// Covers all historical checkpoints in the same vault and logical scope.
    Fence {
        root: Root,
        retire: bool,
    },
    Claim(Plan),
}

#[derive(Debug, PartialEq, Eq)]
pub enum Applied {
    Changed,
    Lease(Lease),
    Job(Status),
    Claimed(Claim),
}

#[derive(Clone, Copy)]
struct Job {
    work: Work,
    status: Status,
}

struct Entry {
    image: Image,
    mode: Mode,
    epoch: u64,
    parent: Option<Root>,
    retain_until: u64,
}

impl Entry {
    fn new(image: &Image, mode: Mode, epoch: u64, parent: Option<Root>, retain: u64) -> Self {
        Self {
            image: image.clone(),
            mode,
            epoch,
            parent,
            retain_until: retain.max(image.retain_until),
        }
    }
}

pub struct Catalog {
    primary: Id,
    backup: Id,
    complete_inventory: bool,
    revision: u64,
    now: u64,
    entries: BTreeMap<Root, Entry>,
    jobs: BTreeMap<Id, Job>,
    leases: BTreeMap<Id, Option<Lease>>,
    claimed: BTreeSet<(Id, String)>,
}

impl Catalog {
    /// Start from an installed primary or from an independently reopened
    /// backup. These vault IDs must denote distinct storage and credentials.
    /// A primary starts a fresh domain with no unregistered dependencies.
    /// A backup alone can never establish the full reachability graph.
    pub fn new(primary: Id, backup: Id, initial: &Image, retain_until: u64) -> Result<Self> {
        let mode = if initial.ticket.is_some() {
            Mode::Backup
        } else {
            Mode::Primary
        };
        let vault = if mode == Mode::Backup {
            backup
        } else {
            primary
        };
        if primary == backup || initial.vault != vault {
            return Err(Error::Conflict);
        }
        let origin = Entry::new(initial, mode, 0, None, retain_until);
        Ok(Self {
            primary,
            backup,
            complete_inventory: mode == Mode::Primary,
            revision: 0,
            now: 0,
            entries: BTreeMap::from([(initial.root(), origin)]),
            jobs: BTreeMap::new(),
            leases: BTreeMap::new(),
            claimed: BTreeSet::new(),
        })
    }

    fn live(&self, key: Root) -> Result<&Entry> {
        let entry = self.entries.get(&key).ok_or(Error::Missing)?;
        if matches!(entry.mode, Mode::Claimed | Mode::Retired) {
            return Err(Error::Stale);
        }
        Ok(entry)
    }

    pub fn resolve(&self, lease: Lease) -> Result<Access> {
        if self.leases.get(&lease.id) != Some(&Some(lease)) || self.now >= lease.until {
            return Err(Error::Stale);
        }
        let entry = self.live(lease.root)?;
        if entry.epoch != lease.epoch {
            return Err(Error::Stale);
        }
        Ok(Access {
            mode: entry.mode,
            checkpoint: entry.image.checkpoint,
            parent: entry.parent,
            backup: entry.image.ticket,
        })
    }

    pub fn work(&self, id: Id) -> Result<Work> {
        let job = self.jobs.get(&id).ok_or(Error::Missing)?;
        let source = self.live(job.work.request.source)?;
        if job.status != Status::Pending || job.work.epoch != source.epoch {
            return Err(Error::Stale);
        }
        Ok(job.work)
    }

    fn reserve(&self) -> Result<()> {
        let pending = self
            .jobs
            .values()
            .filter(|j| j.status == Status::Pending)
            .count();
        if self.entries.len() + pending >= MAX_ROOTS {
            return Err(Error::Limit);
        }
        Ok(())
    }

    fn start(&self, request: Request) -> Result<Work> {
        self.reserve()?;
        if self.jobs.len() >= MAX_JOBS {
            return Err(Error::Limit);
        }
        let entry = self.live(request.source)?;
        let source = entry.image.checkpoint;
        let destination = match request.target {
            Target::Backup => {
                if request.source.vault != self.primary
                    || request.retain_until <= self.now
                    || self.jobs.values().any(|j| {
                        j.work.request.source == request.source
                            && j.work.request.target == Target::Backup
                    })
                    || entry
                        .image
                        .keys
                        .iter()
                        .any(|key| self.claimed.contains(&(self.backup, key.clone())))
                {
                    return Err(Error::Conflict);
                }
                self.backup
            }
            Target::Branch(next) | Target::Restore(next) => {
                let old = source.stream();
                if matches!(request.target, Target::Restore(_)) != (entry.mode == Mode::Backup)
                    || old.physical_generation == next.physical_generation
                    || old.key_version == next.key_version
                    || old.profile != next.profile
                    || self
                        .entries
                        .values()
                        .any(|e| e.image.checkpoint.stream().scope == next.scope)
                    || self.jobs.values().any(|j| {
                        matches!(j.work.request.target,
                        Target::Branch(s) | Target::Restore(s) if s.scope == next.scope)
                    })
                {
                    return Err(Error::Conflict);
                }
                self.primary
            }
        };
        Ok(Work {
            request,
            epoch: entry.epoch,
            source,
            ticket: entry.image.ticket,
            inventory: entry.image.inventory,
            destination,
        })
    }

    fn admit(&self, image: &Image) -> Result<()> {
        if self.entries.contains_key(&image.root())
            || image
                .keys
                .iter()
                .any(|k| self.claimed.contains(&(image.vault, k.clone())))
        {
            return Err(Error::Conflict);
        }
        Ok(())
    }

    /// The source may advance while a branch copy is running. The old
    /// checkpoint remains a protected history root until that job terminates.
    fn advance(&mut self, previous: Root, next: &Image, retain: u64) -> Result<()> {
        let old = self.live(previous)?;
        let from = old.image.checkpoint;
        if !matches!(old.mode, Mode::Primary | Mode::Sandbox)
            || (old.mode == Mode::Sandbox && !next.inventory.isolated)
            || next.vault != self.primary
            || next.checkpoint.stream() != from.stream()
            || next.checkpoint.position().head.index <= from.position().head.index
            || !old.image.keys.is_subset(&next.keys)
        {
            return Err(Error::Conflict);
        }
        self.reserve()?;
        self.admit(next)?;
        let entry = Entry::new(next, old.mode, old.epoch, old.parent, retain);
        self.entries
            .get_mut(&previous)
            .expect("live predecessor")
            .mode = Mode::Historical;
        self.entries.insert(next.root(), entry);
        Ok(())
    }

    pub fn plan(&self, root: Root) -> Result<Plan> {
        let entry = self.entries.get(&root).ok_or(Error::Missing)?;
        if !self.complete_inventory
            || !matches!(entry.mode, Mode::Historical | Mode::Backup | Mode::Retired)
            || self.now < entry.retain_until
            || self.leases.values().flatten().any(|l| l.root == root)
            || self.jobs.values().any(|job| {
                matches!(job.status, Status::Pending | Status::Stopping)
                    && (job.work.request.source == root
                        || (root.vault == self.backup && job.work.destination == self.backup))
            })
        {
            return Err(Error::Protected);
        }
        Ok(Plan {
            root,
            revision: self.revision,
        })
    }

    fn claim(&mut self, plan: Plan, revision: u64) -> Result<Claim> {
        if self.plan(plan.root)? != plan {
            return Err(Error::Stale);
        }
        let mut keys = self.entries[&plan.root].image.keys.clone();
        for (root, entry) in &self.entries {
            if *root != plan.root && root.vault == plan.root.vault && entry.mode != Mode::Claimed {
                keys.retain(|key| !entry.image.keys.contains(key));
            }
        }
        self.claimed
            .extend(keys.iter().map(|k| (plan.root.vault, k.clone())));
        self.entries.get_mut(&plan.root).expect("planned root").mode = Mode::Claimed;
        Ok(Claim {
            root: plan.root,
            revision,
            keys,
        })
    }

    /// All fallible checks precede mutation. A replayed operation ID never
    /// allocates a replacement destination or revives a retired root.
    pub fn apply(&mut self, command: Command<'_>) -> Result<Applied> {
        let revision = self.revision.checked_add(1).ok_or(Error::Limit)?;
        let answer = match command {
            Command::Tick(now) => {
                if now <= self.now {
                    return Err(Error::Stale);
                }
                self.now = now;
                Applied::Changed
            }
            Command::Advance {
                previous,
                next,
                retain_until,
            } => {
                self.advance(previous, next, retain_until)?;
                Applied::Changed
            }
            Command::Start(request) => {
                if let Some(job) = self.jobs.get(&request.id) {
                    if job.work.request != *request {
                        return Err(Error::Conflict);
                    }
                    return Ok(Applied::Job(job.status));
                }
                let work = self.start(*request)?;
                self.jobs.insert(
                    request.id,
                    Job {
                        work,
                        status: Status::Pending,
                    },
                );
                Applied::Job(Status::Pending)
            }
            Command::Complete(proof) => {
                let request = proof.work.request;
                let root = proof.image.root();
                if let Some(job) = self.jobs.get(&request.id)
                    && job.work == proof.work
                    && job.status == Status::Complete(root)
                {
                    return Ok(Applied::Job(job.status));
                }
                if self.work(request.id)? != proof.work
                    || (request.target == Target::Backup && request.retain_until <= self.now)
                {
                    return Err(Error::Stale);
                }
                self.admit(&proof.image)?;
                let mode = if request.target == Target::Backup {
                    Mode::Backup
                } else {
                    Mode::Sandbox
                };
                let entry = Entry::new(
                    &proof.image,
                    mode,
                    revision,
                    Some(request.source),
                    request.retain_until,
                );
                self.entries.insert(root, entry);
                let status = Status::Complete(root);
                self.jobs.get_mut(&request.id).expect("active job").status = status;
                Applied::Job(status)
            }
            Command::Stop(id) | Command::ConfirmStopped(id) => {
                let job = self.jobs.get_mut(&id).ok_or(Error::Missing)?;
                let status = match (command, job.status) {
                    (Command::Stop(_), Status::Pending) => Status::Stopping,
                    (Command::ConfirmStopped(_), Status::Stopping) => Status::Cancelled,
                    _ => return Err(Error::Stale),
                };
                job.status = status;
                Applied::Job(status)
            }
            Command::Acquire { id, root, until } => {
                if self.leases.len() >= MAX_LEASES {
                    return Err(Error::Limit);
                }
                if self.leases.contains_key(&id) || until <= self.now {
                    return Err(Error::Conflict);
                }
                let lease = Lease {
                    id,
                    root,
                    epoch: self.live(root)?.epoch,
                    until,
                };
                self.leases.insert(id, Some(lease));
                Applied::Lease(lease)
            }
            Command::Renew(lease, until) => {
                self.resolve(lease)?;
                if until <= lease.until {
                    return Err(Error::Conflict);
                }
                let next = Lease { until, ..lease };
                self.leases.insert(lease.id, Some(next));
                Applied::Lease(next)
            }
            Command::Release(lease) => {
                if self.leases.get(&lease.id) != Some(&Some(lease)) {
                    return Err(Error::Stale);
                }
                self.leases.insert(lease.id, None);
                Applied::Changed
            }
            Command::Fence { root, retire } => {
                let scope = self.live(root)?.image.checkpoint.stream().scope;
                for (key, entry) in &mut self.entries {
                    if key.vault == root.vault
                        && entry.image.checkpoint.stream().scope == scope
                        && entry.mode != Mode::Claimed
                    {
                        entry.epoch = revision;
                        if retire {
                            entry.mode = Mode::Retired;
                        }
                    }
                }
                Applied::Changed
            }
            Command::Claim(plan) => Applied::Claimed(self.claim(plan, revision)?),
        };
        self.revision = revision;
        Ok(answer)
    }
}
