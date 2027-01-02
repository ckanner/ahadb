//! One bounded, statically provisioned database per Raft group.
//!
//! A trusted process injects verified identities, a common, externally
//! authenticated installation and ordered transport events. Never expose
//! proposals, administrative actions or the replica channel as a client API.
mod event;
mod projection;
mod replay;
mod wire;

use ahadb_consensus as raft;
use ahadb_decision as state;
use ahadb_events as events;
use ahadb_owner as sql;
use sha2::{Digest as _, Sha256};
use std::collections::BTreeMap;

pub use event::{EventAnswer, EventHit, EventQuery, EventWrite};
pub use events::{
    Access, CURSOR_BYTES, Change, Delivery, Error as EventError, Event as Record, Position,
};
pub use projection::{Certified, Installer, Node, Open, Recovery, Transfer};
pub use raft::{Group, Identity, Packet, Progress, Proof, ReadId, Statement};
pub use replay::Replay;
pub use sql::{Baseline, Row};
pub use state::{Authority, Digest, Head, Id, Key, Limits, Reject, Request, Scope};
pub use state::{Operation, Resolution};

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("invalid typed command, fingerprint or encoding")]
    Invalid,
    #[error("inconsistent installation or committed command")]
    Inconsistent,
    #[error("unconfirmed previous position or ineligible owner")]
    Unavailable,
    #[error("an earlier attempt requires a fresh status read")]
    LookupRequired,
    #[error("rejected locally: {0:?}")]
    Rejected(Reject),
    #[error("local SQL projection: {0:?}")]
    Sql(sql::Error),
    #[error(transparent)]
    Raft(#[from] raft::Error),
}

impl From<sql::Error> for Error {
    fn from(error: sql::Error) -> Self {
        Self::Sql(error)
    }
}

impl From<Reject> for Error {
    fn from(reject: Reject) -> Self {
        Self::Rejected(reject)
    }
}

/// The trusted installer exports one exact physical baseline to all replicas.
/// No elector may invent a new baseline or modify a window during recovery.
#[derive(Clone)]
pub struct Seed {
    authority: Authority,
    windows: BTreeMap<Id, u64>,
    limits: Limits,
    baseline: Baseline,
    digest: Digest,
}

impl Seed {
    pub fn new(
        authority: Authority,
        windows: BTreeMap<Id, u64>,
        limits: Limits,
        tasks: u16,
    ) -> Result<Self> {
        let baseline = sql::Owner::bootstrap(wire::scope(authority.scope), tasks)?
            .baseline()
            .clone();
        Self::from_baseline(authority, windows, limits, baseline)
    }

    pub fn from_baseline(
        authority: Authority,
        windows: BTreeMap<Id, u64>,
        limits: Limits,
        baseline: Baseline,
    ) -> Result<Self> {
        if baseline.scope != wire::scope(authority.scope)
            || !matches!(authority.owner.get(), 1..=3)
            || windows.is_empty()
            || windows.len() > 1024
            || windows.values().any(|epoch| *epoch == 0)
        {
            return Err(Error::Invalid);
        }
        let digest = wire::seed(authority, &windows, limits, baseline.head()?.root);
        Ok(Self {
            authority,
            windows,
            limits,
            baseline,
            digest,
        })
    }

    pub fn baseline(&self) -> &Baseline {
        &self.baseline
    }
    /// Extend the identity of the installation before opening a new volume.
    /// Every voter, offline reader and recovery must use the same policy.
    pub fn with_policy(mut self, policy: Digest) -> Self {
        self.digest = Sha256::new()
            .chain_update(b"ahadb/seed-policy/1\0")
            .chain_update(self.digest)
            .chain_update(policy)
            .finalize()
            .into();
        self
    }

    pub fn digest(&self) -> Digest {
        self.digest
    }
    pub fn group(&self) -> Group {
        Group {
            group: self.authority.group,
            group_incarnation: self.authority.group_incarnation,
        }
    }
}

/// Canonical, single statement compare-and-set. Operation is stable across
/// attempts. Request identity is authenticated separately from the JSON body.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct Claim {
    pub task: u16,
    pub expected: u32,
    pub operation: Id,
}

impl Claim {
    pub fn bytes(self) -> Vec<u8> {
        format!(
            r#"{{"claim":{{"task":{},"expected":{},"operation":"{}"}}}}"#,
            self.task, self.expected, self.operation
        )
        .into_bytes()
    }

    pub fn parse(bytes: &[u8]) -> Result<Self> {
        let s = std::str::from_utf8(bytes).map_err(|_| Error::Invalid)?;
        let (task, rest) = s
            .strip_prefix(r#"{"claim":{"task":"#)
            .ok_or(Error::Invalid)?
            .split_once(r#","expected":"#)
            .ok_or(Error::Invalid)?;
        let (expected, op) = rest.split_once(r#","operation":""#).ok_or(Error::Invalid)?;
        let item = Self {
            task: task.parse().map_err(|_| Error::Invalid)?,
            expected: expected.parse().map_err(|_| Error::Invalid)?,
            operation: op
                .strip_suffix(r#""}}"#)
                .ok_or(Error::Invalid)?
                .parse()
                .map_err(|_| Error::Invalid)?,
        };
        if !(1..=sql::MAX_TASKS).contains(&item.task) || item.bytes() != bytes {
            return Err(Error::Invalid);
        }
        Ok(item)
    }

    pub fn fingerprint(self) -> Digest {
        Sha256::new()
            .chain_update(b"ahadb/claim/1\0")
            .chain_update(self.bytes())
            .finalize()
            .into()
    }

    pub fn bind(self, key: Key) -> Write {
        Write {
            request: Request {
                key,
                fingerprint: self.fingerprint(),
            },
            claim: self,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Write {
    pub request: Request,
    pub claim: Claim,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Control {
    Revoke(Id),
    Fence(Id),
    Activate,
    /// Stop admitting data changes, including new cancellations, forever
    /// in this incarnation. Fencing and revocation remain available.
    Freeze(Id),
}

/// The data head is included in the strong answer. This Raft position
/// also covers decisions that did not advance its data cut.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Freeze {
    pub id: Id,
    pub index: u64,
}

/// A ticket only correlates one proposal to its eventual ordered outcome.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct Ticket {
    pub index: u64,
    pub digest: Digest,
}

#[derive(Clone, Copy, Debug)]
pub enum Query {
    Task {
        scope: Scope,
        subject: Id,
        task: u16,
    },
    /// Scope and principal come from the current verified authorization.
    Lookup {
        scope: Scope,
        subject: Id,
        request: Request,
    },
    Resolve {
        scope: Scope,
        subject: Id,
        claim: Claim,
    },
    /// Trusted control plane only. No raw result is returned.
    Outcome(Ticket),
    Inspect,
    /// Fresh quorum proof for an authorized migration coordinator.
    FreezeStatus,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct Receipt {
    pub cut: u64,
    pub ordinal: u32,
    pub result: Box<[u8]>,
}

impl Receipt {
    pub fn json(&self) -> Vec<u8> {
        let bytes: String = self.result.iter().map(|b| format!("{b:02x}")).collect();
        format!(
            r#"{{"cut":"{}","ordinal":{},"result":"{}"}}"#,
            self.cut, self.ordinal, bytes
        )
        .into_bytes()
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum Answer {
    Task {
        cut: u64,
        row: Option<Row>,
    },
    Unknown,
    /// A receipt barrier found no such request after the durable stop.
    /// Ordinary lookups still have their original public semantics.
    FrozenAbsent,
    Cancelled,
    PendingApply,
    Committed(Receipt),
    Operation(state::Resolution),
    /// Only an exact ticket can resolve an administrative outcome.
    Applied(std::result::Result<Head, Reject>),
    Superseded,
    FreezeStatus {
        head: Head,
        frozen: Option<Freeze>,
    },
    View {
        head: Head,
        active: bool,
    },
}

#[derive(Clone, Debug)]
pub struct Envelope {
    pub seed: Digest,
    pub packet: Packet,
}

/// Caller supplies the verified subject and scope independently of the key.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Lookup {
    pub scope: Scope,
    pub subject: Id,
    pub request: Request,
}

/// Target of a verified write. An untyped lookup or a cancellation has no
/// target. Carry no event bytes through the post-proposal barrier.
#[derive(Clone, Copy, Debug)]
pub struct WriteTarget {
    pub task: u16,
    pub project: Option<Id>,
}

/// The authenticated dispatcher freezes the target together with the exact
/// lookup. This hint can only narrow an otherwise unknown response.
#[derive(Clone, Copy, Debug)]
pub struct ReceiptCheck {
    pub lookup: Lookup,
    pub attempted: Option<WriteTarget>,
}

#[derive(Debug)]
pub struct Decision {
    pub lookup: Lookup,
    /// An untyped lookup or cancellation must never disclose this receipt.
    /// The host must verify the exact original command and current project.
    pub requires_original: bool,
    pub result: std::result::Result<Answer, Reject>,
}

/// One read fence shared exclusively by the exact, previously frozen requests.
/// Head and active are trusted routing metadata and cannot be served as rows.
#[derive(Debug)]
pub struct Receipts {
    pub read: ReadId,
    pub head: Head,
    pub active: bool,
    pub decisions: Box<[Decision]>,
}

#[derive(Default, Debug)]
pub struct Output {
    pub packets: Vec<Envelope>,
    pub admission: Option<Ticket>,
    pub read: Option<ReadId>,
    pub answer: Option<(ReadId, std::result::Result<Answer, Reject>)>,
    /// Exactly one response channel can complete a particular read barrier.
    pub events: Option<(ReadId, events::Result<EventAnswer>)>,
    pub receipts: Option<Receipts>,
}
