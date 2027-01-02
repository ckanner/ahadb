//! Private, bounded test RPC. Only ahadb-transaction::Node creates Raft packets,
//! prepares statements, interprets entries, applies changes or answers queries.
mod cluster;
mod process;

pub use cluster::Cluster;
pub use process::run_child;

use ahadb_consensus::{MAX_WIRE_BYTES, Message};
use ahadb_decision::Resolution;
use ahadb_transaction::{
    Answer, Authority, Baseline, Claim, Control, Digest, Envelope, Error, Group, Head, Id,
    Identity, Key, Limits, Node, Open, Packet, Progress, Query, ReadId, Receipt, Reject, Scope,
    Seed, Ticket, Write,
};
use protobuf::Message as _;
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use std::collections::BTreeMap;

pub const ALL: [u64; 3] = [1, 2, 3];
pub const ALICE: Id = Id::new((1 << 97) + 1).unwrap();
pub const BOB: Id = Id::new((1 << 97) + 2).unwrap();

pub fn id(n: u128) -> Id {
    Id::new(n).unwrap()
}

fn authority() -> Authority {
    Authority {
        scope: Scope {
            deployment: id((1 << 124) + 21),
            tenant: id(22),
            database: id(23),
            branch: id(24),
            incarnation: id(25),
            generation: id(26),
        },
        group: id(27),
        group_incarnation: id((1 << 106) + 28),
        placement_epoch: 2,
        owner: id(1),
        owner_epoch: 3,
        policy_epoch: 4,
        acl_version: 5,
        schema_version: 6,
    }
}

fn windows() -> BTreeMap<Id, u64> {
    BTreeMap::from([(ALICE, 7), (BOB, 7)])
}

fn limits() -> Limits {
    Limits {
        max_members: 16u32.try_into().unwrap(),
        max_entries: 64u32.try_into().unwrap(),
        max_cancellations: 8u32.try_into().unwrap(),
        max_batch_bytes: 128 * 1024,
        max_retained_bytes: 1024 * 1024,
    }
}

fn identity(node: u64) -> Identity {
    Identity {
        deployment: authority().scope.deployment,
        node: id(node.into()),
        volume_incarnation: id((1 << 103) + u128::from(node)),
    }
}

// Full trusted test values, preserved across process boundaries. No head is
// reconstructed from a cut, slot number, current role or cached node identity.
#[derive(Serialize, Deserialize)]
#[serde(remote = "Scope")]
struct Namespace {
    deployment: Id,
    tenant: Id,
    database: Id,
    branch: Id,
    incarnation: Id,
    generation: Id,
}

#[derive(Serialize, Deserialize)]
#[serde(remote = "Authority")]
struct AuthorityFields {
    #[serde(with = "Namespace")]
    scope: Scope,
    group: Id,
    group_incarnation: Id,
    placement_epoch: u64,
    owner: Id,
    owner_epoch: u64,
    policy_epoch: u64,
    acl_version: u64,
    schema_version: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(remote = "Head")]
struct Base {
    #[serde(with = "AuthorityFields")]
    authority: Authority,
    cut: u64,
    root: Digest,
}

#[derive(Serialize, Deserialize)]
#[serde(remote = "Progress")]
struct Position {
    term: u64,
    vote: u64,
    commit: u64,
    last_index: u64,
    last_term: u64,
    digest: Digest,
}

#[derive(Serialize, Deserialize)]
#[serde(remote = "Open")]
enum Mode {
    Create,
    Fenced,
    Exact(#[serde(with = "Position")] Progress),
}

#[derive(Serialize, Deserialize)]
#[serde(remote = "Control")]
enum Change {
    Fence(Id),
    Revoke(Id),
    Activate,
    Freeze(Id),
}

#[derive(Serialize, Deserialize)]
#[serde(remote = "Reject")]
enum Rule {
    Fenced,
    Inactive,
    StaleBase,
    Denied,
    WrongWindow,
    IdentityMismatch,
    Cancelled,
    AlreadyCommitted,
    DuplicateRequest,
    OperationConflict,
    GuardConflict,
    Empty,
    Capacity,
    Exhausted,
}

#[derive(Serialize, Deserialize)]
#[serde(remote = "Ticket")]
struct Proposal {
    index: u64,
    digest: Digest,
}

#[derive(Serialize, Deserialize)]
#[serde(remote = "Receipt")]
struct Original {
    cut: u64,
    ordinal: u32,
    result: Box<[u8]>,
}

#[derive(Clone, Copy, Serialize, Deserialize, Debug)]
pub struct Attempt {
    pub subject: Id,
    pub key: Id,
    pub operation: Id,
    pub task: u16,
    pub expected: u32,
}

impl Attempt {
    fn typed(self) -> Write {
        Claim {
            task: self.task,
            expected: self.expected,
            operation: self.operation,
        }
        .bind(Key {
            subject: self.subject,
            epoch: 7,
            request: self.key,
        })
    }
}

#[derive(Serialize, Deserialize, Debug)]
pub enum Ask {
    Inspect,
    Boundary,
    Task(Id, u16),
    Outcome(#[serde(with = "Proposal")] Ticket),
    Lookup(Attempt),
    LoseReply(Attempt),
    Resolve(Attempt),
}

impl Ask {
    fn query(self) -> Query {
        let scope = authority().scope;
        match self {
            Self::Inspect => Query::Inspect,
            Self::Boundary => Query::FreezeStatus,
            Self::Task(subject, task) => Query::Task {
                scope,
                subject,
                task,
            },
            Self::Outcome(ticket) => Query::Outcome(ticket),
            Self::Lookup(a) | Self::LoseReply(a) => Query::Lookup {
                scope,
                subject: a.subject,
                request: a.typed().request,
            },
            Self::Resolve(a) => Query::Resolve {
                scope,
                subject: a.subject,
                claim: a.typed().claim,
            },
        }
    }
}

#[derive(Serialize, Deserialize, Debug, PartialEq, Eq)]
pub enum Seen {
    Boundary(Option<(Id, u64)>, u64, Digest),
    View(#[serde(with = "Base")] Head, bool),
    Row(u64, u16, u32, i64),
    Applied(#[serde(with = "Base")] Head),
    Refused(#[serde(with = "Rule")] Reject),
    Committed(#[serde(with = "Original")] Receipt),
    Hidden(Digest),
    Denied(#[serde(with = "Rule")] Reject),
    Existing(u64, u32),
    NoOperation,
    Unknown,
    Pending,
    Cancelled,
    Superseded,
}

impl Seen {
    fn observe(reply: Result<Answer, Reject>, lose: bool) -> Self {
        if lose {
            let Ok(Answer::Committed(r)) = reply else {
                panic!("lost-reply failpoint missed the committed result: {reply:?}")
            };
            // The client gets no bytes. Only this independent test witness
            // crosses the control socket before the original process dies.
            return Self::Hidden(Sha256::digest(r.json()).into());
        }
        match reply {
            Err(reject) => Self::Denied(reject),
            Ok(Answer::View { head, active }) => Self::View(head, active),
            Ok(Answer::FreezeStatus { head, frozen }) => {
                Self::Boundary(frozen.map(|f| (f.id, f.index)), head.cut, head.root)
            }
            Ok(Answer::Task { cut, row: Some(r) }) => Self::Row(cut, r.task, r.version, r.stamp),
            Ok(Answer::Applied(Ok(head))) => Self::Applied(head),
            Ok(Answer::Applied(Err(rule))) => Self::Refused(rule),
            Ok(Answer::Committed(receipt)) => Self::Committed(receipt),
            Ok(Answer::Operation(Resolution::Existing { cut, ordinal })) => {
                Self::Existing(cut, ordinal)
            }
            Ok(Answer::Operation(Resolution::Unknown)) => Self::NoOperation,
            Ok(Answer::Unknown) => Self::Unknown,
            Ok(Answer::Cancelled) => Self::Cancelled,
            Ok(Answer::PendingApply) => Self::Pending,
            Ok(Answer::Superseded) => Self::Superseded,
            other => panic!("unexpected response {other:?}"),
        }
    }
}

#[derive(Serialize, Deserialize, Debug, PartialEq, Eq)]
pub enum Fault {
    NotReady,
    Unavailable,
    LookupRequired,
    Busy,
    Rejected(#[serde(with = "Rule")] Reject),
    Storage,
    Inconsistent,
}

impl From<Error> for Fault {
    fn from(error: Error) -> Self {
        match error {
            Error::Unavailable => Self::Unavailable,
            Error::LookupRequired => Self::LookupRequired,
            Error::Rejected(why) => Self::Rejected(why),
            Error::Inconsistent => Self::Inconsistent,
            Error::Raft(ahadb_consensus::Error::Busy) => Self::Busy,
            Error::Raft(ahadb_consensus::Error::Unavailable) => Self::NotReady,
            Error::Raft(ahadb_consensus::Error::Storage(_)) => Self::Storage,
            other => panic!("unanticipated node error {other:?}"),
        }
    }
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct Frame {
    seed: Digest,
    deployment: Id,
    group: Id,
    incarnation: Id,
    pub to: u64,
    bytes: Vec<u8>,
}

impl Frame {
    fn outgoing(source: u64, envelope: Envelope) -> Self {
        let p = envelope.packet;
        assert_eq!(p.message.from, source);
        assert!(ALL.contains(&p.message.to) && source != p.message.to);
        let bytes = p.message.write_to_bytes().unwrap();
        assert!(bytes.len() <= MAX_WIRE_BYTES);
        Self {
            seed: envelope.seed,
            deployment: p.deployment,
            group: p.group.group,
            incarnation: p.group.group_incarnation,
            to: p.message.to,
            bytes,
        }
    }

    fn incoming(self) -> Envelope {
        let message = Message::parse_from_bytes(&self.bytes).unwrap();
        assert_eq!(message.to, self.to);
        Envelope {
            seed: self.seed,
            packet: Packet {
                deployment: self.deployment,
                group: Group {
                    group: self.group,
                    group_incarnation: self.incarnation,
                },
                message,
            },
        }
    }
}

#[derive(Serialize, Deserialize, Debug)]
pub enum Action {
    Status,
    Campaign,
    Tick,
    Read(Ask),
    Receive(u64, Frame),
    Write(#[serde(with = "Base")] Head, Vec<Attempt>),
    Control(
        #[serde(with = "Base")] Head,
        #[serde(with = "Change")] Control,
    ),
    Cancel(#[serde(with = "Base")] Head, Attempt),
}

#[derive(Serialize, Deserialize, Debug, PartialEq, Eq, Clone, Copy)]
pub struct Status {
    pub leader: bool,
    pub ready: bool,
    pub applied: u64,
    #[serde(with = "Position")]
    pub progress: Progress,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
struct Tag(Id, u64, u64);
impl From<ReadId> for Tag {
    fn from(r: ReadId) -> Self {
        Self(r.boot, r.term, r.sequence)
    }
}

#[derive(Serialize, Deserialize, Debug)]
enum ResultFrame {
    Started(u32, u64, u64, Digest),
    Failed(Fault),
    Status(Status),
    Step {
        frames: Vec<Frame>,
        ticket: Option<SavedTicket>,
        read: Option<Tag>,
        answer: Option<(Tag, Box<Seen>)>,
    },
}

#[derive(Serialize, Deserialize, Debug)]
struct SavedTicket(#[serde(with = "Proposal")] Ticket);
