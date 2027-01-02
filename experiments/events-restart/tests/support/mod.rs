//! Private fault-control protocol. Only the production node executes SQL,
//! counts votes, adopts decisions, replays entries, and releases read results.
mod cluster;
mod worker;

pub use cluster::Cluster;
pub use worker::child;

use ahadb_consensus::{MAX_WIRE_BYTES, Message};
use ahadb_transaction::{
    Access, Answer, Authority, Baseline, Change, Claim, Control, Delivery, Digest, Envelope, Error,
    EventAnswer, EventError, EventQuery, EventWrite, Group, Head, Id, Identity, Key, Limits, Node,
    Open, Output, Packet, Progress, Proof, Query, ReadId, Record, Recovery, Reject, Resolution,
    Scope, Seed, Statement,
};
use protobuf::Message as _;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{
    collections::BTreeMap,
    env,
    io::{Read, Write},
    os::unix::net::UnixStream,
    path::PathBuf,
    time::Duration,
};

const CHILD: &str = "AHADB_EVENTS_RESTART_CHILD";
const WAIT: Duration = Duration::from_secs(25);
const MAX_FRAME: usize = 8 << 20;
pub const ALICE: Id = Id::new(90).unwrap();
pub const BOB: Id = Id::new(91).unwrap();
const PROJECT: Id = Id::new(200).unwrap();

pub fn id(v: u128) -> Id {
    v.try_into().unwrap()
}

fn authority() -> Authority {
    Authority {
        scope: Scope {
            deployment: id(10),
            tenant: id(20),
            database: id(30),
            branch: id(40),
            incarnation: id(50),
            generation: id(60),
        },
        group: id(70),
        group_incarnation: id(80),
        owner: id(1),
        placement_epoch: 1,
        owner_epoch: 2,
        policy_epoch: 3,
        acl_version: 4,
        schema_version: 5,
    }
}
fn windows() -> BTreeMap<Id, u64> {
    BTreeMap::from([(ALICE, 7), (BOB, 7)])
}
fn limits(entries: u32) -> Limits {
    Limits {
        max_members: 16.try_into().unwrap(),
        max_entries: entries.try_into().unwrap(),
        max_cancellations: 8.try_into().unwrap(),
        max_batch_bytes: 128 * 1024,
        max_retained_bytes: 1024 * 1024,
    }
}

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
struct Policy {
    #[serde(with = "Namespace")]
    scope: Scope,
    group: Id,
    group_incarnation: Id,
    owner: Id,
    placement_epoch: u64,
    owner_epoch: u64,
    policy_epoch: u64,
    acl_version: u64,
    schema_version: u64,
}
#[derive(Serialize, Deserialize)]
#[serde(remote = "Head")]
struct Snapshot {
    #[serde(with = "Policy")]
    authority: Authority,
    cut: u64,
    root: Digest,
}
#[derive(Serialize, Deserialize)]
#[serde(remote = "Progress")]
struct Marker {
    term: u64,
    vote: u64,
    commit: u64,
    last_index: u64,
    last_term: u64,
    digest: Digest,
}
#[derive(Serialize, Deserialize)]
#[serde(remote = "Control")]
enum Admin {
    Revoke(Id),
    Fence(Id),
    Activate,
    Freeze(Id),
}
fn identity(node: u64) -> Identity {
    Identity {
        deployment: authority().scope.deployment,
        node: id(node.into()),
        volume_incarnation: id(700 + u128::from(node)),
    }
}

// The test coordinator records each actual response on its own private
// connection and later forwards these exact statements, including origin.
#[derive(Clone, Copy, Serialize, Deserialize)]
struct Vote {
    deployment: Id,
    node: Id,
    volume: Id,
    group: Id,
    incarnation: Id,
    index: u64,
    term: u64,
    digest: Digest,
    state: Digest,
}

impl Vote {
    fn capture(proof: Proof) -> Self {
        let s = proof.statement();
        Self {
            deployment: s.identity.deployment,
            node: s.identity.node,
            volume: s.identity.volume_incarnation,
            group: s.group.group,
            incarnation: s.group.group_incarnation,
            index: s.index,
            term: s.term,
            digest: s.digest,
            state: s.state,
        }
    }
    fn verify(self, from: u64) -> Proof {
        let actual = Identity {
            deployment: self.deployment,
            node: self.node,
            volume_incarnation: self.volume,
        };
        let group = Group {
            group: self.group,
            group_incarnation: self.incarnation,
        };
        Proof::authenticated(
            identity(from),
            Statement {
                identity: actual,
                group,
                index: self.index,
                term: self.term,
                digest: self.digest,
                state: self.state,
            },
        )
        .unwrap()
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Certificate(Box<[Vote; 3]>);
impl Certificate {
    fn proofs(&self) -> [Proof; 3] {
        [1, 2, 3].map(|i| self.0[i as usize - 1].verify(i))
    }
    pub fn index(&self) -> u64 {
        self.0[0].index
    }
}

#[derive(Serialize, Deserialize)]
enum Mode {
    Create,
    Exact(#[serde(with = "Marker")] Progress),
    Compacted(#[serde(with = "Marker")] Progress, Certificate),
    Transition(#[serde(with = "Marker")] Progress, Certificate, Certificate),
}

#[derive(Serialize, Deserialize)]
struct Install {
    node: u64,
    boot: u64,
    scope: Digest,
    tasks: u16,
    image: Box<[u8]>,
    expected: Digest,
    mode: Mode,
    entries: u32,
}
#[derive(Serialize, Deserialize, Clone)]
pub struct Input {
    subject: Id,
    key: Id,
    pub body: Vec<u8>,
}

fn axis(x: f32) -> Box<[u8]> {
    let mut bytes = vec![0; 6144];
    bytes[..4].copy_from_slice(&x.to_le_bytes());
    bytes.into()
}
impl Input {
    pub fn track(subject: Id, n: u128, task: u16, expected: u32) -> Self {
        let key = Key {
            subject,
            epoch: 7,
            request: id(n),
        };
        let mut embedding = axis(f32::from(task));
        embedding[6140..].copy_from_slice(&1f32.to_le_bytes());
        let claim = Claim {
            task,
            expected,
            operation: id(n + 1000),
        };
        let change = Change::Put {
            project: PROJECT,
            model: id(201),
            tag: id(202),
            embedding,
            content: format!("工作记录-{task}").into_bytes().into(),
            payload: format!("publish/{n}").into_bytes().into(),
        };
        let body = EventWrite::new(key, claim, change)
            .unwrap()
            .bytes()
            .to_vec();
        Self {
            subject,
            key: key.request,
            body,
        }
    }
    fn parsed(&self) -> EventWrite {
        let key = Key {
            subject: self.subject,
            epoch: 7,
            request: self.key,
        };
        EventWrite::parse(key, &self.body).unwrap()
    }
}

#[derive(Serialize, Deserialize)]
pub struct Wire {
    pub from: u64,
    pub to: u64,
    seed: Digest,
    deployment: Id,
    group: Id,
    incarnation: Id,
    bytes: Vec<u8>,
}
impl Wire {
    fn new(node: u64, e: Envelope) -> Self {
        let p = e.packet;
        assert_eq!(node, p.message.from);
        let bytes = p.message.write_to_bytes().unwrap();
        assert!(bytes.len() <= MAX_WIRE_BYTES);
        Self {
            from: node,
            to: p.message.to,
            seed: e.seed,
            deployment: p.deployment,
            group: p.group.group,
            incarnation: p.group.group_incarnation,
            bytes,
        }
    }
    fn envelope(self, node: u64) -> Envelope {
        let message = Message::parse_from_bytes(&self.bytes).unwrap();
        assert_eq!((self.from, node), (message.from, message.to));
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

#[derive(Serialize, Deserialize)]
pub enum Question {
    Row(u16),
    Search,
    Watch(Option<Vec<u8>>, u16),
    Resolve(Input),
    Install,
    Deliver(Digest),
}
impl Question {
    fn query(self, head: Head, subject: Id, path: PathBuf) -> EventQuery {
        let access = Access {
            head,
            subject,
            project: PROJECT,
            dispatch: true,
        };
        match self {
            Self::Row(task) => EventQuery::Row { access, task },
            Self::Search => EventQuery::Search {
                access,
                model: id(201),
                tag: Some(id(202)),
                embedding: axis(1.),
                k: 200,
            },
            Self::Watch(previous, limit) => EventQuery::Watch {
                access,
                previous: previous.map(|v| v.try_into().unwrap()),
                limit,
            },
            Self::Resolve(input) => EventQuery::Resolve {
                access,
                write: input.parsed(),
            },
            Self::Install => EventQuery::Install { access, path },
            Self::Deliver(minimum) => EventQuery::Deliver {
                access,
                path,
                minimum,
                limit: 1,
            },
        }
    }
}

#[derive(Serialize, Deserialize)]
pub enum Action {
    Status,
    Prove,
    Rebuild(Certificate),
    Compact(Certificate),
    Advance(#[serde(with = "Snapshot")] Head, u32),
    Cancel(Input),
    Campaign,
    Tick,
    Receive(Wire),
    View,
    Lookup(Input),
    Bare(u16),
    Write(#[serde(with = "Snapshot")] Head, Vec<Input>),
    Legacy(#[serde(with = "Snapshot")] Head),
    Control(
        #[serde(with = "Snapshot")] Head,
        #[serde(with = "Admin")] Control,
    ),
    Events(#[serde(with = "Snapshot")] Head, Id, Question),
}

#[derive(Serialize, Deserialize, Debug, PartialEq, Eq)]
pub struct Observed {
    pub position: (u64, u32, u32),
    pub operation: Id,
    pub task: u16,
    pub revision: u32,
    pub stamp: i64,
    pub change: Vec<u8>,
}
impl Observed {
    fn record(record: &Record) -> Self {
        assert_eq!(record.request.fingerprint, record.operation.semantics);
        let p = record.position;
        Self {
            position: (p.cut, p.member, p.event),
            operation: record.operation.id,
            task: record.task,
            revision: record.revision,
            stamp: record.stamp,
            change: record.change.encode().unwrap().into_vec(),
        }
    }
}

#[derive(Serialize, Deserialize, Debug, PartialEq, Eq)]
pub enum Seen {
    View(#[serde(with = "Snapshot")] Head, bool),
    Original(u64, u32, Vec<u8>),
    Cancelled,
    Denied,
    OwnerRequired,
    LookupRequired,
    Row(Option<Observed>),
    Hits(Vec<(u16, u32, u64)>),
    Page(u64, bool, Vec<u8>, Vec<Observed>),
    Existing(u64, u32),
    Initial(Digest),
    Delivered(bool, Digest, Vec<u8>, usize),
    InvalidCursor,
}

#[derive(Serialize, Deserialize, Debug, PartialEq, Eq)]
struct Tag(Id, u64, u64);
impl From<ReadId> for Tag {
    fn from(read: ReadId) -> Self {
        Self(read.boot, read.term, read.sequence)
    }
}

#[derive(Serialize, Deserialize)]
enum Response {
    Certified(Vote),
    Finished,
    Started(u32, Digest),
    Status(bool, #[serde(with = "Marker")] Progress),
    Rejected(Seen),
    Step {
        packets: Vec<Wire>,
        admission: Option<u64>,
        read: Option<Tag>,
        answer: Option<(Tag, Seen)>,
    },
}

fn socket(stream: UnixStream) -> UnixStream {
    // Accepted sockets can inherit the nonblocking listener flag on macOS.
    stream.set_nonblocking(false).unwrap();
    stream.set_read_timeout(Some(WAIT)).unwrap();
    stream.set_write_timeout(Some(WAIT)).unwrap();
    stream
}
fn send<T: Serialize>(s: &mut UnixStream, value: &T) {
    let data = serde_json::to_vec(value).unwrap();
    assert!((1..=MAX_FRAME).contains(&data.len()));
    s.write_all(&(data.len() as u32).to_be_bytes()).unwrap();
    s.write_all(&data).unwrap();
}
fn receive<T: DeserializeOwned>(s: &mut UnixStream) -> T {
    let mut size = [0; 4];
    s.read_exact(&mut size).unwrap();
    let n = u32::from_be_bytes(size) as usize;
    assert!((1..=MAX_FRAME).contains(&n));
    let mut data = vec![0; n];
    s.read_exact(&mut data).unwrap();
    serde_json::from_slice(&data).unwrap()
}
