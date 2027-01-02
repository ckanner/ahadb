//! The controller sends commands and initial trust material through pipes.
//! Every Raft packet, proof, fragment and receipt crosses mTLS between workers.
mod controller;
mod worker;
pub use controller::scenario;
pub use worker::worker;

use ahadb_consensus::{self as raft, Group, Id, Identity, Progress};
use ahadb_peer::{self as peer, Lane};
use ahadb_transaction::{self as tx, Authority, Claim, Key, Limits, Scope, Seed};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, path::PathBuf};

pub const WORKER: &str = "AHADB_TRANSFER_TEST_WORKER";
const LINE: &str = "TRANSFER_STATUS ";
const ALL: [u64; 3] = [1, 2, 3];
const LANES: [Lane; 3] = [Lane::Control, Lane::Replication, Lane::CatchUp];
const SUBJECT: Id = Id::new((1 << 113) + 19).unwrap();
const TASKS: u16 = 128;

fn id(n: u128) -> Id {
    Id::new(n).unwrap()
}
fn identity(n: u64) -> Identity {
    Identity {
        deployment: id(1 << 111),
        node: id(n.into()),
        volume_incarnation: id((1 << 89) + u128::from(n)),
    }
}
fn slot(n: u64) -> usize {
    n as usize - 1
}
fn authority() -> Authority {
    Authority {
        scope: Scope {
            deployment: identity(1).deployment,
            tenant: id(2),
            database: id(3),
            branch: id(4),
            incarnation: id(5),
            generation: id(6),
        },
        group: id(7),
        group_incarnation: id(5),
        placement_epoch: 1,
        owner: id(1),
        owner_epoch: 1,
        policy_epoch: 2,
        acl_version: 3,
        schema_version: 4,
    }
}
fn windows() -> BTreeMap<Id, u64> {
    BTreeMap::from([(SUBJECT, 7)])
}
fn limits() -> Limits {
    Limits {
        max_members: 16u32.try_into().unwrap(),
        max_entries: 128u32.try_into().unwrap(),
        max_cancellations: 8u32.try_into().unwrap(),
        max_batch_bytes: 128 * 1024,
        max_retained_bytes: 1024 * 1024,
    }
}
fn command(task: u16) -> (Key, Claim) {
    let key = Key {
        subject: SUBJECT,
        epoch: 7,
        request: id(task.into()),
    };
    let claim = Claim {
        task,
        expected: 0,
        operation: id(1000 + u128::from(task)),
    };
    (key, claim)
}

#[derive(Serialize, Deserialize)]
struct Initial {
    n: u64,
    root: PathBuf,
    certs: [Vec<u8>; 3],
    ca: Vec<u8>,
    key: Vec<u8>,
    ports: [u16; 3],
    launches: [u32; 3],
    scope: [u8; 32],
    baseline: Vec<u8>,
    digest: [u8; 32],
    prior: Option<Witness>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct Witness {
    term: u64,
    vote: u64,
    commit: u64,
    last: u64,
    last_term: u64,
    digest: [u8; 32],
}
impl From<Progress> for Witness {
    fn from(p: Progress) -> Self {
        Self {
            term: p.term,
            vote: p.vote,
            commit: p.commit,
            last: p.last_index,
            last_term: p.last_term,
            digest: p.digest,
        }
    }
}
impl From<Witness> for Progress {
    fn from(w: Witness) -> Self {
        Self {
            term: w.term,
            vote: w.vote,
            commit: w.commit,
            last_index: w.last,
            last_term: w.last_term,
            digest: w.digest,
        }
    }
}

// The parent retains a copy before authorizing any replacement. It never
// sends proof bodies or application data from one replica to another.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct Intent {
    prior: Witness,
    from: u64,
    boot: u128,
    sequence: u64,
    generation: u64,
    term: u64,
    index: u64,
    cut_term: u64,
    digest: [u8; 32],
    state: [u8; 32],
    length: u32,
}

#[derive(Serialize, Deserialize)]
enum Command {
    Poll,
    Offer,
    Campaign,
    Tick,
    Inspect,
    Write(u16),
    Batch(u16),
    Resolve,
    Lookup(u16),
    Row(u16),
    Fence,
    Activate,
    Prove,
    SendProof(u64),
    Compact,
    Reset(u64),
    Begin(Box<Intent>),
    Stop,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
enum Reply {
    Head(u64, bool),
    Applied(u64),
    Result(u64, Vec<u8>),
    Row(u64, u16, u32, i64),
}

#[derive(Default, Clone, Debug, Serialize, Deserialize)]
struct State {
    ports: [u16; 3],
    generations: [[Option<u64>; 3]; 3],
    launches: [Option<u32>; 3],
    ready: bool,
    witness: Option<Witness>,
    floor: u64,
    pending: Option<Intent>,
    proofs: [Option<u64>; 3],
    chunks: u32,
    confirmed: u32,
    requested: bool,
    last_offer: u64,
    admitted: u64,
    reply: Option<Reply>,
}
