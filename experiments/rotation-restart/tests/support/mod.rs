//! The controller sends commands and initial trust material through pipes.
//! Two independent workers exchange all Raft packets and proofs over mTLS.
mod controller;
mod worker;
pub use controller::scenario;
pub use worker::worker;

use ahadb_consensus::{Group, Id, Identity, Progress};
use ahadb_peer::{self as peer, Lane};
use ahadb_transaction::{self as tx, Authority, Claim, Key, Limits, Scope, Seed};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, path::PathBuf};

pub const WORKER: &str = "AHADB_ROTATION_TEST_WORKER";
const LINE: &str = "ROTATION_STATUS ";
const ALL: [u64; 3] = [1, 2, 3];
const LANES: [Lane; 3] = [Lane::Control, Lane::Replication, Lane::CatchUp];
const SUBJECT: Id = Id::new((1 << 113) + 19).unwrap();
const TASKS: u16 = 16;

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
        owner: id(PRIMARY.into()),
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
        max_entries: 70_000u32.try_into().unwrap(),
        max_cancellations: 8u32.try_into().unwrap(),
        max_batch_bytes: 128 * 1024,
        max_retained_bytes: 5 * 1024 * 1024,
    }
}

const LIVE: [u64; 2] = [3, 2];
const PRIMARY: u64 = 2;
fn operation(n: u32) -> tx::Write {
    let key = Key {
        subject: SUBJECT,
        epoch: 7,
        request: id(n.into()),
    };
    let claim = Claim {
        task: ((n - 1) % u32::from(TASKS)) as u16 + 1,
        expected: (n - 1) / u32::from(TASKS),
        operation: id(100_000 + u128::from(n)),
    };
    claim.bind(key)
}

#[derive(Serialize, Deserialize)]
struct Initial {
    n: u64,
    prepare: bool,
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

#[derive(Serialize, Deserialize)]
enum Command {
    Probe,
    Poll,
    MeasureBase,
    Campaign,
    Tick,
    Inspect,
    Write(u32, u32),
    Read(u32, u32),
    Row(u16),
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
enum Reply {
    View(u64),
    Batch(u64, Vec<(u64, u32, Vec<u8>)>),
    Row(u64, u16, u32, i64),
}
#[derive(Default, Debug, Serialize, Deserialize)]
struct State {
    ports: [u16; 3],
    generations: [[Option<u64>; 3]; 3],
    launches: [Option<u32>; 3],
    ready: bool,
    witness: Option<Witness>,
    floor: u64,
    admitted: u64,
    reply: Option<Reply>,
    peak_suffix: u64,
    intent: Option<u64>,
    witness_ns: u64,
    rotation_ns: u64,
}
