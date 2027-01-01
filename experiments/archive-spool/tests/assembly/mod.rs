//! Test-only independent pins, witnesses and simulated control decisions.
mod segments;
pub mod storage;
pub mod voters;

use crate::support::{cluster::voters, hex, sandbox, stream, witness::Witness};
use ahadb_archiver::{
    Budget, Completion, Holder, Installation, PAIR_BYTES, Pair, Plan, Position, Source,
};
use ahadb_checkpoint::image_digest;
use ahadb_consensus::Certificate;
use ahadb_transaction::{Digest, Proof, Receipt, Seed};
use std::{
    fs::{self, File, OpenOptions},
    io::Write,
    path::Path,
    thread,
    time::Instant,
};
use voters::Live;

pub const BUDGET: Budget = Budget {
    files: 64,
    bytes: 48 * 1024 * 1024,
};
pub const COUNT: usize = 3;
pub struct Pinned {
    pub witness: Witness,
    pub pair: Pair,
}
fn persist(path: &Path, body: &[u8]) {
    let mut handle = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .unwrap();
    handle.write_all(body).unwrap();
    handle.sync_all().unwrap();
    File::open(path.parent().unwrap())
        .unwrap()
        .sync_all()
        .unwrap();
    assert_eq!(fs::read(path).unwrap(), body);
}

pub struct Controller<'a> {
    pub dir: &'a Path,
    pub seed: &'a Seed,
    pub receipts: [Receipt; 4],
    pub sources: [Source; 2],
    pub through: [Proof; 3],
    pub trust: String,
}

impl Controller<'_> {
    pub fn retain(&mut self, live: &mut Live) -> Pair {
        let slot = self.trust.len() / 128;
        let suffix = 3 + 2 * slot as u16;
        let mut answers = self.receipts.clone();
        answers[2] = live.receipt(suffix);
        answers[3] = live.receipt(suffix + 1);
        let last = live.certify();
        let a = Certificate::new(voters(), &self.through[..2]).unwrap();
        let b = Certificate::new(voters(), &last[..2]).unwrap();
        let plan = Plan::new(stream(self.seed), voters(), &a, &b).unwrap();
        let sources = [live.copy(0, &a, &b), live.copy(1, &a, &b)];
        assert!(sources[0] == sources[1]);
        let [(left, first), (right, second)] = sources;
        let [x, y] = &mut self.sources;
        let seed = self.seed;
        let fresh = || sandbox(seed, seed.digest(), plan.window());
        let before = Instant::now();
        let (p, q) = thread::scope(|tp| {
            let a = tp.spawn(|| x.retain(plan, &left, &first, fresh()).unwrap());
            let b = tp.spawn(|| y.retain(plan, &right, &second, fresh()).unwrap());
            (a.join().unwrap(), b.join().unwrap())
        });
        let time = before.elapsed();
        assert_eq!(p.cost(), q.cost());
        assert_eq!(x.occupancy(), y.occupancy());
        let pair = Pair::from_holders(
            Holder::authenticated(voters()[0], plan, &p.attest()).unwrap(),
            Holder::authenticated(voters()[1], plan, &q.attest()).unwrap(),
        )
        .unwrap();
        assert_eq!(pair, Pair::new(&p, &q).unwrap());
        let witness = Witness {
            seed: seed.clone(),
            expected: seed.digest(),
            first: self.through,
            last,
            marker: p.verified().encode(),
            commitment: p.verified().commitment(),
            receipts: answers,
        };
        let raw = witness.bytes();
        let mut record = pair.encode().to_vec();
        record.extend_from_slice(&raw);
        persist(&self.dir.join(format!("pin-{slot}")), &record);
        self.trust.push_str(&hex(pair.digest()));
        self.trust.push_str(&hex(image_digest(&raw)));
        // This test models the durable custody pin and trusted witnesses.
        // Only after that step do the real voters release their prior log.
        live.compact(&last);
        self.through = last;
        let c = p.cost();
        println!(
            "SPOOL_PIN slot={slot} base={} tip={} snapshot={} suffix={} logical={} written={} reused={} puts={} gets={} requested={} occupied_each={} files_each={} parallel_stage_ms={}",
            a.index(),
            b.index(),
            left.len(),
            first.len(),
            c.submitted,
            c.created,
            c.reused,
            c.puts,
            c.gets,
            c.requested,
            x.occupancy().bytes,
            x.occupancy().files,
            time.as_millis()
        );
        pair
    }
}

fn digest(s: &str) -> Digest {
    assert_eq!(s.len(), 64);
    std::array::from_fn(|i| u8::from_str_radix(&s[i * 2..i * 2 + 2], 16).unwrap())
}

pub fn read_pin(dir: &Path, slot: usize, authority: &str) -> Pinned {
    assert_eq!(authority.len(), COUNT * 128);
    let trusted = &authority[slot * 128..(slot + 1) * 128];
    let data = fs::read(dir.join(format!("pin-{slot}"))).unwrap();
    let (claim, raw) = data.split_at(PAIR_BYTES);
    let witness = Witness::from_supervisor(raw, &trusted[64..]);
    let a = Certificate::new(voters(), &witness.first[..2]).unwrap();
    let b = Certificate::new(voters(), &witness.last[..2]).unwrap();
    let plan = Plan::new(stream(&witness.seed), voters(), &a, &b).unwrap();
    let pair = Pair::decode(plan, claim, digest(&trusted[..64])).unwrap();
    assert_eq!(&claim[42..], &witness.marker);
    assert_eq!(&claim[10..42], &witness.commitment);
    Pinned { witness, pair }
}

pub fn revision(slot: usize, pair: Pair) -> Position {
    Position {
        pair,
        index: (71 + 3 * slot as u64).try_into().unwrap(),
    }
}

fn ordered(prior: Option<Position>, next: Position) -> (Installation, Vec<u8>) {
    let mut command = b"ahadb/remote-install/1\0".to_vec();
    if let Some(at) = prior {
        assert!(next.index > at.index);
        assert_eq!(
            at.pair.plan().window().tip(),
            next.pair.plan().window().base()
        );
        command.extend(at.index.get().to_be_bytes());
        command.extend(at.pair.digest());
    }
    command.extend(next.pair.digest());
    let decision = image_digest(&command);
    let mut record = next.index.get().to_be_bytes().to_vec();
    record.extend(decision);
    record.extend(next.pair.digest());
    (
        Installation {
            index: next.index,
            decision,
        },
        record,
    )
}

pub fn check(dir: &Path, slots: &[Pinned; COUNT], through: usize) -> Position {
    let mut prior = None;
    for (i, slot) in slots.iter().enumerate().take(through + 1) {
        let next = revision(i, slot.pair);
        let (_, record) = ordered(prior, next);
        assert_eq!(fs::read(dir.join(format!("install-{i}"))).unwrap(), record);
        prior = Some(next);
    }
    prior.unwrap()
}

pub fn install(dir: &Path, slots: &[Pinned; COUNT], i: usize, done: &Completion) -> Installation {
    let prior = i.checked_sub(1).map(|j| check(dir, slots, j));
    let desired = revision(i, slots[i].pair);
    assert_eq!(desired.pair, done.pair);
    assert_eq!(done.proof.encode(), slots[i].witness.marker);
    let (receipt, body) = ordered(prior, desired);
    assert_eq!(done.proposal, Some(receipt.decision));
    persist(&dir.join(format!("install-{i}")), &body);
    assert_eq!(check(dir, slots, i), desired);
    receipt
}
