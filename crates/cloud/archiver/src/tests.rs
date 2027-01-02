#![cfg(test)]
use super::*;
use ahadb_checkpoint::Anchor;
use ahadb_consensus::{Entry, Group, Id, Progress, Proof, Result as MachineResult, Statement};
use std::{
    collections::{BTreeMap, btree_map::Entry as Slot},
    fs, io,
    num::NonZeroU64,
    os::unix::fs::{PermissionsExt, symlink},
    path::Path,
    sync::{Arc, Mutex},
    thread,
    time::{Duration, Instant},
};
use tempfile::tempdir;

fn id(n: u128) -> Id {
    n.try_into().unwrap()
}
fn members() -> [Identity; 3] {
    [1, 2, 3].map(|n| Identity {
        deployment: id(11),
        node: id(n),
        volume_incarnation: id(n + 20),
    })
}
fn stream() -> Stream {
    Stream {
        scope: [1; 32],
        group: id(100),
        incarnation: id(90),
        physical_generation: id(12),
        profile: [7; 32],
        key_version: 1.try_into().unwrap(),
    }
}
fn group() -> Group {
    Group {
        group: stream().group,
        group_incarnation: stream().incarnation,
    }
}
fn cert(at: Anchor) -> Certificate {
    let proofs = members().map(|identity| {
        Proof::authenticated(
            identity,
            Statement {
                identity,
                group: group(),
                index: at.index,
                term: at.term,
                digest: at.digest,
                state: at.state,
            },
        )
        .unwrap()
    });
    Certificate::new(members(), &proofs[..2]).unwrap()
}
const IMAGE: &[u8] = b"original";
fn first() -> Anchor {
    Anchor {
        index: 40,
        term: 3,
        digest: [11; 32],
        state: image_digest(IMAGE),
        voters: members().map(|m| m.volume_incarnation),
    }
}

struct Batch {
    plan: Plan,
    tail: Vec<Entry>,
}
impl Batch {
    fn after(base: Anchor) -> Self {
        let entry = Entry {
            index: base.index + 1,
            term: base.term,
            ..Entry::default()
        };
        let progress = Progress {
            term: base.term,
            last_index: base.index,
            last_term: base.term,
            digest: base.digest,
            ..Progress::default()
        }
        .extend_verified(&entry)
        .unwrap();
        let tip = Anchor {
            index: progress.last_index,
            digest: progress.digest,
            ..base
        };
        Self {
            plan: Plan::new(stream(), members(), &cert(base), &cert(tip)).unwrap(),
            tail: vec![entry],
        }
    }
    fn retain(&self, store: &mut Source) -> Result<Retained> {
        store.retain(self.plan, IMAGE, &self.tail, LocalMachine)
    }
    fn pair(&self, left: &mut Source, right: &mut Source) -> Pair {
        Pair::new(&self.retain(left).unwrap(), &self.retain(right).unwrap()).unwrap()
    }
}
struct LocalMachine;
impl Machine for LocalMachine {
    fn restore(&mut self, g: Group, _: u64, b: &[u8]) -> MachineResult<()> {
        assert_eq!(g, group());
        assert_eq!(b, IMAGE);
        Ok(())
    }
    fn apply(&mut self, g: Group, e: &Entry) -> MachineResult<()> {
        assert_eq!(g, group());
        assert!(e.data.is_empty());
        Ok(())
    }
    fn snapshot(&self, g: Group, _: u64) -> MachineResult<Vec<u8>> {
        assert_eq!(g, group());
        Ok(IMAGE.into())
    }
}
fn budget() -> Budget {
    Budget {
        files: 50,
        bytes: 2 * 1024 * 1024,
    }
}
fn source(parent: &Path, n: usize) -> Source {
    Source::create(&parent.join(format!("voter-{n}")), members()[n], budget()).unwrap()
}

#[test]
fn custody_requires_distinct_current_members_and_canonical_external_commitment() {
    let dir = tempdir().unwrap();
    let (mut a, mut b) = (source(dir.path(), 0), source(dir.path(), 1));
    let seq = Batch::after(first());
    let x = seq.retain(&mut a).unwrap();
    let y = seq.retain(&mut b).unwrap();
    assert_eq!(x.origin(), members()[0]);
    assert_eq!(x.verified().references().len(), 3);
    assert_eq!(Pair::new(&x, &x), Err(Error::Identity));
    let p = Pair::new(&x, &y).unwrap();
    assert_eq!(Pair::new(&y, &x).unwrap(), p);
    assert_eq!(p.holders(), members()[..2]);
    assert_eq!(p.plan().window(), seq.plan.window);
    let mut other = Batch::after(p.plan.window.tip()).retain(&mut b).unwrap();
    assert_eq!(Pair::new(&x, &other), Err(Error::Identity));
    other.plan = seq.plan;
    assert_eq!(Pair::new(&x, &other), Err(Error::Identity));
    let bad = Stream {
        incarnation: id(20),
        ..stream()
    };
    let claim = cert(first());
    assert!(matches!(
        Plan::new(bad, members(), &claim, &claim),
        Err(Error::Window(_))
    ));
    let outsider = Identity {
        deployment: id(44),
        ..members()[0]
    };
    let mut foreign = Source::create(&dir.path().join("other"), outsider, budget()).unwrap();
    assert_eq!(seq.retain(&mut foreign).unwrap_err(), Error::Identity);
    let raw = p.encode();
    assert_eq!(Pair::decode(seq.plan, &raw, p.digest()), Ok(p));
    assert_eq!(
        Pair::decode(seq.plan, &raw[1..], p.digest()),
        Err(Error::Corrupt)
    );
    assert_eq!(Pair::decode(seq.plan, &raw, [0; 32]), Err(Error::Corrupt));
    let shifted = Batch::after(p.plan.window.tip()).plan;
    assert_eq!(Pair::decode(shifted, &raw, p.digest()), Err(Error::Corrupt));
    for (i, v) in [(0, 0), (8, 0), (8, 2), (9, 4), (10, 0), (42, 0)] {
        let mut changed = raw;
        changed[i] = v;
        if changed == raw {
            changed[i] ^= 1;
        }
        assert_eq!(
            Pair::decode(seq.plan, &changed, binding(seq.plan, &changed)),
            Err(Error::Corrupt)
        );
    }
}

#[test]
fn storage_limits_and_orphans_are_preserved_across_exact_restart() {
    let dir = tempdir().unwrap();
    let root = dir.path().join("fixed");
    let m = members()[0];
    let seq = Batch::after(first());
    let mut store = Source::create(&root, m, budget()).unwrap();
    assert!(matches!(
        Source::create(&root, m, budget()),
        Err(Error::Directory)
    ));
    assert!(matches!(Source::open(&root, m, budget()), Err(Error::Busy)));
    let r = seq.retain(&mut store).unwrap();
    let cost = r.cost();
    assert_eq!((cost.puts, cost.gets), (3, 6));
    assert_eq!(cost.submitted, cost.created);
    assert_eq!(cost.requested, 2 * cost.submitted);
    let used = store.occupancy();
    assert_eq!(
        used,
        Occupancy {
            files: 3,
            bytes: cost.created
        }
    );
    let second = seq.retain(&mut store).unwrap().cost();
    assert_eq!(second.created, 0);
    assert_eq!(second.reused, cost.submitted);
    assert_eq!(store.occupancy(), used);
    drop(store);
    let file_budget = Budget {
        files: 2,
        ..budget()
    };
    assert!(matches!(
        Source::open(&root, m, file_budget),
        Err(Error::Capacity)
    ));
    let byte_budget = Budget {
        bytes: used.bytes - 1,
        ..budget()
    };
    assert!(matches!(
        Source::open(&root, m, byte_budget),
        Err(Error::Capacity)
    ));
    let max = Budget {
        files: used.files,
        bytes: used.bytes,
    };
    let mut exact = Source::open(&root, m, max).unwrap();
    assert_eq!(
        seq.retain(&mut exact).unwrap().cost().reused,
        cost.submitted
    );
    let later = Batch::after(seq.plan.window.tip());
    assert!(later.retain(&mut exact).is_err());
    assert_eq!(exact.occupancy(), used);
    drop(exact);
    let orphan = root.join("orphan");
    source::publish(&root, &orphan, &[1; 50]).unwrap();
    assert!(source::publish(&root, &orphan, &[2; 50]).is_err());
    assert_eq!(fs::read(&orphan).unwrap(), vec![1; 50]);
    let store = Source::open(&root, m, budget()).unwrap();
    assert_eq!(
        store.occupancy(),
        Occupancy {
            files: 4,
            bytes: used.bytes + 50
        }
    );
    drop(store);
    assert!(matches!(
        Source::open(&root, members()[2], budget()),
        Err(Error::Identity)
    ));
}

#[test]
fn invalid_paths_sessions_aliases_permissions_and_unreadable_metadata_fail_closed() {
    let dir = tempdir().unwrap();
    let m = members()[0];
    let root = dir.path().join("zone");
    for path in [
        Path::new("relative"),
        Path::new("/"),
        Path::new(&format!("/{}", "a".repeat(4096))),
    ] {
        assert!(matches!(
            Source::create(path, m, budget()),
            Err(Error::Directory)
        ));
    }
    for cap in [
        Budget {
            files: 0,
            ..budget()
        },
        Budget {
            files: 65537,
            ..budget()
        },
        Budget {
            bytes: 0,
            ..budget()
        },
    ] {
        assert!(matches!(Source::open(&root, m, cap), Err(Error::Capacity)));
    }
    assert!(matches!(
        Source::open(&root, m, budget()),
        Err(Error::Directory)
    ));
    assert!(source::publish(&root, &root.join("unused"), IMAGE).is_err());
    assert!(source::inventory(&root, budget()).is_err());
    let mut entries = [Err(io::Error::other("read_dir"))].into_iter();
    assert_eq!(
        source::account(&root, budget(), &mut entries),
        Err(Error::Directory)
    );
    fs::write(&root, IMAGE).unwrap();
    assert!(matches!(
        Source::open(&root, m, budget()),
        Err(Error::Directory)
    ));
    fs::remove_file(&root).unwrap();
    let mut store = Source::create(&root, m, budget()).unwrap();
    let mut reader = store.reader.clone();
    assert_eq!(reader.get_exact("k", 0), Err(Fault::Throttled));
    assert_eq!(
        source::Local::limited(&mut store, budget())
            .unwrap()
            .create_if_absent("k", &[]),
        Err(Fault::Throttled)
    );
    assert_eq!(reader.get_exact("k", 1), Err(Fault::Missing));
    let data = reader.path("k");
    symlink(&data, &data).unwrap();
    assert_eq!(
        source::Local::limited(&mut store, budget())
            .unwrap()
            .create_if_absent("k", &[3]),
        Err(Fault::Unavailable)
    );
    assert_eq!(reader.get_exact("k", 1), Err(Fault::Unavailable));
    fs::remove_file(&data).unwrap();
    source::publish(&root, &data, IMAGE).unwrap();
    assert_eq!(reader.get_exact("k", 1), Err(Fault::Unavailable));
    let alias = root.join("hard");
    fs::hard_link(&data, &alias).unwrap();
    assert_eq!(reader.get_exact("k", IMAGE.len()), Err(Fault::Unavailable));
    fs::remove_file(alias).unwrap();
    fs::set_permissions(&data, fs::Permissions::from_mode(0o644)).unwrap();
    assert_eq!(reader.get_exact("k", IMAGE.len()), Err(Fault::Unavailable));
    drop(store);
    assert!(matches!(
        Source::open(&root, m, budget()),
        Err(Error::Directory)
    ));
    fs::remove_file(&data).unwrap();
    let mut store = Source::open(&root, m, budget()).unwrap();
    fs::set_permissions(&root, fs::Permissions::from_mode(0o755)).unwrap();
    assert_eq!(reader.get_exact("k", 1), Err(Fault::Credentials));
    assert_eq!(
        source::Local::limited(&mut store, budget())
            .unwrap()
            .create_if_absent("new", &[2]),
        Err(Fault::Credentials)
    );
    fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).unwrap();
    drop(store);
    fs::remove_file(root.join("source")).unwrap();
    assert!(matches!(
        Source::open(&root, m, budget()),
        Err(Error::Directory)
    ));
}

#[derive(Clone, Default)]
struct Bucket {
    objects: Arc<Mutex<BTreeMap<String, Vec<u8>>>>,
    calls: Arc<Mutex<Vec<String>>>,
    revoke: Option<transfer::Permit>,
    fail: Option<Fault>,
    lose: bool,
    deny_reader: bool,
    deny_writer: bool,
    deny_machine: Option<u32>,
    machines: u32,
    corrupt_on: Option<usize>,
    reads: usize,
}
impl Backend for Bucket {
    type Sandbox = LocalMachine;
    type Reader = Self;
    type Writer = Self;
    fn reader(&mut self, _: Plan) -> Result<Self> {
        if self.deny_reader {
            return Err(Error::Identity);
        }
        Ok(self.clone())
    }
    fn writer(&mut self, _: Plan) -> Result<Self> {
        if self.deny_writer {
            return Err(Error::Identity);
        }
        Ok(self.clone())
    }
    fn isolate(&mut self, _: Plan) -> Result<LocalMachine> {
        self.machines += 1;
        if Some(self.machines) == self.deny_machine {
            return Err(Error::Identity);
        }
        Ok(LocalMachine)
    }
}

impl Create for Bucket {
    fn create_if_absent(&mut self, key: &str, body: &[u8]) -> std::result::Result<Creation, Fault> {
        if let Some(tok) = &self.revoke {
            tok.revoke();
        }
        if let Some(status) = self.fail {
            return Err(status);
        }
        self.calls.lock().unwrap().push(key.into());
        match self.objects.lock().unwrap().entry(key.into()) {
            Slot::Occupied(_) => Ok(Creation::Exists),
            Slot::Vacant(v) => {
                v.insert(body.into());
                if self.lose {
                    return Err(Fault::Timeout);
                }
                Ok(Creation::Created)
            }
        }
    }
}

impl Get for Bucket {
    fn get_exact(&mut self, key: &str, n: usize) -> std::result::Result<Vec<u8>, Fault> {
        if let Some(tok) = &self.revoke {
            tok.revoke();
        }
        if let Some(status) = self.fail {
            return Err(status);
        }
        self.reads += 1;
        let mut body = self
            .objects
            .lock()
            .unwrap()
            .get(key)
            .cloned()
            .ok_or(Fault::Missing)?;
        assert_eq!(body.len(), n);
        if self.corrupt_on == Some(self.reads) {
            body[0] ^= 1;
        }
        Ok(body)
    }
}

fn number(n: u64) -> NonZeroU64 {
    n.try_into().unwrap()
}
fn wait(agent: &mut Agent) -> Result<Completion> {
    let until = Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(completion) = agent.try_poll()? {
            return Ok(completion);
        }
        assert!(Instant::now() < until, "archive worker deadline");
        thread::sleep(Duration::from_millis(1));
    }
}

fn decision(previous: Option<Position>, pair: Pair) -> Digest {
    let mut bytes = b"ahadb/remote-install/1\0".to_vec();
    if let Some(p) = previous {
        bytes.extend(p.index.get().to_be_bytes());
        bytes.extend(p.pair.digest());
    }
    bytes.extend(pair.digest());
    image_digest(&bytes)
}

#[test]
fn catalog_compare_and_set_requires_exact_contiguous_stream_and_external_revision() {
    let dir = tempdir().unwrap();
    let (mut a, mut b, c) = (
        source(dir.path(), 0),
        source(dir.path(), 1),
        source(dir.path(), 2),
    );
    let first = Batch::after(first()).pair(&mut a, &mut b);
    let second = Batch::after(first.plan.window.tip()).pair(&mut a, &mut b);
    let third = Batch::after(second.plan.window.tip()).pair(&mut a, &mut b);
    let mut other = second.plan;
    other.members[2].volume_incarnation = id(400);
    assert!(!other.next(first.plan));
    let signed = cert(first.plan.window.tip());
    let empty = Plan::new(stream(), members(), &signed, &signed).unwrap();
    assert!(!empty.next(first.plan));
    let foreign = Plan::new(
        Stream {
            profile: [0; 32],
            ..stream()
        },
        members(),
        &signed,
        &cert(second.plan.window.tip()),
    )
    .unwrap();
    assert!(!foreign.next(first.plan));
    assert_eq!(
        Pair::decode(foreign, &second.encode(), second.digest()),
        Err(Error::Corrupt)
    );
    let backend = Bucket::default();
    let mut agent = Agent::start(Start::Bootstrap(&first.plan), backend.clone()).unwrap();
    assert!(agent.try_poll().unwrap().is_none());
    assert_eq!(agent.position(), None);
    assert_eq!(agent.try_offer(second, &a), Err(Error::Order));
    assert_eq!(agent.try_offer(first, &c), Err(Error::Identity));
    let ack = Installation {
        index: number(14),
        decision: decision(None, first),
    };
    assert_eq!(agent.acknowledge(ack), Err(Error::Order));
    agent.try_offer(first, &a).unwrap();
    assert_eq!(agent.try_offer(first, &b), Err(Error::Busy));
    let done = wait(&mut agent).unwrap();
    assert_eq!(done.proposal, Some(ack.decision));
    assert_eq!(done.pair, first);
    assert_eq!(done.proof.encode(), first.marker);
    assert_eq!(done.remote.puts, 3);
    assert_eq!(done.remote.gets, 6);
    assert_eq!(done.remote.submitted, done.remote.created);
    assert_eq!(done.remote.requested, 2 * done.remote.created);
    assert_eq!(
        done.local,
        Cost {
            gets: 6,
            requested: done.remote.requested,
            ..Cost::default()
        }
    );
    assert_eq!(
        backend.calls.lock().unwrap().last(),
        Some(&done.proof.references()[0].key)
    );
    assert_eq!(agent.position(), None);
    assert!(agent.try_poll().unwrap().is_none());
    assert_eq!(agent.try_offer(second, &a), Err(Error::Busy));
    assert_eq!(
        agent.acknowledge(Installation {
            decision: first.digest(),
            ..ack
        }),
        Err(Error::Order)
    );
    let at = Position {
        index: ack.index,
        pair: first,
    };
    assert_eq!(agent.acknowledge(ack), Ok(at));
    assert_eq!(agent.acknowledge(ack), Err(Error::Order));
    assert_eq!(agent.position(), Some(at));
    assert_eq!(agent.try_offer(first, &a), Err(Error::Order));
    assert_eq!(agent.try_offer(third, &b), Err(Error::Order));
    agent.try_offer(second, &b).unwrap();
    let verified = wait(&mut agent).unwrap();
    assert!(verified.proof.follows(&done.proof));
    assert_eq!(verified.remote.reused, IMAGE.len() as u64);
    assert_eq!(
        verified.remote.created + verified.remote.reused,
        verified.remote.submitted
    );
    let ordered = Installation {
        index: number(19),
        decision: decision(Some(at), second),
    };
    assert_eq!(verified.proposal, Some(ordered.decision));
    for stale in [
        ack,
        Installation {
            decision: decision(None, second),
            ..ordered
        },
        Installation {
            index: ack.index,
            ..ordered
        },
        Installation {
            index: number(13),
            ..ordered
        },
    ] {
        assert_eq!(agent.acknowledge(stale), Err(Error::Order));
        assert_eq!(agent.position(), Some(at));
    }
    assert_eq!(
        agent.acknowledge(ordered),
        Ok(Position {
            index: number(19),
            pair: second
        })
    );
    agent.retire().join().unwrap();
}

#[test]
fn pending_install_and_lost_ack_reopen_only_the_independently_confirmed_watermark() {
    let dir = tempdir().unwrap();
    let (mut a, mut b) = (source(dir.path(), 0), source(dir.path(), 1));
    let pair = Batch::after(first()).pair(&mut a, &mut b);
    let after = Batch::after(pair.plan.window.tip()).pair(&mut a, &mut b);
    let backend = Bucket {
        lose: true,
        ..Bucket::default()
    };
    let mut agent = Agent::start(Start::Bootstrap(&pair.plan), backend.clone()).unwrap();
    agent.try_offer(pair, &a).unwrap();
    let done = wait(&mut agent).unwrap();
    assert_eq!(done.remote.uncertain, done.remote.submitted);
    assert_eq!(done.remote.created, 0);
    assert_eq!(agent.position(), None);
    agent.retire().join().unwrap();
    let prior = Position {
        index: number(30),
        pair,
    };
    let mut resumed = Agent::start(Start::Resume(&prior), backend.clone()).unwrap();
    assert_eq!(resumed.position(), None);
    assert_eq!(resumed.try_offer(after, &a), Err(Error::Busy));
    let recovered = wait(&mut resumed).unwrap();
    assert_eq!(recovered.proof, done.proof);
    assert_eq!(recovered.proposal, None);
    assert_eq!(recovered.local, Cost::default());
    assert_eq!(
        recovered.remote,
        Cost {
            gets: 3,
            requested: done.remote.submitted,
            ..Cost::default()
        }
    );
    assert_eq!(resumed.position(), Some(prior));
    assert_eq!(resumed.try_offer(pair, &a), Err(Error::Order));
    resumed.try_offer(after, &b).unwrap();
    let next = wait(&mut resumed).unwrap();
    assert_eq!(next.proposal, Some(decision(Some(prior), after)));
    assert_eq!(resumed.position(), Some(prior));
    resumed.revoke();
    assert_eq!(
        resumed.acknowledge(Installation {
            index: number(31),
            decision: next.proposal.unwrap()
        }),
        Err(Error::Revoked)
    );
    assert_eq!(resumed.position(), Some(prior));
    assert!(matches!(resumed.try_poll(), Err(Error::Revoked)));
    assert_eq!(resumed.try_offer(after, &b), Err(Error::Revoked));
    resumed.retire().join().unwrap();

    backend
        .objects
        .lock()
        .unwrap()
        .remove(&done.proof.references()[0].key);
    let mut broken = Agent::start(Start::Resume(&prior), backend).unwrap();
    assert!(matches!(wait(&mut broken), Err(Error::Window(_))));
    assert_eq!(broken.position(), None);
    assert_eq!(broken.try_offer(pair, &b), Err(Error::Offline));
    broken.retire().join().unwrap();
}

#[test]
fn damaged_holder_never_falls_back_and_alternate_requires_an_explicit_reoffer() {
    let dir = tempdir().unwrap();
    let (mut a, mut b) = (source(dir.path(), 0), source(dir.path(), 1));
    let first = Batch::after(first());
    let left = first.retain(&mut a).unwrap();
    let pair = Pair::new(&left, &first.retain(&mut b).unwrap()).unwrap();
    let backend = Bucket::default();
    let mut agent = Agent::start(Start::Bootstrap(&pair.plan), backend.clone()).unwrap();
    let key = &left.proof.references()[2].key;
    fs::remove_file(a.reader.path(key)).unwrap();
    agent.try_offer(pair, &a).unwrap();
    assert!(matches!(wait(&mut agent), Err(Error::Local(_))));
    assert_eq!(agent.position(), None);
    assert!(backend.objects.lock().unwrap().is_empty());
    agent.try_offer(pair, &b).unwrap();
    assert_eq!(wait(&mut agent).unwrap().proof, left.proof);
    agent.retire().join().unwrap();
}

#[test]
fn provider_failures_or_bad_replay_cannot_certify_a_completed_transfer() {
    let dir = tempdir().unwrap();
    let (mut a, mut b) = (source(dir.path(), 0), source(dir.path(), 1));
    let pair = Batch::after(first()).pair(&mut a, &mut b);
    let ticket = transfer::Permit::default();
    for mut backend in [
        Bucket {
            deny_reader: true,
            ..Bucket::default()
        },
        Bucket {
            deny_machine: Some(1),
            ..Bucket::default()
        },
    ] {
        assert!(matches!(
            transfer::open(
                &mut backend,
                &ticket,
                &[pair],
                &mut transfer::Cache::default()
            ),
            Err(Error::Identity)
        ));
    }
    for mut backend in [
        Bucket {
            deny_reader: true,
            ..Bucket::default()
        },
        Bucket {
            deny_writer: true,
            ..Bucket::default()
        },
        Bucket {
            deny_machine: Some(1),
            ..Bucket::default()
        },
        Bucket {
            deny_machine: Some(2),
            ..Bucket::default()
        },
    ] {
        let after_copy = backend.deny_machine == Some(2);
        assert!(matches!(
            transfer::upload(
                &mut backend,
                &ticket,
                pair,
                &mut a.reader,
                &mut transfer::Cache::default()
            ),
            Err(Error::Identity)
        ));
        assert_eq!(
            backend.objects.lock().unwrap().len(),
            if after_copy { 3 } else { 0 }
        );
    }
    let mut offline = Bucket {
        fail: Some(Fault::Throttled),
        ..Bucket::default()
    };
    assert!(matches!(
        transfer::upload(
            &mut offline,
            &ticket,
            pair,
            &mut a.reader,
            &mut transfer::Cache::default()
        ),
        Err(Error::Object(ahadb_archive::Error::Storage(
            Fault::Throttled
        )))
    ));
    let mut stale = Bucket {
        corrupt_on: Some(4),
        ..Bucket::default()
    };
    assert!(matches!(
        transfer::upload(
            &mut stale,
            &ticket,
            pair,
            &mut a.reader,
            &mut transfer::Cache::default()
        ),
        Err(Error::Window(_))
    ));
    assert_eq!(stale.objects.lock().unwrap().len(), 3);
    stale.corrupt_on = None;
    let retry = transfer::upload(
        &mut stale,
        &ticket,
        pair,
        &mut a.reader,
        &mut transfer::Cache::default(),
    )
    .unwrap();
    assert_eq!(retry.remote.reused, retry.remote.submitted);
    assert_eq!(retry.remote.created, 0);
    assert_eq!(retry.proof.commitment(), pair.commitment);
}

struct Changed(Option<usize>);
impl Get for Changed {
    fn get_exact(&mut self, _: &str, len: usize) -> std::result::Result<Vec<u8>, Fault> {
        Ok(vec![0; len + self.0.ok_or(Fault::Unavailable)?])
    }
}
#[test]
fn copying_rechecks_each_exact_address_before_any_remote_create() {
    let dir = tempdir().unwrap();
    let retained = Batch::after(first())
        .retain(&mut source(dir.path(), 0))
        .unwrap();
    let mut destination = Bucket::default();
    let mut read = destination.clone();
    for (fault, error) in [
        (None, Error::Source),
        (Some(1), Error::Source),
        (Some(0), Error::Corrupt),
    ] {
        assert_eq!(
            transfer::copy(
                &retained.proof,
                &mut Changed(fault),
                &mut destination,
                &mut read
            ),
            Err(error)
        );
        assert!(destination.calls.lock().unwrap().is_empty());
    }
}

#[test]
fn worker_startup_failure_and_disconnected_channels_never_manufacture_progress() {
    let dir = tempdir().unwrap();
    let (mut a, mut b) = (source(dir.path(), 0), source(dir.path(), 1));
    let pair = Batch::after(first()).pair(&mut a, &mut b);
    let start = Start::Bootstrap(&pair.plan);
    assert!(matches!(
        Agent::launch(start, Bucket::default(), |_| Err(io::Error::other("spawn"))),
        Err(Error::Offline)
    ));
    let mut offline =
        Agent::launch(start, Bucket::default(), |_| Ok(thread::spawn(|| {}))).unwrap();
    assert_eq!(offline.try_offer(pair, &a), Err(Error::Offline));
    assert!(offline.try_poll().unwrap().is_none());
    offline.retire().join().unwrap();
    let at = Position {
        index: number(10),
        pair,
    };
    let mut broken = Agent::launch(Start::Resume(&at), Bucket::default(), |_| {
        Ok(thread::spawn(|| {}))
    })
    .unwrap();
    assert!(matches!(broken.try_poll(), Err(Error::Offline)));
    assert_eq!(broken.try_offer(pair, &a), Err(Error::Offline));
    assert_eq!(broken.position(), None);
    broken.retire().join().unwrap();
}

#[test]
fn revocation_covers_both_edges_of_reads_and_creates_even_when_the_service_succeeded() {
    let grant = transfer::Permit::default();
    let mut backend = Bucket {
        revoke: Some(grant.clone()),
        ..Bucket::default()
    };
    let mut output = transfer::Output::new(&mut backend, &grant);
    assert_eq!(output.create_if_absent("w", IMAGE), Err(Fault::Credentials));
    assert_eq!(output.create_if_absent("x", IMAGE), Err(Fault::Credentials));
    assert_eq!(*backend.calls.lock().unwrap(), ["w"]);
    assert_eq!(backend.objects.lock().unwrap().len(), 1);
    let read = transfer::Permit::default();
    backend.revoke = Some(read.clone());
    let mut input = transfer::Input::new(&mut backend, &read);
    assert_eq!(input.get_exact("w", IMAGE.len()), Err(Fault::Credentials));
    assert_eq!(input.get_exact("w", IMAGE.len()), Err(Fault::Credentials));
    assert_eq!(backend.reads, 1);
}

#[test]
fn no_foreground_wait_on_stalled_transport_or_retirement() {
    let dir = tempdir().unwrap();
    let (mut a, mut b) = (source(dir.path(), 0), source(dir.path(), 1));
    let pair = Batch::after(first()).pair(&mut a, &mut b);
    let backend = Bucket::default();
    let stalled = backend.objects.lock().unwrap();
    let mut agent = Agent::start(Start::Bootstrap(&pair.plan), backend.clone()).unwrap();
    agent.try_offer(pair, &a).unwrap();
    let until = Instant::now() + Duration::from_secs(5);
    while backend.calls.lock().unwrap().is_empty() {
        assert!(Instant::now() < until);
        thread::sleep(Duration::from_millis(1));
    }
    assert!(agent.try_poll().unwrap().is_none());
    assert_eq!(agent.try_offer(pair, &b), Err(Error::Busy));
    assert_eq!(agent.position(), None);
    let retired = agent.retire();
    assert!(!retired.is_finished());
    drop(stalled);
    retired.join().unwrap();
    assert_eq!(backend.calls.lock().unwrap().len(), 1);
}

#[test]
fn authenticated_custody_and_restart_confirm_the_same_marker_not_just_an_identity() {
    let dir = tempdir().unwrap();
    let (mut a, mut b, c) = (
        source(dir.path(), 0),
        source(dir.path(), 1),
        source(dir.path(), 2),
    );
    let seq = Batch::after(first());
    let (left, right) = (seq.retain(&mut a).unwrap(), seq.retain(&mut b).unwrap());
    let (one, two, three) = (members()[0], members()[1], members()[2]);
    let p = Pair::new(&left, &right).unwrap();
    let plan = p.plan;
    let bytes = left.attest();
    assert_eq!(bytes.len(), 117);
    assert_eq!(&bytes[..8], b"AHAACT01");
    assert_eq!(bytes[8], 1);
    assert_eq!(&bytes[9..CHECKSUM], &left.proof.encode());
    let authenticated = Holder::authenticated(one, plan, &bytes).unwrap();
    let other = Holder::authenticated(two, plan, &right.attest()).unwrap();
    assert_eq!(Pair::from_holders(other, authenticated), Ok(p));
    assert_eq!(
        Pair::from_holders(authenticated, authenticated),
        Err(Error::Identity)
    );
    let inactive = Identity {
        volume_incarnation: id(81),
        ..one
    };
    assert_eq!(
        Holder::authenticated(inactive, plan, &bytes),
        Err(Error::Identity)
    );
    assert_eq!(
        Holder::authenticated(three, plan, &bytes),
        Err(Error::Corrupt)
    );
    assert_eq!(
        Holder::authenticated(one, plan, &bytes[..116]),
        Err(Error::Corrupt)
    );
    let changed_plan = Batch::after(plan.window.tip()).plan;
    assert_eq!(
        Pair::from_holders(
            authenticated,
            Holder {
                plan: changed_plan,
                ..other
            }
        ),
        Err(Error::Identity)
    );
    let mut pinned = b"ahadb/source-pair/1\0".to_vec();
    pinned.extend(stream().digest());
    pinned.extend(one.deployment.get().to_be_bytes());
    pinned.extend(plan.window.base().encode());
    pinned.extend(plan.window.tip().encode());
    pinned.extend(p.encode());
    assert_eq!(p.digest(), image_digest(&pinned));
    assert_eq!(
        Holder::authenticated(one, changed_plan, &bytes),
        Err(Error::Corrupt)
    );
    let mut broken = bytes;
    broken[CHECKSUM] ^= 1;
    assert_eq!(
        Holder::authenticated(one, plan, &broken),
        Err(Error::Corrupt)
    );
    for (n, change) in [
        (0, 1),
        (9, 1),
        (17, 1),
        (CHECKSUM - 1, 1),
        (CHECKSUM - 1, 255),
        (CHECKSUM - 1, 254),
        (CHECKSUM - 1, 36),
    ] {
        let mut bad = bytes;
        bad[n] ^= change;
        if change == 255 {
            bad[CHECKSUM - 4..CHECKSUM].copy_from_slice(&u32::MAX.to_be_bytes());
        }
        if change == 254 {
            // Ten aligned pages exceed an eight-page image and one-entry tail.
            bad[CHECKSUM - 4..CHECKSUM].copy_from_slice(&404_u32.to_be_bytes());
        }
        if change == 36 {
            bad[CHECKSUM - 4..CHECKSUM].copy_from_slice(&80_u32.to_be_bytes());
        }
        let seal = bind(b"ahadb/source-holder/1\0", plan, &bad[..CHECKSUM]);
        bad[CHECKSUM..].copy_from_slice(&seal);
        assert_eq!(Holder::authenticated(one, plan, &bad), Err(Error::Corrupt));
    }
    let mut forged = p.encode();
    forged[42] ^= 1;
    let digest = image_digest(&forged[42..]);
    forged[10..42].copy_from_slice(&digest);
    assert_eq!(
        Pair::decode(plan, &forged, binding(plan, &forged)),
        Err(Error::Corrupt)
    );
    assert_eq!(c.confirm(p, LocalMachine).unwrap_err(), Error::Identity);
    drop(a);
    let reopened = Source::open(&dir.path().join("voter-0"), one, budget()).unwrap();
    let proof = reopened.confirm(p, LocalMachine).unwrap();
    assert_eq!(proof.attest(), bytes);
    assert_eq!(
        proof.cost(),
        Cost {
            gets: left.cost.puts,
            requested: left.cost.submitted,
            ..Cost::default()
        }
    );
    assert!(matches!(
        Source::open(&dir.path().join("voter-0"), one, budget()),
        Err(Error::Busy)
    ));
    let data = reopened.reader.path(&left.proof.references()[1].key);
    fs::remove_file(data).unwrap();
    assert!(matches!(
        reopened.confirm(p, LocalMachine),
        Err(Error::Window(_))
    ));
}

#[test]
fn a_visible_name_without_successful_directory_sync_is_never_a_durability_receipt() {
    let dir = tempdir().unwrap();
    let mut store = source(dir.path(), 0);
    let mut local = source::Local::limited(&mut store, budget()).unwrap();
    let flush = |_: &Path| Err(io::Error::other("directory sync failed"));
    let uncertain = |root: &Path, path: &Path, body: &[u8]| {
        source::publish(root, path, body)?;
        Err(io::Error::other("durability uncertain after link"))
    };
    assert_eq!(
        local.put("pending", IMAGE, flush, uncertain),
        Err(Fault::Unavailable)
    );
    assert_eq!(
        local.put("pending", IMAGE, flush, source::publish),
        Err(Fault::Unavailable)
    );
    assert_eq!(
        local.create_if_absent("pending", IMAGE),
        Ok(Creation::Exists)
    );
    assert_eq!(
        store.occupancy(),
        Occupancy {
            files: 1,
            bytes: IMAGE.len() as u64
        }
    );
    assert_eq!(
        store.reader.get_exact("pending", IMAGE.len()),
        Ok(IMAGE.to_vec())
    );
}

fn linked(previous: Pair) -> Batch {
    let mut seq = Batch::after(previous.plan.window.tip());
    seq.plan = seq.plan.after(previous).unwrap();
    seq
}
fn isolate(_: Plan) -> Result<LocalMachine> {
    Ok(LocalMachine)
}

#[test]
fn chained_sources_require_the_exact_verified_parent_and_both_original_holders() {
    let dir = tempdir().unwrap();
    let (mut a, mut b, mut c) = (
        source(dir.path(), 0),
        source(dir.path(), 1),
        source(dir.path(), 2),
    );
    let full = Batch::after(first());
    let x = full.retain(&mut a).unwrap();
    let first = Pair::new(&x, &full.retain(&mut b).unwrap()).unwrap();
    let other = Pair::new(&x, &full.retain(&mut c).unwrap()).unwrap();
    assert_eq!(first.commitment, other.commitment);
    assert_ne!(first.digest(), other.digest());
    let batch = linked(first);
    assert_eq!(full.plan.after(first), Err(Error::Dependency));
    assert_eq!(batch.plan.after(first), Err(Error::Dependency));
    assert_eq!(batch.plan.depth(), 1);
    assert_eq!(batch.plan.window.predecessor(), Some(first.digest()));
    assert_eq!(batch.retain(&mut c).unwrap_err(), Error::Identity);
    assert_eq!(c.resume(&[first], isolate).unwrap_err(), Error::Identity);
    let left = batch.retain(&mut a).unwrap();
    let right = batch.retain(&mut b).unwrap();
    let second = Pair::new(&left, &right).unwrap();
    assert_eq!(left.verified().references().len(), 2);
    assert!(second.follows(first));
    assert!(!second.follows(other));
    let mut unseen = Bucket::default();
    assert!(matches!(
        recover_chain(&[other, second], &mut unseen, isolate),
        Err(Error::Dependency)
    ));
    assert_eq!(unseen.reads, 0);
    assert_eq!(
        Pair::decode(second.plan, &second.encode(), second.digest()),
        Ok(second)
    );
    let wrong = linked(other);
    assert_eq!(
        Pair::decode(wrong.plan, &second.encode(), second.digest()),
        Err(Error::Corrupt)
    );
    assert_eq!(
        Holder::authenticated(members()[2], batch.plan, &left.attest()),
        Err(Error::Identity)
    );
    let mut forged = second.encode();
    forged[9] = 3;
    assert_eq!(
        Pair::decode(batch.plan, &forged, binding(batch.plan, &forged)),
        Err(Error::Identity)
    );
    assert_eq!(left.cost().gets, 7);
    assert_eq!(left.cost().puts, 2);
    assert_eq!(
        left.cost().requested,
        x.cost().submitted + 2 * left.cost().submitted
    );
    assert_eq!(left.cost().submitted, 21 + 77 + 36);
    assert_eq!(a.occupancy().files, 5);
    assert_eq!(batch.retain(&mut a).unwrap().cost().created, 0);
    assert_eq!(a.occupancy().files, 5);
    assert_eq!(
        a.confirm(second, LocalMachine).unwrap_err(),
        Error::Dependency
    );
    let current = a.occupancy();
    drop(a);
    let mut a = Source::open(&dir.path().join("voter-0"), members()[0], budget()).unwrap();
    let third = linked(second);
    assert_eq!(third.retain(&mut a).unwrap_err(), Error::Dependency);
    assert_eq!(a.resume(&[second], isolate).unwrap_err(), Error::Dependency);
    a.resume(&[first], isolate).unwrap();
    assert_eq!(third.retain(&mut a).unwrap_err(), Error::Dependency);
    let restored = a.resume(&[first, second], isolate).unwrap();
    assert_eq!(restored.attest(), left.attest());
    assert_eq!(restored.cost().gets, 5);
    assert_eq!(restored.cost().puts, 0);
    assert_eq!(current, a.occupancy());
    let key = x.verified().references()[0].key.clone();
    let page = a.reader.path(&key);
    let original = fs::read(&page).unwrap();
    fs::write(&page, vec![0; original.len()]).unwrap();
    assert_eq!(third.retain(&mut a).unwrap_err(), Error::Corrupt);
    assert_eq!(current, a.occupancy());
    assert!(matches!(
        a.resume(&[first, second], isolate),
        Err(Error::Window(_))
    ));
    fs::write(&page, &original).unwrap();
    assert_eq!(third.retain(&mut a).unwrap_err(), Error::Dependency);
    a.resume(&[first, second], isolate).unwrap();
    let complete = third.pair(&mut a, &mut b);
    let chain = [first, second, complete];
    assert_eq!(
        b.resume(&chain, isolate).unwrap().proof.commitment(),
        complete.commitment
    );
    let independent = Batch::after(complete.plan.window.tip()).pair(&mut a, &mut c);
    assert_eq!(independent.plan.depth(), 0);
    assert!(independent.follows(complete));
    // A fresh, independently pinned root has its own finite inventory.
    // Losing an older manifest cannot extend or substitute for this root.
    fs::remove_file(&page).unwrap();
    let following = linked(independent);
    let private = following.retain(&mut a).unwrap();
    assert_eq!(private.cost().gets, 7);
    assert!(matches!(a.resume(&chain, isolate), Err(Error::Window(_))));
    assert_eq!(
        a.resume(&[independent], isolate)
            .unwrap()
            .proof
            .commitment(),
        independent.commitment
    );
}

#[test]
fn stale_or_incomplete_authority_never_chooses_which_data_to_fetch() {
    let dir = tempdir().unwrap();
    let (mut a, mut b) = (source(dir.path(), 0), source(dir.path(), 1));
    let first = Batch::after(first()).pair(&mut a, &mut b);
    let next = linked(first).pair(&mut a, &mut b);
    let end = linked(next).pair(&mut a, &mut b);
    let whole = Batch::after(end.plan.window.tip()).pair(&mut a, &mut b);
    let mut backend = Bucket::default();
    for chain in [
        vec![],
        vec![next],
        vec![first, first],
        vec![first, end],
        vec![first, next, end, whole],
        vec![first; MAX_WINDOWS + 1],
    ] {
        assert!(matches!(
            recover_chain(&chain, &mut backend, isolate),
            Err(Error::Dependency)
        ));
    }
    assert_eq!(backend.reads, 0);
    let permit = transfer::Permit::default();
    let mut cache = transfer::Cache::default();
    assert!(matches!(
        transfer::open(&mut backend, &permit, &[], &mut cache),
        Err(Error::Dependency)
    ));
    assert!(matches!(
        transfer::upload(&mut backend, &permit, next, &mut a.reader, &mut cache),
        Err(Error::Dependency)
    ));
    assert_eq!(
        segment::Inventory::default().audit(next.plan, &mut a.reader),
        Err(ahadb_archive::Error::Source)
    );
    let pair = Position {
        index: number(44),
        pair: next,
    };
    for start in [
        Start::Bootstrap(&next.plan),
        Start::Resume(&pair),
        Start::Chain(&pair, &[]),
        Start::Chain(&pair, &[first]),
    ] {
        assert!(matches!(
            Agent::start(start, backend.clone()),
            Err(Error::Dependency)
        ));
    }
    assert!(matches!(
        recover_chain(&[first], &mut a.reader, |_| Err::<LocalMachine, _>(
            Error::Revoked
        )),
        Err(Error::Revoked)
    ));
    assert!(matches!(
        recover_chain(&[first, next], &mut a.reader, |p| if p.depth() == 1 {
            Err(Error::Revoked)
        } else {
            Ok(LocalMachine)
        }),
        Err(Error::Revoked)
    ));
    transfer::upload(&mut backend, &permit, first, &mut a.reader, &mut cache).unwrap();
    // The warm predecessor has valid data but names a different cut.
    let calls = backend.calls.lock().unwrap().len();
    assert!(matches!(
        transfer::upload(&mut backend, &permit, end, &mut a.reader, &mut cache),
        Err(Error::Dependency)
    ));
    assert_eq!(backend.calls.lock().unwrap().len(), calls);
    let chain = [first, next, end];
    let recovered = recover_chain(&chain, &mut a.reader, isolate).unwrap();
    assert_eq!(recovered.state, IMAGE);
    assert_eq!(recovered.proof.encode(), end.marker);
    let page = a.reader.path(&recovered.proof.references()[0].key);
    fs::remove_file(&page).unwrap();
    assert!(matches!(
        recover_chain(&chain, &mut a.reader, isolate),
        Err(Error::Window(_))
    ));
}

#[test]
fn a_warm_verified_seam_cannot_hide_lost_or_corrupt_local_or_remote_ancestors() {
    let dir = tempdir().unwrap();
    let (mut a, mut b) = (source(dir.path(), 0), source(dir.path(), 1));
    let first = Batch::after(first()).pair(&mut a, &mut b);
    let second = linked(first).pair(&mut a, &mut b);
    let third = linked(second).pair(&mut a, &mut b);
    let backend = Bucket::default();
    let mut agent = Agent::start(Start::Bootstrap(&first.plan), backend.clone()).unwrap();
    agent.try_offer(first, &a).unwrap();
    let initial = wait(&mut agent).unwrap();
    let key = initial.proof.references()[1].key.clone();
    let at = agent
        .acknowledge(Installation {
            decision: initial.proposal.unwrap(),
            index: number(4),
        })
        .unwrap();
    let mut third_source = source(dir.path(), 2);
    let alternative = Pair::new(
        &a.resume(&[first], isolate).unwrap(),
        &Batch::after(first.plan.window.base())
            .retain(&mut third_source)
            .unwrap(),
    )
    .unwrap();
    let splice = linked(alternative).pair(&mut a, &mut third_source);
    assert_eq!(splice.plan.window.base(), first.plan.window.tip());
    assert_eq!(agent.try_offer(splice, &a), Err(Error::Order));
    assert_eq!(agent.position(), Some(at));
    fs::remove_file(a.reader.path(&key)).unwrap();
    agent.try_offer(second, &a).unwrap();
    assert_eq!(wait(&mut agent).unwrap_err(), Error::Source);
    let original = backend.objects.lock().unwrap().remove(&key).unwrap();
    let mut bad = original.clone();
    bad[0] ^= 1;
    agent.try_offer(second, &b).unwrap();
    assert_eq!(
        wait(&mut agent).unwrap_err(),
        Error::Object(ahadb_archive::Error::Storage(Fault::Missing))
    );
    backend.objects.lock().unwrap().insert(key.clone(), bad);
    agent.try_offer(second, &b).unwrap();
    assert_eq!(
        wait(&mut agent).unwrap_err(),
        Error::Object(ahadb_archive::Error::Corrupt)
    );
    assert_eq!(agent.position(), Some(at));
    assert_eq!(backend.calls.lock().unwrap().len(), 3);
    backend
        .objects
        .lock()
        .unwrap()
        .insert(key.clone(), original);
    agent.try_offer(second, &b).unwrap();
    let done = wait(&mut agent).unwrap();
    assert_eq!(done.remote.puts, 2);
    assert_eq!(done.remote.gets, 7);
    assert_eq!(done.local.gets, 7);
    assert_eq!(done.proof.encode(), second.marker);
    let at = agent
        .acknowledge(Installation {
            decision: done.proposal.unwrap(),
            index: number(5),
        })
        .unwrap();
    agent.retire().join().unwrap();
    let chain = [first, second];
    let mut resumed = Agent::start(Start::Chain(&at, &chain), backend.clone()).unwrap();
    let ready = wait(&mut resumed).unwrap();
    assert_eq!(ready.remote.gets, 5);
    assert_eq!(ready.remote.puts, 0);
    assert_eq!(ready.proposal, None);
    assert_eq!(resumed.position(), Some(at));
    resumed.try_offer(third, &b).unwrap();
    let installed = wait(&mut resumed).unwrap();
    assert_eq!(installed.remote.gets, 9);
    assert_eq!(installed.remote.puts, 2);
    assert_eq!(installed.proposal, Some(decision(Some(at), third)));
    resumed.retire().join().unwrap();
    backend.objects.lock().unwrap().remove(&key);
    let mut broken = Agent::start(Start::Chain(&at, &chain), backend).unwrap();
    assert!(matches!(wait(&mut broken), Err(Error::Window(_))));
    assert_eq!(broken.position(), None);
    assert_eq!(broken.try_offer(third, &b), Err(Error::Offline));
    broken.retire().join().unwrap();
}

#[test]
fn cumulative_grant_protects_future_file_and_byte_credit_even_after_an_orphaned_attempt() {
    let dir = tempdir().unwrap();
    let seq = Batch::after(first());
    let member = members()[0];
    let run = |store: &mut Source, grant| {
        store.retain_within(seq.plan, IMAGE, &seq.tail, LocalMachine, grant)
    };
    let mut completed = source(dir.path(), 0);
    let full = seq.retain(&mut completed).unwrap().cost();
    let exact = Budget {
        files: full.puts,
        bytes: full.created,
    };
    assert_eq!(run(&mut completed, exact).unwrap().cost().created, 0);
    for smaller in [
        Budget {
            files: exact.files - 1,
            ..exact
        },
        Budget {
            bytes: exact.bytes - 1,
            ..exact
        },
    ] {
        assert!(matches!(run(&mut completed, smaller), Err(Error::Capacity)));
    }
    for (i, grant) in [
        Budget {
            files: 1,
            ..budget()
        },
        Budget {
            bytes: IMAGE.len() as u64,
            ..budget()
        },
    ]
    .into_iter()
    .enumerate()
    {
        let root = dir.path().join(format!("partial-{i}"));
        let mut store = Source::create(&root, member, budget()).unwrap();
        assert!(run(&mut store, grant).is_err());
        let first = Occupancy {
            files: 1,
            bytes: IMAGE.len() as u64,
        };
        assert_eq!(store.occupancy(), first);
        assert!(run(&mut store, grant).is_err());
        assert_eq!(store.occupancy(), first);
        drop(store);
        source::publish(&root, &root.join("interrupted"), &[42; 17]).unwrap();
        let mut resumed = Source::open(&root, member, budget()).unwrap();
        assert!(matches!(run(&mut resumed, grant), Err(Error::Capacity)));
        let consumed = resumed.occupancy();
        assert_eq!(
            consumed,
            Occupancy {
                files: 2,
                bytes: first.bytes + 17
            }
        );
        let just_used = Budget {
            files: consumed.files,
            bytes: consumed.bytes,
        };
        assert!(run(&mut resumed, just_used).is_err());
        assert_eq!(resumed.occupancy(), consumed);
        assert_eq!(source::inventory(&root, budget()).unwrap(), consumed);
        // A separate, larger authorization can reuse the already synced
        // payload. Neither the failed attempts nor the orphan are refunded.
        let approved = Budget {
            files: exact.files + 1,
            bytes: exact.bytes + 17,
        };
        let retry = run(&mut resumed, approved).unwrap().cost();
        assert_eq!(retry.reused, first.bytes);
        assert_eq!(retry.created + first.bytes, full.created);
        assert_eq!(
            resumed.occupancy(),
            Occupancy {
                files: approved.files,
                bytes: approved.bytes
            }
        );
        assert_eq!(run(&mut resumed, approved).unwrap().cost().created, 0);
        assert_eq!(fs::read(root.join("interrupted")).unwrap(), vec![42; 17]);
        drop(resumed);
        let tiny = dir.path().join(format!("tiny-{i}"));
        let mut limited = Source::create(&tiny, member, grant).unwrap();
        assert!(run(&mut limited, budget()).is_err());
        assert_eq!(limited.occupancy(), first);
    }
}
