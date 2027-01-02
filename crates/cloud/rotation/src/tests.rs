#![cfg(test)]

use super::*;
use sha2::{Digest as _, Sha256};
use std::{
    collections::{BTreeMap, VecDeque},
    fs, io,
    os::unix::fs::symlink,
    sync::Mutex,
    time::{Duration, Instant},
};
use tempfile::{TempDir, tempdir};

fn id(n: u128) -> Id {
    Id::new(n).unwrap()
}
fn member(n: u64) -> Identity {
    Identity {
        deployment: id(77),
        node: id(n.into()),
        volume_incarnation: id(100 + n as u128),
    }
}
fn roster() -> [Identity; 3] {
    [1, 2, 3].map(member)
}
fn seed() -> Seed {
    seeded(16)
}
fn seeded(tasks: u16) -> Seed {
    Seed::new(
        tx::Authority {
            scope: tx::Scope {
                deployment: id(77),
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
            policy_epoch: 1,
            acl_version: 1,
            schema_version: 1,
        },
        BTreeMap::from([(id(91), 7)]),
        tx::Limits {
            max_members: 16u32.try_into().unwrap(),
            max_entries: 128u32.try_into().unwrap(),
            max_cancellations: 4u32.try_into().unwrap(),
            max_batch_bytes: 128 * 1024,
            max_retained_bytes: 1024 * 1024,
        },
        tasks,
    )
    .unwrap()
}
fn boot(s: &Seed, n: u64, launch: u128, open: Open) -> Boot {
    Boot {
        identity: member(n),
        boot: id(launch),
        seed: s.clone(),
        expected: s.digest(),
        open,
    }
}
fn profile(s: &Seed) -> Profile {
    Profile::new(roster(), member(1), s.group(), s.digest()).unwrap()
}
fn vote(s: &Seed, n: u64, index: u64) -> Proof {
    let identity = member(n);
    Proof::authenticated(
        identity,
        raft::Statement {
            identity,
            group: s.group(),
            index,
            term: 1,
            digest: [21; 32],
            state: [19; 32],
        },
    )
    .unwrap()
}
fn pair(s: &Seed, index: u64) -> Certificate {
    Certificate::new(roster(), &[vote(s, 2, index), vote(s, 1, index)]).unwrap()
}

#[derive(Default, Clone)]
struct Memory(Arc<Mutex<Snapshot>>);
#[derive(Default)]
struct Snapshot {
    head: Option<Seal>,
    read_only: bool,
    offline: bool,
    refuse_rejoin_completion: bool,
}
impl Authority for Memory {
    fn load(&mut self) -> Result<Option<Seal>> {
        let state = self.0.lock().unwrap();
        if state.offline {
            return Err(Error::Stopped);
        }
        Ok(state.head)
    }
    fn compare_exchange(&mut self, prior: Option<&Seal>, next: &Seal) -> Result<()> {
        let mut state = self.0.lock().unwrap();
        if state.read_only
            || state.head.as_ref() != prior
            || (state.refuse_rejoin_completion && prior.is_some_and(|seal| seal[201] & 0x80 != 0))
        {
            return Err(Error::Invalid);
        }
        state.head = Some(*next);
        Ok(())
    }
}
fn local(root: &Path) -> Workspace {
    Workspace::local(root.join("authority"), roster())
}
fn external(store: &Memory) -> Workspace {
    Workspace::external(roster(), Box::new(store.clone()))
}
fn wake() -> Arc<Notify> {
    Arc::default()
}

#[test]
fn independent_record_binds_scope_signers_format_cut_order_and_checksum() {
    let s = seed();
    let p = profile(&s);
    for bad in 0..3 {
        let mut all = roster();
        match bad {
            0 => all[0].deployment = id(2),
            1 => all.swap(0, 1),
            _ => all[0].volume_incarnation = id(42),
        }
        assert!(Profile::new(all, member(1), s.group(), s.digest()).is_err());
    }
    let tip = Progress {
        term: 2,
        vote: 3,
        last_term: 1,
        commit: WINDOW + 1,
        last_index: WINDOW + 2,
        digest: [77; 32],
    };
    let full = Record {
        revision: 88,
        tip,
        active: Some(pair(&s, 1)),
        next: Some(pair(&s, WINDOW + 1)),
    };
    let raw = full.encode(p);
    assert_eq!(Record::decode(p, &raw).unwrap(), full);
    let other = Profile::new(roster(), member(1), s.group(), [77; 32]).unwrap();
    assert!(Record::decode(other, &raw).is_err());
    for i in 0..raw.len() {
        let mut changed = raw;
        changed[i] ^= 1;
        assert!(Record::decode(p, &changed).is_err());
    }
    for (offset, value) in [
        (120, 8),
        (120, 6),
        (120, 1),
        (128, 0),
        (128, 2),
        (209, 1),
        (201, 6),
    ] {
        let mut modified = raw;
        modified[offset] = value;
        let checksum = Sha256::digest(&modified[..282]);
        modified[282..].copy_from_slice(&checksum);
        assert!(Record::decode(p, &modified).is_err());
    }
    let mut future = full;
    future.tip.commit = 1;
    assert!(Record::decode(p, &future.encode(p)).is_err());
    let mut exhausted = Record {
        revision: u64::MAX,
        ..full
    };
    assert!(exhausted.publish(p, &mut Memory::default(), full).is_err());
}

#[test]
fn independent_local_store_excludes_competing_writers_unknown_layouts_links_and_overlap() {
    use local::Store;
    let tmp = tempdir().unwrap();
    let data = tmp.path().join("db");
    fs::create_dir(&data).unwrap();
    let root = tmp.path().join("vault");
    let mut a = Store::open(root.clone(), &data, true).unwrap();
    assert!(a.load().unwrap().is_none());
    assert!(Store::open(root.clone(), &data, false).is_err());
    assert!(Store::open(root.clone(), &data, true).is_err());
    let key = [4; 314];
    assert!(a.compare_exchange(Some(&key), &key).is_err());
    a.compare_exchange(None, &key).unwrap();
    assert_eq!(a.load().unwrap(), Some(key));
    assert!(a.compare_exchange(None, &key).is_err());
    for bad in [
        data.clone(),
        data.join("inner"),
        tmp.path().to_path_buf(),
        PathBuf::from("relative"),
        PathBuf::from("/"),
        tmp.path().join("gone/child"),
    ] {
        assert!(Store::open(bad, &data, false).is_err());
    }
    assert!(Store::open(root.clone(), Path::new("bad"), false).is_err());
    assert!(Store::open(tmp.path().join("gone"), &data, false).is_err());
    let alias = tmp.path().join("alias");
    symlink(&root, &alias).unwrap();
    assert!(Store::open(alias.join("."), &data, false).is_err());
    let head = root.join("progress");
    let hidden = root.join("unexpected");
    fs::write(&hidden, b"ignored?").unwrap();
    assert!(a.load().is_err());
    fs::remove_file(&hidden).unwrap();
    fs::write(&head, b"short").unwrap();
    assert!(a.load().is_err());
    fs::write(&head, key).unwrap();
    fs::hard_link(&head, &hidden).unwrap();
    let copy = tmp.path().join("other-copy");
    fs::rename(&hidden, &copy).unwrap();
    assert!(a.load().is_err());
    fs::remove_file(&head).unwrap();
    symlink(&copy, &head).unwrap();
    assert!(a.load().is_err());
    fs::remove_file(&head).unwrap();
    fs::write(&hidden, key).unwrap();
    assert!(a.load().is_err());
    assert!(a.replace(None, &key, &mut |_| Ok(())).is_err());
    fs::remove_file(&hidden).unwrap();
    fs::rename(&root, tmp.path().join("moved")).unwrap();
    assert!(a.load().is_err());
    fs::create_dir(&root).unwrap();
    fs::write(&head, key).unwrap();
    assert!(a.load().is_err());
}

#[test]
fn both_authority_syncs_and_readback_are_mandatory() {
    for fault in 0..4 {
        let t = tempdir().unwrap();
        let root = t.path().join("vault");
        let store = local::Store::open(root.clone(), &t.path().join("log"), true).unwrap();
        let mut n = 0;
        let mut sync = |f: &fs::File| {
            n += 1;
            if fault == n {
                return Err(io::Error::other("sync"));
            }
            f.sync_all()?;
            if n == 2 {
                match fault {
                    0 => fs::write(root.join("progress"), [91; 314])?,
                    3 => fs::write(root.join("progress"), b"torn")?,
                    _ => (),
                }
            }
            Ok(())
        };
        assert!(store.replace(None, &[0; 314], &mut sync).is_err());
    }
}

type Unit = (Node, Rotation);
struct Setup {
    root: TempDir,
    seed: Seed,
    a: Unit,
    b: Unit,
}
fn advance(unit: &mut Unit) {
    unit.1.observe(unit.0.status().unwrap().progress).unwrap();
}
fn poll_one(unit: &mut Unit) -> Proof {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        assert!(Instant::now() < deadline);
        if let Some(p) = unit.1.poll(&mut unit.0, false).unwrap()[1] {
            return p;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
}
impl Setup {
    fn new() -> Self {
        Self::installed(None)
    }

    fn installed(timeout: Option<NonZeroU32>) -> Self {
        let root = tempdir().unwrap();
        let seed = seed();
        let mut workspace = local(root.path());
        if let Some(limit) = timeout {
            workspace = workspace.with_preparation(limit);
        }
        let a = workspace
            .open(
                &root.path().join("one"),
                boot(&seed, 1, 11, Open::Create),
                wake(),
            )
            .unwrap();
        let b = external(&Memory::default())
            .open(
                &root.path().join("two"),
                boot(&seed, 2, 12, Open::Create),
                wake(),
            )
            .unwrap();
        let mut x = Self { root, seed, a, b };
        let out = x.a.0.campaign().unwrap();
        x.deliver(out);
        let out = x.a.0.tick().unwrap();
        x.deliver(out);
        assert_eq!(x.a.1.record.tip.commit, 1);
        assert_eq!(x.b.1.record.tip.commit, 1);
        x
    }

    fn deliver(&mut self, out: tx::Output) {
        advance(&mut self.a);
        let mut queue = VecDeque::from(out.packets);
        let mut steps = 0;
        while let Some(e) = queue.pop_front() {
            steps += 1;
            assert!(steps < 100);
            let from = e.packet.message.from;
            let unit = match e.packet.message.to {
                1 => &mut self.a,
                2 => &mut self.b,
                _ => continue,
            };
            let result = unit.0.receive(from, e).unwrap();
            advance(unit);
            queue.extend(result.packets);
        }
    }

    fn certify(&mut self) -> Certificate {
        let p = poll_one(&mut self.a);
        let q = poll_one(&mut self.b);
        self.a.1.receive(q).unwrap();
        self.b.1.receive(p).unwrap();
        Certificate::new(roster(), &[p, q]).unwrap()
    }
}

#[test]
fn original_mode_requires_matching_independent_record_without_adopting_ahead_disk() {
    let tmp = tempdir().unwrap();
    let s = seed();
    let path = tmp.path().join("one");
    let store = Memory::default();
    let open = |mode| external(&store).open(&path, boot(&s, 1, 10, mode), wake());
    assert!(open(Open::Fenced).is_err());
    store.0.lock().unwrap().offline = true;
    assert!(open(Open::Create).is_err());
    store.0.lock().unwrap().offline = false;
    let mut bad = boot(&s, 1, 10, Open::Create);
    bad.expected = [44; 32];
    assert!(external(&store).open(&path, bad, wake()).is_err());
    assert!(
        Workspace::external([member(1); 3], Box::new(store.clone()))
            .open(&path, boot(&s, 1, 10, Open::Create), wake())
            .is_err()
    );
    assert!(
        Workspace::local(path.clone(), roster())
            .open(&path, boot(&s, 1, 10, Open::Create), wake())
            .is_err()
    );
    let (node, mut rotation) = open(Open::Create).unwrap();
    let empty = node.status().unwrap().progress;
    assert_eq!(rotation.local(), member(1));
    assert_eq!(rotation.members(), roster());
    assert_eq!(rotation.seed(), s.digest());
    assert_eq!(rotation.current(), None);
    rotation.observe(empty).unwrap();
    let mut other = empty;
    other.term += 1;
    store.0.lock().unwrap().read_only = true;
    assert!(rotation.observe(other).is_err());
    drop((node, rotation));
    store.0.lock().unwrap().read_only = false;
    assert!(open(Open::Create).is_err());
    assert!(open(Open::Exact(other)).is_err());
    drop(open(Open::Fenced).unwrap());
    drop(open(Open::Exact(empty)).unwrap());
    store.0.lock().unwrap().head = Some([0; 314]);
    assert!(open(Open::Fenced).is_err());
    store.0.lock().unwrap().head = None;
    store.0.lock().unwrap().read_only = true;
    assert!(
        external(&store)
            .open(
                &tmp.path().join("fresh"),
                boot(&s, 1, 13, Open::Create),
                wake()
            )
            .is_err()
    );

    let mut cluster = Setup::new();
    let old = cluster.a.1.record.tip;
    let out = cluster
        .a
        .0
        .cancel(
            tx::Authority {
                scope: tx::Scope {
                    deployment: id(77),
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
                policy_epoch: 1,
                acl_version: 1,
                schema_version: 1,
            },
            id(91),
            tx::Claim {
                task: 1,
                expected: 0,
                operation: id(910),
            }
            .bind(tx::Key {
                subject: id(91),
                epoch: 7,
                request: id(9),
            })
            .request,
        )
        .unwrap();
    assert!(out.admission.is_some());
    assert_ne!(cluster.a.0.status().unwrap().progress, old);
    drop(cluster.a);
    let root = cluster.root.path();
    assert!(
        local(root)
            .open(
                &root.join("one"),
                boot(&cluster.seed, 1, 13, Open::Fenced),
                wake()
            )
            .is_err()
    );
}

fn pending(a: &mut Unit, votes: Certificate) {
    let intent = Record {
        next: Some(votes),
        ..a.1.record
    };
    a.1.record
        .publish(a.1.profile, &mut *a.1.authority, intent)
        .unwrap();
}

fn failed_authority(r: &mut Rotation) {
    let store = Memory::default();
    *store.0.lock().unwrap() = Snapshot {
        head: Some(r.record.encode(r.profile)),
        read_only: true,
        ..Snapshot::default()
    };
    r.authority = Box::new(store);
}

#[test]
fn installed_votes_retry_lost_proofs_without_interrupting_a_read() {
    let mut c = Setup::new();
    let votes = c.certify();
    let [p, q, _] = votes.proofs();
    assert!(c.a.1.receive(p.unwrap()).is_err());
    c.a.1.receive(q.unwrap()).unwrap();
    let out = c.a.0.read(tx::Query::Inspect).unwrap();
    assert!(out.read.is_some());
    assert_eq!(c.a.1.poll(&mut c.a.0, false).unwrap(), [None; 2]);
    assert_eq!(c.a.1.record.next, Some(votes));
    c.a.1.receive(q.unwrap()).unwrap();
    assert_eq!(c.a.0.floor().unwrap(), 0);
    c.deliver(out);
    for (unit, proof) in [(&mut c.a, p), (&mut c.b, q)] {
        let tip = unit.1.record.tip;
        assert_eq!(unit.1.poll(&mut unit.0, false).unwrap(), [proof, None]);
        assert_eq!(unit.1.current(), Some(votes));
        assert_eq!(unit.1.record.tip, tip);
        assert_eq!(unit.1.record.next, None);
        assert_eq!(unit.0.floor().unwrap(), 1);
        for _ in 0..4 {
            assert_eq!(unit.1.poll(&mut unit.0, true).unwrap(), [None; 2]);
        }
        assert_eq!(unit.1.poll(&mut unit.0, true).unwrap(), [proof, None]);
    }
    let tip = c.a.1.record.tip;
    drop(c.a);
    let root = c.root.path();
    for (i, mode) in [Open::Exact(tip), Open::Fenced].into_iter().enumerate() {
        let (mut node, mut r) = local(root)
            .open(
                &root.join("one"),
                boot(&c.seed, 1, 30 + i as u128, mode),
                wake(),
            )
            .unwrap();
        assert_eq!(r.current(), Some(votes));
        assert_eq!(node.floor().unwrap(), 1);
        assert_eq!(node.status().unwrap().progress, tip);
        assert_eq!(r.poll(&mut node, true).unwrap(), [None; 2]);
    }
}

#[test]
fn durable_intent_recovers_the_old_and_new_side_and_never_trusts_unknown_state() {
    for committed in [true, false] {
        let mut c = Setup::new();
        let votes = c.certify();
        pending(&mut c.a, votes);
        if committed {
            c.a.0.compact_certified(&votes).unwrap();
        }
        let tip = c.a.1.record.tip;
        let raw = c.a.1.record.encode(c.a.1.profile);
        drop(c.a);
        let root = c.root.path();
        let db = root.join("one");
        if committed {
            let broken = Memory::default();
            *broken.0.lock().unwrap() = Snapshot {
                head: Some(raw),
                read_only: true,
                ..Snapshot::default()
            };
            assert!(
                external(&broken)
                    .open(&db, boot(&c.seed, 1, 31, Open::Fenced), wake())
                    .is_err()
            );
        }
        let (mut node, mut r) = local(root)
            .open(&db, boot(&c.seed, 1, 32, Open::Fenced), wake())
            .unwrap();
        assert_eq!(node.floor().unwrap(), u64::from(committed));
        let deadline = Instant::now() + Duration::from_secs(10);
        while r.current().is_none() {
            assert!(Instant::now() < deadline);
            r.poll(&mut node, false).unwrap();
            std::thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(node.floor().unwrap(), 1);
        assert_eq!(r.current(), Some(votes));
        assert_eq!(r.record.next, None);
        assert_eq!(r.record.tip, tip);
        let record = r.record;
        drop((node, r));
        let store = Memory::default();
        let altered = Record {
            active: Some(pair(&c.seed, 1)),
            ..record
        };
        store.0.lock().unwrap().head = Some(altered.encode(profile(&c.seed)));
        assert!(
            external(&store)
                .open(&db, boot(&c.seed, 1, 33, Open::Fenced), wake())
                .is_err()
        );
    }
}

#[test]
fn wrong_source_forged_quorum_and_torn_publication_are_terminal() {
    let mut c = Setup::new();
    let a = &mut c.a;
    let real = poll_one(a);
    assert!(a.1.receive(real).is_err());
    let wrong = vote(&c.seed, 2, 1).statement();
    let mut bad = wrong;
    bad.group.group = id(8);
    assert!(
        a.1.receive(Proof::authenticated(bad.identity, bad).unwrap())
            .is_err()
    );
    bad = wrong;
    bad.identity.volume_incarnation = id(502);
    assert!(
        a.1.receive(Proof::authenticated(bad.identity, bad).unwrap())
            .is_err()
    );
    for ahead in [2, 113] {
        a.1.receive(vote(&c.seed, 2, ahead)).unwrap();
        assert_eq!(a.1.proofs, [Some(real), None, None]);
    }
    a.1.receive(vote(&c.seed, 2, 1)).unwrap();
    let b = poll_one(&mut c.b);
    assert!(a.1.receive(b).is_err());
    a.1.receive(
        Proof::authenticated(
            member(3),
            raft::Statement {
                identity: member(3),
                ..real.statement()
            },
        )
        .unwrap(),
    )
    .unwrap();
    assert!(a.1.poll(&mut a.0, false).is_err());
    assert_eq!(a.1.record.next, None);
    let mut concurrent = Setup::new();
    let votes = concurrent.certify();
    pending(&mut concurrent.a, votes);
    assert!(
        concurrent
            .a
            .1
            .receive(vote(&concurrent.seed, 3, 1))
            .is_err()
    );
    for fault in 0..3 {
        let mut c = Setup::new();
        let votes = c.certify();
        let a = &mut c.a;
        match fault {
            0 => failed_authority(&mut a.1),
            1 => {
                pending(a, votes);
                failed_authority(&mut a.1);
            }
            _ => pending(a, pair(&c.seed, 1)),
        }
        assert!(a.1.poll(&mut a.0, false).is_err());
        assert_eq!(a.0.floor().unwrap(), u64::from(fault == 1));
        assert_eq!(a.1.current(), None);
    }
}

fn result(worker: &worker::Worker) -> Result<Finished> {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        assert!(Instant::now() < deadline);
        if let Some(r) = worker.poll()? {
            return Ok(r);
        }
        std::thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn bounded_worker_failures_never_sign_partial_or_out_of_sequence_images() {
    let mut c = Setup::new();
    let a = &mut c.a;
    let broken = worker::Worker::start(c.seed.clone(), [0; 32], None, wake()).unwrap();
    assert!(matches!(result(&broken), Err(Error::Transaction(_))));
    assert!(matches!(result(&broken), Err(Error::Stopped)));
    assert!(broken.submit(a.0.segment(1).unwrap()).is_err());
    let bad = worker::Worker::start(
        c.seed.clone(),
        c.seed.digest(),
        Some((pair(&c.seed, 1), vec![])),
        wake(),
    )
    .unwrap();
    assert!(matches!(result(&bad), Err(Error::Consensus(_))));
    let worker = &a.1.worker;
    worker.submit(a.0.segment(1).unwrap()).unwrap();
    assert!(result(worker).is_ok());
    worker.submit(a.0.segment(1).unwrap()).unwrap();
    assert!(matches!(result(worker), Err(Error::Consensus(_))));
    assert!(a.1.poll(&mut a.0, false).is_err());
    let prepared = c.b.0.segment(1).unwrap();
    c.b.1.worker.submit(prepared).unwrap();
    let Finished::Projected(p) = result(&c.b.1.worker).unwrap() else {
        panic!("wrong response")
    };
    assert!(a.0.stage(*p).is_err());
    c.b.1.record.tip.commit = 0;
    assert_eq!(c.b.1.poll(&mut c.b.0, false).unwrap(), [None; 2]);
    c.b.1.record.active = Some(pair(&c.seed, 1));
    c.b.1.record.tip.commit = 113;
    assert!(c.b.1.poll(&mut c.b.0, false).is_err());
    let mut c = Setup::new();
    let part = c.b.0.segment(1).unwrap();
    c.a.1.worker.submit(part).unwrap();
    c.a.1.busy = true;
    let limit = Instant::now() + Duration::from_secs(10);
    while c.a.1.poll(&mut c.a.0, false).is_ok() {
        assert!(Instant::now() < limit);
        std::thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(c.a.1.current(), None);
}

fn warming() -> Setup {
    Setup::installed(NonZeroU32::new(30_000))
}

fn wait_for_publish(a: &mut Unit) {
    let end = Instant::now() + Duration::from_secs(10);
    while a.1.current().is_none() {
        assert!(Instant::now() < end);
        a.1.poll(&mut a.0, false).unwrap();
        std::thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn accepting_a_prepared_image_waits_for_the_original_barrier_and_keeps_the_intent() {
    let mut c = warming();
    let cert = c.certify();
    let read = c.a.0.read(tx::Query::Inspect).unwrap();
    advance(&mut c.a);
    let a = &mut c.a;
    assert_eq!(a.1.poll(&mut a.0, false).unwrap(), [None; 2]);
    assert_eq!(a.1.intent(), Some(cert));
    assert!(!a.1.ready(&mut a.0).unwrap());
    let Finished::Prepared(t) = result(&a.1.worker).unwrap() else {
        panic!("expected a prepared volume")
    };
    a.1.preparation.as_mut().unwrap().accept(t).unwrap();
    assert_eq!(a.1.poll(&mut a.0, false).unwrap(), [None; 2]);
    assert_eq!(a.0.floor().unwrap(), 0);
    assert_eq!(a.1.record.next, Some(cert));
    c.deliver(read);
    wait_for_publish(&mut c.a);
    assert_eq!(c.a.1.current(), Some(cert));
    assert_eq!(c.a.1.record.next, None);
    assert_eq!(c.a.0.floor().unwrap(), 1);
}

#[test]
fn a_deadline_rejects_output_but_the_independent_record_allows_an_exact_reopen() {
    let mut c = Setup::installed(Some(NonZeroU32::MIN));
    let cert = c.certify();
    let a = &mut c.a;
    assert_eq!(a.1.poll(&mut a.0, false).unwrap(), [None; 2]);
    let tip = a.1.record.tip;
    std::thread::sleep(Duration::from_millis(5));
    assert!(matches!(a.1.poll(&mut a.0, false), Err(Error::Expired)));
    assert!(matches!(a.1.observe(tip), Err(Error::Expired)));
    let ticket = raft::Ticket {
        leader: member(2),
        target: member(1),
        group: c.seed.group(),
        boot: id(4),
        sequence: 1,
        term: 1,
        index: 1,
        cut_term: 1,
        digest: [0; 32],
        state: [0; 32],
        length: 1,
    };
    assert!(matches!(a.1.accepts(&a.0, ticket), Err(Error::Expired)));
    let incoming = Reentry::new().image();
    assert!(matches!(
        a.1.install(&mut a.0, incoming),
        Err(Error::Expired)
    ));
    assert_eq!(a.1.record.next, Some(cert));
    drop(c.a);
    let root = c.root.path();
    let mut recovered = local(root)
        .with_preparation(30_000.try_into().unwrap())
        .open(
            &root.join("one"),
            boot(&c.seed, 1, 90, Open::Exact(tip)),
            wake(),
        )
        .unwrap();
    assert_eq!(recovered.0.floor().unwrap(), 0);
    wait_for_publish(&mut recovered);
    assert_eq!(recovered.1.current(), Some(cert));
    assert_eq!(recovered.0.status().unwrap().progress, tip);
}

#[test]
fn unrecognised_permits_and_wrong_volume_do_not_complete_a_transition() {
    for case in 0..3 {
        let mut c = warming();
        let cert = c.certify();
        let a = &mut c.a;
        pending(a, cert);
        let job = a.0.prepare_certified(&cert).unwrap();
        if case == 2 {
            let p = a.1.preparation.as_mut().unwrap();
            assert!(matches!(
                p.accept(Box::new(job.run().unwrap())),
                Err(Error::Invalid)
            ));
            assert!(a.0.status().is_err());
            continue;
        }
        if case == 0 {
            a.1.preparation = None;
        }
        a.1.busy = true;
        a.1.proofs = [None; 3];
        a.1.worker.send(worker::Job::Prepare(job)).unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            assert!(Instant::now() < deadline);
            match a.1.poll(&mut a.0, false) {
                Ok(_) => std::thread::sleep(Duration::from_millis(1)),
                Err(Error::Invalid) => break,
                Err(other) => panic!("unexpected {other:?}"),
            }
        }
    }
    let mut c = warming();
    c.certify();
    let a = &mut c.a;
    a.1.poll(&mut a.0, false).unwrap();
    let Finished::Prepared(t) = result(&a.1.worker).unwrap() else {
        panic!("expected a prepared generation")
    };
    a.1.preparation.as_mut().unwrap().accept(t).unwrap();
    assert!(a.1.poll(&mut c.b.0, false).is_err());
    assert!(a.0.status().is_err());
    assert!(c.b.0.status().is_err());
}

#[test]
fn ordered_intent_precedes_reservation_and_job_delivery_failure_is_terminal() {
    let mut c = warming();
    c.certify();
    let a = &mut c.a;
    failed_authority(&mut a.1);
    assert!(a.1.poll(&mut a.0, false).is_err());
    assert!(
        c.root
            .path()
            .join("one/roll-0000000000000001")
            .symlink_metadata()
            .is_err()
    );
    let mut c = warming();
    c.certify();
    let a = &mut c.a;
    pending(a, pair(&c.seed, 1));
    assert!(a.1.poll(&mut a.0, false).is_err());
    let mut c = warming();
    let cert = c.certify();
    let b = worker::Worker::start(c.seed, [0; 32], None, wake()).unwrap();
    assert!(result(&b).is_err());
    assert!(matches!(result(&b), Err(Error::Stopped)));
    let a = &mut c.a;
    pending(a, cert);
    let p = a.1.preparation.as_mut().unwrap();
    assert!(matches!(
        p.advance(&mut a.0, &b, &cert),
        Err(Error::Stopped)
    ));
    assert!(a.0.status().is_err());
}

struct Reentry {
    c: Setup,
    third: Unit,
    store: Memory,
    votes: Certificate,
    sender: raft::Sender,
}

impl Reentry {
    fn new() -> Self {
        let mut c = Setup::new();
        let votes = c.certify();
        for u in [&mut c.a, &mut c.b] {
            u.1.poll(&mut u.0, false).unwrap();
            assert_eq!(u.0.floor().unwrap(), 1);
        }
        let store = Memory::default();
        let mut third = external(&store)
            .with_rejoin()
            .open(
                &c.root.path().join("third"),
                boot(&c.seed, 3, 13, Open::Create),
                wake(),
            )
            .unwrap();
        for _ in 0..20 {
            Self::round(&mut c, &mut third);
            if let Some(request) =
                c.a.0
                    .snapshot_requests()
                    .unwrap()
                    .into_iter()
                    .find(|r| r.target == 3)
            {
                let sender = c.a.0.open_snapshot(request, &votes).unwrap();
                assert!(third.1.accepts(&third.0, sender.ticket()).unwrap());
                return Self {
                    c,
                    third,
                    store,
                    votes,
                    sender,
                };
            }
        }
        panic!("leader did not offer an installed cut");
    }

    fn round(c: &mut Setup, third: &mut Unit) {
        let mut queue = VecDeque::from(c.a.0.tick().unwrap().packets);
        let mut count = 0;
        while let Some(e) = queue.pop_front() {
            count += 1;
            assert!(count < 100);
            let unit = &mut *match e.packet.message.to {
                1 => &mut c.a,
                2 => &mut c.b,
                3 => &mut *third,
                _ => unreachable!(),
            };
            queue.extend(unit.0.receive(e.packet.message.from, e).unwrap().packets);
            advance(unit);
        }
    }

    fn image(&self) -> raft::Downloaded {
        image(&self.sender, self.votes)
    }
}

fn image(sender: &raft::Sender, votes: Certificate) -> raft::Downloaded {
    let ticket = sender.ticket();
    let mut d = raft::Download::new(member(1), member(3), ticket, votes).unwrap();
    for fragment in sender.fragments() {
        d.push(member(1), fragment).unwrap()
    }
    d.finish().unwrap()
}

#[test]
fn follower_rejoins_only_on_the_installed_roster_and_confirms_lost_receipts() {
    let mut x = Reentry::new();
    let t = x.sender.ticket();
    let unit = &mut x.third;
    for bad in [
        raft::Ticket {
            group: raft::Group {
                group: id(19),
                ..t.group
            },
            ..t
        },
        raft::Ticket {
            leader: member(3),
            ..t
        },
        raft::Ticket {
            leader: Identity {
                volume_incarnation: id(205),
                ..t.leader
            },
            ..t
        },
        raft::Ticket { index: 2, ..t },
        raft::Ticket { index: 0, ..t },
        raft::Ticket {
            term: t.term + 1,
            ..t
        },
    ] {
        assert!(!unit.1.accepts(&unit.0, bad).unwrap());
    }
    let record = unit.1.record;
    unit.1.record.tip.last_term = 2;
    assert!(!unit.1.accepts(&unit.0, t).unwrap());
    unit.1.record.tip = Progress {
        vote: 2,
        ..record.tip
    };
    assert!(!unit.1.accepts(&unit.0, t).unwrap());
    unit.1.record = record;
    unit.1.record.next = Some(x.votes);
    assert!(!unit.1.accepts(&unit.0, t).unwrap());
    unit.1.record = record;
    assert!(
        unit.1
            .confirm(&mut unit.0, member(1), t, &x.votes)
            .unwrap()
            .is_none()
    );
    let resume = unit.1.restart.take();
    assert!(!unit.1.accepts(&unit.0, t).unwrap());
    unit.1.restart = resume;
    let mut wrong = roster();
    wrong[1].volume_incarnation = id(831);
    let altered = Certificate::new(
        wrong,
        &[1, 2].map(|n| {
            let identity = wrong[n - 1];
            Proof::authenticated(
                identity,
                raft::Statement {
                    identity,
                    ..x.votes.proofs()[n - 1].unwrap().statement()
                },
            )
            .unwrap()
        }),
    )
    .unwrap();
    assert!(
        unit.1
            .install(&mut unit.0, image(&x.sender, altered))
            .is_err()
    );
    let complete = unit
        .1
        .install(&mut unit.0, image(&x.sender, x.votes))
        .unwrap()
        .unwrap();
    assert_eq!(complete.statement().0, t);
    assert_eq!(unit.1.record.tip, complete.statement().1);
    assert!(
        unit.1
            .current()
            .unwrap()
            .proofs()
            .iter()
            .all(Option::is_some)
    );
    assert!(
        unit.1
            .install(&mut unit.0, image(&x.sender, x.votes))
            .unwrap()
            .is_none()
    );
    assert!(
        unit.1
            .confirm(&mut unit.0, member(1), t, &x.votes)
            .unwrap()
            .is_none()
    );
    Reentry::round(&mut x.c, unit);
    let old = unit.1.restart.take();
    assert!(
        unit.1
            .confirm(&mut unit.0, member(1), t, &x.votes)
            .unwrap()
            .is_none()
    );
    unit.1.restart = old;
    assert!(
        unit.1
            .confirm(&mut unit.0, member(1), t, &pair(&x.c.seed, 1))
            .unwrap()
            .is_none()
    );
    let other = Certificate::new(
        roster(),
        &[1, 2].map(|n| {
            let identity = member(n);
            Proof::authenticated(
                identity,
                raft::Statement {
                    group: raft::Group {
                        group: id(505),
                        ..t.group
                    },
                    ..x.votes.proofs()[n as usize - 1].unwrap().statement()
                },
            )
            .unwrap()
        }),
    )
    .unwrap();
    assert!(
        unit.1
            .confirm(&mut unit.0, member(1), t, &other)
            .unwrap()
            .is_none()
    );
    let again = unit
        .1
        .confirm(&mut unit.0, member(1), t, &x.votes)
        .unwrap()
        .unwrap();
    assert_eq!(complete, again);
    x.c.a.0.snapshot_accepted(again).unwrap();
    drop(x.third);
    let fresh = external(&x.store)
        .open(
            &x.c.root.path().join("third"),
            boot(&x.c.seed, 3, 14, Open::Fenced),
            wake(),
        )
        .unwrap();
    assert_eq!(fresh.0.floor().unwrap(), 1);
}

#[test]
fn incoming_intent_recovers_only_the_authorized_old_or_new_side() {
    for publish in [false, true] {
        let x = Reentry::new();
        let image = x.image();
        let (mut node, mut rotation) = x.third;
        let p = rotation.profile;
        let prior = rotation.record;
        let incoming = Record {
            next: Some(x.votes),
            ..prior
        };
        let raw = incoming.encode(p);
        let mut invalid = incoming;
        invalid.tip.last_index = x.votes.index();
        assert!(Record::decode(p, &invalid.encode(p)).is_err());
        let mut empty = Memory::default();
        let db = x.c.root.path().join("third");
        let reboot = boot(&x.c.seed, 3, 15, Open::Fenced);
        assert!(
            invalid
                .resume(p, &mut empty, &db, &reboot, x.votes)
                .is_err()
        );
        let mut checked = incoming;
        assert!(
            checked
                .resume(p, &mut empty, &db, &reboot, x.votes)
                .is_err()
        );
        assert!(
            Node::recover_rejoin(
                &db,
                raft::Rejoin::new(member(3), p.group, prior.tip, None, x.votes).unwrap(),
                id(18),
                x.c.seed.clone(),
                [0; 32]
            )
            .is_err()
        );
        assert_eq!(raw[201], 0x83);
        assert_eq!(Record::decode(p, &raw).unwrap(), incoming);
        for mask in [3, 0x84, 0x85, 0x87, 0x8b] {
            let mut changed = raw;
            changed[201] = mask;
            let digest = Sha256::digest(&changed[..282]);
            changed[282..].copy_from_slice(&digest);
            assert!(Record::decode(p, &changed).is_err());
        }
        rotation
            .record
            .publish(p, &mut *rotation.authority, incoming)
            .unwrap();
        let plan = raft::Rejoin::new(member(3), p.group, prior.tip, None, x.votes).unwrap();
        if publish {
            node.install_rejoin(plan, image, x.c.seed.clone()).unwrap();
        }
        drop((node, rotation));
        let db = x.c.root.path().join("third");
        let new_boot = || boot(&x.c.seed, 3, 15, Open::Exact(prior.tip));
        assert!(external(&x.store).open(&db, new_boot(), wake()).is_err());
        let wrong = raft::Group {
            group: id(91),
            ..p.group
        };
        let votes = Certificate::new(
            roster(),
            &[1, 2].map(|n| {
                let identity = member(n);
                Proof::authenticated(
                    identity,
                    raft::Statement {
                        group: wrong,
                        ..x.votes.proofs()[n as usize - 1].unwrap().statement()
                    },
                )
                .unwrap()
            }),
        )
        .unwrap();
        let invalid = raft::Rejoin::new(member(3), wrong, prior.tip, None, votes).unwrap();
        assert!(Node::recover_rejoin(&db, invalid, id(15), x.c.seed.clone(), p.seed).is_err());
        x.store.0.lock().unwrap().read_only = true;
        assert!(
            external(&x.store)
                .with_rejoin()
                .open(&db, new_boot(), wake())
                .is_err()
        );
        x.store.0.lock().unwrap().read_only = false;
        let (node, recovered) = external(&x.store)
            .with_rejoin()
            .open(&db, new_boot(), wake())
            .unwrap();
        assert!(recovered.intent().is_none());
        assert_eq!(recovered.current().is_some(), publish);
        assert_eq!(node.floor().unwrap(), u64::from(publish));
        assert_eq!(node.status().unwrap().progress, recovered.record.tip);
        assert_eq!(recovered.record.tip.vote, prior.tip.vote);
        assert_eq!(recovered.record.revision, prior.revision + 2);
    }
}

#[test]
fn stale_group_bad_seed_and_independent_cas_errors_return_no_receipt() {
    let altered = seeded(8);
    for fault in 0..4 {
        let mut x = Reentry::new();
        let incoming = x.image();
        let t = x.sender.ticket();
        let (node, rotation) = &mut x.third;
        let old = rotation.record;
        let foreign = raft::Ticket {
            group: raft::Group {
                group: id(488),
                ..t.group
            },
            ..t
        };
        let saved = rotation.profile.group;
        rotation.profile.group = foreign.group;
        assert!(rotation.accepts(node, foreign).is_err());
        rotation.profile.group = saved;
        rotation.record.active = Some(x.votes);
        assert!(rotation.confirm(node, t.leader, foreign, &x.votes).is_err());
        rotation.record = old;
        match fault {
            0 => x.store.0.lock().unwrap().read_only = true,
            1 => rotation.restart.as_mut().unwrap().seed = altered.clone(),
            2 => x.store.0.lock().unwrap().refuse_rejoin_completion = true,
            3 => rotation.record.active = Some(x.votes),
            _ => unreachable!(),
        }
        assert!(rotation.install(node, incoming).is_err());
        let durable = Record::decode(rotation.profile, &x.store.load().unwrap().unwrap()).unwrap();
        assert_eq!(durable.tip, old.tip);
        assert_eq!(durable.next.is_some(), matches!(fault, 1 | 2));
        assert_eq!(node.floor().unwrap(), u64::from(fault == 2));
        drop(x.third);
        x.store.0.lock().unwrap().read_only = false;
        x.store.0.lock().unwrap().refuse_rejoin_completion = false;
        let (reopened, witness) = external(&x.store)
            .with_rejoin()
            .open(
                &x.c.root.path().join("third"),
                boot(&x.c.seed, 3, 90, Open::Exact(old.tip)),
                wake(),
            )
            .unwrap();
        assert_eq!(reopened.floor().unwrap(), u64::from(fault == 2));
        assert!(witness.intent().is_none());
    }
}
