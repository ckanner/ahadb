#![cfg(test)]
use super::*;
use ahadb_archiver::Source;
use ahadb_consensus::{Group, Id, Machine, Result as MachineResult};
use std::{
    fs, io,
    os::unix::fs::{PermissionsExt, symlink},
    path::Path,
    sync::{Arc, Mutex},
};
use tempfile::tempdir;

fn id(x: u128) -> Id {
    x.try_into().unwrap()
}
fn roster() -> [Identity; 3] {
    [1, 2, 3].map(|m| Identity {
        deployment: id(31),
        node: id(m),
        volume_incarnation: id(20 + m),
    })
}
fn stream() -> Stream {
    Stream {
        scope: [1; 32],
        group: id(8),
        incarnation: id(9),
        physical_generation: id(13),
        profile: [42; 32],
        key_version: 2.try_into().unwrap(),
    }
}
fn group() -> Group {
    Group {
        group: stream().group,
        group_incarnation: stream().incarnation,
    }
}
fn reservations(n: u32) -> [Reservation; 2] {
    [0, 1].map(|i| Reservation {
        origin: roster()[i],
        budget: Budget {
            files: n * PER_WINDOW.files,
            bytes: u64::from(n) * PER_WINDOW.bytes,
        },
    })
}
fn entry(n: u64, body: Vec<u8>) -> Entry {
    Entry {
        index: n,
        term: 3,
        data: body.into(),
        ..Entry::default()
    }
}
fn start() -> Progress {
    Progress {
        term: 3,
        ..Progress::default()
    }
    .extend_verified(&entry(1, Vec::new()))
    .unwrap()
}
fn votes(p: Progress, image: &[u8]) -> [Proof; 3] {
    roster().map(|identity| {
        Proof::authenticated(
            identity,
            Statement {
                group: group(),
                identity,
                index: p.last_index,
                term: p.last_term,
                digest: p.digest,
                state: image_digest(image),
            },
        )
        .unwrap()
    })
}
fn first(image: &[u8]) -> Certificate {
    Certificate::new(roster(), &votes(start(), image)).unwrap()
}
fn profile(n: u32) -> Profile {
    Profile::new(stream(), roster(), first(b"seed"), reservations(n)).unwrap()
}
fn extend(mut p: Progress, n: u64, size: usize) -> (Progress, Vec<Entry>) {
    let mut entries = Vec::new();
    for _ in 0..n {
        let e = entry(p.last_index + 1, vec![p.last_index as u8; size]);
        p = p.extend_verified(&e).unwrap();
        entries.push(e);
    }
    (p, entries)
}
fn proof(p: Progress, image: &[u8]) -> [Proof; 2] {
    let [a, b, _] = votes(p, image);
    [a, b]
}
struct Same<'a>(&'a [u8]);
impl Machine for Same<'_> {
    fn restore(&mut self, g: Group, _: u64, bytes: &[u8]) -> MachineResult<()> {
        assert_eq!(g, group());
        assert_eq!(bytes, self.0);
        Ok(())
    }
    fn apply(&mut self, g: Group, _: &Entry) -> MachineResult<()> {
        assert_eq!(g, group());
        Ok(())
    }
    fn snapshot(&self, g: Group, _: u64) -> MachineResult<Vec<u8>> {
        assert_eq!(g, group());
        Ok(self.0.into())
    }
}

#[derive(Clone, Default)]
struct Memory(Arc<Mutex<State>>);
#[derive(Default)]
struct State {
    body: Option<Vec<u8>>,
    next: Fault,
    attempts: u32,
}
#[derive(Clone, Copy, Default)]
enum Fault {
    #[default]
    Healthy,
    Lost,
    Refusal,
    FalseSuccess,
    Read,
}
impl Authority for Memory {
    fn read(&self) -> Result<Option<Vec<u8>>> {
        let s = self.0.lock().unwrap();
        if matches!(s.next, Fault::Read) {
            return Err(Error::Storage);
        }
        Ok(s.body.clone())
    }
    fn compare_exchange(&mut self, prior: Option<&[u8]>, next: &[u8]) -> Result<()> {
        let mut s = self.0.lock().unwrap();
        s.attempts += 1;
        if s.body.as_deref() != prior || matches!(s.next, Fault::Refusal) {
            return Err(Error::Storage);
        }
        if !matches!(s.next, Fault::FalseSuccess) {
            s.body = Some(next.to_vec());
        }
        if matches!(s.next, Fault::Lost) {
            return Err(Error::Storage);
        }
        Ok(())
    }
}
fn local(dir: &Path, i: usize, quota: Budget) -> Source {
    Source::create(&dir.join(format!("source-{i}")), roster()[i], quota).unwrap()
}
#[test]
fn profile_reserves_each_independent_volume_and_excludes_nonempty_genesis() {
    let p = profile(2);
    assert_eq!(p.windows(), 2);
    assert_eq!(p.limit(), 225);
    assert_eq!(p.stream(), stream());
    assert_eq!(p.genesis(), first(b"seed"));
    assert_eq!(p.holders(), reservations(2));
    assert_ne!(p.binding(), profile(3).binding());
    assert_eq!(
        PER_WINDOW,
        Budget {
            files: 25,
            bytes: 23_071_932
        }
    );
    let genesis = p.genesis();
    let bad = |r| Profile::new(stream(), roster(), genesis, r);
    let mut r = reservations(2);
    r[1].budget.files -= 1;
    assert_eq!(bad(r).unwrap().windows(), 1);
    r = reservations(2);
    r[0].budget.bytes -= 1;
    assert_eq!(bad(r).unwrap().windows(), 1);
    r[1].budget.bytes = PER_WINDOW.bytes - 1;
    assert_eq!(bad(r), Err(Error::Capacity));
    r = reservations(2);
    r[1].budget.files = MAX_FILES + 1;
    assert_eq!(bad(r), Err(Error::Capacity));
    r = reservations(1);
    r.swap(0, 1);
    assert_eq!(bad(r), Err(Error::Profile));
    r = [r[0]; 2];
    assert_eq!(bad(r), Err(Error::Profile));
    r = reservations(1);
    r[1].origin.volume_incarnation = id(99);
    assert_eq!(bad(r), Err(Error::Profile));
    let mut other = stream();
    other.group = id(11);
    assert_eq!(
        Profile::new(other, roster(), genesis, reservations(1)),
        Err(Error::Profile)
    );
    // Keep the canonical empty digest and change *only* the signed index.
    // Reject this even if the trusted issuer supplied consistent peer votes.
    let wrong_index = Progress {
        last_index: 2,
        ..start()
    };
    let forged = Certificate::new(roster(), &votes(wrong_index, b"seed")).unwrap();
    assert_eq!(
        Profile::new(stream(), roster(), forged, reservations(1)),
        Err(Error::Profile)
    );
    for mut progress in [extend(start(), 1, 0).0, start()] {
        progress.digest = [9; 32];
        let genesis = Certificate::new(roster(), &votes(progress, b"seed")).unwrap();
        assert_eq!(
            Profile::new(stream(), roster(), genesis, reservations(1)),
            Err(Error::Profile)
        );
    }
}
#[test]
fn maximum_payloads_fit_precharged_raw_bytes_and_object_count() {
    let dir = tempdir().unwrap();
    let mut image = Vec::new();
    for i in 0..8 {
        image.extend(vec![i; MAX_PAYLOAD]);
    }
    let p = Profile::new(stream(), roster(), first(&image), reservations(1)).unwrap();
    let mut book = Catalog::create(p, Memory::default()).unwrap();
    let (end, entries) = extend(start(), WINDOW, MAX_COMMAND);
    let plan = book
        .begin(proof(end, &image), Boundary::Rotation)
        .unwrap()
        .plan();
    let mut spool = local(dir.path(), 0, PER_WINDOW);
    let evidence = spool.retain(plan, &image, &entries, Same(&image)).unwrap();
    assert_eq!(evidence.cost().created, PER_WINDOW.bytes);
    assert_eq!(spool.occupancy().files, PER_WINDOW.files);
    assert_eq!(spool.occupancy().bytes, PER_WINDOW.bytes);
    let retry = spool.retain(plan, &image, &entries, Same(&image)).unwrap();
    assert_eq!(retry.cost().created, 0);
    assert_eq!(book.pins().unwrap(), []);
}
#[test]
fn terminal_is_prelocked_distinct_and_durable_before_source_or_release() {
    let dir = tempdir().unwrap();
    let p = profile(3);
    let authority = dir.path().join("independent");
    let mut store = Catalog::create(p, Local::open(&authority, true).unwrap()).unwrap();
    assert_eq!(store.profile(), p);
    assert_eq!(store.expectation(), Catalog::bootstrap(p));
    assert_eq!(store.remaining(1, Admission::Business), Ok(320));
    assert_eq!(store.remaining(1, Admission::Control), Ok(336));
    assert_eq!(store.remaining(0, Admission::Control), Ok(336));
    assert_eq!(store.remaining(u64::MAX, Admission::Control), Ok(0));
    let (tip, entries) = extend(start(), 1, 3);
    let claim = proof(tip, b"seed");
    assert_eq!(store.begin(claim, Boundary::Rotation), Err(Error::Order));
    let intent = store.begin(claim, Boundary::Stopped).unwrap();
    assert_eq!(intent.tip().index(), 2);
    assert_eq!(store.remaining(2, Admission::Business), Err(Error::Fenced));
    assert_eq!(
        store.begin(proof(extend(tip, 1, 1).0, b"seed"), Boundary::Stopped),
        Err(Error::Order)
    );
    let pending = store.expectation();
    assert_eq!(store.begin(claim, Boundary::Stopped), Ok(intent));
    assert_eq!(store.expectation(), pending);
    let [x, y, z] = [0, 1, 2].map(|n| {
        local(dir.path(), n, PER_WINDOW)
            .retain(intent.plan(), b"seed", &entries, Same(b"seed"))
            .unwrap()
    });
    assert!(store.approve(&x, &x).is_err());
    assert_eq!(store.approve(&x, &z), Err(Error::Evidence));
    assert_eq!(store.pins().unwrap().len(), 0);
    drop(store);
    let mut store = Catalog::resume(p, Local::open(&authority, false).unwrap(), pending).unwrap();
    assert_eq!(store.pending().unwrap(), Some(intent));
    let pair = store.approve(&x, &y).unwrap();
    let approved = store.expectation();
    assert_ne!(pending, approved);
    assert_eq!(store.approve(&y, &x), Ok(pair));
    assert_eq!(store.expectation(), approved);
    assert_eq!(store.pending().unwrap(), None);
    assert_eq!(store.begin(claim, Boundary::Stopped), Err(Error::Order));
    drop(store);
    assert!(Catalog::resume(p, Local::open(&authority, false).unwrap(), pending).is_err());
    let store = Catalog::resume(p, Local::open(&authority, false).unwrap(), approved).unwrap();
    assert_eq!(store.pins().unwrap(), &[pair]);
    assert_eq!(store.tip().unwrap(), intent.tip());
    assert_eq!(store.remaining(2, Admission::Control), Err(Error::Fenced));
}
#[test]
fn windows_are_contiguous_and_bounded_across_reloads_and_link_restarts() {
    let dir = tempdir().unwrap();
    let p = profile(17);
    let memory = Memory::default();
    let mut store = Catalog::create(p, memory.clone()).unwrap();
    let [mut a, mut b] = [0, 1].map(|i| local(dir.path(), i, p.holders()[i].budget));
    let mut at = start();
    let mut prior = None;
    for n in 0..17 {
        let (tip, entries) = extend(at, WINDOW, 2);
        let claim = proof(tip, b"seed");
        let plan = store.begin(claim, Boundary::Rotation).unwrap().plan();
        assert_eq!(plan.depth(), (n % 16) as u8);
        if let Some((ref x, ref y)) = prior {
            assert_eq!(store.approve(x, y), Err(Error::Evidence));
        }
        let x = a.retain(plan, b"seed", &entries, Same(b"seed")).unwrap();
        let y = b.retain(plan, b"seed", &entries, Same(b"seed")).unwrap();
        if n == 0 {
            let mut fresh = Catalog::create(p, Memory::default()).unwrap();
            assert_eq!(fresh.approve(&x, &y), Err(Error::Order));
            fresh
                .begin(proof(extend(at, 1, 1).0, b"seed"), Boundary::Stopped)
                .unwrap();
            assert_eq!(fresh.approve(&x, &y), Err(Error::Evidence));
        }
        let pair = store.approve(&x, &y).unwrap();
        prior = Some((x, y));
        let cursor = store.expectation();
        drop(store);
        store = Catalog::resume(p, memory.clone(), cursor).unwrap();
        assert_eq!(store.pins().unwrap().len(), n + 1);
        assert_eq!(store.pins().unwrap().last(), Some(&pair));
        at = tip;
    }
    assert_eq!(
        store.begin(proof(extend(at, WINDOW, 2).0, b"seed"), Boundary::Rotation),
        Err(Error::Capacity)
    );
    assert_eq!(memory.0.lock().unwrap().attempts, 35);
    let mut damaged = memory.0.lock().unwrap().body.clone().unwrap();
    for i in [0, 9, 40, 120, 269] {
        damaged[i] ^= 1;
        assert!(History::decode(p, &damaged).is_err());
        damaged[i] ^= 1;
    }
    assert!(History::decode(p, &damaged[..39]).is_err());
    assert!(History::decode(p, &damaged[..41]).is_err());
    damaged[40..48].fill(0);
    assert!(History::decode(p, &damaged).is_err());
}

#[test]
fn conflicting_ranges_wrong_signers_gaps_and_duplicate_approvals_have_no_effect() {
    let p = profile(2);
    let memory = Memory::default();
    let mut book = Catalog::create(p, memory.clone()).unwrap();
    let (tip, _) = extend(start(), WINDOW, 1);
    let [a, b, c] = votes(tip, b"seed");
    for pair in [[a, a], [a, c], [a, proof(tip, b"other")[1]]] {
        assert_eq!(book.begin(pair, Boundary::Rotation), Err(Error::Evidence));
    }
    let mut statement = a.statement();
    statement.group.group = id(77);
    let mismatch = [a, b].map(|v| {
        let identity = v.statement().identity;
        Proof::authenticated(
            identity,
            Statement {
                identity,
                ..statement
            },
        )
        .unwrap()
    });
    assert_eq!(
        book.begin(mismatch, Boundary::Rotation),
        Err(Error::Evidence)
    );
    for bad in [start(), extend(tip, 1, 0).0] {
        assert_eq!(
            book.begin(proof(bad, b"seed"), Boundary::Stopped),
            Err(Error::Order)
        );
    }
    assert_eq!(book.begin([a, b], Boundary::Stopped), Err(Error::Order));
    assert_eq!(memory.0.lock().unwrap().attempts, 1);
    let current = book.begin([a, b], Boundary::Rotation).unwrap();
    assert_eq!(book.begin([b, a], Boundary::Rotation).unwrap(), current);
    assert_eq!(
        book.begin(proof(tip, b"bad"), Boundary::Rotation),
        Err(Error::Order)
    );
    assert_eq!(book.remaining(113, Admission::Business), Ok(96));
    assert_eq!(memory.0.lock().unwrap().attempts, 2);
}

#[test]
fn release_fails_closed_on_uncertain_commit_and_reconciles_only_two_authorized_states() {
    let p = profile(2);
    let dir = tempdir().unwrap();
    let (tip, entries) = extend(start(), WINDOW, 2);
    for (i, fault) in [
        Fault::Lost,
        Fault::Refusal,
        Fault::FalseSuccess,
        Fault::Read,
    ]
    .into_iter()
    .enumerate()
    {
        let memory = Memory::default();
        let mut book = Catalog::create(p, memory.clone()).unwrap();
        let plan = book
            .begin(proof(tip, b"seed"), Boundary::Rotation)
            .unwrap()
            .plan();
        let root = dir.path().join(i.to_string());
        fs::create_dir(&root).unwrap();
        let [x, y] = [0, 1].map(|n| {
            local(&root, n, PER_WINDOW)
                .retain(plan, b"seed", &entries, Same(b"seed"))
                .unwrap()
        });
        memory.0.lock().unwrap().next = fault;
        assert!(book.approve(&x, &y).is_err());
        assert_eq!(book.approve(&y, &x), Err(Error::Fenced));
        assert_eq!(book.pins(), Err(Error::Fenced));
        assert_eq!(book.remaining(1, Admission::Business), Err(Error::Fenced));
        let expected = book.expectation();
        let Expectation::Interrupted { before, after } = expected else {
            panic!()
        };
        assert_ne!(before, after);
        drop(book);
        memory.0.lock().unwrap().next = Fault::Healthy;
        assert!(
            Catalog::resume(
                p,
                memory.clone(),
                Expectation::Interrupted {
                    before: [1; 32],
                    after: [2; 32]
                }
            )
            .is_err()
        );
        let mut resumed = Catalog::resume(p, memory.clone(), expected).unwrap();
        let committed = matches!(fault, Fault::Lost | Fault::Read);
        assert_eq!(resumed.pins().unwrap().len(), usize::from(committed));
        resumed.approve(&x, &y).unwrap();
        assert_eq!(resumed.pins().unwrap().len(), 1);
        assert_eq!(resumed.expectation(), Expectation::Exact(after));
        assert_eq!(
            memory.0.lock().unwrap().attempts,
            if committed { 3 } else { 4 }
        );
    }
}
#[test]
fn register_must_have_a_witness_and_be_bounded_and_single_writer() {
    let memory = Memory::default();
    let size = journal::LIMIT + 1;
    let large = vec![0; size];
    let missing = Expectation::exact(&[]);
    assert!(Register::create(memory.clone(), large.clone()).is_err());
    assert!(Register::resume(memory.clone(), missing).is_err());
    let mut register = Register::create(memory.clone(), vec![]).unwrap();
    assert!(Register::create(memory.clone(), vec![]).is_err());
    assert_eq!(register.replace(large.clone()), Err(Error::Capacity));
    memory.0.lock().unwrap().body = Some(large.clone());
    assert!(Register::resume(memory.clone(), Expectation::exact(&large)).is_err());
    assert_eq!(register.replace(vec![1]), Err(Error::Storage));
    assert_eq!(register.replace(vec![1]), Err(Error::Fenced));
}
#[test]
fn independent_local_volume_exact_readback_locks_permissions_atomic_replace_and_staging() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("catalog");
    assert!(Local::open(Path::new("relative"), true).is_err());
    assert!(Local::open(Path::new("/"), false).is_err());
    assert!(Local::open(&path, false).is_err());
    let mut local = Local::open(&path, true).unwrap();
    assert!(Local::open(&path, true).is_err());
    assert!(Local::open(&path, false).is_err());
    assert_eq!(local.read(), Ok(None));
    assert_eq!(
        local.compare_exchange(None, &vec![0; journal::LIMIT + 1]),
        Err(Error::Storage)
    );
    assert_eq!(
        local.compare_exchange(Some(b"old"), b"new"),
        Err(Error::Storage)
    );
    let mut fail = |_: &fs::File| Err(io::Error::other("before rename"));
    assert!(local.commit(None, b"attempt", &mut fail).is_err());
    assert_eq!(local.read(), Ok(None));
    local.compare_exchange(None, b"old").unwrap();
    let mut calls = 0;
    let mut fail = |_: &fs::File| {
        calls += 1;
        if calls == 1 {
            Ok(())
        } else {
            Err(io::Error::other("uncertain rename"))
        }
    };
    assert!(local.commit(Some(b"old"), b"new", &mut fail).is_err());
    assert_eq!(local.read(), Ok(Some(b"new".to_vec())));
    drop(local);
    let mut local = Local::open(&path, false).unwrap();
    assert_eq!(local.read(), Ok(Some(b"new".to_vec())));
    let approved = path.join("approved");
    let pending = path.join("staging");
    symlink(&approved, &pending).unwrap();
    assert_eq!(
        local.compare_exchange(Some(b"new"), b"bad"),
        Err(Error::Storage)
    );
    fs::remove_file(&pending).unwrap();
    fs::hard_link(&approved, &pending).unwrap();
    assert_eq!(local.read(), Err(Error::Storage));
    fs::remove_file(&pending).unwrap();
    fs::set_permissions(&approved, fs::Permissions::from_mode(0o644)).unwrap();
    assert_eq!(local.read(), Err(Error::Storage));
    fs::set_permissions(&approved, fs::Permissions::from_mode(0o600)).unwrap();
    fs::write(&approved, vec![1; journal::LIMIT + 1]).unwrap();
    assert_eq!(local.read(), Err(Error::Storage));
    fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
    assert_eq!(local.read(), Err(Error::Storage));
    fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
    let backup = dir.path().join("backup");
    fs::rename(&path, &backup).unwrap();
    symlink(&backup, &path).unwrap();
    assert_eq!(local.read(), Err(Error::Storage));
    fs::remove_file(&path).unwrap();
    fs::create_dir(&path).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
    assert_eq!(local.read(), Err(Error::Storage));
    drop(local);
    assert!(matches!(Local::open(&path, false), Err(Error::Evidence)));
}

use ahadb_rotation::{Boot, Rotation, Workspace};
use ahadb_transaction as tx;
use std::{
    collections::{BTreeMap, VecDeque},
    time::{Duration, Instant},
};

fn trusted_head() -> tx::Authority {
    tx::Authority {
        scope: tx::Scope {
            deployment: id(31),
            tenant: id(2),
            database: id(3),
            branch: id(4),
            incarnation: id(5),
            generation: id(6),
        },
        group: group().group,
        group_incarnation: group().group_incarnation,
        placement_epoch: 1,
        owner: id(1),
        owner_epoch: 1,
        policy_epoch: 1,
        acl_version: 1,
        schema_version: 1,
    }
}
fn trusted_seed() -> tx::Seed {
    tx::Seed::new(
        trusted_head(),
        BTreeMap::from([(id(91), 7)]),
        tx::Limits {
            max_members: 16u32.try_into().unwrap(),
            max_entries: 2048u32.try_into().unwrap(),
            max_cancellations: 4u32.try_into().unwrap(),
            max_batch_bytes: 128 * 1024,
            max_retained_bytes: 8 * 1024 * 1024,
        },
        16,
    )
    .unwrap()
}
type Unit = (tx::Node, Rotation);
fn launch(path: &Path, seed: &tx::Seed) -> [Unit; 3] {
    roster().map(|identity| {
        let n = identity.node;
        Workspace::local(path.join(format!("vote-{n}")), roster())
            .open(
                &path.join(format!("node-{n}")),
                Boot {
                    identity,
                    boot: id(n.get() + 100),
                    seed: seed.clone(),
                    expected: seed.digest(),
                    open: tx::Open::Create,
                },
                Arc::default(),
            )
            .unwrap()
    })
}
fn synchronize((node, rotation): &mut Unit) {
    rotation.observe(node.status().unwrap().progress).unwrap()
}
fn route(cluster: &mut [Unit; 3], out: tx::Output) -> Option<tx::Answer> {
    synchronize(&mut cluster[0]);
    let mut answer = out.answer;
    let mut queue = VecDeque::from(out.packets);
    let mut packets = 0;
    while let Some(envelope) = queue.pop_front() {
        packets += 1;
        assert!(packets < 200);
        let to = envelope.packet.message.to as usize;
        let unit = &mut cluster[to - 1];
        let next = unit
            .0
            .receive(envelope.packet.message.from, envelope)
            .unwrap();
        synchronize(unit);
        queue.extend(next.packets);
        if let Some(received) = next.answer {
            assert!(answer.replace(received).is_none());
        }
    }
    answer.map(|(token, reply)| {
        assert_eq!(Some(token), out.read);
        reply.unwrap()
    })
}
fn stage((node, rotation): &mut Unit) -> Proof {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(proof) = rotation.poll(node, true).unwrap()[1] {
            return proof;
        }
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(1));
    }
}
fn genesis(cluster: &mut [Unit; 3]) -> Certificate {
    let out = cluster[0].0.campaign().unwrap();
    route(cluster, out);
    let out = cluster[0].0.tick().unwrap();
    route(cluster, out);
    let proofs = cluster.each_mut().map(stage);
    let cert = Certificate::new(roster(), &proofs).unwrap();
    for (i, (node, rotation)) in cluster.iter_mut().enumerate() {
        rotation.receive(proofs[(i + 1) % 3]).unwrap();
        rotation.poll(node, false).unwrap();
        assert_eq!(rotation.current().unwrap().anchor(), cert.anchor());
    }
    cert
}
fn head(cluster: &mut [Unit; 3]) -> tx::Head {
    let out = cluster[0].0.read(tx::Query::Inspect).unwrap();
    let Some(tx::Answer::View { head, active: true }) = route(cluster, out) else {
        panic!("no active authority")
    };
    head
}
fn write(n: u32) -> tx::Write {
    tx::Claim {
        task: 1,
        expected: n,
        operation: id(200 + n as u128),
    }
    .bind(tx::Key {
        subject: id(91),
        epoch: 7,
        request: id(n as u128 + 1),
    })
}
fn take(book: &Catalog, (node, rotation): &mut Unit) -> Result<Capture> {
    book.capture(node, rotation)
}
#[test]
fn two_real_voters_hold_their_own_images_and_suffixes_only_from_a_locked_intent() {
    let temp = tempdir().unwrap();
    let seed = trusted_seed();
    let live = Stream {
        profile: seed.digest(),
        ..stream()
    };
    let mut voters = launch(temp.path(), &seed);
    let cert = genesis(&mut voters);
    let p = Profile::new(live, roster(), cert, reservations(2)).unwrap();
    let mut book = Catalog::create(p, Memory::default()).unwrap();
    assert!(matches!(take(&book, &mut voters[0]), Err(Error::Order)));
    let left = temp.path().join("a");
    let right = temp.path().join("b");
    let open = |book: &Catalog, root: &Path, i: usize, create: bool| {
        book.keeper(root, roster()[i], seed.clone(), create)
    };
    assert!(matches!(open(&book, &left, 2, true), Err(Error::Profile)));
    assert!(matches!(
        book.keeper(&left, roster()[0], seed.clone().with_policy([8; 32]), true),
        Err(Error::Profile)
    ));
    let mut a = open(&book, &left, 0, true).unwrap();
    let mut b = open(&book, &right, 1, true).unwrap();
    assert_eq!(a.origin(), roster()[0]);
    assert_eq!(book.confirm(&a, &b), Err(Error::Order));
    let before = head(&mut voters);
    let out = voters[0].0.write(before, &[write(0)]).unwrap();
    route(&mut voters, out);
    assert_eq!(head(&mut voters).cut, before.cut + 1);
    let claim = [0, 1].map(|i| voters[i].0.prove().unwrap());
    let plan = book.begin(claim, Boundary::Stopped).unwrap().plan();
    assert!(matches!(take(&book, &mut voters[2]), Err(Error::Evidence)));
    assert_eq!(
        a.retain(take(&book, &mut voters[1]).unwrap()),
        Err(Error::Profile)
    );
    let mut wrong = take(&book, &mut voters[0]).unwrap();
    wrong.binding[0] ^= 1;
    assert_eq!(a.retain(wrong), Err(Error::Profile));
    let prior = a.floor;
    a.floor.state[0] ^= 1;
    assert_eq!(
        a.retain(take(&book, &mut voters[0]).unwrap()),
        Err(Error::Order)
    );
    a.floor = prior;
    let mut forged = take(&book, &mut voters[0]).unwrap();
    forged.plan = Plan::new(
        stream(),
        roster(),
        &cert,
        &book.pending().unwrap().unwrap().tip(),
    )
    .unwrap();
    assert!(matches!(a.retain(forged), Err(Error::Source(_))));
    let mut damaged = take(&book, &mut voters[0]).unwrap();
    damaged.entries[0].term += 1;
    assert!(matches!(a.retain(damaged), Err(Error::Source(_))));
    assert!(
        a.retain(take(&book, &mut voters[0]).unwrap())
            .unwrap()
            .created
            > 0
    );
    assert_eq!(
        a.retain(take(&book, &mut voters[0]).unwrap())
            .unwrap()
            .created,
        0
    );
    assert!(
        b.retain(take(&book, &mut voters[1]).unwrap())
            .unwrap()
            .created
            > 0
    );
    let empty = temp.path().join("empty");
    let not_retained = open(&book, &empty, 1, true).unwrap();
    assert_eq!(book.confirm(&a, &not_retained), Err(Error::Order));
    assert!(book.confirm(&a, &a).is_err());
    let pair = book.confirm(&a, &b).unwrap();
    assert_eq!(pair.plan(), plan);
    assert_eq!(book.confirm(&b, &a), Ok(pair));
    assert!(a.source().occupancy().bytes > 0);
    assert!(matches!(open(&book, &left, 0, true), Err(Error::Order)));
    let mut other = Catalog::create(
        Profile::new(live, roster(), cert, reservations(1)).unwrap(),
        Memory::default(),
    )
    .unwrap();
    assert_eq!(other.confirm(&a, &b), Err(Error::Profile));
    drop(a);
    assert!(matches!(
        open(&other, &left, 0, false),
        Err(Error::Capacity)
    ));
    let a = open(&book, &left, 0, false).unwrap();
    assert_eq!(book.confirm(&a, &b), Ok(pair));
    drop(a);
    let payload = fs::read_dir(&left)
        .unwrap()
        .map(|i| i.unwrap().path())
        .find(|path| path.file_name().unwrap() != "source")
        .unwrap();
    fs::remove_file(payload).unwrap();
    assert!(matches!(
        open(&book, &left, 0, false),
        Err(Error::Source(_))
    ));
}

#[test]
fn ambiguous_intent_and_forged_custody_never_authorize_a_second_cut_or_replace_history() {
    let dir = tempdir().unwrap();
    let p = profile(2);
    let memory = Memory::default();
    let mut book = Catalog::create(p, memory.clone()).unwrap();
    let (at, entries) = extend(start(), WINDOW, 0);
    let claim = proof(at, b"seed");
    assert!(Catalog::create(p, memory.clone()).is_err());
    memory.0.lock().unwrap().next = Fault::Read;
    assert!(Catalog::resume(p, memory.clone(), book.expectation()).is_err());
    memory.0.lock().unwrap().next = Fault::Lost;
    assert_eq!(book.begin(claim, Boundary::Rotation), Err(Error::Storage));
    assert_eq!(book.begin(claim, Boundary::Rotation), Err(Error::Fenced));
    assert_eq!(book.pending(), Err(Error::Fenced));
    let cursor = book.expectation();
    drop(book);
    memory.0.lock().unwrap().next = Fault::Healthy;
    assert!(Catalog::resume(profile(1), memory.clone(), cursor).is_err());
    let book = Catalog::resume(p, memory.clone(), cursor).unwrap();
    let plan = book.pending().unwrap().unwrap().plan();
    let [a, b, c] = [0, 1, 2].map(|i| {
        local(dir.path(), i, PER_WINDOW)
            .retain(plan, b"seed", &entries, Same(b"seed"))
            .unwrap()
    });
    let inserted = History {
        tip: book.tip().unwrap(),
        pairs: vec![Pair::new(&a, &c).unwrap()],
        pending: None,
    };
    assert!(matches!(
        History::decode(p, &inserted.encode(p)),
        Err(Error::Evidence)
    ));
    let invalid = History {
        pairs: vec![Pair::new(&a, &b).unwrap()],
        ..inserted
    };
    let bad = Certificate::new(roster(), &proof(at, b"wrong")).unwrap();
    assert!(matches!(invalid.propose(p, bad), Err(Error::Source(_))));
    let mut duplicate = memory.0.lock().unwrap().body.clone().unwrap();
    let mut wrong = p;
    wrong.holders[1].origin.node = id(4);
    assert!(History::decode(wrong, &duplicate).is_err());
    duplicate[40..48].fill(0);
    assert!(History::decode(p, &duplicate).is_err());
    duplicate[47] = 1;
    assert!(History::decode(p, &duplicate).is_err());
}

#[test]
fn unreadable_metadata_and_replaced_local_root_stop_cas() {
    let parent = tempdir().unwrap();
    assert!(local::regular(&parent.path().join("x".repeat(8192))).is_err());
    let path = parent.path().join("authority");
    let mut local = Local::open(&path, true).unwrap();
    fs::create_dir(path.join("approved")).unwrap();
    assert_eq!(local.compare_exchange(None, b"new"), Err(Error::Storage));
    drop(local);
    assert!(matches!(Local::open(&path, false), Err(Error::Storage)));
}

#[test]
fn mismatched_roster_seed_cut_scope_or_source_and_incomplete_suffix_never_grant_a_pin() {
    let temp = tempdir().unwrap();
    let seed = trusted_seed();
    let live = Stream {
        profile: seed.digest(),
        ..stream()
    };
    let mut voters = launch(temp.path(), &seed);
    let other = tempdir().unwrap();
    let mut fresh = launch(other.path(), &seed);
    let genesis = genesis(&mut voters);
    let p = Profile::new(live, roster(), genesis, reservations(2)).unwrap();
    let memory = Memory::default();
    let mut book = Catalog::create(p, memory.clone()).unwrap();
    let (tail, _) = extend(start(), 2, 0);
    let votes = proof(tail, b"seed");
    book.begin(votes, Boundary::Stopped).unwrap();
    assert!(matches!(take(&book, &mut fresh[0]), Err(Error::Order)));
    assert!(matches!(
        book.capture(&mut fresh[0].0, &voters[0].1),
        Err(Error::Evidence)
    ));
    assert!(matches!(take(&book, &mut voters[0]), Err(Error::Evidence)));
    let mut changed = roster();
    changed[2].volume_incarnation = id(600);
    let [Some(a), Some(b), _] = genesis.proofs() else {
        panic!()
    };
    let alternate = Certificate::new(changed, &[a, b]).unwrap();
    for invalid in [
        Profile::new(live, changed, alternate, reservations(1)).unwrap(),
        Profile::new(stream(), roster(), genesis, reservations(1)).unwrap(),
        Profile::new(live, roster(), first(b"stale"), reservations(1)).unwrap(),
    ] {
        let mut foreign = Catalog::create(invalid, Memory::default()).unwrap();
        foreign.begin(votes, Boundary::Stopped).unwrap();
        assert!(matches!(
            take(&foreign, &mut voters[0]),
            Err(Error::Evidence)
        ));
    }
    let path = temp.path().join("files");
    let mut wrong = p;
    let another = Group {
        group: id(11),
        ..group()
    };
    let statements = [a, b].map(|v| {
        let s = v.statement();
        Proof::authenticated(
            s.identity,
            Statement {
                group: another,
                ..s
            },
        )
        .unwrap()
    });
    wrong.genesis = Certificate::new(roster(), &statements).unwrap();
    assert!(matches!(
        Catalog::create(wrong, Memory::default()).unwrap().keeper(
            &path,
            roster()[0],
            seed.clone(),
            true
        ),
        Err(Error::Profile)
    ));
    let open = |b: &Catalog, create: bool| b.keeper(&path, roster()[0], seed.clone(), create);
    assert!(matches!(open(&book, false), Err(Error::Source(_))));
    let a = open(&book, true).unwrap();
    drop(a);
    for i in 0..=PER_WINDOW.files {
        let orphan = path.join(format!("scratch-{i}"));
        fs::write(&orphan, b"").unwrap();
        fs::set_permissions(&orphan, fs::Permissions::from_mode(0o600)).unwrap();
    }
    assert!(matches!(open(&book, false), Err(Error::Capacity)));
    let read_only = Memory::default();
    let mut unready = Catalog::create(p, read_only.clone()).unwrap();
    read_only.0.lock().unwrap().next = Fault::Lost;
    assert!(unready.begin(votes, Boundary::Stopped).is_err());
    assert!(matches!(open(&unready, false), Err(Error::Fenced)));
    assert!(matches!(take(&unready, &mut voters[0]), Err(Error::Fenced)));
}

fn protected(
    root: &Path,
    seed: &tx::Seed,
    index: usize,
    open: tx::Open,
    book: Option<&Catalog>,
) -> Gate<Voter> {
    let identity = roster()[index];
    Voter::open(
        Placement {
            members: roster(),
            witness: Witness::Local(root.join(format!("rotation-{index}"))),
            prepare_ms: None,
        },
        &root.join(format!("replica-{index}")),
        Boot {
            identity,
            boot: id(500 + index as u128 + u128::from(book.is_some()) * 10),
            seed: seed.clone(),
            expected: seed.digest(),
            open,
        },
        Arc::default(),
        book,
    )
}

fn drive(cluster: &mut [Voter; 3], out: tx::Output) -> Option<tx::Answer> {
    let mut queue = VecDeque::from(out.packets);
    let mut answer = out.answer;
    let mut count = 0;
    while let Some(envelope) = queue.pop_front() {
        count += 1;
        assert!(count < 300);
        let to = envelope.packet.message.to as usize;
        let from = envelope.packet.message.from;
        let reply = cluster[to - 1]
            .event(Event::Receive { from, envelope })
            .unwrap();
        queue.extend(reply.packets);
        if let Some(next) = reply.answer {
            assert!(answer.replace(next).is_none());
        }
    }
    answer.map(|(token, result)| {
        assert_eq!(Some(token), out.read);
        result.unwrap()
    })
}
fn inspect(voters: &mut [Voter; 3]) -> tx::Head {
    let out = voters[0].event(Event::Query(tx::Query::Inspect)).unwrap();
    let Some(tx::Answer::View { head, active: true }) = drive(voters, out) else {
        panic!("inactive")
    };
    head
}
fn staged(voter: &mut Voter, book: Option<&Catalog>) -> Proof {
    let limit = Instant::now() + Duration::from_secs(20);
    loop {
        if let Some(p) = voter.poll(book, true).unwrap() {
            return p;
        }
        assert!(Instant::now() < limit);
        std::thread::sleep(Duration::from_millis(1));
    }
}
fn initialize(root: &Path, seed: &tx::Seed, windows: u32) -> ([Voter; 3], Catalog) {
    let mut cluster = [0, 1, 2].map(|i| protected(root, seed, i, tx::Open::Create, None).unwrap());
    assert_eq!(cluster[0].local(), roster()[0]);
    let out = cluster[0].event(Event::Campaign).unwrap();
    drive(&mut cluster, out);
    let out = cluster[0].event(Event::Tick).unwrap();
    drive(&mut cluster, out);
    let votes = cluster.each_mut().map(|voter| staged(voter, None));
    let cert = Certificate::new(roster(), &votes).unwrap();
    let live = Stream {
        profile: seed.digest(),
        ..stream()
    };
    let p = Profile::new(live, roster(), cert, reservations(windows)).unwrap();
    let book = Catalog::create(p, Memory::default()).unwrap();
    (cluster, book)
}
fn enter(cluster: &mut [Voter; 3], book: &Catalog) {
    for voter in cluster {
        assert!(voter.current().is_none());
        voter.poll(Some(book), false).unwrap();
        assert_eq!(voter.current().unwrap().index(), 1);
    }
}
#[test]
fn single_member_and_batch_proposals_share_credits_and_short_stop_blocks_later_attempts() {
    let dir = tempdir().unwrap();
    let seed = trusted_seed();
    let (mut cluster, mut book) = initialize(dir.path(), &seed, 2);
    let base = inspect(&mut cluster);
    assert!(matches!(
        cluster[0].propose(&book, Proposal::Write(base, &[write(0)])),
        Err(Failure::Custody(Error::Fenced))
    ));
    assert!(cluster[0].poll(None, true).is_err());
    assert!(cluster[0].stop(&book).is_err());
    enter(&mut cluster, &book);
    assert!(cluster[0].stop(&book).is_err());
    let out = cluster[0]
        .propose(&book, Proposal::Write(base, &[write(0)]))
        .unwrap();
    assert_eq!(out.admission.unwrap().index, 2);
    drive(&mut cluster, out);
    let base = inspect(&mut cluster);
    let writes = [2u16, 3u16].map(|task| {
        tx::Claim {
            task,
            expected: 0,
            operation: id(400 + task as u128),
        }
        .bind(tx::Key {
            subject: id(91),
            epoch: 7,
            request: id(task as u128),
        })
    });
    let out = cluster[0]
        .propose(&book, Proposal::Write(base, &writes))
        .unwrap();
    assert_eq!(out.admission.unwrap().index, 3);
    drive(&mut cluster, out);
    let base = inspect(&mut cluster);
    assert_eq!(base.cut, 2);
    assert!(
        cluster[0]
            .propose(&book, Proposal::Append(base, &[]))
            .is_err()
    );
    assert!(
        cluster[0]
            .propose(&book, Proposal::Change(base, tx::Control::Fence(id(4))))
            .is_err()
    );
    assert!(cluster[0].event(Event::Receipts(&[])).is_err());
    let access = tx::Access {
        head: base,
        subject: id(91),
        project: id(11),
        dispatch: false,
    };
    let query = tx::EventQuery::Search {
        access,
        model: id(1),
        tag: None,
        embedding: Box::default(),
        k: 1,
    };
    assert!(cluster[0].event(Event::Events(Box::new(query))).is_err());
    assert_eq!(cluster[0].status().unwrap().progress.last_index, 3);
    let pending = cluster[0]
        .propose(
            &book,
            Proposal::Cancel(base.authority, id(91), write(9).request),
        )
        .unwrap();
    assert_eq!(cluster[0].status().unwrap().progress.last_index, 4);
    assert_eq!(book.remaining(4, Admission::Business), Ok(205));
    drive(&mut cluster, pending);
    let votes = [0, 1].map(|i| cluster[i].stop(&book).unwrap());
    // Closing this voter must precede the outer intent CAS. A later
    // rejection by SQL, stale ownership or a full inbox is insufficient.
    assert!(matches!(
        cluster[0].propose(&book, Proposal::Write(base, &[write(1)])),
        Err(Failure::Custody(Error::Fenced))
    ));
    assert_eq!(cluster[0].status().unwrap().progress.last_index, 4);
    let mut holders = [0, 1].map(|i| {
        book.keeper(
            &dir.path().join(format!("holder-{i}")),
            roster()[i],
            seed.clone(),
            true,
        )
        .unwrap()
    });
    book.begin(votes, Boundary::Stopped).unwrap();
    assert!(matches!(
        cluster[2].propose(&book, Proposal::Change(base, tx::Control::Activate)),
        Err(Failure::Custody(Error::Fenced))
    ));
    for (holder, voter) in holders.iter_mut().zip(&mut cluster) {
        holder.retain(voter.capture(&book).unwrap()).unwrap();
    }
    let pair = book.confirm(&holders[0], &holders[1]).unwrap();
    assert_eq!(pair.plan().window().tip().index, 4);
    assert!(book.permission(113).unwrap().is_none());
    assert!(cluster[0].capture(&book).is_err());
    cluster[0].poll(Some(&book), false).unwrap();
    assert_eq!(cluster[0].current().unwrap().index(), 1);
    drop(cluster);
    assert!(protected(dir.path(), &seed, 0, tx::Open::Fenced, None).is_err());
    assert!(protected(dir.path(), &seed, 0, tx::Open::Create, Some(&book)).is_err());
    let mut recovered = protected(dir.path(), &seed, 0, tx::Open::Fenced, Some(&book)).unwrap();
    assert_eq!(recovered.status().unwrap().progress.commit, 4);
    assert!(matches!(
        recovered.propose(&book, Proposal::Write(base, &[write(1)])),
        Err(Failure::Custody(Error::Fenced))
    ));
}
#[test]
fn last_uncommitted_credit_cannot_be_reissued_and_typed_pin_precedes_every_rotation() {
    let dir = tempdir().unwrap();
    let seed = trusted_seed();
    let (mut cluster, mut book) = initialize(dir.path(), &seed, 1);
    enter(&mut cluster, &book);
    let initial = inspect(&mut cluster);
    let cancel = || Proposal::Cancel(initial.authority, id(91), write(18).request);
    for index in 2..=113 {
        let out = cluster[0].propose(&book, cancel()).unwrap();
        assert_eq!(out.admission.unwrap().index, index);
        if index == 97 {
            for values in [&[write(0)][..], &[write(1), write(2)][..]] {
                assert!(matches!(
                    cluster[0].propose(&book, Proposal::Write(initial, values)),
                    Err(Failure::Custody(Error::Capacity))
                ));
            }
        }
        if index == 113 {
            assert!(matches!(
                cluster[0].propose(&book, cancel()),
                Err(Failure::Custody(Error::Capacity))
            ));
        }
        drive(&mut cluster, out);
    }
    assert_eq!(cluster[0].status().unwrap().progress.commit, 113);
    assert!(cluster[0].stop(&book).is_err());
    let approvals = [0, 1].map(|i| staged(&mut cluster[i], Some(&book)));
    let old = Catalog::create(book.profile(), Memory::default()).unwrap();
    book.begin(approvals, Boundary::Rotation).unwrap();
    let mut holders = [0, 1].map(|i| {
        book.keeper(
            &dir.path().join(format!("spool-{i}")),
            roster()[i],
            seed.clone(),
            true,
        )
        .unwrap()
    });
    for (i, holder) in holders.iter_mut().enumerate() {
        holder.retain(cluster[i].capture(&book).unwrap()).unwrap();
        cluster[0].poll(Some(&book), true).unwrap();
        assert_eq!(cluster[0].current().unwrap().index(), 1);
    }
    assert!(matches!(
        cluster[0].poll(Some(&old), true),
        Err(Failure::Custody(Error::Evidence))
    ));
    assert!(matches!(
        cluster[0].propose(&old, cancel()),
        Err(Failure::Custody(Error::Evidence))
    ));
    let pair = book.confirm(&holders[0], &holders[1]).unwrap();
    for voter in &mut cluster {
        let until = Instant::now() + Duration::from_secs(20);
        while voter.current().unwrap().index() != 113 {
            voter.poll(Some(&book), true).unwrap();
            assert!(Instant::now() < until);
            std::thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(
            voter.current().unwrap().anchor(),
            pair.plan().window().tip()
        );
        voter.poll(Some(&book), false).unwrap();
    }
    assert_eq!(inspect(&mut cluster), initial);
    drop(cluster);
    assert!(protected(dir.path(), &seed, 0, tx::Open::Fenced, Some(&old)).is_err());
    let recovered = protected(dir.path(), &seed, 0, tx::Open::Fenced, Some(&book)).unwrap();
    assert_eq!(recovered.current().unwrap().index(), 113);
}

fn mismatched(profile: Profile) -> Catalog {
    let forged = profile.genesis.proofs().map(|p| {
        let s = p.unwrap().statement();
        Proof::authenticated(
            s.identity,
            Statement {
                state: [99; 32],
                ..s
            },
        )
        .unwrap()
    });
    let genesis = Certificate::new(roster(), &forged).unwrap();
    Catalog::create(
        Profile::new(profile.stream(), roster(), genesis, profile.holders()).unwrap(),
        Memory::default(),
    )
    .unwrap()
}

#[test]
fn preexisting_rollover_intent_requires_authorized_exact_state_before_replay() {
    let dir = tempdir().unwrap();
    let seed = trusted_seed();
    let (mut voters, book) = initialize(dir.path(), &seed, 2);
    let other = mismatched(book.profile());
    let read = voters[0].event(Event::Query(tx::Query::Inspect)).unwrap();
    assert!(read.read.is_some());
    voters[0].poll(Some(&book), false).unwrap();
    assert!(voters[0].current().is_none());
    assert!(matches!(
        voters[1].poll(Some(&other), false),
        Err(Failure::Rotation(_))
    ));
    assert!(matches!(
        voters[1].status(),
        Err(Failure::Custody(Error::Fenced))
    ));
    drop(voters);
    assert!(matches!(
        protected(dir.path(), &seed, 0, tx::Open::Fenced, Some(&other)),
        Err(Failure::Custody(Error::Evidence))
    ));
    let mut v = protected(dir.path(), &seed, 0, tx::Open::Fenced, Some(&book)).unwrap();
    let limit = Instant::now() + Duration::from_secs(20);
    while v.current().is_none() {
        v.poll(Some(&book), true).unwrap();
        assert!(Instant::now() < limit);
        std::thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(
        v.current().unwrap().anchor(),
        book.profile().genesis().anchor()
    );
}

struct RefuseUpdates;
impl ahadb_rotation::Authority for RefuseUpdates {
    fn load(&mut self) -> ahadb_rotation::Result<Option<ahadb_rotation::Seal>> {
        Ok(None)
    }
    fn compare_exchange(
        &mut self,
        prior: Option<&ahadb_rotation::Seal>,
        _: &ahadb_rotation::Seal,
    ) -> ahadb_rotation::Result<()> {
        if prior.is_some() {
            return Err(ahadb_rotation::Error::Stopped);
        }
        Ok(())
    }
}

#[test]
fn lost_progress_approval_fences_elections_client_responses_reads_and_release() {
    let dir = tempdir().unwrap();
    let seed = trusted_seed();
    let mut candidate = Voter::open(
        Placement {
            members: roster(),
            witness: Witness::Separate(Box::new(RefuseUpdates)),
            prepare_ms: Some(60_000u32.try_into().unwrap()),
        },
        &dir.path().join("candidate"),
        Boot {
            identity: roster()[0],
            boot: id(900),
            seed: seed.clone(),
            expected: seed.digest(),
            open: tx::Open::Create,
        },
        Arc::default(),
        None,
    )
    .unwrap();
    let mut peer = protected(dir.path(), &seed, 1, tx::Open::Create, None).unwrap();
    let prevote = candidate
        .event(Event::Campaign)
        .unwrap()
        .packets
        .into_iter()
        .find(|x| x.packet.message.to == 2)
        .unwrap();
    let answer = peer
        .event(Event::Receive {
            from: 1,
            envelope: prevote,
        })
        .unwrap()
        .packets
        .pop()
        .unwrap();
    assert!(matches!(
        candidate.event(Event::Receive {
            from: 2,
            envelope: answer
        }),
        Err(Failure::Rotation(_))
    ));
    let book = Catalog::create(profile(1), Memory::default()).unwrap();
    assert!(matches!(
        candidate.status(),
        Err(Failure::Custody(Error::Fenced))
    ));
    assert!(matches!(
        candidate.event(Event::Tick),
        Err(Failure::Custody(Error::Fenced))
    ));
    assert!(candidate.capture(&book).is_err());
    assert!(candidate.poll(Some(&book), true).is_err());
    assert!(candidate.stop(&book).is_err());
    assert!(
        candidate
            .propose(
                &book,
                Proposal::Cancel(trusted_head(), id(91), write(1).request)
            )
            .is_err()
    );
}

#[test]
fn changed_member_or_seed_or_scope_stale_and_same_revision_substitutions_are_rejected() {
    let dir = tempdir().unwrap();
    let seed = trusted_seed();
    let (mut voters, mut book) = initialize(dir.path(), &seed, 2);
    let p = book.profile();
    let mut other = Catalog::create(p, Memory::default()).unwrap();
    let mut changed = roster();
    changed[2].volume_incarnation = id(201);
    let [Some(a), Some(b), _] = p.genesis().proofs() else {
        panic!()
    };
    other.profile.genesis = Certificate::new(changed, &[a, b]).unwrap();
    assert!(matches!(
        voters[0].poll(Some(&other), true),
        Err(Failure::Custody(Error::Profile))
    ));
    other.profile = p;
    other.profile.stream.profile = [0; 32];
    assert!(matches!(
        voters[0].poll(Some(&other), true),
        Err(Failure::Custody(Error::Profile))
    ));
    other.profile = p;
    let foreign = [a, b].map(|p| {
        let s = p.statement();
        Proof::authenticated(
            s.identity,
            Statement {
                group: Group {
                    group: id(77),
                    ..s.group
                },
                ..s
            },
        )
        .unwrap()
    });
    other.profile.genesis = Certificate::new(roster(), &foreign).unwrap();
    assert!(matches!(
        voters[0].poll(Some(&other), true),
        Err(Failure::Custody(Error::Profile))
    ));
    other.profile = p;
    enter(&mut voters, &book);
    assert!(matches!(
        voters[0].stop(&mismatched(p)),
        Err(Failure::Custody(Error::Evidence))
    ));
    let (tip, _) = extend(start(), 1, 0);
    let pending = |tag| proof(tip, &[tag]);
    book.begin(pending(1), Boundary::Stopped).unwrap();
    other.begin(pending(2), Boundary::Stopped).unwrap();
    voters[0].poll(Some(&book), true).unwrap();
    let stale = Catalog::create(p, Memory::default()).unwrap();
    assert!(matches!(
        voters[0].poll(Some(&stale), true),
        Err(Failure::Custody(Error::Evidence))
    ));
    assert!(matches!(
        voters[0].poll(Some(&other), true),
        Err(Failure::Custody(Error::Evidence))
    ));
    let broken = Memory::default();
    let mut uncertain = Catalog::create(p, broken.clone()).unwrap();
    broken.0.lock().unwrap().next = Fault::Lost;
    uncertain.begin(pending(3), Boundary::Stopped).unwrap_err();
    assert!(matches!(
        voters[0].poll(Some(&uncertain), true),
        Err(Failure::Custody(Error::Fenced))
    ));
}
