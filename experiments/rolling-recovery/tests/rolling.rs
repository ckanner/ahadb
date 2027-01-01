//! Three real Hosts and separate durable roots, with deterministic delivery.
//! The driver alone implements election, persistence, voting and application.
use ahadb_consensus::{CHUNK_BYTES, Certificate, InstallPlan, Receipt, Request, Sender};
use ahadb_consensus::{
    ELECTION_TICKS, Entry, Error, Event, Group, Host, Id, Identity, MAX_SLOTS, Machine, Output,
    PROPOSAL_LIMIT, Packet, Progress, Proof, Result, RollPhase,
};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, VecDeque};
use std::fs::{self, File, TryLockError};
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};
use tempfile::tempdir;

const G: Group = Group {
    group: Id::new((1 << 112) + 5).unwrap(),
    group_incarnation: Id::new(17).unwrap(),
};
const VOTERS: [u64; 3] = [1, 2, 3];
const CHILD: &str = "AHADB_ROLL_KILL_PHASE";

fn id(n: u64) -> Id {
    Id::new(n.into()).unwrap()
}

fn identity(node: u64) -> Identity {
    Identity {
        deployment: id(42),
        node: id(node),
        volume_incarnation: id(900 + node),
    }
}

fn command(n: u64) -> Vec<u8> {
    let mut data = vec![0, 255, 1, 0];
    data.extend_from_slice(&n.to_be_bytes());
    data.resize(1024, (n % 255) as u8);
    data
}

// A compact test projection, deliberately unlike the SQL owner. The next
// command must be byte-identical to the deterministic client sequence.
// Empty leader fences still change the applied index and running digest.
#[derive(Clone, Default, Debug, Eq, PartialEq)]
struct Audit {
    through: u64,
    commands: u64,
    chain: [u8; 32],
    padding: usize,
}

impl Machine for Audit {
    fn apply(&mut self, group: Group, entry: &Entry) -> Result<()> {
        assert_eq!(group, G);
        assert_eq!(entry.index, self.through + 1);
        if !entry.data.is_empty() {
            self.commands += 1;
            assert_eq!(entry.data.as_ref(), command(self.commands));
        }
        self.through = entry.index;
        let mut hash = Sha256::new();
        hash.update(self.chain);
        hash.update(entry.index.to_be_bytes());
        hash.update(entry.term.to_be_bytes());
        hash.update(&entry.data);
        self.chain = hash.finalize().into();
        Ok(())
    }

    fn snapshot(&self, group: Group, index: u64) -> Result<Vec<u8>> {
        assert_eq!((group, index), (G, self.through));
        let mut bytes = b"audit/v1".to_vec();
        bytes.extend_from_slice(&group.group.get().to_be_bytes());
        bytes.extend_from_slice(&group.group_incarnation.get().to_be_bytes());
        bytes.extend_from_slice(&index.to_be_bytes());
        bytes.extend_from_slice(&self.commands.to_be_bytes());
        bytes.extend_from_slice(&self.chain);
        bytes.resize(88 + self.padding, 0x7a);
        Ok(bytes)
    }

    fn restore(&mut self, group: Group, index: u64, bytes: &[u8]) -> Result<()> {
        assert_eq!(bytes.len(), 88 + self.padding);
        self.through = index;
        self.commands = u64::from_be_bytes(bytes[48..56].try_into().unwrap());
        self.chain.copy_from_slice(&bytes[56..88]);
        assert_eq!(self.snapshot(group, index).unwrap(), bytes);
        Ok(())
    }
}

fn path(root: &Path, node: u64) -> PathBuf {
    root.join(format!("node-{node}"))
}

struct Net {
    nodes: BTreeMap<u64, Host<Audit>>,
    pending: VecDeque<(u64, Packet)>,
    barriers: Vec<u64>,
    deadline: Instant,
}

impl Net {
    fn start(root: &Path) -> Self {
        Self::padded(root, 0)
    }

    fn padded(root: &Path, padding: usize) -> Self {
        let nodes = VOTERS
            .into_iter()
            .map(|n| {
                let host = Host::create(
                    &path(root, n),
                    identity(n),
                    &[G],
                    id(n),
                    Audit {
                        padding,
                        ..Audit::default()
                    },
                )
                .unwrap();
                (n, host)
            })
            .collect();
        let mut net = Self {
            nodes,
            pending: VecDeque::new(),
            barriers: Vec::new(),
            deadline: Instant::now() + Duration::from_secs(180),
        };
        net.deliver(1, Event::Campaign, 0);
        assert!(net.nodes[&1].status(G).unwrap().ready);
        net
    }

    fn drive(&mut self, n: u64, event: Event) -> Output {
        assert!(Instant::now() < self.deadline, "test exceeded 180 s");
        let mut out = self.host(n).drive(G, event).unwrap();
        for packet in out.packets.drain(..) {
            assert_eq!(packet.message.from, n);
            assert!(!packet.message.has_snapshot());
            self.pending.push_back((n, packet));
        }
        if let Some(b) = out.barrier {
            self.barriers.push(b.index);
        }
        out
    }

    fn deliver(&mut self, n: u64, event: Event, excluded: u64) -> Output {
        let out = self.drive(n, event);
        let mut steps = 0;
        while let Some((from, packet)) = self.pending.pop_front() {
            steps += 1;
            assert!(steps < 2000, "unexpected retransmission loop");
            let to = packet.message.to;
            if to != excluded && from != excluded {
                self.drive(
                    to,
                    Event::Receive {
                        from,
                        packet: Box::new(packet),
                    },
                );
            }
        }
        out
    }

    fn host(&mut self, n: u64) -> &mut Host<Audit> {
        self.nodes.get_mut(&n).unwrap()
    }
    fn tip(&self, n: u64) -> Progress {
        self.nodes[&n].status(G).unwrap().progress
    }
    fn model(&self, n: u64) -> &Audit {
        self.nodes[&n].local().unwrap()
    }

    fn write(&mut self, leader: u64, count: u64, excluded: u64) {
        for _ in 0..count {
            let op = self.model(leader).commands + 1;
            let next = self.tip(leader).last_index + 1;
            let out = self.deliver(leader, Event::Propose(command(op)), excluded);
            assert_eq!(out.proposed, Some(next));
            assert_eq!(self.model(leader).commands, op);
            assert_eq!(self.tip(leader).commit, next);
        }
    }

    fn converge(&mut self, leader: u64) {
        for _ in 0..4 {
            self.deliver(leader, Event::Tick, 0);
        }
        for n in VOTERS {
            assert_eq!(self.model(n), self.model(leader));
            assert_eq!(self.tip(n).commit, self.tip(leader).commit);
            assert_eq!(self.tip(n).digest, self.tip(leader).digest);
        }
    }

    fn proofs(&mut self) -> [Proof; 3] {
        // Each value is issued by the corresponding authenticated Host API.
        VOTERS.map(|n| self.host(n).prove(G).unwrap())
    }

    fn roll_all(&mut self, proofs: &[Proof; 3]) {
        for n in VOTERS {
            let before = self.tip(n);
            self.host(n).compact(G, proofs).unwrap();
            assert_eq!(self.tip(n), before);
            assert_eq!(self.host(n).floor(G).unwrap(), proofs[0].statement().index);
        }
    }

    fn reopen(&mut self, root: &Path, n: u64, proofs: &[Proof; 3], boot: u64) {
        let p = self.tip(n);
        let prior = self.model(n).clone();
        drop(self.nodes.remove(&n).unwrap());
        let restored = Host::recover_compacted(
            &path(root, n),
            identity(n),
            (G, p),
            proofs,
            id(boot),
            Audit::default(),
        )
        .unwrap();
        assert_eq!(restored.local().unwrap(), &prior);
        assert_eq!(restored.status(G).unwrap().progress, p);
        self.nodes.insert(n, restored);
    }

    fn elect(&mut self, excluded: u64) -> u64 {
        for _ in 0..ELECTION_TICKS {
            for n in VOTERS {
                if n != excluded {
                    self.deliver(n, Event::Tick, excluded);
                }
            }
        }
        for _ in 0..3 * ELECTION_TICKS {
            if let Some(n) = VOTERS
                .into_iter()
                .find(|n| *n != excluded && self.nodes[n].status(G).unwrap().ready)
            {
                return n;
            }
            self.deliver(2, Event::Tick, excluded);
        }
        panic!("no replacement leader");
    }
}

#[test]
fn rolling_windows_offline_voter_conflicting_suffix_and_cold_restart() {
    let tmp = tempdir().unwrap();
    let root = tmp.path();
    let mut net = Net::start(root);
    net.write(1, PROPOSAL_LIMIT - 1, 0);
    net.converge(1);
    assert!(!net.nodes[&1].can_propose(G).unwrap());
    assert!(matches!(
        net.host(1)
            .drive(G, Event::Propose(command(PROPOSAL_LIMIT))),
        Err(Error::Limit)
    ));
    let old = net.proofs();
    let offline = net.tip(3);
    drop(net.nodes.remove(&3).unwrap());
    for n in [1, 2] {
        assert!(net.host(n).compact(G, &[old[0], old[1], old[1]]).is_err());
        net.host(n).compact(G, &old).unwrap();
    }
    net.write(1, 80, 3);
    assert!(net.tip(1).commit > MAX_SLOTS);
    let mut late = Host::recover_exact(
        &path(root, 3),
        identity(3),
        &[(G, offline)],
        id(4),
        Audit::default(),
    )
    .unwrap();
    assert_eq!(late.prove(G).unwrap(), old[2]);
    late.compact(G, &old).unwrap();
    net.nodes.insert(3, late);
    net.converge(1);

    // The isolated leader retains a conflicting proposal on disk, even
    // across compaction and a restart. It cannot apply its own proposal.
    let mut proof = net.proofs();
    let before = net.tip(1);
    net.deliver(1, Event::Propose(b"never apply this".to_vec()), 1);
    assert_eq!(net.tip(1).commit, before.commit);
    assert_eq!(net.tip(1).last_index, before.commit + 1);
    net.roll_all(&proof);
    net.reopen(root, 1, &proof, 5);
    let leader = net.elect(1);
    net.write(leader, 1, 1);
    net.converge(leader);
    assert_eq!(net.model(1).commands, PROPOSAL_LIMIT + 80);

    for _ in 0..3 {
        let expired = proof[0].statement().index;
        net.write(leader, 160, 0);
        net.converge(leader);
        proof = net.proofs();
        net.roll_all(&proof);
        for n in VOTERS {
            let dir = path(root, n);
            assert_eq!(dir.read_dir().unwrap().count(), 2);
            assert!(!dir.join(format!("roll-{expired:016x}")).exists());
        }
    }
    net.write(leader, 3, 0);
    net.converge(leader);
    assert!(net.tip(leader).commit > 3 * MAX_SLOTS);
    let expected = net.model(leader).commands;
    for n in VOTERS {
        net.reopen(root, n, &proof, 50 + n);
    }
    let leader = net.elect(0);
    net.converge(leader);
    net.deliver(leader, Event::Read, 0);
    assert_eq!(net.barriers, [net.tip(leader).commit]);
    assert_eq!(net.model(leader).commands, expected);
    net.write(leader, 1, 0);
    net.converge(leader);
    println!("ROLL,window_replay");
}

struct Transition {
    previous: Option<[Proof; 3]>,
    next: [Proof; 3],
    progress: Progress,
    model: Audit,
}

// The parent independently establishes the exact expected proofs and tip
// in a disjoint test arena. Only the child touches its own volume until kill.
fn prepare(root: &Path, rolled: bool) -> (Net, Transition) {
    let mut net = Net::start(root);
    net.write(1, 3, 0);
    net.converge(1);
    let previous = rolled.then(|| {
        let first = net.proofs();
        net.roll_all(&first);
        first
    });
    net.write(1, 4, 0);
    net.converge(1);
    let next = net.proofs();
    net.write(1, 2, 0);
    net.converge(1);
    let progress = net.tip(1);
    let model = net.model(1).clone();
    (
        net,
        Transition {
            previous,
            next,
            progress,
            model,
        },
    )
}

fn parked(root: &Path, phase: &str) -> ! {
    fs::write(root.join("waiting"), phase).unwrap();
    fs::rename(root.join("waiting"), root.join("ready")).unwrap();
    thread::sleep(Duration::from_secs(60));
    panic!("parent failed to terminate child")
}

fn child(mode: &str) -> ! {
    let root = std::env::current_dir().unwrap();
    assert_eq!(
        root.as_os_str(),
        std::env::var_os("AHADB_ROLL_ROOT").unwrap()
    );
    if mode.starts_with("install-") {
        install_child(&root, mode);
    }
    let (mut net, t) = prepare(&root, mode.starts_with("v2-"));
    net.host(1)
        .compact_with(G, &t.next, &mut |phase| {
            let wanted = match phase {
                RollPhase::GenerationDurable => "generation",
                RollPhase::PointerStaged => "staged",
                RollPhase::PointerDurable => "published",
            };
            if mode.ends_with(wanted) {
                parked(&root, mode);
            }
        })
        .unwrap();
    assert!(mode.ends_with("returned"));
    parked(&root, mode)
}

fn interrupt(root: &Path, mode: &str) {
    let mut process = Command::new(std::env::current_exe().unwrap())
        .current_dir(root)
        .args([
            "--exact",
            "real_kill_at_generation_and_pointer_barriers",
            "--test-threads=1",
            "--nocapture",
        ])
        .env(CHILD, mode)
        .env("AHADB_ROLL_ROOT", root.canonicalize().unwrap())
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    while !root.join("ready").exists() {
        assert!(
            process.try_wait().unwrap().is_none(),
            "early child exit in {mode}"
        );
        if Instant::now() >= deadline {
            process.kill().unwrap();
            process.wait().unwrap();
            panic!("child timeout in {mode}");
        }
        thread::sleep(Duration::from_millis(5));
    }
    let target = if mode.starts_with("install-") { 3 } else { 1 };
    let lock = File::open(path(root, target)).unwrap().try_lock();
    process.kill().unwrap();
    assert_eq!(process.wait().unwrap().signal(), Some(9));
    assert!(matches!(lock, Err(TryLockError::WouldBlock)));
    assert_eq!(fs::read_to_string(root.join("ready")).unwrap(), mode);
}

#[test]
fn real_kill_at_generation_and_pointer_barriers() {
    if let Ok(mode) = std::env::var(CHILD) {
        child(&mode);
    }
    for rolled in [false, true] {
        let reference = tempdir().unwrap();
        let (net, t) = prepare(reference.path(), rolled);
        drop(net);
        for point in ["generation", "staged", "published", "returned"] {
            let tmp = tempdir().unwrap();
            let mode = format!("v{}-{point}", if rolled { 2 } else { 1 });
            interrupt(tmp.path(), &mode);
            let db = path(tmp.path(), 1);
            let strict = || {
                Host::recover_compacted(
                    &db,
                    identity(1),
                    (G, t.progress),
                    &t.next,
                    id(90),
                    Audit::default(),
                )
            };
            let reconcile = || {
                Host::reconcile(
                    &db,
                    identity(1),
                    (G, t.progress),
                    t.previous.as_ref(),
                    &t.next,
                    id(91),
                    Audit::default(),
                )
            };
            let mut ready = if point == "returned" {
                strict().unwrap()
            } else {
                assert!(strict().is_err());
                assert!(
                    Host::recover_exact(
                        &db,
                        identity(1),
                        &[(G, t.progress)],
                        id(92),
                        Audit::default()
                    )
                    .is_err()
                );
                if point == "published" {
                    let image = db.join(format!("roll-{:016x}/image", t.next[0].statement().index));
                    let good = fs::read(&image).unwrap();
                    fs::write(&image, b"damaged").unwrap();
                    assert!(reconcile().is_err(), "no fallback to the old generation");
                    fs::write(&image, good).unwrap();
                }
                reconcile().unwrap()
            };
            let expected = if matches!(point, "published" | "returned") {
                t.next[0].statement().index
            } else {
                t.previous.map_or(0, |p| p[0].statement().index)
            };
            assert_eq!(ready.floor(G).unwrap(), expected);
            assert_eq!(ready.status(G).unwrap().progress, t.progress);
            assert_eq!(ready.local().unwrap(), &t.model);
            assert!(ready.can_propose(G).unwrap());
            assert_eq!(db.read_dir().unwrap().count(), 2);
            if matches!(point, "generation" | "staged") {
                // The other two processes died too. Rebuild a cut older
                // than the current tip using only retained local history
                // and the independently retained all-voter certificate.
                assert!(matches!(ready.compact(G, &t.next), Err(Error::Unavailable)));
                ready
                    .rebuild_candidate(G, &t.next, Audit::default())
                    .unwrap();
                ready.compact(G, &t.next).unwrap();
                assert_eq!(ready.local().unwrap(), &t.model);
                assert_eq!(ready.status(G).unwrap().progress, t.progress);
                drop(ready);
                ready = strict().unwrap();
                assert_eq!(ready.local().unwrap(), &t.model);
            }
            assert_eq!(ready.prove(G).unwrap().statement().index, t.progress.commit);
            println!("ROLL,{mode}");
        }
    }
}

const PADDING: usize = 2 * CHUNK_BYTES + 17;

fn padded() -> Audit {
    Audit {
        padding: PADDING,
        ..Audit::default()
    }
}

fn behind(
    root: &Path,
    upgraded: bool,
    each: u64,
) -> (Net, Certificate, InstallPlan, Request, Sender) {
    let mut net = Net::padded(root, PADDING);
    net.write(1, 3, 0);
    net.converge(1);
    let previous = upgraded.then(|| {
        let proofs = net.proofs();
        net.roll_all(&proofs);
        Certificate::unanimous(&proofs).unwrap()
    });
    let old = net.tip(3);
    drop(net.nodes.remove(&3).unwrap());
    let mut current = None;
    for _ in 0..3 {
        net.write(1, each, 3);
        for _ in 0..2 {
            net.deliver(1, Event::Tick, 3);
        }
        let receipts = [1, 2].map(|n| net.host(n).prove(G).unwrap());
        let votes = Certificate::new(VOTERS.map(identity), &receipts).unwrap();
        for n in [1, 2] {
            let candidate = net.host(n).candidate(G).unwrap().1.to_vec();
            let prior = net.tip(n);
            net.host(n).compact_certified(G, &votes).unwrap();
            assert_eq!(net.tip(n), prior);
            assert_eq!(net.host(n).export_snapshot(G, &votes).unwrap(), candidate);
        }
        current = Some(votes);
    }
    let votes = current.unwrap();
    net.write(1, 4, 3);
    let db = path(root, 3);
    let stale = match previous.as_ref() {
        Some(cert) => Host::recover_certified(&db, identity(3), (G, old), cert, id(33), padded()),
        None => Host::recover_exact(&db, identity(3), &[(G, old)], id(33), padded()),
    }
    .unwrap();
    net.nodes.insert(3, stale);
    for _ in 0..40 {
        net.deliver(1, Event::Tick, 0);
        if let Some(request) = net
            .host(1)
            .snapshot_requests(G)
            .unwrap()
            .into_iter()
            .find(|r| r.target == 3)
        {
            let sender = net.host(1).open_snapshot(request, &votes).unwrap();
            assert_eq!(sender.ticket().index, votes.index());
            assert_eq!(sender.fragments().len(), 3);
            assert!(matches!(
                net.host(1).open_snapshot(request, &votes),
                Err(Error::Busy)
            ));
            let plan = InstallPlan::new(
                identity(3),
                (G, net.tip(3)),
                previous.as_ref(),
                identity(1),
                &votes,
                sender.ticket(),
            )
            .unwrap();
            assert!(plan.begin(&db).is_err());
            drop(net.nodes.remove(&3).unwrap());
            return (net, votes, plan, request, sender);
        }
    }
    panic!("RawNode never requested a certified snapshot");
}

#[test]
fn catchup_two_members_continue_then_third_rejoins_via_certified_snapshot() {
    let root = tempdir().unwrap();
    let (mut net, votes, plan, request, sender) = behind(root.path(), true, 96);
    assert!(net.tip(1).commit > MAX_SLOTS);
    let db = path(root.path(), 3);
    let mut receiver = plan.begin(&db).unwrap();
    for chunk in sender.fragments() {
        receiver.push(identity(1), chunk).unwrap();
    }
    let (restored, ack) = receiver.finish(id(35), padded()).unwrap();
    assert_eq!(restored.floor(G).unwrap(), votes.index());
    assert_eq!(restored.status(G).unwrap().progress, plan.progress());
    assert_eq!(ack.statement(), (sender.ticket(), plan.progress()));
    net.nodes.insert(3, restored);
    net.host(1).snapshot_accepted(ack).unwrap();
    assert!(net.host(1).snapshot_accepted(ack).is_err());
    assert!(net.host(1).snapshot_failed(request).is_err());
    net.converge(1);
    assert_eq!(net.model(3).commands, 3 + 3 * 96 + 4);
    net.write(1, 2, 0);
    net.converge(1);
    let tip = net.tip(3);
    drop(net.nodes.remove(&3));
    let cold =
        Host::recover_certified(&db, identity(3), (G, tip), &votes, id(36), padded()).unwrap();
    assert_eq!(cold.local().unwrap(), net.model(1));
    println!("ROLL,third-rejoins");
}

#[test]
fn catchup_bad_fragments_do_not_change_the_old_volume_or_allow_stale_ack() {
    let root = tempdir().unwrap();
    let (mut net, votes, plan, request, sender) = behind(root.path(), false, 1);
    let db = path(root.path(), 3);
    let before = fs::read(db.join("checkpoint")).unwrap();
    let fragments: Vec<_> = sender.fragments().collect();
    for malformed in [
        "late",
        "repeat",
        "omitted",
        "oversize",
        "checksum",
        "stale",
        "wrong volume",
    ] {
        let mut reader = plan.begin(&db).unwrap();
        assert!(plan.begin(&db).is_err());
        let mut bad = fragments[0];
        let overflow = vec![1u8; CHUNK_BYTES + 1];
        let mut source = identity(1);
        match malformed {
            "late" => bad = fragments[2],
            "repeat" => reader.push(source, bad).unwrap(),
            "omitted" => {
                reader.push(source, bad).unwrap();
                assert!(reader.finish(id(40), padded()).is_err());
                assert_eq!(before, fs::read(db.join("checkpoint")).unwrap());
                continue;
            }
            "oversize" => bad.bytes = &overflow,
            "checksum" => bad.checksum[0] ^= 1,
            "stale" => bad.ticket.boot = id(43),
            _ => source.volume_incarnation = id(888),
        }
        assert!(reader.push(source, bad).is_err(), "{malformed}");
        assert!(reader.finish(id(41), padded()).is_err());
        assert_eq!(before, fs::read(db.join("checkpoint")).unwrap());
    }
    net.host(1).snapshot_failed(request).unwrap();
    let mut receiver = plan.begin(&db).unwrap();
    for chunk in sender.fragments() {
        receiver.push(identity(1), chunk).unwrap();
    }
    let (node, late) = receiver.finish(id(42), padded()).unwrap();
    assert_eq!(node.floor(G).unwrap(), votes.index());
    assert!(Receipt::authenticated(identity(2), sender.ticket(), plan.progress()).is_err());
    assert!(net.host(1).snapshot_accepted(late).is_err());
    // A later genuine append response is still required after timeout.
    net.nodes.insert(3, node);
    for _ in 0..10 {
        net.deliver(1, Event::Tick, 0);
        if let Some(retry) = net.host(1).snapshot_requests(G).unwrap().first().copied() {
            let refreshed = net.host(1).open_snapshot(retry, &votes).unwrap();
            assert_ne!(refreshed.ticket().sequence, sender.ticket().sequence);
            let before = net.tip(3);
            let receipt = net
                .host(3)
                .confirm_snapshot(identity(1), &votes, refreshed.ticket())
                .unwrap();
            assert_eq!(net.tip(3), before);
            net.host(1).snapshot_accepted(receipt).unwrap();
            net.converge(1);
            println!("ROLL,reconfirm");
            return;
        }
    }
    panic!("timed-out snapshot neither retried nor reconfirmed");
}

fn install_child(root: &Path, mode: &str) -> ! {
    let (mut net, _, plan, _, sender) = behind(root, true, 1);
    let mut receiver = plan.begin(&path(root, 3)).unwrap();
    for part in sender.fragments() {
        receiver.push(identity(1), part).unwrap();
    }
    let (_host, ack) = receiver
        .finish_with(id(71), padded(), &mut |phase| {
            if (phase == RollPhase::PointerStaged && mode == "install-staged")
                || (phase == RollPhase::PointerDurable && mode == "install-published")
            {
                parked(root, mode);
            }
        })
        .unwrap();
    assert_eq!(mode, "install-acked");
    net.host(1).snapshot_accepted(ack).unwrap();
    parked(root, mode)
}

#[test]
fn catchup_kill_reconciles_exact_old_and_new_tips_even_if_confirmation_was_lost() {
    let reference = tempdir().unwrap();
    let (net, votes, plan, _, _) = behind(reference.path(), true, 1);
    let old = fs::read(path(reference.path(), 3).join("checkpoint")).unwrap();
    drop(net);
    for mode in ["install-staged", "install-published", "install-acked"] {
        let tmp = tempdir().unwrap();
        interrupt(tmp.path(), mode);
        let db = path(tmp.path(), 3);
        let (node, receipt) = Host::reconcile_install(&db, &plan, id(72), padded()).unwrap();
        assert_eq!(receipt.is_some(), mode != "install-staged");
        if let Some(receipt) = receipt {
            assert_eq!(receipt.statement().1, plan.progress());
            assert_eq!(node.status(G).unwrap().progress, plan.progress());
            assert_eq!(node.floor(G).unwrap(), votes.index());
            assert_eq!(node.local().unwrap().commands, 6);
        } else {
            assert_eq!(fs::read(db.join("checkpoint")).unwrap(), old);
            assert_eq!(node.local().unwrap().commands, 3);
        }
        assert_eq!(db.read_dir().unwrap().count(), 2);
        println!("ROLL,{mode}");
    }
}

#[test]
fn catchup_disk_damage_around_transfer_ack_never_selects_an_older_image() {
    for after_ack in [false, true] {
        let tmp = tempdir().unwrap();
        let (mut net, votes, plan, _, sender) = behind(tmp.path(), true, 1);
        let db = path(tmp.path(), 3);
        let img = db.join(format!("roll-{:016x}/image", votes.index()));
        let mut reader = plan.begin(&db).unwrap();
        for part in sender.fragments() {
            reader.push(identity(1), part).unwrap();
        }
        let outcome = reader.finish_with(id(80), padded(), &mut |phase| {
            if !after_ack && phase == RollPhase::PointerDurable {
                fs::write(&img, b"damaged before response").unwrap();
            }
        });
        if after_ack {
            let (active, ack) = outcome.unwrap();
            net.host(1).snapshot_accepted(ack).unwrap();
            drop(active);
            fs::write(&img, b"damaged after response").unwrap();
        } else {
            assert!(outcome.is_err());
            assert_eq!(db.read_dir().unwrap().count(), 3);
        }
        assert!(Host::reconcile_install(&db, &plan, id(81), padded()).is_err());
        assert!(
            Host::recover_certified(
                &db,
                identity(3),
                (G, plan.progress()),
                &votes,
                id(82),
                padded()
            )
            .is_err()
        );
        net.write(1, 3, 3);
        let tip = net.tip(1);
        let mut replay = Progress {
            term: tip.term,
            last_index: votes.index(),
            last_term: votes.anchor().term,
            digest: votes.anchor().digest,
            ..Default::default()
        };
        for i in votes.index() + 1..=tip.commit {
            replay = replay
                .extend_verified(&net.host(1).committed_entry(G, i).unwrap())
                .unwrap();
        }
        assert_eq!(replay.digest, tip.digest);
        assert_eq!(replay.commit, 0);
        println!("ROLL,damage-{after_ack}");
    }
}
