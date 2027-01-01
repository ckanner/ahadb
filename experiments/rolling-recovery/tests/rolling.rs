//! Three real Hosts and separate durable roots, with deterministic delivery.
//! The driver alone implements election, persistence, voting and application.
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
        Ok(bytes)
    }

    fn restore(&mut self, group: Group, index: u64, bytes: &[u8]) -> Result<()> {
        assert_eq!(bytes.len(), 88);
        self.through = index;
        self.commands = u64::from_be_bytes(bytes[48..56].try_into().unwrap());
        self.chain.copy_from_slice(&bytes[56..]);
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
        let nodes = VOTERS
            .into_iter()
            .map(|n| {
                let host = Host::create(&path(root, n), identity(n), &[G], id(n), Audit::default())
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
    let lock = File::open(path(root, 1)).unwrap().try_lock();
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
