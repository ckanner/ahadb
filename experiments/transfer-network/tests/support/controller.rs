use super::*;
use Command::*;
use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair, KeyUsagePurpose};
use std::{
    io::{BufRead, BufReader, Write},
    os::unix::process::ExitStatusExt,
    process::{Child, ChildStdin, Command as Process, Stdio},
    sync::mpsc::{self, Receiver},
    thread,
    time::{Duration, Instant},
};

struct Replica {
    child: Child,
    input: ChildStdin,
    output: Receiver<State>,
    state: State,
}

impl Replica {
    fn start(spec: Initial) -> Self {
        let mut child = Process::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "authenticated_rejoin",
                "--nocapture",
                "--test-threads=1",
            ])
            .env(WORKER, "1")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut input = child.stdin.take().unwrap();
        let stdout = child.stdout.take().unwrap();
        let (tx, output) = mpsc::sync_channel(1);
        thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                let s = line.unwrap();
                if let Some((_, data)) = s.split_once(LINE) {
                    let report = serde_json::from_str(data).unwrap();
                    if tx.send(report).is_err() {
                        break;
                    }
                }
            }
        });
        // Ephemeral keys and the single original SQL baseline never appear
        // in argv, the environment or test output.
        writeln!(input, "{}", serde_json::to_string(&spec).unwrap()).unwrap();
        let mut worker = Self {
            child,
            input,
            output,
            state: State::default(),
        };
        worker.read();
        worker
    }

    fn read(&mut self) {
        self.state = self
            .output
            .recv_timeout(Duration::from_secs(15))
            .expect("worker report");
    }

    fn send(&mut self, cmd: Command) {
        writeln!(self.input, "{}", serde_json::to_string(&cmd).unwrap()).unwrap();
        self.read();
    }

    fn kill(mut self) -> Witness {
        let tip = self.state.witness.expect("kill while installed");
        self.child.kill().unwrap();
        assert_eq!(self.child.wait().unwrap().signal(), Some(9));
        tip
    }
}

impl Drop for Replica {
    fn drop(&mut self) {
        if let Ok(None) = self.child.try_wait() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

struct Cluster {
    peers: BTreeMap<u64, Replica>,
    root: tempfile::TempDir,
    seed: Seed,
    ca: Vec<u8>,
    keys: [(Vec<u8>, Vec<u8>); 3],
    launches: [u32; 3],
    ports: [u16; 3],
    deadline: Instant,
}

impl Cluster {
    fn new() -> Self {
        let mut root = CertificateParams::new(Vec::new()).unwrap();
        root.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        root.key_usages = vec![
            KeyUsagePurpose::KeyCertSign,
            KeyUsagePurpose::DigitalSignature,
            KeyUsagePurpose::CrlSign,
        ];
        let signing = KeyPair::generate().unwrap();
        let ca = root.self_signed(&signing).unwrap().der().to_vec();
        let issuer = Issuer::new(root, signing);
        let keys = ALL.map(|n| {
            let host = identity(n);
            let link = peer::Link {
                local: host.node,
                deployment: host.deployment,
                remote: id(u128::from(n % 3 + 1)),
            };
            let cert = CertificateParams::new(vec![link.server_name()]).unwrap();
            let key = KeyPair::generate().unwrap();
            (
                cert.signed_by(&key, &issuer).unwrap().der().to_vec(),
                key.serialize_der(),
            )
        });
        let seed = Seed::new(authority(), windows(), limits(), TASKS).unwrap();
        let mut c = Self {
            peers: BTreeMap::new(),
            root: tempfile::tempdir().unwrap(),
            seed,
            ca,
            keys,
            launches: [1; 3],
            ports: [0; 3],
            deadline: Instant::now() + Duration::from_secs(150),
        };
        for n in [3, 2, 1] {
            c.start(n, None);
        }
        c.wait("initial mTLS mesh", Self::connected);
        c
    }

    fn start(&mut self, n: u64, prior: Option<Witness>) {
        if prior.is_some() {
            self.launches[slot(n)] += 1;
        }
        let baseline = self.seed.baseline();
        let actor = Replica::start(Initial {
            n,
            root: self.root.path().join(n.to_string()),
            ports: self.ports,
            launches: self.launches,
            ca: self.ca.clone(),
            key: self.keys[slot(n)].1.clone(),
            certs: ALL.map(|i| self.keys[slot(i)].0.clone()),
            scope: baseline.scope,
            baseline: baseline.image.to_vec(),
            digest: self.seed.digest(),
            prior,
        });
        self.ports = actor.state.ports;
        assert!(self.peers.insert(n, actor).is_none());
        if let Some(expected) = prior {
            assert_eq!(self.tip(n), expected);
        }
    }

    fn kill(&mut self, n: u64) -> Witness {
        let prior = self.peers.remove(&n).unwrap().kill();
        self.wait("disconnect retired process", |c| {
            c.peers
                .values()
                .all(|p| p.state.generations[slot(n)] == [None; 3])
        });
        prior
    }

    fn send(&mut self, n: u64, cmd: Command) {
        assert!(Instant::now() < self.deadline, "global deadline");
        self.peers.get_mut(&n).unwrap().send(cmd);
    }

    fn snapshot(&self, n: u64) -> &State {
        &self.peers[&n].state
    }

    fn tip(&self, n: u64) -> Witness {
        self.snapshot(n).witness.unwrap()
    }

    fn connected(&self) -> bool {
        for &a in self.peers.keys() {
            for &b in self.peers.keys().filter(|&&b| b > a) {
                if self.snapshot(a).launches[slot(b)] != Some(self.launches[slot(b)])
                    || self.snapshot(b).launches[slot(a)] != Some(self.launches[slot(a)])
                {
                    return false;
                }
                let pair = self.snapshot(a).generations[slot(b)];
                if pair != self.snapshot(b).generations[slot(a)]
                    || !pair
                        .iter()
                        .all(|g| g.is_some_and(|x| x >> 32 == u64::from(self.launches[slot(a)])))
                {
                    return false;
                }
            }
        }
        true
    }

    fn cycle(&mut self) {
        for n in ALL {
            if self.peers.contains_key(&n) {
                self.send(n, Poll);
            }
        }
        thread::sleep(Duration::from_millis(2));
    }

    fn wait(&mut self, phase: &str, complete: impl Fn(&Self) -> bool) {
        let end = Instant::now() + Duration::from_secs(15);
        while !complete(self) {
            if Instant::now() >= end {
                for (&n, p) in &self.peers {
                    eprintln!(
                        "{phase} node {n} ready {} commit {:?} floor {} chunks {} ack {} pending {}",
                        p.state.ready,
                        p.state.witness.map(|w| w.commit),
                        p.state.floor,
                        p.state.chunks,
                        p.state.confirmed,
                        p.state.pending.is_some()
                    );
                }
                panic!("timeout waiting for {phase}");
            }
            self.cycle();
        }
    }

    fn query(&mut self, n: u64, q: Command) -> Reply {
        self.send(n, q);
        self.wait("quorum ReadIndex", |c| c.snapshot(n).reply.is_some());
        self.snapshot(n).reply.clone().unwrap()
    }

    fn apply(&mut self, n: u64, cmd: Command) -> u64 {
        let index = self.tip(n).last + 1;
        self.send(n, cmd);
        assert_eq!(self.snapshot(n).admitted, index);
        self.wait("committed and applied", |c| c.tip(n).commit == index);
        let Reply::Applied(cut) = self.query(n, Resolve) else {
            panic!("unresolved write")
        };
        self.settle(n);
        cut
    }

    fn settle(&mut self, n: u64) {
        self.send(n, Tick);
        self.wait("every live replica matches the committed suffix", |c| {
            let expected = c.tip(n);
            c.peers.values().all(|p| {
                p.state.witness.is_some_and(|w| {
                    w.last == expected.commit
                        && w.commit == expected.commit
                        && w.digest == expected.digest
                })
            })
        });
    }

    fn verify(&mut self, n: u64, task: u16, created: u64, now: u64) -> Vec<u8> {
        let Reply::Result(cut, bytes) = self.query(n, Lookup(task)) else {
            panic!("missing receipt")
        };
        assert_eq!(cut, created);
        assert_eq!(bytes.len(), 15);
        assert_eq!(bytes[0], 1);
        assert_eq!(bytes[1..3], task.to_be_bytes());
        assert_eq!(bytes[3..7], 1u32.to_be_bytes());
        let stamp = i64::from_be_bytes(bytes[7..].try_into().unwrap());
        assert_eq!(self.query(n, Row(task)), Reply::Row(now, task, 1, stamp));
        bytes
    }

    fn offer(&mut self) -> Intent {
        for _ in 0..8 {
            self.send(1, Tick);
            for _ in 0..5 {
                self.cycle();
                if self.snapshot(1).requested {
                    break;
                }
            }
            if self.snapshot(1).requested {
                break;
            }
        }
        assert!(
            self.snapshot(1).requested,
            "Raft never requested a snapshot"
        );
        self.send(1, Offer);
        self.wait("transfer manifest", |c| c.snapshot(3).pending.is_some());
        let plan = self.snapshot(3).pending.unwrap();
        assert_eq!(plan.from, 1);
        assert_eq!(plan.index, self.snapshot(1).floor);
        assert_eq!(plan.sequence, self.snapshot(1).last_offer);
        assert_eq!(plan.prior, self.tip(3));
        assert!(plan.index > plan.prior.last);
        assert!(plan.length as usize > raft::CHUNK_BYTES);
        plan
    }
}

pub fn scenario() {
    let mut c = Cluster::new();
    let stable = c.snapshot(2).generations[slot(3)];
    let old = c.kill(1);
    c.start(1, Some(old));
    c.wait("dialer relaunch", Cluster::connected);
    assert_eq!(c.snapshot(2).generations[slot(3)], stable);
    c.send(1, Campaign);
    c.wait("initial leader", |c| c.snapshot(1).ready);
    c.settle(1);
    assert_eq!(c.query(1, Inspect), Reply::Head(0, true));
    let first = c.apply(1, Write(1));
    let before = c.verify(1, 1, first, first);
    let active = c.snapshot(1).generations[slot(2)];
    let lagging = c.kill(3);
    for task in [32, 40, 48, 56] {
        c.apply(1, Batch(task));
    }
    let second = c.apply(1, Write(2));
    let during = c.verify(1, 2, second, second);
    let cut = c.tip(1).commit;
    for n in [1, 2] {
        c.send(n, Prove);
        c.send(n, SendProof(3 - n));
    }
    c.wait("two independently delivered proofs", |c| {
        [1, 2]
            .iter()
            .all(|&n| c.snapshot(n).proofs == [Some(cut), Some(cut), None])
    });
    for n in [1, 2] {
        c.send(n, Compact);
        assert_eq!(c.snapshot(n).floor, cut);
    }
    let third = c.apply(1, Write(3));
    let suffix = c.verify(1, 3, third, third);
    c.start(3, Some(lagging));
    c.wait("listener relaunch", Cluster::connected);
    assert_eq!(c.snapshot(1).generations[slot(2)], active);
    for n in [1, 2] {
        c.send(n, SendProof(3));
    }
    c.wait("two authenticated sources on returning node", |c| {
        c.snapshot(3).proofs == [Some(cut), Some(cut), None]
    });

    let abandoned = c.offer();
    c.send(1, Reset(3));
    c.wait("new catch-up generation", |c| {
        c.connected()
            && c.snapshot(3).pending.is_none()
            && c.snapshot(3).generations[slot(1)][2].is_some_and(|g| g > abandoned.generation)
    });
    let plan = c.offer();
    assert!(plan.sequence > abandoned.sequence);
    assert!(plan.generation > abandoned.generation);
    assert_eq!(plan.state, abandoned.state);
    // Hold the offer while quorum reads continue on independent channels.
    assert_eq!(c.query(1, Inspect), Reply::Head(third, true));
    c.send(3, Begin(Box::new(plan)));
    c.wait("durable install and authenticated receipt", |c| {
        c.snapshot(1).confirmed == 1
    });
    assert_eq!(c.snapshot(3).floor, cut);
    assert_eq!(
        c.snapshot(3).chunks,
        (plan.length as usize).div_ceil(raft::CHUNK_BYTES) as u32
    );
    c.settle(1);
    assert_eq!(c.snapshot(1).generations[slot(2)], active);

    c.kill(1);
    c.send(3, Campaign);
    for _ in 0..raft::ELECTION_TICKS {
        c.send(2, Tick);
    }
    for _ in 0..(4 * raft::ELECTION_TICKS) {
        for _ in 0..4 {
            c.cycle();
        }
        if c.snapshot(3).ready {
            break;
        }
        assert!(!c.snapshot(2).ready, "unintended competing leader");
        c.send(3, Tick);
    }
    assert!(c.snapshot(3).ready, "returning voter not elected");
    c.settle(3);
    assert_eq!(c.query(3, Inspect), Reply::Head(third, true));
    let fenced = c.apply(3, Fence);
    assert_eq!(c.query(3, Inspect), Reply::Head(fenced, false));
    assert_eq!(c.apply(3, Activate), fenced);
    assert_eq!(c.verify(3, 1, first, fenced), before);
    assert_eq!(c.verify(3, 2, second, fenced), during);
    assert_eq!(c.verify(3, 3, third, fenced), suffix);
    let last = c.apply(3, Write(4));
    c.verify(3, 4, last, last);
    for replica in c.peers.values_mut() {
        writeln!(replica.input, "{}", serde_json::to_string(&Stop).unwrap()).unwrap();
        assert!(replica.child.wait().unwrap().success());
    }
    println!(
        "TRANSFER,rejoin,three_processes,two_votes,{}-byte-snapshot",
        plan.length
    );
}
