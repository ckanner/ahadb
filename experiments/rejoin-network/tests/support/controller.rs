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
                "lagging_voter",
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
            .recv_timeout(Duration::from_secs(45))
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
    signing: Option<[Signing; 3]>,
    launches: [u32; 3],
    ports: [u16; 3],
    deadline: Instant,
    owner: u64,
}

impl Cluster {
    fn new(owner: u64, signed: bool) -> Self {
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
        let seed = Seed::new(authority(owner), windows(), limits(), TASKS).unwrap();
        let signing = signed.then(|| {
            let private = ALL.map(|_| KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap());
            let public_keys = private
                .each_ref()
                .map(|k| k.public_key_raw().try_into().unwrap());
            let approved = enrollment(seed.digest(), public_keys).digest().unwrap();
            private.map(|key| Signing {
                approved,
                public_keys,
                pkcs8: key.serialize_der(),
            })
        });
        Self {
            signing,
            peers: BTreeMap::new(),
            root: tempfile::tempdir().unwrap(),
            seed,
            ca,
            keys,
            launches: [1; 3],
            ports: [0; 3],
            deadline: Instant::now() + Duration::from_secs(2700),
            owner,
        }
    }

    fn start(&mut self, n: u64, prior: Option<Witness>, fault: u8) {
        if prior.is_some() {
            self.launches[slot(n)] += 1;
        }
        let original = self.seed.baseline();
        let instance = Replica::start(Initial {
            signing: self.signing.as_ref().map(|keys| keys[slot(n)].clone()),
            n,
            owner: self.owner,
            fault,
            root: self.root.path().join(n.to_string()),
            ports: self.ports,
            launches: self.launches,
            ca: self.ca.clone(),
            key: self.keys[slot(n)].1.clone(),
            certs: ALL.map(|m| self.keys[slot(m)].0.clone()),
            scope: original.scope,
            baseline: original.image.to_vec(),
            digest: self.seed.digest(),
            prior,
        });
        self.ports = instance.state.ports;
        assert!(self.peers.insert(n, instance).is_none());
    }

    fn snapshot(&self, n: u64) -> &State {
        &self.peers[&n].state
    }
    fn tip(&self, n: u64) -> Witness {
        self.snapshot(n).witness.unwrap()
    }
    fn send(&mut self, n: u64, cmd: Command) {
        assert!(Instant::now() < self.deadline, "global deadline");
        self.peers.get_mut(&n).unwrap().send(cmd);
    }

    fn wait(&mut self, phase: &str, until: impl Fn(&Self) -> bool) {
        let end = Instant::now() + Duration::from_secs(65);
        while !until(self) {
            if Instant::now() > end {
                for (id, p) in &self.peers {
                    let s = &p.state;
                    eprintln!(
                        "{phase} node={id} term={} commit={} floor={} intent={} active={} fault={} connected={:?}",
                        self.tip(*id).term,
                        self.tip(*id).commit,
                        s.floor,
                        s.intent,
                        s.active,
                        s.fault,
                        s.connected
                    );
                }
                panic!("timeout {phase}")
            }
            for n in ALL {
                if self.peers.contains_key(&n) {
                    self.send(n, Probe);
                }
            }
            thread::sleep(Duration::from_millis(15));
        }
    }

    fn ready(&mut self, which: &[u64], campaign: Option<u64>) {
        self.wait("three authenticated lanes to each live peer", |c| {
            which.iter().all(|n| {
                c.peers
                    .keys()
                    .filter(|b| *b != n)
                    .all(|b| c.snapshot(*n).connected[slot(*b)] == Some(c.launches[slot(*b)]))
            })
        });
        for &n in which.iter().filter(|&&n| Some(n) != campaign) {
            self.send(n, Serve(false));
        }
        if let Some(n) = campaign {
            self.send(n, Serve(true));
        }
    }

    fn drain(&mut self, leader: u64) {
        self.wait("exact committed suffix after rolling", |c| {
            let tip = c.tip(leader);
            let cut =
                1 + tip.commit.saturating_sub(1) / ahadb_rotation::WINDOW * ahadb_rotation::WINDOW;
            tip.last == tip.commit
                && c.peers.keys().all(|&n| {
                    let p = c.tip(n);
                    let s = c.snapshot(n);
                    p.last == tip.last
                        && p.commit == tip.commit
                        && p.digest == tip.digest
                        && p.term == tip.term
                        && s.floor == cut
                        && s.intent == 0
                })
        });
    }

    fn kill(&mut self, n: u64) -> Witness {
        self.peers.remove(&n).unwrap().kill()
    }

    fn issue(&mut self, n: u64, first: u32, width: u32, lookup: bool) -> Vec<String> {
        self.send(
            n,
            Issue {
                first,
                width,
                lookup,
            },
        );
        let replies = std::mem::take(&mut self.peers.get_mut(&n).unwrap().state.replies);
        assert_eq!(replies.len(), width as usize);
        replies
    }

    fn write(&mut self, n: u64, width: u32, originals: &mut Vec<String>) {
        let first = originals.len() as u32 + 1;
        originals.extend(self.issue(n, first, width, false));
    }
}

fn image_size(c: &Cluster, leader: u64, goal: u64, width: u32) -> u64 {
    let base = c
        .root
        .path()
        .join(leader.to_string())
        .join(format!("roll-{goal:016x}"));
    let bytes = std::fs::metadata(base.join("image")).unwrap().len();
    if width > 1 {
        assert!(bytes > ahadb_consensus::CHUNK_BYTES as u64);
    }
    bytes
}

pub fn scenario() {
    let lag = match std::env::var("AHADB_REJOIN_OFFLINE").as_deref() {
        Err(std::env::VarError::NotPresent) | Ok("3") => 3,
        Ok("1") => 1,
        Ok("2") => 2,
        _ => panic!("expected 1, 2 or 3"),
    };
    let width = match std::env::var("AHADB_REJOIN_PROFILE").as_deref() {
        Err(std::env::VarError::NotPresent) | Ok("single") => 1,
        Ok("multipart") => 16,
        _ => panic!("expected single or multipart"),
    };
    let signed = match std::env::var("AHADB_REJOIN_ATTESTED").as_deref() {
        Err(std::env::VarError::NotPresent) => None,
        Ok("1") => Some(true),
        Ok("resume") => Some(false),
        Ok("all") => {
            run(lag, width, None);
            run(lag, width, Some(true));
            run(2, 1, Some(false));
            return;
        }
        _ => panic!("expected 1, resume or all"),
    };
    run(lag, width, signed);
}

fn run(lag: u64, width: u32, signed: Option<bool>) {
    let mode = match signed {
        None => "online",
        Some(true) => "attested",
        Some(false) => "resume",
    };
    let leader = lag % 3 + 1;
    let peer = leader % 3 + 1;
    let start = Instant::now();
    let mut c = Cluster::new(leader, signed.is_some());
    for n in [3, 2, 1] {
        c.start(n, None, 0);
    }
    c.ready(&ALL, Some(leader));
    c.wait("original owner", |c| c.snapshot(leader).active == 1);
    let mut receipts = Vec::new();
    c.write(leader, width, &mut receipts);
    c.drain(leader);
    let mut old = c.kill(lag);
    println!(
        "offline={lag} leader={leader} start={} width={width}",
        old.commit
    );
    for i in 0..260 {
        c.write(leader, width, &mut receipts);
        if i % 64 == 63 {
            println!(
                "admitted={} commit={} floor={} elapsed={:?}",
                receipts.len(),
                c.tip(leader).commit,
                c.snapshot(leader).floor,
                start.elapsed()
            );
        }
    }
    assert!(c.tip(leader).commit > old.last + ahadb_consensus::MAX_SLOTS);
    let (goal, bytes, peer_tip) = if let Some(crash) = signed {
        // The two witnesses were both online for the committed cut, not
        // for the outage, the election, or the installation that follows.
        c.drain(leader);
        let goal = c.snapshot(leader).floor;
        assert!(goal > old.last);
        let bytes = image_size(&c, leader, goal, width);
        let peer_tip = c.kill(peer);
        let mut current = c.kill(leader);
        assert_eq!(current.last, current.commit);
        assert_eq!(peer_tip.digest, current.digest);
        if crash {
            for phase in [1, 2] {
                c.start(leader, Some(current), 0);
                c.start(lag, Some(old), phase);
                assert_eq!(c.tip(lag), old);
                c.ready(&[lag, leader], Some(leader));
                c.wait("new term stalled on installation", |c| {
                    c.snapshot(lag).fault == phase
                });
                c.send(leader, Probe);
                let candidate = c.tip(leader);
                let follower = c.tip(lag);
                assert_eq!(c.snapshot(lag).intent, goal);
                assert_eq!(follower.commit, old.commit);
                assert_eq!(follower.last, old.last);
                assert_eq!(follower.digest, old.digest);
                assert_eq!(follower.vote, leader);
                assert_eq!(follower.term, candidate.term);
                assert!(candidate.term > current.term);
                assert_eq!(candidate.commit, current.commit);
                assert!(candidate.last > candidate.commit);
                assert_eq!(c.snapshot(leader).active, 0);
                assert_eq!(c.snapshot(lag).active, 0);
                println!(
                    "attested=1 offline_witness={peer} phase={phase} prior={} intent={goal} term={} vote={} donor_commit={} donor_last={}",
                    old.commit, follower.term, follower.vote, candidate.commit, candidate.last
                );
                old = c.kill(lag);
                current = c.kill(leader);
            }
        }
        c.start(leader, Some(current), 0);
        c.start(lag, Some(old), 0);
        assert_eq!(c.snapshot(lag).intent, 0);
        let repaired = c.tip(lag);
        if crash {
            assert_eq!(c.snapshot(lag).floor, goal);
            assert_eq!(
                (repaired.term, repaired.vote, repaired.commit),
                (old.term, old.vote, goal)
            );
        } else {
            assert_eq!(repaired, old);
        }
        c.ready(&[lag, leader], Some(leader));
        c.wait("attested restart and current-term read barrier", |c| {
            c.snapshot(leader).active == 1
        });
        c.drain(leader);
        assert!(c.tip(lag).term > current.term);
        assert!(c.tip(lag).commit > current.commit);
        assert_eq!(c.snapshot(lag).floor, goal);
        println!(
            "attested=1 offline_witness={peer} prior={} term={} commit={} floor={goal}",
            old.commit,
            c.tip(lag).term,
            c.tip(lag).commit
        );
        for _ in 0..6 {
            c.write(leader, width, &mut receipts);
        }
        (goal, bytes, peer_tip)
    } else {
        let (mut goal, mut bytes) = (0, 0);
        for phase in [1, 2] {
            // The online pair can rotate during the first suspension. Pin the
            // exact current source generation *before* each fresh authorization.
            c.drain(leader);
            let current = c.snapshot(leader).floor;
            assert!(current >= goal && current > old.last);
            goal = current;
            bytes = image_size(&c, leader, goal, width);
            c.start(lag, Some(old), phase);
            assert_eq!(c.tip(lag), old);
            c.ready(&[lag], None);
            c.wait("fenced before or after the selector switch", |c| {
                c.snapshot(lag).fault == phase
            });
            let stopped = c.snapshot(lag).revision;
            assert_eq!(c.tip(lag), old);
            assert_eq!(c.snapshot(lag).intent, goal);
            assert!(c.tip(lag).last < goal);
            let before = c.tip(leader).commit;
            for _ in 0..3 {
                c.write(leader, width, &mut receipts);
            }
            assert!(c.tip(leader).commit >= before + 3);
            c.send(lag, Probe);
            assert_eq!(c.snapshot(lag).revision, stopped);
            assert_eq!(c.tip(lag), old);
            assert_eq!(c.snapshot(lag).intent, goal);
            assert_eq!(c.snapshot(lag).active, 0);
            old = c.kill(lag);
            println!(
                "phase={phase} prior={} intent={goal} online_commit={} revision={stopped}",
                old.commit,
                c.tip(leader).commit
            );
        }
        c.start(lag, Some(old), 0);
        assert_eq!(c.snapshot(lag).floor, goal);
        assert_eq!(c.snapshot(lag).intent, 0);
        let repaired = c.tip(lag);
        assert_eq!(
            (repaired.term, repaired.vote, repaired.commit),
            (old.term, old.vote, goal)
        );
        c.ready(&[lag], None);
        c.drain(leader);
        (goal, bytes, c.kill(peer))
    };
    c.write(leader, width, &mut receipts);
    c.drain(leader);
    let recovered = c.kill(lag);
    assert!(recovered.commit > peer_tip.last);
    assert_eq!(c.kill(leader).digest, recovered.digest);
    // No live process remains. The formerly lagging voter is the only
    // eligible candidate, because the remaining peer lacks a decided batch.
    c.start(peer, Some(peer_tip), 0);
    c.start(lag, Some(recovered), 0);
    c.ready(&[lag, peer], Some(lag));
    c.wait("repaired owner fenced and activated", |c| {
        c.snapshot(lag).active == 2
    });
    for (i, expected) in receipts.chunks(16).enumerate() {
        assert_eq!(
            c.issue(lag, i as u32 * 16 + 1, expected.len() as u32, true),
            expected
        );
    }
    assert_eq!(c.issue(lag, 1, 1, false)[0], receipts[0]);
    let count = receipts.len();
    assert_eq!(count, 268 * width as usize);
    c.write(lag, width, &mut receipts);
    c.drain(lag);
    assert_eq!(
        c.issue(lag, count as u32 + 1, width, true),
        &receipts[count..]
    );
    println!(
        "verified={count} recovered_owner={lag} activation=2 floor={goal} image_bytes={bytes} post_commit={} elapsed={:?} mode={mode}",
        c.tip(lag).commit,
        start.elapsed()
    );
}
