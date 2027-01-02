use super::*;
use Command::*;
use ahadb_rotation::WINDOW;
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
                "authenticated_rollovers",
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
    launches: [u32; 3],
    ports: [u16; 3],
    deadline: Instant,
    prepare: bool,
}

impl Cluster {
    fn new(prepare: bool) -> Self {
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
            deadline: Instant::now() + Duration::from_secs(2700),
            prepare,
        };
        for n in LIVE {
            c.start(n, None);
        }
        c.connect();
        c
    }

    fn start(&mut self, n: u64, prior: Option<Witness>) {
        if prior.is_some() {
            self.launches[slot(n)] += 1;
        }
        let baseline = self.seed.baseline();
        let actor = Replica::start(Initial {
            n,
            prepare: self.prepare,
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

    fn connect(&mut self) {
        let end = Instant::now() + Duration::from_secs(45);
        while !self.connected() {
            assert!(Instant::now() < end, "three authenticated channels");
            for n in LIVE {
                self.send(n, Probe);
            }
            thread::sleep(Duration::from_micros(250));
        }
    }

    fn cycle(&mut self) {
        for n in ALL {
            if self.peers.contains_key(&n) {
                self.send(n, Poll);
            }
        }
        thread::sleep(Duration::from_micros(250));
    }

    fn wait(&mut self, phase: &str, complete: impl Fn(&Self) -> bool) {
        let end = Instant::now() + Duration::from_secs(45);
        while !complete(self) {
            if Instant::now() >= end {
                for (&n, p) in &self.peers {
                    eprintln!(
                        "{phase} node={n} ready={} commit={:?} floor={}",
                        p.state.ready,
                        p.state.witness.map(|x| x.commit),
                        p.state.floor
                    );
                }
                panic!("timeout waiting for {phase}");
            }
            self.cycle();
        }
    }

    fn query(&mut self, cmd: Command) -> Reply {
        self.send(PRIMARY, cmd);
        self.wait("ReadIndex", |c| c.snapshot(PRIMARY).reply.is_some());
        self.snapshot(PRIMARY).reply.clone().unwrap()
    }

    fn elect(&mut self, cut: u64) {
        self.send(PRIMARY, Campaign);
        self.wait("leader", |c| c.snapshot(PRIMARY).ready);
        self.send(PRIMARY, Tick);
        assert_eq!(self.query(Inspect), Reply::View(cut));
    }

    fn submit(&mut self, start: u32, width: u32) -> Instant {
        let index = self.tip(PRIMARY).last + 1;
        self.send(PRIMARY, Write(start, width));
        let issued = Instant::now();
        assert_eq!(self.snapshot(PRIMARY).admitted, index);
        self.wait("committed and applied", |c| c.tip(PRIMARY).commit == index);
        issued
    }

    fn resolve(&mut self, start: u32, width: u32, origin: u64, current: u64) -> Vec<Vec<u8>> {
        let Reply::Batch(head, receipts) = self.query(Read(start, width)) else {
            panic!("missing ReadIndex batch")
        };
        assert_eq!(head, current);
        assert_eq!(receipts.len(), width as usize);
        receipts
            .into_iter()
            .enumerate()
            .map(|(i, (cut, ordinal, bytes))| {
                assert_eq!((cut, ordinal), (origin, i as u32));
                let claim = operation(start + i as u32).claim;
                assert_eq!(bytes.len(), 15);
                assert_eq!(bytes[0], 1, "expected an update");
                assert_eq!(bytes[1..3], claim.task.to_be_bytes());
                assert_eq!(bytes[3..7], (claim.expected + 1).to_be_bytes());
                bytes
            })
            .collect()
    }

    fn drained(&mut self) -> u64 {
        self.send(PRIMARY, Tick);
        let tip = self.tip(PRIMARY);
        assert_eq!(tip.commit, tip.last);
        let floor = 1 + (tip.commit - 1) / WINDOW * WINDOW;
        self.wait("both certified bases and the remaining suffix", |c| {
            LIVE.iter().all(|&n| {
                let s = c.snapshot(n);
                let p = c.tip(n);
                p.commit == tip.commit
                    && p.last == tip.last
                    && p.digest == tip.digest
                    && s.floor == floor
            })
        });
        assert!(floor > 1 + WINDOW);
        floor
    }

    fn cold_restart(&mut self, floor: u64) {
        let tips = LIVE.map(|n| self.peers.remove(&n).unwrap().kill());
        self.ports = [0; 3];
        for (n, tip) in LIVE.into_iter().zip(tips) {
            self.start(n, Some(tip));
            assert_eq!(self.snapshot(n).floor, floor);
            assert!(!self.snapshot(n).ready);
        }
        self.connect();
    }
}

pub fn scenario() {
    match std::env::var("AHADB_ROTATION_PUBLICATION").as_deref() {
        Err(std::env::VarError::NotPresent) | Ok("sync") => run(false),
        Ok("prepare") => run(true),
        Ok("both") => {
            run(false);
            run(true);
        }
        _ => panic!("expected sync, prepare or both"),
    }
}

fn run(prepare: bool) {
    let (members, width) = match std::env::var("AHADB_ROTATION_PROFILE").as_deref() {
        Err(std::env::VarError::NotPresent) | Ok("smoke") => (272u32, 1u32),
        Ok("long") => (57_600, 16),
        _ => panic!("expected smoke or long"),
    };
    let batches = members / width;
    assert_eq!(members, batches * width);
    let trace = std::env::var_os("AHADB_ROTATION_TRACE").is_some();
    let mut c = Cluster::new(prepare);
    c.elect(0);
    if prepare {
        c.wait("durable unpublished intent", |c| {
            LIVE.iter().all(|&n| c.snapshot(n).intent == Some(1))
        });
        for n in LIVE {
            assert_eq!(c.snapshot(n).floor, 0);
            assert_eq!(c.tip(n).commit, 1);
        }
        c.cold_restart(0);
        c.elect(0);
        c.wait("resumed first cut", |c| {
            LIVE.iter().all(|&n| c.snapshot(n).floor == 1)
        });
    }
    let mut receipts = Vec::with_capacity(members as usize);
    let mut elapsed = Vec::with_capacity(batches as usize);
    let begin = Instant::now();
    for i in 0..batches {
        let at = Instant::now();
        let start = 1 + i * width;
        let issued = c.submit(start, width);
        let committed = Instant::now();
        let cut = u64::from(i + 1);
        receipts.extend(c.resolve(start, width, cut, cut));
        elapsed.push(at.elapsed());
        if trace {
            let observed = LIVE.map(|n| c.snapshot(n).witness_ns);
            let rotation = LIVE.map(|n| c.snapshot(n).rotation_ns);
            let floors = LIVE.map(|n| c.snapshot(n).floor);
            println!(
                "sample cut={cut} width={width} issue_ns={} replicate_ns={} verify_ns={} observe_total_ns={observed:?} rotate_total_ns={rotation:?} floors={floors:?}",
                (issued - at).as_nanos(),
                (committed - issued).as_nanos(),
                committed.elapsed().as_nanos()
            );
        }
        if (i + 1).is_multiple_of(300) {
            println!(
                "completed={} floor={} elapsed={:?}",
                start + width - 1,
                c.snapshot(PRIMARY).floor,
                begin.elapsed()
            );
        }
    }
    let floor = c.drained();
    let writes = begin.elapsed();
    let peak = LIVE.map(|n| c.snapshot(n).peak_suffix);
    for n in LIVE {
        c.send(n, MeasureBase);
    }
    let renew = Instant::now();
    c.cold_restart(floor);
    c.elect(u64::from(batches));
    let boot = renew.elapsed();
    let check = Instant::now();
    for i in 0..batches {
        let start = 1 + i * width;
        let from = (start - 1) as usize;
        let after = c.resolve(start, width, u64::from(i + 1), u64::from(batches));
        assert_eq!(after, receipts[from..from + width as usize]);
    }
    for task in 1..=TASKS {
        let item = members - u32::from(TASKS) + u32::from(task);
        let stamp = i64::from_be_bytes(receipts[(item - 1) as usize][7..].try_into().unwrap());
        assert_eq!(
            c.query(Row(task)),
            Reply::Row(u64::from(batches), task, members / u32::from(TASKS), stamp)
        );
    }
    c.submit(members + 1, width);
    let cut = u64::from(batches + 1);
    c.resolve(members + 1, width, cut, cut);
    elapsed.sort_unstable();
    let p = |q: usize| elapsed[(q * elapsed.len()).div_ceil(100) - 1];
    println!(
        "verified={} width={} batches={batches} floor={floor} suffix_peak={peak:?} write_and_prove={writes:?} batch_p50={:?} batch_p99={:?} batch_max={:?} restart_elect_inspect={boot:?} recheck_and_new_write={:?} prepared={prepare}",
        receipts.len(),
        width,
        p(50),
        p(99),
        p(100),
        check.elapsed()
    );
}
