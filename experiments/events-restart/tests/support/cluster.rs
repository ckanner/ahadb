//! Schedule actual packets without interpreting entries or synthesizing votes.
use super::*;
use std::{
    collections::VecDeque,
    fs,
    os::unix::{net::UnixListener, process::ExitStatusExt},
    process::{Child, Command, Stdio},
    time::Instant,
};
use tempfile::TempDir;

struct Guard(Child);
impl Drop for Guard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
struct Process {
    child: Guard,
    connection: UnixStream,
    boot: u64,
    _scratch: TempDir,
}

pub struct Cluster {
    peers: BTreeMap<u64, Process>,
    root: TempDir,
    seed: Seed,
    entries: u32,
    boot: u64,
    deadline: Instant,
}
impl Cluster {
    pub fn new() -> Self {
        Self::bounded(64, 120)
    }
    pub fn rolling() -> Self {
        Self::bounded(512, 240)
    }
    fn bounded(entries: u32, seconds: u64) -> Self {
        let mut c = Self {
            peers: BTreeMap::new(),
            root: tempfile::tempdir_in("/tmp").unwrap(),
            seed: Seed::new(authority(), windows(), limits(entries), 16).unwrap(),
            entries,
            boot: 100,
            deadline: Instant::now() + Duration::from_secs(seconds),
        };
        for n in 1..=3 {
            fs::create_dir(c.root.path().join(n.to_string())).unwrap();
            c.launch(n, Mode::Create);
        }
        c
    }

    fn launch(&mut self, node: u64, mode: Mode) {
        assert!(!self.peers.contains_key(&node));
        self.boot += 1;
        let dir = self.root.path().join(node.to_string());
        let scratch = TempDir::new_in(&dir).unwrap();
        let path = dir.join("control");
        let listen = UnixListener::bind(&path).unwrap();
        listen.set_nonblocking(true).unwrap();
        let mut guard = Guard(
            Command::new(env::current_exe().unwrap())
                .args([
                    "--exact",
                    "events_survive_three_process_recovery",
                    "--test-threads=1",
                    "--nocapture",
                ])
                .current_dir(scratch.path())
                .env("TMPDIR", scratch.path())
                .env(CHILD, scratch.path().canonicalize().unwrap())
                .stdout(Stdio::null())
                .spawn()
                .unwrap(),
        );
        let end = Instant::now() + WAIT;
        let mut connection = loop {
            assert!(Instant::now() < end, "replica startup timeout");
            assert!(
                guard.0.try_wait().unwrap().is_none(),
                "replica exited early"
            );
            match listen.accept() {
                Ok((stream, _)) => break socket(stream),
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    std::thread::sleep(Duration::from_millis(5))
                }
                Err(e) => panic!("listen failed: {e}"),
            }
        };
        fs::remove_file(path).unwrap();
        let base = self.seed.baseline();
        send(
            &mut connection,
            &Install {
                node,
                boot: self.boot,
                scope: base.scope,
                tasks: base.tasks,
                image: base.image.clone(),
                expected: self.seed.digest(),
                mode,
                entries: self.entries,
            },
        );
        let Response::Started(pid, digest) = receive(&mut connection) else {
            panic!("startup failed")
        };
        assert_eq!((pid, digest), (guard.0.id(), self.seed.digest()));
        assert!(self.peers.values().all(|p| p.child.0.id() != pid));
        self.peers.insert(
            node,
            Process {
                child: guard,
                connection,
                boot: self.boot,
                _scratch: scratch,
            },
        );
    }

    fn call(&mut self, n: u64, cmd: Action) -> Response {
        assert!(Instant::now() < self.deadline, "scenario timeout");
        let stream = &mut self.peers.get_mut(&n).unwrap().connection;
        send(stream, &cmd);
        receive(stream)
    }
    fn status(&mut self, n: u64) -> (bool, Progress) {
        let Response::Status(ready, p) = self.call(n, Action::Status) else {
            panic!("status failed")
        };
        (ready, p)
    }
    pub fn crash(&mut self, n: u64) -> Progress {
        let p = self.status(n).1;
        let mut peer = self.peers.remove(&n).unwrap();
        peer.child.0.kill().unwrap();
        assert_eq!(peer.child.0.wait().unwrap().signal(), Some(9));
        p
    }
    pub fn reopen(&mut self, n: u64, p: Progress) {
        self.launch(n, Mode::Exact(p));
        assert_eq!(self.status(n), (false, p));
    }
    pub fn certify(&mut self) -> Certificate {
        let votes = [1, 2, 3].map(|n| {
            let Response::Certified(v) = self.call(n, Action::Prove) else {
                panic!("missing voter")
            };
            let s = v.verify(n).statement();
            assert_eq!(s.group, self.seed.group());
            let p = self.status(n).1;
            assert_eq!(
                (s.index, s.term, s.digest),
                (p.commit, p.last_term, p.digest)
            );
            v
        });
        for v in &votes[1..] {
            assert_eq!(
                (v.index, v.term, v.digest, v.state),
                (
                    votes[0].index,
                    votes[0].term,
                    votes[0].digest,
                    votes[0].state
                )
            );
        }
        Certificate(Box::new(votes))
    }

    pub fn rebuild(&mut self, n: u64, c: &Certificate) {
        assert!(matches!(
            self.call(n, Action::Rebuild(c.clone())),
            Response::Finished
        ));
    }

    pub fn compact(&mut self, n: u64, c: &Certificate) -> u64 {
        let prior = self.status(n).1;
        assert!(matches!(
            self.call(n, Action::Compact(c.clone())),
            Response::Finished
        ));
        assert_eq!(self.status(n).1, prior);
        // Measure only the known, certified generation. Never discover a
        // current state by listing or choosing a local file.
        let file = self
            .root
            .path()
            .join(n.to_string())
            .join("log")
            .join(format!("roll-{:016x}", c.index()))
            .join("image");
        let size = fs::metadata(file).unwrap().len();
        assert!((1..=8 * 1024 * 1024).contains(&size));
        size
    }

    pub fn restore_at(&mut self, n: u64, p: Progress, c: &Certificate) {
        self.launch(n, Mode::Compacted(p, c.clone()));
        assert_eq!(self.status(n), (false, p));
    }
    pub fn reconcile(&mut self, n: u64, p: Progress, old: &Certificate, next: &Certificate) {
        self.launch(n, Mode::Transition(p, old.clone(), next.clone()));
        assert_eq!(self.status(n), (false, p));
    }
    fn drive(&mut self, node: u64, cmd: Action) -> (Option<u64>, Option<Seen>) {
        let Response::Step {
            packets,
            admission,
            read,
            answer: None,
        } = self.call(node, cmd)
        else {
            panic!("unexpected immediate outcome")
        };
        if let Some(tag) = &read {
            assert_eq!(tag.0.get(), u128::from(self.peers[&node].boot));
            assert_eq!(tag.1, self.status(node).1.term);
            assert!(!packets.is_empty());
        }
        let mut q = VecDeque::from(packets);
        let mut answer = None;
        let mut steps = 0;
        while let Some(w) = q.pop_front() {
            steps += 1;
            assert!(steps < 1024 && q.len() < 256);
            assert!(q.iter().map(|p| p.bytes.len()).sum::<usize>() <= MAX_FRAME);
            let target = w.to;
            assert!((1..=3).contains(&target));
            if !self.peers.contains_key(&target) {
                continue;
            }
            let Response::Step {
                packets,
                admission: None,
                read: None,
                answer: reply,
            } = self.call(target, Action::Receive(w))
            else {
                panic!("routing error")
            };
            if let Some((tag, seen)) = reply {
                assert_eq!(target, node);
                assert_eq!(read.as_ref(), Some(&tag));
                assert!(answer.replace(seen).is_none());
            }
            q.extend(packets);
        }
        (admission, answer)
    }
    pub fn converge(&mut self, node: u64) {
        for _ in 0..3 {
            assert_eq!(self.drive(node, Action::Tick), (None, None));
        }
        let (ready, head) = self.status(node);
        assert!(ready);
        assert_eq!(head.commit, head.last_index);
        for n in self.peers.keys().copied().collect::<Vec<_>>() {
            let (active, p) = self.status(n);
            assert_eq!(active, n == node);
            assert_eq!(
                (p.term, p.commit, p.last_index, p.digest),
                (head.term, head.commit, head.last_index, head.digest)
            );
        }
    }
    pub fn elect(&mut self, n: u64) {
        assert_eq!(self.drive(n, Action::Campaign), (None, None));
        self.converge(n);
    }
    pub fn commit(&mut self, n: u64, cmd: Action) {
        let end = self.status(n).1.last_index + 1;
        assert_eq!(self.drive(n, cmd), (Some(end), None));
        assert_eq!(self.status(n).1.commit, end);
    }
    pub fn reject(&mut self, n: u64, cmd: Action, reason: Seen) {
        let before = self.status(n);
        let Response::Rejected(actual) = self.call(n, cmd) else {
            panic!("operation accepted")
        };
        assert_eq!(actual, reason);
        assert_eq!(before, self.status(n));
    }
    pub fn read(&mut self, n: u64, cmd: Action) -> Seen {
        let (admission, reply) = self.drive(n, cmd);
        assert_eq!(admission, None);
        reply.expect("missing read barrier")
    }
    pub fn view(&mut self, n: u64, active: bool) -> Head {
        let Seen::View(head, actual) = self.read(n, Action::View) else {
            panic!()
        };
        assert_eq!(actual, active);
        head
    }
    pub fn isolated(&mut self, n: u64, cmd: Action) {
        assert_eq!(self.peers.len(), 1);
        let before = fs::read(self.root.path().join("sink")).unwrap();
        assert_eq!(self.drive(n, cmd), (None, None));
        assert_eq!(fs::read(self.root.path().join("sink")).unwrap(), before);
    }
}
