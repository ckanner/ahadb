//! Deterministic switch for actual node packets. No vote, acknowledgement,
//! term, commit index or pending read is synthesized by the scheduler.
use super::*;
use process::Process;
use std::{
    collections::VecDeque,
    time::{Duration, Instant},
};
use tempfile::TempDir;

pub struct Cluster {
    peers: BTreeMap<u64, Process>,
    root: TempDir,
    seed: Seed,
    boot: u64,
    connected: Vec<u64>,
    deadline: Instant,
}

impl Cluster {
    pub fn new() -> Self {
        let mut c = Self {
            peers: BTreeMap::new(),
            root: tempfile::tempdir().unwrap(),
            seed: Seed::new(authority(), windows(), limits(), 16).unwrap(),
            boot: 100,
            connected: Vec::from(ALL),
            deadline: Instant::now() + Duration::from_secs(120),
        };
        for node in ALL {
            std::fs::create_dir(c.root.path().join(node.to_string())).unwrap();
            c.launch(node, Open::Create, c.seed.digest()).unwrap();
            assert_eq!(c.status(node).applied, 0);
        }
        c
    }

    fn launch(&mut self, node: u64, mode: Open, expected: Digest) -> Result<(), Fault> {
        assert!(!self.peers.contains_key(&node));
        self.boot += 1;
        let dir = self.root.path().join(node.to_string());
        let p = Process::launch(&dir, node, self.boot, &self.seed, expected, mode)?;
        assert_ne!(p.pid(), std::process::id());
        assert!(self.peers.values().all(|q| p.pid() != q.pid()));
        self.peers.insert(node, p);
        Ok(())
    }

    pub fn crash(&mut self, node: u64) -> Progress {
        let p = self.status(node).progress;
        self.peers.remove(&node).unwrap().crash();
        p
    }

    pub fn restart(&mut self, node: u64, expected: Progress) {
        self.launch(node, Open::Exact(expected), self.seed.digest())
            .unwrap();
        let status = self.status(node);
        assert_eq!(status.progress, expected);
        assert!(!status.ready && !status.leader);
        self.reject(node, Action::Read(Ask::Inspect), Fault::NotReady);
    }

    pub fn reject_invalid_recovery(&mut self, node: u64, stale: Progress, correct: Progress) {
        assert!(stale.commit < correct.commit);
        let mut wrong = self.seed.digest();
        wrong[0] ^= 1;
        assert_eq!(
            self.launch(node, Open::Exact(correct), wrong),
            Err(Fault::Inconsistent)
        );
        assert_eq!(
            self.launch(node, Open::Exact(stale), self.seed.digest()),
            Err(Fault::Storage)
        );
    }

    pub fn connect(&mut self, nodes: &[u64]) {
        assert!(nodes.iter().all(|n| self.peers.contains_key(n)));
        self.connected = nodes.to_vec();
    }

    fn rpc(&mut self, node: u64, action: Action) -> ResultFrame {
        assert!(Instant::now() < self.deadline, "scenario deadline exceeded");
        let p = self.peers.get_mut(&node).unwrap();
        p.exchange(action)
    }

    pub fn status(&mut self, node: u64) -> Status {
        let ResultFrame::Status(s) = self.rpc(node, Action::Status) else {
            panic!("status failed")
        };
        assert_eq!(s.progress.commit, s.applied);
        assert!(s.applied <= s.progress.last_index);
        s
    }

    pub fn reject(&mut self, node: u64, action: Action, want: Fault) {
        let before = self.status(node);
        match self.rpc(node, action) {
            ResultFrame::Failed(why) => assert_eq!(why, want),
            got => panic!("expected {want:?}, got {got:?}"),
        }
        assert_eq!(before, self.status(node));
    }

    fn start(&mut self, node: u64, action: Action) -> (Vec<Frame>, Option<Ticket>, Option<Tag>) {
        match self.rpc(node, action) {
            ResultFrame::Step {
                frames,
                ticket,
                read,
                answer: None,
            } => (frames, ticket.map(|t| t.0), read),
            got => panic!("unexpected first response from node {node}: {got:?}"),
        }
    }

    fn route(&mut self, node: u64, frames: Vec<Frame>) -> Option<(u64, Tag, Seen)> {
        let mut queue: VecDeque<_> = frames.into_iter().map(|f| (node, f)).collect();
        let mut answer = None;
        let mut count = 0;
        while let Some((from, frame)) = queue.pop_front() {
            count += 1;
            assert!(count <= 1024 && queue.len() < 256);
            assert!(queue.iter().map(|(_, f)| f.bytes.len()).sum::<usize>() <= 8 << 20);
            let to = frame.to;
            if !self.connected.contains(&from) || !self.connected.contains(&to) {
                continue;
            }
            match self.rpc(to, Action::Receive(from, frame)) {
                ResultFrame::Step {
                    frames,
                    ticket: None,
                    read: None,
                    answer: reply,
                } => {
                    if let Some((tag, seen)) = reply {
                        assert!(answer.replace((to, tag, *seen)).is_none());
                    }
                    queue.extend(frames.into_iter().map(|f| (to, f)));
                }
                got => panic!("unexpected response routing {from}->{to}: {got:?}"),
            }
        }
        answer
    }

    fn quiet(&mut self, node: u64, action: Action) {
        let (frames, ticket, read) = self.start(node, action);
        assert_eq!((ticket, read), (None, None));
        assert_eq!(self.route(node, frames), None);
    }

    pub fn elect(&mut self, node: u64) {
        assert!(self.connected.contains(&node));
        self.quiet(node, Action::Campaign);
        self.converge(node);
    }

    pub fn converge(&mut self, node: u64) {
        // Advance only the elected leader's heartbeat clock. No transfer or
        // follower election may conceal failure to overwrite a former tail.
        for _ in 0..3 {
            self.quiet(node, Action::Tick);
        }
        let leader = self.status(node);
        assert!(leader.leader && leader.ready);
        let expected = leader.progress;
        assert_eq!(expected.commit, expected.last_index);
        for n in self.connected.clone() {
            let status = self.status(n);
            assert_eq!((status.leader, status.ready), (n == node, n == node));
            let p = status.progress;
            assert_eq!(
                (p.term, p.commit, p.last_index, p.last_term, p.digest),
                (
                    expected.term,
                    expected.commit,
                    expected.last_index,
                    expected.last_term,
                    expected.digest
                )
            );
        }
    }

    pub fn read(&mut self, node: u64, query: Ask) -> Seen {
        let (frames, ticket, read) = self.start(node, Action::Read(query));
        assert!(ticket.is_none() && !frames.is_empty());
        let tag = read.unwrap();
        assert_eq!(tag.0.get(), u128::from(self.peers[&node].boot));
        assert_eq!(tag.1, self.status(node).progress.term);
        let (source, returned, answer) = self.route(node, frames).expect("missing read barrier");
        assert_eq!((source, returned), (node, tag));
        answer
    }

    pub fn view(&mut self, node: u64, active: bool) -> Head {
        let Seen::View(head, actual) = self.read(node, Ask::Inspect) else {
            panic!("no view")
        };
        assert_eq!(actual, active);
        head
    }

    fn admit(&mut self, node: u64, action: Action) -> Ticket {
        let before = self.status(node);
        let (frames, ticket, read) = self.start(node, action);
        assert!(read.is_none() && !frames.is_empty());
        let ticket = ticket.unwrap();
        assert_eq!(ticket.index, before.progress.last_index + 1);
        let local = self.status(node);
        assert_eq!(ticket.index, local.progress.last_index);
        assert_eq!(local.applied, before.applied);
        assert_eq!(self.route(node, frames), None);
        ticket
    }

    pub fn commit(&mut self, node: u64, action: Action) -> (Ticket, Seen) {
        let ticket = self.admit(node, action);
        assert_eq!(self.status(node).applied, ticket.index);
        let seen = self.read(node, Ask::Outcome(ticket));
        (ticket, seen)
    }

    pub fn apply(&mut self, node: u64, action: Action) -> Head {
        match self.commit(node, action).1 {
            Seen::Applied(head) => head,
            got => panic!("expected applied outcome, got {got:?}"),
        }
    }

    pub fn isolate(&mut self, node: u64, head: Head, attempt: Attempt) -> Ticket {
        let before = self.status(node);
        self.connect(&[node]);
        let ticket = self.admit(node, Action::Write(head, vec![attempt]));
        self.reject(node, Action::Write(head, vec![attempt]), Fault::Unavailable);
        let (frames, admission, read) = self.start(node, Action::Read(Ask::Lookup(attempt)));
        assert!(!frames.is_empty() && admission.is_none() && read.is_some());
        assert_eq!(self.route(node, frames), None);
        self.reject(node, Action::Read(Ask::Inspect), Fault::Busy);
        let after = self.status(node);
        assert_eq!(after.applied, before.applied);
        assert_eq!(after.progress.last_index, ticket.index);
        assert_ne!(before.progress.digest, after.progress.digest);
        ticket
    }
}
