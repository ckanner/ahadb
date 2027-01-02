use super::*;
use process::Process;
use std::collections::{BTreeMap, VecDeque};
use std::fs;
use std::time::Instant;
use tempfile::{TempDir, tempdir};

#[derive(Clone)]
pub struct Transit {
    from: u64,
    to: u64,
    slot: usize,
    bytes: Vec<u8>,
}

pub struct Cluster {
    peers: BTreeMap<u64, Process>,
    root: TempDir,
    next_boot: u64,
    queue: VecDeque<Transit>,
    deadline: Instant,
}

impl Cluster {
    pub fn start() -> Self {
        let mut c = Self {
            peers: BTreeMap::new(),
            root: tempdir().unwrap(),
            next_boot: 1,
            queue: VecDeque::new(),
            deadline: Instant::now() + Duration::from_secs(120),
        };
        for id in ALL {
            fs::create_dir(c.path(id)).unwrap();
            c.launch(id, true).unwrap();
        }
        c
    }

    fn path(&self, node: u64) -> std::path::PathBuf {
        self.root.path().join(format!("node-{node}"))
    }

    fn launch(&mut self, node: u64, create: bool) -> Result<(), Fault> {
        assert!(!self.peers.contains_key(&node));
        let boot = self.next_boot;
        self.next_boot += 1;
        let child = Process::launch(&self.path(node), node, boot, create)?;
        self.peers.insert(node, child);
        Ok(())
    }

    pub fn pause(&self, node: u64) {
        self.peers[&node].pause();
    }

    pub fn resume(&self, node: u64) {
        self.peers[&node].resume();
    }

    pub fn crash(&mut self, node: u64) {
        self.peers.remove(&node).unwrap().crash();
    }

    pub fn reopen(&mut self, node: u64) {
        self.launch(node, false).unwrap();
    }

    pub fn missing_disk(&mut self, node: u64) {
        let live = self.path(node).join("volume");
        let offline = self.path(node).join("detached");
        let prior = fs::read(live.join("checkpoint")).unwrap();
        fs::rename(&live, &offline).unwrap();
        assert_eq!(self.launch(node, false), Err(Fault::Storage));
        assert!(!live.exists(), "recovery created a replacement disk");
        assert_eq!(fs::read(offline.join("checkpoint")).unwrap(), prior);
        fs::rename(offline, live).unwrap();
    }

    fn peer(&mut self, id: u64) -> &mut Process {
        assert!(Instant::now() < self.deadline, "scenario watchdog expired");
        self.peers
            .get_mut(&id)
            .expect("router contacted an offline process")
    }

    pub fn view(&mut self, node: u64, slot: usize) -> View {
        let result = self.peer(node).request(slot, Action::Inspect, None);
        let Reply::Status(status) = result else {
            panic!("unexpected status: {result:?}")
        };
        assert_eq!(status.entries.len() as u64, status.applied);
        assert_eq!(status.applied, status.commit);
        assert!(status.commit <= status.last_index && status.last_term <= status.term);
        status
    }

    fn route(
        &mut self,
        node: u64,
        slot: usize,
        action: Action,
        data: Option<&[u8]>,
    ) -> Result<Effect, Fault> {
        match self.peer(node).request(slot, action, data) {
            Reply::Advanced(effect) => {
                assert!(effect.count <= PACKET_CAP);
                for _ in 0..effect.count {
                    let bytes = self.peer(node).packet();
                    let p = decode(&bytes);
                    assert_eq!(p.deployment, DEPLOYMENT);
                    assert_eq!(p.group, GROUPS[slot]);
                    assert_eq!(p.message.from, node);
                    let to = p.message.to;
                    assert!(ALL.contains(&to) && to != node);
                    self.queue.push_back(Transit {
                        from: node,
                        to,
                        slot,
                        bytes,
                    });
                }
                assert!(self.queue.len() <= 256);
                assert!(self.queue.iter().map(|t| t.bytes.len()).sum::<usize>() <= 8 * 1024 * 1024);
                Ok(effect)
            }
            Reply::Failed(e) => Err(e),
            other => panic!("unexpected drive reply: {other:?}"),
        }
    }

    pub fn drive(&mut self, node: u64, slot: usize, action: Action) -> Effect {
        let e = self.route(node, slot, action, None).unwrap();
        assert_eq!(e.barrier, None, "barrier escaped before new peer response");
        e
    }

    pub fn reject(&mut self, node: u64, slot: usize, action: Action, expected: Fault) {
        assert_eq!(self.route(node, slot, action, None).unwrap_err(), expected);
    }

    pub fn wrong_route(&mut self, packet: &Transit, slot: usize, from: u64) {
        let before = self.view(packet.to, slot);
        let err = self
            .route(packet.to, slot, Action::Receive(from), Some(&packet.bytes))
            .unwrap_err();
        assert_eq!(err, Fault::Identity);
        assert_eq!(self.view(packet.to, slot), before);
    }

    pub fn take(&mut self, slot: usize, from: u64, to: u64) -> Transit {
        let position = self
            .queue
            .iter()
            .position(|t| (t.slot, t.from, t.to) == (slot, from, to))
            .unwrap_or_else(|| panic!("missing frame group {slot}, {from}->{to}"));
        self.queue.remove(position).unwrap()
    }

    pub fn deliver(&mut self, frame: &Transit) -> Option<(Tag, u64)> {
        let e = self
            .route(
                frame.to,
                frame.slot,
                Action::Receive(frame.from),
                Some(&frame.bytes),
            )
            .unwrap();
        assert!(e.read.is_none() && e.proposed.is_none());
        e.barrier
    }

    // The switch may withhold, reorder, replay or drop frames. It has no
    // election, replication, acknowledgement or commit rules.
    pub fn drain(&mut self, connected: &[u64]) -> Vec<(u64, usize, Tag, u64)> {
        let mut replies = Vec::new();
        for _ in 0..1024 {
            let Some(frame) = self.queue.pop_front() else {
                return replies;
            };
            if connected.contains(&frame.from)
                && connected.contains(&frame.to)
                && let Some((read, index)) = self.deliver(&frame)
            {
                replies.push((frame.to, frame.slot, read, index));
            }
        }
        panic!("unbounded packet exchange")
    }

    pub fn quiet(&mut self, connected: &[u64]) {
        assert!(
            self.drain(connected).is_empty(),
            "unexpected stale read barrier"
        );
    }

    pub fn elect(&mut self, slot: usize, node: u64, connected: &[u64]) {
        assert!(self.queue.is_empty());
        self.drive(node, slot, Action::Campaign);
        for _ in 0..64 {
            if self.view(node, slot).leader {
                break;
            }
            let f = self
                .queue
                .pop_front()
                .expect("campaign did not elect a leader");
            if connected.contains(&f.from) && connected.contains(&f.to) {
                assert_eq!(self.deliver(&f), None);
            }
        }
        let elected = self.view(node, slot);
        assert!(elected.leader && !elected.ready);
        assert!(elected.commit < elected.last_index);
        self.reject(node, slot, Action::Read, Fault::Unavailable);
        self.reject(node, slot, Action::Propose(vec![0xff]), Fault::Unavailable);
        self.quiet(connected);
        assert!(self.view(node, slot).ready);
        assert_eq!(
            connected
                .iter()
                .filter(|&&n| self.view(n, slot).leader)
                .count(),
            1
        );
    }

    pub fn propose(&mut self, node: u64, slot: usize, bytes: &[u8]) -> u64 {
        assert!(self.queue.is_empty());
        let before = self.view(node, slot);
        let index = self
            .drive(node, slot, Action::Propose(bytes.to_vec()))
            .proposed
            .unwrap();
        let local = self.view(node, slot);
        assert_eq!(index, before.last_index + 1);
        assert_eq!(local.last_index, index);
        assert_eq!(
            local.entries, before.entries,
            "local proposal escaped as a decision"
        );
        assert_eq!(local.commit, before.commit);
        index
    }

    pub fn begin_read(&mut self, node: u64, slot: usize) -> Tag {
        assert!(self.queue.is_empty());
        let read = self.drive(node, slot, Action::Read).read.unwrap();
        assert_eq!(read.boot, self.peers[&node].boot.into());
        assert_eq!(read.term, self.view(node, slot).term);
        read
    }

    pub fn confirmed_read(&mut self, node: u64, slot: usize, connected: &[u64]) -> Tag {
        let read = self.begin_read(node, slot);
        let index = self.view(node, slot).applied;
        assert_eq!(self.drain(connected), [(node, slot, read, index)]);
        read
    }
}
