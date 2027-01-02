#![cfg(test)]
use super::*;
use protobuf::Message as _;
use raft::eraftpb::{EntryType, MessageType::*};
use std::{
    collections::VecDeque,
    fs,
    panic::{AssertUnwindSafe, catch_unwind},
};
use tempfile::{TempDir, tempdir};

fn id(n: u128) -> Id {
    Id::new(n).unwrap()
}
fn identity(n: u64) -> Identity {
    Identity {
        deployment: id(80),
        node: id(n as u128),
        volume_incarnation: id(77 + n as u128),
    }
}
fn group(n: u128) -> Group {
    Group {
        group: id(n),
        group_incarnation: id(2),
    }
}

#[derive(Default, Debug)]
struct History {
    records: BTreeMap<Group, Vec<(u64, u64, Vec<u8>)>>,
    refuse: bool,
    panic: bool,
}
impl Machine for History {
    fn apply(&mut self, group: Group, e: &Entry) -> Result<()> {
        assert!(!self.panic, "stop");
        if self.refuse {
            return Err(Error::Application);
        }
        let records = self.records.entry(group).or_default();
        assert_eq!(e.index, records.len() as u64 + 1);
        records.push((e.term, e.index, e.data.to_vec()));
        Ok(())
    }
}

#[derive(Default)]
struct Net {
    pending: VecDeque<Packet>,
    barriers: Vec<(u64, Group, Barrier)>,
    hosts: BTreeMap<u64, Host<History>>,
    dirs: BTreeMap<u64, TempDir>,
}

impl Net {
    fn new() -> Self {
        let mut s = Self::default();
        for i in 1..=3 {
            let dir = tempdir().unwrap();
            let node = Host::create(
                &dir.path().join("db"),
                identity(i),
                &[group(1), group(2)],
                id(i.into()),
                History::default(),
            )
            .unwrap();
            s.dirs.insert(i, dir);
            s.hosts.insert(i, node);
        }
        s
    }
    fn step(&mut self, n: u64, g: Group, event: Event) -> Output {
        let out = self.hosts.get_mut(&n).unwrap().drive(g, event).unwrap();
        self.pending.extend(out.packets.iter().cloned());
        if let Some(barrier) = out.barrier {
            self.barriers.push((n, g, barrier));
        }
        out
    }
    fn pass(&mut self, p: Packet) {
        self.step(
            p.message.to,
            p.group,
            Event::Receive {
                from: p.message.from,
                packet: Box::new(p),
            },
        );
    }
    fn deliver(&mut self, excluded: u64) {
        let mut count = 0;
        while let Some(p) = self.pending.pop_front() {
            count += 1;
            assert!(count < 1000, "unexpected packet cycle");
            if p.message.from != excluded && p.message.to != excluded {
                self.pass(p);
            }
        }
    }
    fn lead(&mut self, n: u64, g: Group) {
        self.step(n, g, Event::Campaign);
        self.deliver(0);
        assert!(self.hosts[&n].status(g).unwrap().ready);
    }
    fn log(&self, n: u64, g: Group) -> Vec<Vec<u8>> {
        self.hosts[&n]
            .local()
            .unwrap()
            .records
            .get(&g)
            .into_iter()
            .flatten()
            .filter(|(_, _, v)| !v.is_empty())
            .map(|(_, _, v)| v.clone())
            .collect()
    }
}

#[test]
fn groups_apply_full_bytes_only_after_durable_majority_and_fresh_reads() {
    let mut s = Net::new();
    let a = group(1);
    let b = group(2);
    assert!(matches!(
        s.hosts.get_mut(&1).unwrap().drive(a, Event::Read),
        Err(Error::Unavailable)
    ));
    s.lead(1, a);
    s.lead(2, b);
    let bytes = vec![17; MAX_COMMAND];
    let result = s.step(1, a, Event::Propose(bytes.clone()));
    assert_eq!(result.proposed, Some(2));
    assert!(s.log(1, a).is_empty());
    assert_eq!(s.hosts[&1].status(a).unwrap().progress.commit, 1);
    s.step(2, b, Event::Propose(vec![0, 255]));
    s.pending.make_contiguous().reverse();
    s.deliver(0);
    for n in 1..=3 {
        assert_eq!(s.log(n, a), vec![bytes.clone()]);
        assert_eq!(s.log(n, b), vec![vec![0, 255]]);
        let st = s.hosts[&n].status(a).unwrap();
        assert_eq!(st.applied, 2);
        assert_eq!(st.progress.commit, 2);
    }
    let pending = s.step(1, a, Event::Read).read.unwrap();
    assert_eq!(s.barriers.len(), 0);
    assert!(matches!(
        s.hosts.get_mut(&1).unwrap().drive(a, Event::Read),
        Err(Error::Busy)
    ));
    let old = s.pending.clone();
    s.deliver(0);
    assert_eq!(
        s.barriers,
        vec![(
            1,
            a,
            Barrier {
                read: pending,
                index: 2
            }
        )]
    );
    // Delayed replies for a completed request do not serve its successor.
    let second = s.step(1, a, Event::Read).read.unwrap();
    let current = std::mem::replace(&mut s.pending, old);
    s.deliver(0);
    assert_eq!(s.barriers.len(), 1);
    s.pending = current;
    s.deliver(0);
    assert_ne!(pending, second);
    assert_eq!(s.barriers[1].2.read, second);
    for n in 1..=3 {
        let expected = [a, b].map(|g| (g, s.hosts[&n].status(g).unwrap().progress));
        drop(s.hosts.remove(&n));
        let root = s.dirs[&n].path().join("db");
        let host = Host::recover_exact(
            &root,
            identity(n),
            &expected,
            id(400 + n as u128),
            History::default(),
        )
        .unwrap();
        assert_eq!(host.local().unwrap().records[&a][1].2, bytes);
        assert_eq!(host.local().unwrap().records[&b][1].2, vec![0, 255]);
        assert!(!host.status(a).unwrap().leader);
    }
}

#[test]
fn minority_cannot_decide_and_recovery_does_not_apply_old_suffix() {
    let mut s = Net::new();
    let a = group(1);
    s.lead(1, a);
    s.step(1, a, Event::Propose(b"old".to_vec()));
    s.deliver(1);
    s.step(1, a, Event::Read);
    s.deliver(1);
    for _ in 0..2 * ELECTION_TICKS {
        s.step(1, a, Event::Tick);
        s.deliver(1);
    }
    assert!(!s.hosts[&1].status(a).unwrap().leader);
    assert!(s.barriers.is_empty());
    assert!(s.log(1, a).is_empty());
    assert!(matches!(
        s.hosts
            .get_mut(&1)
            .unwrap()
            .drive(a, Event::Propose(vec![0])),
        Err(Error::Unavailable)
    ));
    drop(s.hosts.remove(&1));
    let root = s.dirs[&1].path().join("db");
    let restored = Host::recover(
        &root,
        identity(1),
        &[a, group(2)],
        id(111),
        History::default(),
    )
    .unwrap();
    let progress = restored.status(a).unwrap().progress;
    assert_eq!((progress.commit, progress.last_index), (1, 2));
    s.hosts.insert(1, restored);
    assert!(s.log(1, a).is_empty());
    for _ in 0..ELECTION_TICKS {
        for n in 2..=3 {
            s.step(n, a, Event::Tick);
            s.deliver(1);
        }
    }
    for _ in 0..20 {
        if (2..=3).any(|n| s.hosts[&n].status(a).unwrap().ready) {
            break;
        }
        s.step(2, a, Event::Tick);
        s.deliver(1);
    }
    let next = (2..=3)
        .find(|n| s.hosts[n].status(a).unwrap().ready)
        .unwrap();
    s.step(next, a, Event::Propose(b"new".to_vec()));
    s.deliver(1);
    assert_eq!(s.log(next, a), vec![b"new".to_vec()]);
    for _ in 0..3 {
        s.step(next, a, Event::Tick);
        s.deliver(0);
    }
    for n in 1..=3 {
        assert_eq!(s.log(n, a), vec![b"new".to_vec()]);
    }
    assert!(s.barriers.is_empty());
}

fn entry(index: u64) -> Entry {
    Entry {
        index,
        term: 1,
        ..Default::default()
    }
}

#[test]
fn host_and_envelope_limit_checks_precede_the_raft_transition() {
    let a = group(1);
    assert!(matches!(policy::host(identity(4), 1), Err(Error::Identity)));
    for size in [0, GROUP_LIMIT + 1] {
        assert!(matches!(policy::host(identity(1), size), Err(Error::Limit)));
    }
    let packet = Packet {
        deployment: id(80),
        group: a,
        message: Message {
            msg_type: MsgAppend,
            from: 2,
            to: 1,
            term: 1,
            ..Default::default()
        },
    };
    let check = |from, p: &Packet| policy::envelope(identity(1), a, from, p);
    check(2, &packet).unwrap();
    for i in 0..=20 {
        let mut p = packet.clone();
        let m = &mut p.message;
        let mut from = 2;
        let mut e = entry(1);
        match i {
            0 => p.deployment = id(3),
            1 => p.group.group_incarnation = id(3),
            2 => from = 4,
            3 => from = 3,
            4 => {
                from = 1;
                m.from = 1;
            }
            5 => m.to = 2,
            6 => m.msg_type = MsgPropose,
            7 => m.set_snapshot(Default::default()),
            8 => m.mut_unknown_fields().add_varint(35, 1),
            9 => m.request_snapshot = 1,
            10 => m.entries.extend((1..=MAX_SLOTS + 1).map(entry)),
            11 => m.context = vec![0; MAX_WIRE_BYTES + 1].into(),
            12 => {
                m.msg_type = MsgHeartbeat;
                m.entries.push(e);
            }
            13 => m.entries.push(entry(2)),
            14 => {
                e.term = 0;
                m.entries.push(e);
            }
            15 => {
                e.term = 2;
                m.entries.push(e);
            }
            16 => {
                e.entry_type = EntryType::EntryConfChange;
                m.entries.push(e);
            }
            17 => {
                e.context = vec![0].into();
                m.entries.push(e);
            }
            18 => {
                e.mut_unknown_fields().add_varint(31, 1);
                m.entries.push(e);
            }
            19 => {
                e.data = vec![1; MAX_COMMAND + 1].into();
                m.entries.push(e);
            }
            _ => m.context = vec![0; MAX_WIRE_BYTES].into(),
        }
        assert!(check(from, &p).is_err(), "case {i}");
    }
    assert!(matches!(
        policy::entry(&entry(MAX_SLOTS + 1), 0),
        Err(Error::Limit)
    ));
    assert!(matches!(
        policy::entry(&entry(u64::MAX), u64::MAX - 1),
        Err(Error::Limit)
    ));
    let mut host = Net::new().hosts.remove(&1).unwrap();
    assert!(matches!(
        host.drive(group(3), Event::Tick),
        Err(Error::Identity)
    ));
    assert!(matches!(host.status(group(3)), Err(Error::Identity)));
    assert!(matches!(
        host.drive(
            a,
            Event::Receive {
                from: 1,
                packet: Box::new(packet)
            }
        ),
        Err(Error::Identity)
    ));
    assert_eq!(host.status(a).unwrap().progress, Progress::default());
}

#[test]
fn fresh_leader_limits_and_read_completions_are_bound_to_the_applied_prefix() {
    let a = group(1);
    let mut s = Net::new();
    s.lead(1, a);
    let host = s.hosts.get_mut(&1).unwrap();
    assert!(matches!(
        host.drive(a, Event::Campaign),
        Err(Error::Unavailable)
    ));
    for data in [vec![], vec![1; MAX_COMMAND + 1]] {
        assert!(matches!(
            host.drive(a, Event::Propose(data)),
            Err(Error::Limit)
        ));
    }
    let peer = host.peers.get_mut(&a).unwrap();
    peer.sequence = u64::MAX;
    assert!(matches!(peer.check(&Event::Read), Err(Error::Limit)));
    let before = peer.progress;
    peer.progress.last_index = MAX_SLOTS - 16;
    assert!(matches!(
        peer.check(&Event::Propose(vec![3])),
        Err(Error::Limit)
    ));
    peer.progress = before;
    assert!(matches!(
        peer.apply(&mut host.machine, &entry(1)),
        Err(Error::Inconsistent)
    ));
    assert!(matches!(
        peer.apply(&mut host.machine, &entry(2)),
        Err(Error::Inconsistent)
    ));
    let read = ReadId {
        boot: id(1),
        sequence: 1,
        term: before.term,
    };
    for i in 0..6 {
        let mut state = ReadState {
            request_ctx: read.tag(),
            index: 1,
        };
        peer.applied_term = before.term;
        peer.pending = Some(read);
        match i {
            0 => peer.pending = None,
            1 => peer.pending.as_mut().unwrap().term += 1,
            2 => peer.applied_term = 0,
            3 => state.index = 2,
            4 => state.index = 0,
            _ => state.request_ctx[0] ^= 1,
        }
        assert!(matches!(peer.confirm(&state), Err(Error::Inconsistent)));
    }
}

#[test]
fn any_apply_failure_or_panic_quarantines_all_groups_after_durable_commit() {
    let a = group(1);
    for panic in [false, true] {
        let mut s = Net::new();
        s.lead(1, a);
        s.step(1, a, Event::Propose(b"retained".to_vec()));
        let append = s.pending.pop_front().unwrap();
        s.pending.clear();
        s.pass(append);
        let reply = s.pending.pop_front().unwrap();
        assert_eq!(reply.message.to, 1);
        let host = s.hosts.get_mut(&1).unwrap();
        host.machine.refuse = true;
        host.machine.panic = panic;
        let act = catch_unwind(AssertUnwindSafe(|| {
            host.drive(
                a,
                Event::Receive {
                    from: reply.message.from,
                    packet: Box::new(reply),
                },
            )
        }));
        if panic {
            assert!(act.is_err());
        } else {
            assert!(matches!(act, Ok(Err(Error::Application))));
        }
        assert!(matches!(host.local(), Err(Error::Isolated)));
        assert!(matches!(
            host.drive(group(2), Event::Tick),
            Err(Error::Isolated)
        ));
        assert!(matches!(host.status(a), Err(Error::Isolated)));
        drop(s.hosts.remove(&1));
        let root = s.dirs[&1].path().join("db");
        let restored = Host::recover(
            &root,
            identity(1),
            &[a, group(2)],
            id(8),
            History::default(),
        )
        .unwrap();
        assert_eq!(restored.local().unwrap().records[&a][1].2, b"retained");
    }
}

#[test]
fn stale_restart_expectations_and_damaged_witness_prevent_serving() {
    let a = group(1);
    let b = group(2);
    let mut s = Net::new();
    s.lead(1, a);
    let pkt = s
        .step(1, a, Event::Propose(vec![1]))
        .packets
        .into_iter()
        .find(|p| p.message.to == 2)
        .unwrap();
    let root = s.dirs[&1].path().join("db");
    drop(s.hosts.remove(&1));
    assert!(matches!(
        Host::recover_exact(
            &root,
            identity(1),
            &[(a, Progress::default()), (b, Progress::default())],
            id(3),
            History::default()
        ),
        Err(Error::Storage(_))
    ));
    let stop = History {
        refuse: true,
        ..History::default()
    };
    assert!(matches!(
        Host::recover(&root, identity(1), &[a, b], id(4), stop),
        Err(Error::Application)
    ));
    let root = s.dirs[&2].path().join("db");
    fs::write(root.join("checkpoint"), [0]).unwrap();
    let mut h = s.hosts.remove(&2).unwrap();
    assert!(matches!(
        h.drive(
            a,
            Event::Receive {
                from: 1,
                packet: Box::new(pkt)
            }
        ),
        Err(Error::Storage(_))
    ));
    assert!(matches!(h.local(), Err(Error::Isolated)));
}

#[test]
fn old_volumes_cannot_exceed_current_log_or_voter_limits() {
    for bad_vote in [true, false] {
        let dir = tempdir().unwrap();
        let root = dir.path().join("fresh");
        let mut volume = Volume::create(&root, identity(1), &[group(1)]).unwrap();
        let hs = HardState {
            term: 1,
            vote: if bad_vote { 4 } else { 2 },
            ..Default::default()
        };
        let entries: Vec<_> = (1..=if bad_vote { 1 } else { MAX_SLOTS + 1 })
            .map(entry)
            .collect();
        volume.persist(group(1), &entries, Some(&hs)).unwrap();
        drop(volume);
        assert!(matches!(
            Host::recover(&root, identity(1), &[group(1)], id(22), History::default()),
            Err(Error::Limit)
        ));
    }
}

#[test]
fn invalid_start_inputs_do_not_open_or_reinitialize_a_volume() {
    let path = tempdir().unwrap();
    let g = group(1);
    let root = path.path().join("missing");
    for fail in [
        Host::create(&root, identity(5), &[g], id(6), History::default()),
        Host::recover(&root, identity(5), &[g], id(7), History::default()),
        Host::recover_exact(
            &root,
            identity(5),
            &[(g, Progress::default())],
            id(8),
            History::default(),
        ),
    ] {
        assert!(matches!(fail, Err(Error::Identity)));
    }
    assert!(matches!(
        Host::recover(&root, identity(1), &[g], id(9), History::default()),
        Err(Error::Storage(_))
    ));
    assert!(!root.exists());
    let mut v = Volume::create(&root, identity(1), &[g]).unwrap();
    assert!(matches!(
        Host::create(&root, identity(1), &[g], id(10), History::default()),
        Err(Error::Storage(_))
    ));
    assert!(matches!(
        Peer::load(
            &mut v,
            identity(1),
            group(2),
            id(3),
            &mut History::default()
        ),
        Err(Error::Storage(_))
    ));
}

#[test]
fn replay_requires_every_slot_and_rejects_a_prefix_past_the_tail() {
    let progress = Progress {
        term: 1,
        last_index: 1,
        last_term: 1,
        ..Progress::default()
    };
    let mut bad = entry(1);
    bad.entry_type = EntryType::EntryConfChange;
    for returned in [
        Err(ahadb_checkpoint::Error::Mismatch),
        Ok(None),
        Ok(Some(entry(2))),
        Ok(Some(bad)),
    ] {
        let mut slot = Some(returned);
        assert!(
            Peer::replay(
                identity(1),
                group(1),
                id(5),
                &mut History::default(),
                progress,
                None,
                &mut |_| slot.take().unwrap()
            )
            .is_err()
        );
    }
    let past = Progress {
        commit: 2,
        ..progress
    };
    assert!(matches!(
        Peer::replay(
            identity(1),
            group(1),
            id(5),
            &mut History::default(),
            past,
            None,
            &mut |_| Ok(Some(entry(1)))
        ),
        Err(Error::Inconsistent)
    ));
}

#[test]
fn dispatch_error_and_unexpected_index_or_snapshot_do_not_escape() {
    let a = group(1);
    let mut s = Net::new();
    let h = s.hosts.get_mut(&1).unwrap();
    let peer = h.peers.get_mut(&a).unwrap();
    // Direct call to the internal driver tests a Raft rejection even if an
    // upstream caller bypassed preflight. A follower cannot propose.
    assert!(matches!(
        peer.drive(Event::Propose(vec![1]), &mut h.volume, &mut h.machine),
        Err(Error::Raft(_))
    ));
    let mut e = entry(1);
    e.entry_type = EntryType::EntryConfChangeV2;
    assert!(matches!(
        peer.persist(&mut h.volume, &[e], None),
        Err(Error::Invalid)
    ));
    let mut snapshot = raft::eraftpb::Snapshot::default();
    snapshot.mut_metadata().set_index(5);
    snapshot.mut_metadata().set_term(1);
    peer.node.raft.raft_log.restore(snapshot);
    assert!(matches!(h.drive(a, Event::Tick), Err(Error::Inconsistent)));
    assert!(matches!(h.local(), Err(Error::Isolated)));
    let mut s = Net::new();
    s.lead(2, a);
    let h = s.hosts.get_mut(&2).unwrap();
    h.peers.get_mut(&a).unwrap().progress.last_index += 1;
    assert!(matches!(
        h.drive(a, Event::Propose(vec![3])),
        Err(Error::Inconsistent)
    ));
    assert!(matches!(h.status(a), Err(Error::Isolated)));
}

#[test]
fn light_ready_commit_goes_to_disk_before_read_completion() {
    let a = group(1);
    let mut s = Net::new();
    s.lead(1, a);
    s.step(1, a, Event::Propose(vec![1]));
    let h = s.hosts.get_mut(&1).unwrap();
    let p = h.peers.get_mut(&a).unwrap();
    assert_eq!((p.progress.last_index, p.progress.commit), (2, 1));
    let mut out = Output::default();
    // Exercise the ordering of a commit-only LightReady, even when the
    // current three-voter library version usually reports it in Ready.
    p.finish(
        &mut h.volume,
        &mut h.machine,
        &mut out,
        Some(2),
        vec![],
        vec![],
    )
    .unwrap();
    assert_eq!(h.volume.progress(a).unwrap().commit, 2);
    assert!(matches!(
        p.finish(
            &mut h.volume,
            &mut h.machine,
            &mut out,
            None,
            vec![],
            vec![ReadState {
                request_ctx: vec![],
                index: 2
            }]
        ),
        Err(Error::Inconsistent)
    ));
    assert!(matches!(
        p.finish(
            &mut h.volume,
            &mut h.machine,
            &mut out,
            Some(3),
            vec![],
            vec![]
        ),
        Err(Error::Storage(_))
    ));
    assert!(out.barrier.is_none());
}

#[derive(Default)]
struct Position {
    index: u64,
    extra: usize,
    altered: bool,
    fail_snapshot: bool,
}

impl Machine for Position {
    fn apply(&mut self, _: Group, entry: &Entry) -> Result<()> {
        assert_eq!(entry.index, self.index + 1);
        self.index = entry.index;
        Ok(())
    }

    fn snapshot(&self, _: Group, index: u64) -> Result<Vec<u8>> {
        assert_eq!(self.index, index);
        if self.fail_snapshot {
            return Err(Error::Application);
        }
        let mut bytes = (index + u64::from(self.altered)).to_be_bytes().to_vec();
        bytes.resize(8 + self.extra, 0);
        Ok(bytes)
    }

    fn restore(&mut self, _: Group, index: u64, bytes: &[u8]) -> Result<()> {
        assert_eq!(bytes, index.to_be_bytes());
        self.index = index;
        Ok(())
    }
}

fn single(last: u64, commit: u64) -> (TempDir, Host<Position>) {
    let root = tempdir().unwrap();
    let path = root.path().join("db");
    let mut v = Volume::create(&path, identity(1), &[group(1)]).unwrap();
    v.persist(
        group(1),
        &(1..=last).map(entry).collect::<Vec<_>>(),
        Some(&HardState {
            vote: 1,
            term: 1,
            commit,
            ..Default::default()
        }),
    )
    .unwrap();
    drop(v);
    let host = Host::recover(&path, identity(1), &[group(1)], id(8), Position::default()).unwrap();
    (root, host)
}

fn attested(statement: Statement) -> Proof {
    Proof::authenticated(statement.identity, statement).unwrap()
}

fn certificate(host: &mut Host<Position>) -> [Proof; 3] {
    let p = host.prove(group(1)).unwrap();
    [3, 1, 2].map(|n| {
        attested(Statement {
            identity: identity(n),
            ..p.statement()
        })
    })
}

#[test]
fn only_authenticated_equal_cuts_from_the_complete_fixed_voter_set_are_eligible() {
    let g = group(1);
    let (tmp, mut host) = single(2, 2);
    let path = tmp.path().join("db");
    let tip = host.status(g).unwrap().progress;
    let votes = certificate(&mut host);
    let claim = votes[0].statement();
    assert!(Proof::authenticated(identity(1), claim).is_err());
    assert!(Proof::authenticated(identity(4), claim).is_err());
    for invalid in [
        Statement { index: 0, ..claim },
        Statement { term: 0, ..claim },
    ] {
        assert!(Proof::authenticated(claim.identity, invalid).is_err());
    }
    let mut invalid = Vec::new();
    for fake in [
        Statement {
            group: group(2),
            ..claim
        },
        Statement {
            group: Group {
                group_incarnation: id(44),
                ..g
            },
            ..claim
        },
        Statement { term: 2, ..claim },
        Statement { index: 1, ..claim },
        Statement {
            digest: [0; 32],
            ..claim
        },
        Statement {
            state: [0; 32],
            ..claim
        },
        Statement {
            identity: Identity {
                deployment: id(777),
                ..identity(3)
            },
            ..claim
        },
        Statement {
            identity: identity(2),
            ..claim
        },
    ] {
        invalid.push([attested(fake), votes[1], votes[2]]);
    }
    invalid.push([votes[0], votes[2], votes[2]]);
    invalid.push(votes.map(|p| {
        attested(Statement {
            group: group(2),
            ..p.statement()
        })
    }));
    invalid.push(votes.map(|p| {
        attested(Statement {
            term: 5,
            ..p.statement()
        })
    }));
    for bad in invalid {
        assert!(host.compact(g, &bad).is_err());
        assert_eq!(host.floor(g).unwrap(), 0);
    }
    host.compact(g, &votes).unwrap();
    assert!(matches!(host.compact(g, &votes), Err(Error::Unavailable)));
    let changed = [
        attested(Statement {
            identity: Identity {
                volume_incarnation: id(19),
                ..identity(3)
            },
            ..claim
        }),
        votes[1],
        votes[2],
    ];
    assert!(matches!(host.compact(g, &changed), Err(Error::Identity)));
    assert!(matches!(host.prove(g), Err(Error::Unavailable)));
    drop(host);
    let restart = |proofs: &[Proof; 3]| {
        Host::recover_compacted(
            &path,
            identity(1),
            (g, tip),
            proofs,
            id(9),
            Position::default(),
        )
    };
    assert!(restart(&changed).is_err());
    assert!(restart(&[votes[0]; 3]).is_err());
    assert!(
        Host::recover_compacted(
            &path,
            identity(4),
            (g, tip),
            &votes,
            id(9),
            Position::default()
        )
        .is_err()
    );
    assert!(
        Host::recover_compacted(
            &path,
            identity(1),
            (g, tip),
            &votes,
            id(9),
            History::default()
        )
        .is_err()
    );
    assert!(matches!(
        Host::recover_compacted(
            &path,
            identity(1),
            (g, tip),
            &votes,
            id(9),
            Position {
                altered: true,
                ..Position::default()
            }
        ),
        Err(Error::Application)
    ));
    assert!(
        Host::recover_exact(&path, identity(1), &[(g, tip)], id(9), Position::default()).is_err()
    );
    let resumed = restart(&votes).unwrap();
    assert_eq!(resumed.floor(g).unwrap(), 2);
    assert_eq!(resumed.local().unwrap().index, 2);
    assert_eq!(resumed.peers[&g].node.store().term(2).unwrap(), 1);
}

#[test]
fn admission_is_relative_to_the_certified_cut_and_includes_uncommitted_entries() {
    let g = group(1);
    let mut multi = Net::new().hosts.remove(&1).unwrap();
    assert!(matches!(multi.prove(g), Err(Error::Limit)));
    // Even a snapshot-capable projection must never retire a second group.
    let multi_root = tempdir().unwrap();
    let mut projected = Host::create(
        &multi_root.path().join("multi"),
        identity(1),
        &[g, group(2)],
        id(99),
        Position::default(),
    )
    .unwrap();
    assert!(matches!(projected.prove(g), Err(Error::Limit)));
    assert!(matches!(
        History::default().snapshot(g, 1),
        Err(Error::Application)
    ));
    let (_tmp, mut host) = single(1, 0);
    assert!(matches!(host.prove(g), Err(Error::Unavailable)));
    assert!(host.can_propose(group(2)).is_err());
    let (tmp, mut host) = single(PROPOSAL_LIMIT, PROPOSAL_LIMIT);
    assert!(!host.can_propose(g).unwrap());
    let mut packet = Packet {
        deployment: identity(1).deployment,
        group: g,
        message: Message {
            from: 2,
            to: 1,
            term: 1,
            index: MAX_SLOTS,
            msg_type: MsgAppend,
            ..Default::default()
        },
    };
    packet.message.entries.push(entry(MAX_SLOTS + 1));
    let receive = || Event::Receive {
        from: 2,
        packet: Box::new(packet.clone()),
    };
    assert!(matches!(host.drive(g, receive()), Err(Error::Limit)));
    let peer = host.peers.get_mut(&g).unwrap();
    peer.pending = Some(ReadId {
        boot: id(42),
        sequence: 1,
        term: 1,
    });
    assert!(matches!(host.prove(g), Err(Error::Busy)));
    host.peers.get_mut(&g).unwrap().pending = None;
    host.peers.get_mut(&g).unwrap().applied -= 1;
    assert!(matches!(host.prove(g), Err(Error::Unavailable)));
    host.peers.get_mut(&g).unwrap().applied += 1;
    host.machine.extra = MAX_SNAPSHOT_BYTES;
    assert!(matches!(host.prove(g), Err(Error::Limit)));
    host.machine.extra = 0;
    let proofs = certificate(&mut host);
    let peer = host.peers.get_mut(&g).unwrap();
    let cut = PROPOSAL_LIMIT;
    peer.persist(
        &mut host.volume,
        &[entry(cut + 1), entry(cut + 2)],
        Some(&HardState {
            term: 1,
            vote: 1,
            commit: cut + 1,
            ..Default::default()
        }),
    )
    .unwrap();
    peer.apply(&mut host.machine, &entry(cut + 1)).unwrap();
    let last = peer.progress;
    host.compact(g, &proofs).unwrap();
    assert!(host.can_propose(g).unwrap());
    assert_eq!(host.floor(g).unwrap(), cut);
    assert_eq!(host.status(g).unwrap().progress, last);
    let peer = &host.peers[&g];
    peer.check(&receive()).unwrap();
    assert_eq!(peer.node.store().term(cut).unwrap(), 1);
    assert_eq!(peer.node.store().last_index().unwrap(), cut + 2);
    let path = tmp.path().join("db");
    drop(host);
    let resumed = Host::recover_compacted(
        &path,
        identity(1),
        (g, last),
        &proofs,
        id(17),
        Position::default(),
    )
    .unwrap();
    assert_eq!(resumed.local().unwrap().index, cut + 1);
    assert_eq!(resumed.status(g).unwrap().progress, last);
    assert_eq!(
        resumed.peers[&g].node.store().last_index().unwrap(),
        cut + 2
    );
}

#[test]
fn interrupted_roll_keeps_host_frozen_until_exact_reconciliation() {
    let g = group(1);
    let (tmp, mut host) = single(1, 1);
    let path = tmp.path().join("db");
    let first = certificate(&mut host);
    let p = host.status(g).unwrap().progress;
    assert!(
        catch_unwind(AssertUnwindSafe(|| host.compact_with(
            g,
            &first,
            &mut |phase| assert_ne!(phase, RollPhase::PointerStaged)
        )))
        .is_err()
    );
    assert!(matches!(host.can_propose(g), Err(Error::Isolated)));
    drop(host);
    let mut host = Host::reconcile(
        &path,
        identity(1),
        (g, p),
        None,
        &first,
        id(12),
        Position::default(),
    )
    .unwrap();
    assert_eq!(host.floor(g).unwrap(), 0);
    assert_eq!(certificate(&mut host), first);
    host.compact(g, &first).unwrap();
    let peer = host.peers.get_mut(&g).unwrap();
    peer.persist(
        &mut host.volume,
        &[entry(2)],
        Some(&HardState {
            term: 1,
            vote: 1,
            commit: 2,
            ..Default::default()
        }),
    )
    .unwrap();
    peer.apply(&mut host.machine, &entry(2)).unwrap();
    let p = peer.progress;
    let second = certificate(&mut host);
    assert!(
        catch_unwind(AssertUnwindSafe(|| host.compact_with(
            g,
            &second,
            &mut |phase| assert_ne!(phase, RollPhase::PointerDurable)
        )))
        .is_err()
    );
    drop(host);
    let host = Host::reconcile(
        &path,
        identity(1),
        (g, p),
        Some(&first),
        &second,
        id(13),
        Position::default(),
    )
    .unwrap();
    assert_eq!(host.floor(g).unwrap(), 2);
    assert_eq!(host.local().unwrap().index, 2);
}

fn local_cut(index: u64) -> Anchor {
    Anchor {
        index,
        term: 1,
        digest: [0; 32],
        state: [0; 32],
        voters: [1, 2, 3].map(|n| identity(n).volume_incarnation),
    }
}

#[test]
fn a_stale_memory_cut_or_an_inconsistent_tip_never_installs() {
    let g = group(1);
    for index in [0, 2] {
        let p = Progress {
            term: 1,
            last_index: 1,
            last_term: 1,
            ..Progress::default()
        };
        assert!(
            Peer::replay(
                identity(1),
                g,
                id(3),
                &mut Position::default(),
                p,
                Some(local_cut(index)),
                &mut |_| Ok(Some(entry(1)))
            )
            .is_err()
        );
    }
    let (_tmp, mut host) = single(3, 3);
    let peer = host.peers.get_mut(&g).unwrap();
    peer.roll(local_cut(2)).unwrap();
    assert!(peer.roll(local_cut(1)).is_err());
    assert!(peer.roll(local_cut(2)).is_err());
    peer.progress.commit = 4;
    assert!(peer.roll(local_cut(3)).is_err());
}

#[test]
fn compact_failure_isolation_and_monotone_restart_proofs() {
    let g = group(1);
    let (tmp, mut host) = single(1, 1);
    let path = tmp.path().join("db");
    assert!(host.floor(group(9)).is_err());
    assert!(host.prove(group(9)).is_err());
    let p = host.status(g).unwrap().progress;
    let votes = certificate(&mut host);
    assert!(host.compact(group(9), &votes).is_err());
    drop(host);
    let mut legacy = Host::recover(&path, identity(1), &[g], id(6), History::default()).unwrap();
    assert!(matches!(legacy.prove(g), Err(Error::Application)));
    drop(legacy);
    let mut host = Host::recover(&path, identity(1), &[g], id(7), Position::default()).unwrap();
    assert_eq!(certificate(&mut host), votes);
    // A divergent volatile cache after the durable switch cannot be used.
    Peer::install(host.peers[&g].node.store(), local_cut(2)).unwrap();
    assert!(host.compact(g, &votes).is_err());
    assert!(matches!(host.floor(g), Err(Error::Isolated)));
    drop(host);
    let bad = [votes[0]; 3];
    let mut other = votes;
    other[0] = attested(Statement {
        identity: Identity {
            volume_incarnation: id(400),
            ..identity(3)
        },
        ..votes[0].statement()
    });
    for (old, new) in [(None, &bad), (Some(&bad), &votes), (Some(&other), &votes)] {
        assert!(
            Host::reconcile(
                &path,
                identity(1),
                (g, p),
                old,
                new,
                id(8),
                Position::default()
            )
            .is_err()
        );
    }
    assert!(
        Host::recover_compacted(
            &path,
            identity(1),
            (g, p),
            &votes,
            id(9),
            Position {
                fail_snapshot: true,
                ..Position::default()
            }
        )
        .is_err()
    );
    let resumed = Host::recover_compacted(
        &path,
        identity(1),
        (g, p),
        &votes,
        id(10),
        Position::default(),
    )
    .unwrap();
    assert_eq!(resumed.local().unwrap().index, 1);
    let (tmp, mut host) = single(1, 1);
    let votes = certificate(&mut host);
    fs::remove_file(tmp.path().join("db/checkpoint")).unwrap();
    assert!(host.compact(g, &votes).is_err());
    assert!(matches!(host.floor(g), Err(Error::Isolated)));
}

#[test]
fn rebuild_lost_candidate_only_from_exact_known_votes_and_a_verified_prefix() {
    let g = group(1);
    let (tmp, mut host) = single(2, 2);
    let original = certificate(&mut host);
    let path = tmp.path().join("db");
    let p = host.status(g).unwrap().progress;
    drop(host);
    let open =
        || Host::recover_exact(&path, identity(1), &[(g, p)], id(7), Position::default()).unwrap();
    let mut host = open();
    assert!(
        host.rebuild_candidate(group(2), &original, Position::default())
            .is_err()
    );
    assert!(
        host.rebuild_candidate(g, &[original[0]; 3], Position::default())
            .is_err()
    );
    let future = original.map(|p| {
        attested(Statement {
            index: 3,
            ..p.statement()
        })
    });
    assert!(matches!(
        host.rebuild_candidate(g, &future, Position::default()),
        Err(Error::Unavailable)
    ));
    let wrong = original.map(|p| {
        attested(Statement {
            digest: [0; 32],
            ..p.statement()
        })
    });
    assert!(
        host.rebuild_candidate(g, &wrong, Position::default())
            .is_err()
    );
    assert!(matches!(host.local(), Err(Error::Isolated)));
    drop(host);
    let mut host = open();
    assert!(
        host.rebuild_candidate(
            g,
            &original,
            Position {
                altered: true,
                ..Default::default()
            }
        )
        .is_err()
    );
    assert!(matches!(host.local(), Err(Error::Isolated)));
    drop(host);
    let mut host = open();
    host.rebuild_candidate(g, &original, Position::default())
        .unwrap();
    host.compact(g, &original).unwrap();
    assert!(matches!(
        host.rebuild_candidate(g, &original, Position::default()),
        Err(Error::Unavailable)
    ));
    let mut changed = original;
    changed[0] = attested(Statement {
        identity: Identity {
            volume_incarnation: id(9999),
            ..identity(3)
        },
        ..original[0].statement()
    });
    assert!(matches!(
        host.rebuild_candidate(g, &changed, Position::default()),
        Err(Error::Identity)
    ));
    let peer = host.peers.get_mut(&g).unwrap();
    peer.persist(
        &mut host.volume,
        &[entry(3)],
        Some(&HardState {
            term: 1,
            vote: 1,
            commit: 3,
            ..Default::default()
        }),
    )
    .unwrap();
    peer.apply(&mut host.machine, &entry(3)).unwrap();
    let next = certificate(&mut host);
    host.peers
        .get_mut(&g)
        .unwrap()
        .persist(&mut host.volume, &[entry(4)], None)
        .unwrap();
    let p = host.status(g).unwrap().progress;
    drop(host);
    let mut host = Host::recover_compacted(
        &path,
        identity(1),
        (g, p),
        &original,
        id(8),
        Position::default(),
    )
    .unwrap();
    assert!(
        host.rebuild_candidate(
            g,
            &next,
            Position {
                altered: true,
                ..Default::default()
            }
        )
        .is_err()
    );
    drop(host);
    let mut host = Host::recover_compacted(
        &path,
        identity(1),
        (g, p),
        &original,
        id(9),
        Position::default(),
    )
    .unwrap();
    host.rebuild_candidate(g, &next, Position::default())
        .unwrap();
    assert_eq!(host.local().unwrap().index, 3);
    host.compact(g, &next).unwrap();
    assert_eq!(host.status(g).unwrap().progress, p);
    assert_eq!(host.local().unwrap().index, 3);
}

#[test]
fn reconstruction_rejects_a_missing_or_unreadable_entry_and_application_errors() {
    let rebuild = crate::rolling::rebuild;
    for record in [Err(ahadb_checkpoint::Error::Mismatch), Ok(None)] {
        let mut next = Some(record);
        assert!(
            rebuild(
                &mut Position::default(),
                group(1),
                0,
                local_cut(1),
                &mut |_| next.take().unwrap()
            )
            .is_err()
        );
    }
    let fetch = &mut |i| Ok(Some(entry(i)));
    let mut refused = History {
        refuse: true,
        ..History::default()
    };
    assert!(rebuild(&mut refused, group(1), 0, local_cut(1), fetch).is_err());
    let mut refused = Position {
        fail_snapshot: true,
        ..Position::default()
    };
    assert!(rebuild(&mut refused, group(1), 0, local_cut(1), fetch).is_err());
}

#[test]
fn no_cut_can_exhaust_absolute_index_space() {
    let (_tmp, mut host) = single(1, 1);
    let proof = host.prove(group(1)).unwrap();
    let claim = proof.statement();
    assert!(
        Proof::authenticated(
            identity(1),
            Statement {
                index: u64::MAX - MAX_SLOTS,
                ..claim
            }
        )
        .is_err()
    );
    let peer = host.peers.get_mut(&group(1)).unwrap();
    peer.applied = u64::MAX - MAX_SLOTS;
    peer.progress.commit = peer.applied;
    peer.progress.last_index = peer.applied;
    peer.floor = peer.applied - 1;
    host.machine.index = peer.applied;
    assert!(matches!(host.prove(group(1)), Err(Error::Invalid)));
}
