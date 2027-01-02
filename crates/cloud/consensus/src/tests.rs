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
    refuse_entry: bool,
    extra: usize,
    altered: bool,
    fail_snapshot: bool,
    fail_restore: bool,
}

impl Machine for Position {
    fn apply(&mut self, _: Group, entry: &Entry) -> Result<()> {
        if self.refuse_entry {
            return Err(Error::Application);
        }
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
        if self.fail_restore {
            return Err(Error::Application);
        }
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
            index: PROPOSAL_LIMIT,
            msg_type: MsgAppend,
            ..Default::default()
        },
    };
    packet
        .message
        .entries
        .extend((PROPOSAL_LIMIT + 1..=MAX_SLOTS + 1).map(entry));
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

fn snapshot_message(index: u64, target: u64) -> Message {
    let mut m = Message {
        msg_type: MsgSnapshot,
        from: 1,
        to: target,
        term: 1,
        ..Default::default()
    };
    m.set_snapshot(marker(index, 1));
    m
}

fn members() -> [Identity; 3] {
    [1, 2, 3].map(identity)
}

fn quorum(host: &mut Host<Position>) -> Certificate {
    let votes = certificate(host);
    Certificate::new(members(), &votes[1..]).unwrap()
}

fn outbound() -> (TempDir, Host<Position>, Certificate, Request, Sender) {
    let (tmp, mut host) = single(2, 2);
    let g = group(1);
    let cert = quorum(&mut host);
    host.compact_certified(g, &cert).unwrap();
    let peer = host.peers.get_mut(&g).unwrap();
    peer.node.raft.state = StateRole::Leader;
    peer.node.raft.msgs.push(snapshot_message(2, 3));
    let mut out = Output::default();
    peer.flush(&mut host.volume, &mut host.machine, &mut out)
        .unwrap();
    assert!(out.packets.is_empty());
    let req = host.snapshot_requests(g).unwrap()[0];
    let tx = host.open_snapshot(req, &cert).unwrap();
    (tmp, host, cert, req, tx)
}

#[test]
fn majority_requires_a_complete_trusted_allocation_and_local_signer() {
    let (tmp, mut host) = single(2, 2);
    let g = group(1);
    let votes = certificate(&mut host);
    let roster = members();
    for wrong in [&votes[..1], &[votes[1]; 2][..], &[votes[1]; 4][..]] {
        assert!(Certificate::new(roster, wrong).is_err());
    }
    for invalid in [
        [identity(2), identity(1), identity(3)],
        [
            identity(1),
            identity(2),
            Identity {
                deployment: id(900),
                ..identity(3)
            },
        ],
        [
            Identity {
                volume_incarnation: id(400),
                ..identity(1)
            },
            identity(2),
            identity(3),
        ],
    ] {
        assert!(Certificate::new(invalid, &votes[1..]).is_err());
    }
    let cert = Certificate::new(roster, &votes[1..]).unwrap();
    assert_eq!((cert.members(), cert.group(), cert.index()), (roster, g, 2));
    assert_eq!(cert.anchor().digest, votes[1].statement().digest);
    let absent = Certificate::new(roster, &[votes[0], votes[2]]).unwrap();
    assert!(host.compact_certified(g, &absent).is_err());
    let candidate = host.candidate(g).unwrap();
    assert_eq!(candidate.0, votes[1]);
    assert_eq!(candidate.1, 2u64.to_be_bytes());
    assert!(host.candidate(group(4)).is_err());
    assert!(host.export_snapshot(g, &cert).is_err());
    assert!(host.export_snapshot(group(4), &cert).is_err());
    assert_eq!(host.committed_entry(g, 2).unwrap(), entry(2));
    assert!(host.committed_entry(g, 3).is_err());
    assert!(host.committed_entry(group(4), 2).is_err());
    let p = host.status(g).unwrap().progress;
    host.compact_certified(g, &cert).unwrap();
    assert!(host.candidate(g).is_err());
    assert!(host.committed_entry(g, 2).is_err());
    assert_eq!(host.export_snapshot(g, &cert).unwrap(), 2u64.to_be_bytes());
    drop(host);
    let db = tmp.path().join("db");
    assert!(
        Host::reconcile_certified(
            &db,
            identity(1),
            (group(4), p),
            None,
            &cert,
            id(40),
            Position::default()
        )
        .is_err()
    );
    let mut restored =
        Host::recover_certified(&db, identity(1), (g, p), &cert, id(41), Position::default())
            .unwrap();
    fs::write(db.join("roll-0000000000000002/image"), b"broken").unwrap();
    assert!(restored.export_snapshot(g, &cert).is_err());
    assert!(restored.snapshot_requests(g).is_err());
    let (_tmp, mut fresh) = single(1, 1);
    fresh.peers.get_mut(&g).unwrap().applied = 2;
    fresh.peers.get_mut(&g).unwrap().progress.commit = 2;
    assert!(matches!(
        fresh.committed_entry(g, 2),
        Err(Error::Inconsistent)
    ));
    assert!(matches!(fresh.local(), Err(Error::Isolated)));
}

#[test]
fn request_lifecycle_expiration_and_raft_marker_semantics() {
    let g = group(1);
    let (_tmp, mut host, cert, req, sender) = outbound();
    let peer = &host.peers[&g];
    let store = peer.node.store();
    assert_eq!(store.snapshot(1, 3).unwrap(), marker(2, 1));
    assert!(store.snapshot(3, 3).is_err());
    assert!(host.snapshot_requests(g).unwrap().is_empty());
    assert!(matches!(host.open_snapshot(req, &cert), Err(Error::Busy)));
    assert!(
        host.open_snapshot(
            Request {
                group: group(4),
                ..req
            },
            &cert
        )
        .is_err()
    );
    assert!(
        host.open_snapshot(Request { term: 2, ..req }, &cert)
            .is_err()
    );
    assert!(
        host.snapshot_failed(Request {
            group: group(4),
            ..req
        })
        .is_err()
    );
    assert!(host.snapshot_failed(Request { index: 1, ..req }).is_err());
    host.snapshot_failed(req).unwrap();
    assert!(matches!(host.snapshot_failed(req), Err(Error::Unavailable)));
    let ticket = sender.ticket();
    let progress = InstallPlan::new(
        identity(3),
        (g, Progress::default()),
        None,
        identity(1),
        &cert,
        ticket,
    )
    .unwrap()
    .progress();
    let receipt = Receipt::authenticated(identity(3), ticket, progress).unwrap();
    assert!(host.snapshot_accepted(receipt).is_err());
    let peer = host.peers.get_mut(&g).unwrap();
    peer.request(&snapshot_message(2, 3)).unwrap();
    peer.transfers.get_mut(&3).unwrap().remaining = 2;
    host.drive(g, Event::Tick).unwrap();
    assert_eq!(host.snapshot_requests(g).unwrap().len(), 1);
    host.drive(g, Event::Tick).unwrap();
    assert!(host.snapshot_requests(g).unwrap().is_empty());
    let peer = host.peers.get_mut(&g).unwrap();
    peer.request(&snapshot_message(2, 3)).unwrap();
    peer.node.raft.state = StateRole::Follower;
    let req = host.snapshot_requests(g).unwrap()[0];
    assert!(host.open_snapshot(req, &cert).is_err());
    host.drive(g, Event::Tick).unwrap();
    assert!(host.snapshot_requests(g).unwrap().is_empty());
    host.isolated = true;
    assert!(host.snapshot_failed(req).is_err());

    let (_tmp, mut host) = single(3, 3);
    let peer = host.peers.get_mut(&g).unwrap();
    assert!(peer.node.store().snapshot(0, 3).is_err());
    assert!(peer.request(&snapshot_message(1, 3)).is_err());
    peer.roll(local_cut(1)).unwrap();
    assert!(peer.request(&snapshot_message(1, 4)).is_err());
    assert!(peer.request(&snapshot_message(2, 3)).is_err());
    peer.request(&snapshot_message(1, 3)).unwrap();
    peer.roll(local_cut(2)).unwrap();
    assert!(peer.transfers.is_empty());
    peer.next_transfer = u64::MAX;
    peer.node.raft.msgs.push(snapshot_message(2, 3));
    assert!(matches!(
        peer.flush(&mut host.volume, &mut host.machine, &mut Output::default()),
        Err(Error::Limit)
    ));
}

#[test]
fn manifest_and_full_image_digest_are_checked_before_any_installation() {
    let (_tmp, mut host, cert, req, sender) = outbound();
    let g = group(1);
    let ticket = sender.ticket();
    let target = identity(3);
    let source = identity(1);
    let empty = Progress::default();
    let validate = |t| InstallPlan::new(target, (g, empty), None, source, &cert, t);
    let plan = validate(ticket).unwrap();
    for bad in [
        Ticket {
            group: group(4),
            ..ticket
        },
        Ticket {
            leader: identity(2),
            ..ticket
        },
        Ticket {
            target: identity(2),
            ..ticket
        },
        Ticket {
            sequence: 0,
            ..ticket
        },
        Ticket { term: 0, ..ticket },
        Ticket { index: 3, ..ticket },
        Ticket {
            cut_term: 2,
            ..ticket
        },
        Ticket {
            digest: [0; 32],
            ..ticket
        },
        Ticket {
            state: [0; 32],
            ..ticket
        },
        Ticket {
            length: MAX_SNAPSHOT_BYTES as u32 + 1,
            ..ticket
        },
    ] {
        assert!(validate(bad).is_err());
    }
    assert!(InstallPlan::new(target, (g, empty), None, target, &cert, ticket).is_err());
    assert!(InstallPlan::new(identity(4), (g, empty), None, source, &cert, ticket).is_err());
    assert!(
        InstallPlan::new(
            source,
            (g, empty),
            None,
            source,
            &cert,
            Ticket {
                target: source,
                ..ticket
            }
        )
        .is_err()
    );
    assert!(
        InstallPlan::new(
            target,
            (g, Progress { term: 7, ..empty }),
            None,
            source,
            &cert,
            ticket
        )
        .is_err()
    );
    let dir = tempdir().unwrap();
    let root = dir.path().join("lagging");
    assert!(plan.begin(&root).is_err());
    drop(Host::create(&root, target, &[g], id(90), Position::default()).unwrap());
    let fragment = sender.fragments().next().unwrap();
    for case in 0..=7 {
        let mut recv = plan.begin(&root).unwrap();
        let mut f = fragment;
        let mut from = source;
        match case {
            0 => from = target,
            1 => f.ticket.sequence += 1,
            2 => f.offset += 1,
            3 => f.bytes = &[],
            4 => f.checksum = [0; 32],
            5 => recv.push(from, f).unwrap(),
            6 => {
                f.bytes = b"wrong!!!";
                f.checksum = ahadb_checkpoint::image_digest(f.bytes);
                recv.push(from, f).unwrap();
                assert!(recv.finish(id(91), Position::default()).is_err());
                continue;
            }
            _ => {
                assert!(recv.finish(id(91), Position::default()).is_err());
                continue;
            }
        }
        assert!(recv.push(from, f).is_err());
        assert!(matches!(recv.push(source, fragment), Err(Error::Isolated)));
        assert!(recv.finish(id(91), Position::default()).is_err());
    }
    let mut recv = plan.begin(&root).unwrap();
    recv.push(source, fragment).unwrap();
    assert!(
        recv.finish(
            id(92),
            Position {
                fail_restore: true,
                ..Position::default()
            }
        )
        .is_err()
    );
    let mut recv = plan.begin(&root).unwrap();
    recv.push(source, fragment).unwrap();
    let (installed, receipt) = recv.finish(id(93), Position::default()).unwrap();
    let (ack, progress) = receipt.statement();
    assert_eq!(progress, plan.progress());
    assert_eq!(installed.local().unwrap().index, 2);
    assert!(Receipt::authenticated(source, ack, progress).is_err());
    assert!(
        Receipt::authenticated(
            target,
            ack,
            Progress {
                vote: 4,
                ..progress
            }
        )
        .is_err()
    );
    assert!(
        Receipt::authenticated(
            target,
            ack,
            Progress {
                commit: 1,
                ..progress
            }
        )
        .is_err()
    );
    assert_eq!(
        Receipt::authenticated(target, ack, progress).unwrap(),
        receipt
    );
    host.snapshot_accepted(receipt).unwrap();
    assert!(host.snapshot_failed(req).is_err());
    drop(installed);
    let (_ready, resend) =
        Host::reconcile_install(&root, &plan, id(94), Position::default()).unwrap();
    assert_eq!(resend, Some(receipt));
}

#[test]
fn a_gap_above_the_window_reaches_raft_for_a_real_rejection_hint() {
    let (_tmp, mut host) = single(1, 1);
    let high = MAX_SLOTS + 8;
    let mut message = Message {
        msg_type: MsgAppend,
        from: 2,
        to: 1,
        term: 1,
        index: high,
        log_term: 1,
        ..Default::default()
    };
    message.entries.push(entry(high + 1));
    let packet = Packet {
        group: group(1),
        deployment: identity(1).deployment,
        message,
    };
    let out = host
        .drive(
            group(1),
            Event::Receive {
                from: 2,
                packet: Box::new(packet),
            },
        )
        .unwrap();
    assert!(
        out.packets
            .iter()
            .any(|p| p.message.msg_type == MsgAppendResponse && p.message.reject)
    );
    assert_eq!(host.local().unwrap().index, 1);
    assert_eq!(host.status(group(1)).unwrap().progress.last_index, 1);
}

#[test]
fn installation_binds_the_prior_voter_and_rechecks_every_recovery_path() {
    let (_tmp, mut host, cert, req, sender) = outbound();
    let g = group(1);
    let source = identity(1);
    let to = identity(3);
    let ticket = sender.ticket();
    let dir = tempdir().unwrap();
    let db = dir.path().join("target");
    let mut v = Volume::create(&db, to, &[g]).unwrap();
    let old = v
        .persist(
            g,
            &[entry(1)],
            Some(&HardState {
                term: 1,
                vote: 2,
                commit: 1,
                ..Default::default()
            }),
        )
        .unwrap();
    drop(v);
    let mut follower =
        Host::recover_exact(&db, to, &[(g, old)], id(14), Position::default()).unwrap();
    let signed = certificate(&mut follower);
    let prior = Certificate::unanimous(&signed).unwrap();
    let wrong = Certificate::unanimous(&signed.map(|p| {
        attested(Statement {
            group: group(3),
            ..p.statement()
        })
    }))
    .unwrap();
    assert!(follower.confirm_snapshot(source, &cert, ticket).is_err());
    assert!(InstallPlan::new(to, (g, old), Some(&wrong), source, &cert, ticket).is_err());
    let planned = InstallPlan::new(to, (g, old), Some(&prior), source, &cert, ticket).unwrap();
    assert!(planned.begin(&db).is_err());
    assert!(
        Host::reconcile_certified(
            &db,
            to,
            (g, old),
            Some(&wrong),
            &cert,
            id(15),
            Position::default()
        )
        .is_err()
    );
    follower.compact_certified(g, &prior).unwrap();
    drop(follower);
    let mut receiver = planned.begin(&db).unwrap();
    receiver
        .push(source, sender.fragments().next().unwrap())
        .unwrap();
    let failed = receiver.finish_with(id(16), Position::default(), &mut |phase| {
        if phase == RollPhase::PointerStaged {
            fs::write(db.join("roll.pending"), b"torn").unwrap();
        }
    });
    assert!(failed.is_err());
    assert!(
        Host::reconcile_install(
            &db,
            &planned,
            id(17),
            Position {
                fail_restore: true,
                ..Position::default()
            }
        )
        .is_err()
    );
    let (old_host, missing) =
        Host::reconcile_install(&db, &planned, id(18), Position::default()).unwrap();
    assert_eq!(old_host.status(g).unwrap().progress, old);
    assert!(missing.is_none());
    assert!(Host::reconcile_install(&db, &planned, id(19), Position::default()).is_err());
    drop(old_host);
    let mut receiver = planned.begin(&db).unwrap();
    receiver
        .push(source, sender.fragments().next().unwrap())
        .unwrap();
    let (mut installed, ack) = receiver.finish(id(20), Position::default()).unwrap();
    assert_eq!(ack.statement().1.vote, 2);
    assert!(
        installed
            .confirm_snapshot(
                source,
                &cert,
                Ticket {
                    group: group(2),
                    ..ticket
                }
            )
            .is_err()
    );
    assert!(installed.confirm_snapshot(to, &cert, ticket).is_err());
    assert!(
        installed
            .confirm_snapshot(
                source,
                &cert,
                Ticket {
                    length: 91,
                    ..ticket
                }
            )
            .is_err()
    );
    assert!(installed.export_snapshot(g, &wrong).is_err());
    assert_eq!(
        installed.confirm_snapshot(source, &cert, ticket).unwrap(),
        ack
    );
    let peer = installed.peers.get_mut(&g).unwrap();
    peer.persist(
        &mut installed.volume,
        &[entry(3)],
        Some(&HardState {
            term: 1,
            vote: 2,
            commit: 3,
            ..Default::default()
        }),
    )
    .unwrap();
    peer.apply(&mut installed.machine, &entry(3)).unwrap();
    let later = installed.confirm_snapshot(source, &cert, ticket).unwrap();
    assert_eq!(later.statement().1.last_index, 3);
    fs::remove_file(db.join("roll-0000000000000002/log/LOCK")).unwrap();
    assert!(installed.confirm_snapshot(source, &cert, ticket).is_err());
    assert!(matches!(installed.local(), Err(Error::Isolated)));

    let bad = Certificate::new(members(), &[signed[0], signed[2]]).unwrap();
    let peer = host.peers.get_mut(&g).unwrap();
    peer.transfers.get_mut(&req.target).unwrap().ticket = None;
    assert!(host.open_snapshot(req, &bad).is_err());
    assert!(host.open_snapshot(req, &prior).is_err());
    assert!(
        host.rebuild_certified(g, &bad, Position::default())
            .is_err()
    );
}

#[test]
fn confirmed_receipt_cannot_claim_an_older_term_or_a_shorter_commit() {
    let (_tmp, _host, cert, _req, sender) = outbound();
    let ticket = sender.ticket();
    let prior = Progress::default();
    let ok = InstallPlan::new(
        identity(3),
        (group(1), prior),
        None,
        identity(1),
        &cert,
        ticket,
    )
    .unwrap()
    .progress();
    for bad in [
        Progress { term: 3, ..ok },
        Progress {
            commit: ok.commit + 1,
            ..ok
        },
        Progress { last_term: 0, ..ok },
        Progress {
            last_term: ok.term + 1,
            ..ok
        },
        Progress {
            digest: [0; 32],
            ..ok
        },
    ] {
        assert!(Receipt::authenticated(identity(3), ticket, bad).is_err());
    }
    assert!(
        Receipt::authenticated(
            identity(3),
            Ticket {
                cut_term: 0,
                ..ticket
            },
            ok
        )
        .is_err()
    );
}

#[test]
fn detached_rotation_advances_only_known_committed_entries_and_rejects_cross_boot() {
    let (_dir, mut host) = single(4, 3);
    let g = group(1);
    for index in [0, 4] {
        assert!(host.segment(g, index).is_err());
    }
    assert!(host.segment(group(3), 1).is_err());
    let mut replay = Position::default();
    let first = host.segment(g, 1).unwrap().replay(&mut replay).unwrap();
    let duplicate = host
        .segment(g, 1)
        .unwrap()
        .replay(&mut Position::default())
        .unwrap();
    let local = host.stage(first).unwrap();
    assert_eq!(replay.index, 1);
    let second = attested(Statement {
        identity: identity(2),
        ..local.statement()
    });
    let cert = Certificate::new([1, 2, 3].map(identity), &[local, second]).unwrap();
    assert_eq!(cert.proofs(), [Some(local), Some(second), None]);
    host.compact_certified(g, &cert).unwrap();
    assert!(host.stage(duplicate).is_err());
    assert!(host.segment(g, 1).is_err());
    let prepared = host.segment(g, 3).unwrap().replay(&mut replay).unwrap();
    let signed = host.stage(prepared).unwrap();
    assert_eq!(signed.statement().index, 3);
    assert_eq!(replay.index, 3);
    assert_eq!(host.status(g).unwrap().progress.last_index, 4);
    for case in 0..3 {
        let (_dir, mut other) = single(2, 2);
        let mut segment = other.segment(g, 2).unwrap();
        match case {
            0 => segment.identity = identity(2),
            1 => segment.boot = id(90),
            _ => (),
        }
        let candidate = segment.replay(&mut Position::default()).unwrap();
        if case == 2 {
            let (_dir, mut old) = single(1, 1);
            assert!(old.stage(candidate).is_err());
        } else {
            assert!(other.stage(candidate).is_err());
        }
    }
    let tmp = tempdir().unwrap();
    let mut multi = Host::create(
        &tmp.path().join("multi"),
        identity(1),
        &[g, group(2)],
        id(3),
        Position::default(),
    )
    .unwrap();
    assert!(multi.segment(g, 1).is_err());
    let detached = host
        .segment(g, 3)
        .unwrap()
        .replay(&mut Position {
            index: 1,
            ..Position::default()
        })
        .unwrap();
    host.isolated = true;
    assert!(matches!(host.stage(detached), Err(Error::Isolated)));
}

#[test]
fn detached_replay_never_signs_broken_log_or_application() {
    let (_dir, mut host) = single(3, 2);
    let g = group(1);
    for bad in 0..4 {
        let mut part = host.segment(g, 2).unwrap();
        match bad {
            0 => part.entries[2].index = 0,
            1 => part.tip.digest[1] ^= 1,
            2 => part.through = 4,
            _ => part.identity = identity(4),
        }
        assert!(part.replay(&mut Position::default()).is_err());
    }
    for refuse in [false, true] {
        assert!(
            host.segment(g, 2)
                .unwrap()
                .replay(&mut History {
                    refuse,
                    ..History::default()
                })
                .is_err()
        );
    }
    assert!(
        host.segment(g, 1)
            .unwrap()
            .replay(&mut Position {
                extra: MAX_SNAPSHOT_BYTES,
                ..Position::default()
            })
            .is_err()
    );
    for replacement in [g, group(2)] {
        let dir = tempdir().unwrap();
        let (_old, mut victim) = single(1, 1);
        victim.volume =
            Volume::create(&dir.path().join("mismatched"), identity(1), &[replacement]).unwrap();
        assert!(victim.segment(g, 1).is_err());
        assert!(matches!(victim.local(), Err(Error::Isolated)));
    }
}

#[test]
fn unpublished_preparation_keeps_the_live_tail_and_waits_for_a_reader() {
    let g = group(1);
    let (tmp, mut host) = single(2, 2);
    let votes = Certificate::unanimous(&certificate(&mut host)).unwrap();
    assert!(host.prepare_certified(group(2), &votes).is_err());
    let job = host.prepare_certified(g, &votes).unwrap();
    assert!(host.candidate(g).is_err());
    assert_eq!(host.floor(g).unwrap(), 0);
    let peer = host.peers.get_mut(&g).unwrap();
    peer.persist(
        &mut host.volume,
        &[entry(3), entry(4)],
        Some(&HardState {
            term: 1,
            vote: 1,
            commit: 3,
            ..Default::default()
        }),
    )
    .unwrap();
    peer.apply(&mut host.machine, &entry(3)).unwrap();
    peer.pending = Some(ReadId {
        boot: id(8),
        sequence: 8,
        term: 1,
    });
    let tip = peer.status().progress;
    let token = host.try_publish(job.run().unwrap()).unwrap().unwrap();
    assert_eq!(host.status(g).unwrap().progress, tip);
    assert_eq!(host.floor(g).unwrap(), 0);
    host.peers.get_mut(&g).unwrap().pending = None;
    assert!(host.try_publish(token).unwrap().is_none());
    assert_eq!(host.floor(g).unwrap(), 2);
    assert_eq!(host.status(g).unwrap().progress, tip);
    assert_eq!(host.local().unwrap().index, 3);
    drop(host);
    let cold = Host::recover_certified(
        &tmp.path().join("db"),
        identity(1),
        (g, tip),
        &votes,
        id(40),
        Position::default(),
    )
    .unwrap();
    assert_eq!(cold.floor(g).unwrap(), 2);
    assert_eq!(cold.local().unwrap().index, 3);
    assert_eq!(cold.status(g).unwrap().progress, tip);
}

#[test]
fn abandoned_foreign_or_unverified_disk_generations_do_not_serve() {
    let g = group(1);
    for fail in 0..5 {
        let (root, mut host) = single(2, 2);
        let votes = Certificate::unanimous(&certificate(&mut host)).unwrap();
        if fail == 0 {
            fs::create_dir(root.path().join("db/roll-0000000000000002")).unwrap();
            assert!(host.prepare_certified(g, &votes).is_err());
        } else {
            let job = host.prepare_certified(g, &votes).unwrap();
            match fail {
                1 => drop(job),
                2 => drop(job.run().unwrap()),
                3 => {
                    let (_dir, mut other) = single(2, 2);
                    assert!(other.try_publish(job.run().unwrap()).is_err());
                    assert!(other.local().is_err());
                }
                _ => {
                    host.isolated = true;
                    assert!(host.try_publish(job.run().unwrap()).is_err());
                }
            }
        }
        assert!(matches!(host.local(), Err(Error::Isolated)));
        assert!(host.drive(g, Event::Tick).is_err());
    }
}

fn assembling(sender: &Sender, votes: Certificate) -> Downloaded {
    let t = sender.ticket();
    let mut d = Download::new(t.leader, t.target, t, votes).unwrap();
    for f in sender.fragments() {
        d.push(t.leader, f).unwrap();
    }
    let done = d.finish().unwrap();
    assert_eq!(done.ticket(), t);
    assert_eq!(done.votes(), votes);
    done
}

fn lagging(dir: &std::path::Path) -> Host<Position> {
    let to = identity(3);
    let g = group(1);
    let mut volume = Volume::create(dir, to, &[g]).unwrap();
    let old = volume
        .persist(
            g,
            &[entry(1)],
            Some(&HardState {
                term: 1,
                vote: 2,
                commit: 1,
                ..Default::default()
            }),
        )
        .unwrap();
    drop(volume);
    let mut f = Host::recover_exact(dir, to, &[(g, old)], id(31), Position::default()).unwrap();
    leader_packet(&mut f, 1, Vec::new());
    f
}

fn leader_packet(f: &mut Host<Position>, term: u64, entries: Vec<Entry>) {
    let g = group(1);
    let mut message = Message {
        from: 1,
        to: 3,
        term,
        msg_type: if entries.is_empty() {
            MsgHeartbeat
        } else {
            MsgAppend
        },
        index: 1,
        log_term: 1,
        commit: 1,
        ..Default::default()
    };
    message.set_entries(entries.into());
    f.drive(
        g,
        Event::Receive {
            from: 1,
            packet: Box::new(Packet {
                deployment: identity(1).deployment,
                group: g,
                message,
            }),
        },
    )
    .unwrap();
}

#[test]
fn online_catchup_retains_durable_vote_and_process_namespaces() {
    let (_root, _leader, votes, _request, sender) = outbound();
    let t = sender.ticket();
    let g = t.group;
    let dir = tempdir().unwrap();
    let db = dir.path().join("lagging");
    let mut f = lagging(&db);
    let old = f.status(g).unwrap().progress;
    let plan = Rejoin::new(t.target, g, old, None, votes).unwrap();
    assert!(Rejoin::new(identity(4), g, old, None, votes).is_err());
    assert!(Rejoin::new(t.target, g, old, Some(&votes), votes).is_err());
    assert!(Download::new(t.leader, identity(2), t, votes).is_err());
    assert!(!votes.covers(t.leader, t.target, Ticket { length: 0, ..t }));
    assert!(!votes.covers(t.leader, identity(2), t));
    assert!(votes.covers(t.leader, t.target, t));
    assert_eq!((plan.identity(), plan.group()), (t.target, g));
    assert!(f.follows(t).unwrap());
    f.peers.get_mut(&g).unwrap().node.raft.term += 1;
    assert!(!f.follows(t).unwrap());
    f.peers.get_mut(&g).unwrap().node.raft.term = t.term;
    assert!(
        !f.follows(Ticket {
            target: identity(1),
            ..t
        })
        .unwrap()
    );
    assert!(
        !f.follows(Ticket {
            leader: identity(2),
            ..t
        })
        .unwrap()
    );
    assert!(!f.follows(Ticket { term: 2, ..t }).unwrap());
    f.peers.get_mut(&g).unwrap().node.raft.state = StateRole::Candidate;
    assert!(!f.follows(t).unwrap());
    f.peers.get_mut(&g).unwrap().node.raft.state = StateRole::Follower;
    f.peers.get_mut(&g).unwrap().pending = Some(ReadId {
        boot: id(31),
        sequence: 1,
        term: 1,
    });
    assert!(!f.follows(t).unwrap());
    f.peers.get_mut(&g).unwrap().pending = None;
    f.preparing = Some(g);
    assert!(!f.follows(t).unwrap());
    f.preparing = None;
    let other = Host::create(
        &dir.path().join("more"),
        t.target,
        &[group(2)],
        id(32),
        Position::default(),
    )
    .unwrap();
    f.peers.extend(other.peers);
    assert!(!f.follows(t).unwrap());
    f.peers.remove(&group(2));
    let mut local = votes.proofs();
    local[2] = Some(attested(Statement {
        identity: t.target,
        ..local[0].unwrap().statement()
    }));
    let unanimous = Certificate::new(members(), &local.map(Option::unwrap)).unwrap();
    assert!(Rejoin::new(t.target, g, old, None, unanimous).is_err());
    assert!(Download::new(t.leader, t.target, t, unanimous).is_err());
    assert!(Download::new(t.leader, t.target, Ticket { length: 0, ..t }, votes).is_err());
    assert!(
        Download::new(t.leader, t.target, t, votes)
            .unwrap()
            .finish()
            .is_err()
    );
    let signed = certificate(&mut f);
    let prior = Certificate::unanimous(&signed).unwrap();
    let wrong = Rejoin::new(t.target, g, old, Some(&prior), votes).unwrap();
    assert!(
        f.install_rejoin(
            wrong,
            assembling(&sender, votes),
            Position::default(),
            &mut |_| {}
        )
        .is_err()
    );
    let alien = Certificate::new(
        members(),
        &[1, 2].map(|n| {
            attested(Statement {
                identity: identity(n),
                state: [20; 32],
                ..local[0].unwrap().statement()
            })
        }),
    )
    .unwrap();
    let bad = Rejoin::new(t.target, g, old, None, alien).unwrap();
    assert!(
        f.install_rejoin(
            bad,
            assembling(&sender, votes),
            Position::default(),
            &mut |_| {}
        )
        .is_err()
    );
    let p = f.peers.get_mut(&g).unwrap();
    p.sequence = 44;
    p.next_transfer = 81;
    let (receipt, renewed) = f
        .install_rejoin(
            plan,
            assembling(&sender, votes),
            Position::default(),
            &mut |_| {},
        )
        .unwrap();
    assert_eq!(renewed, unanimous);
    assert_eq!(f.floor(g).unwrap(), 2);
    assert!(f.candidate(g).is_err());
    let after = f.status(g).unwrap().progress;
    assert_eq!((after.vote, after.term, after.commit), (2, 1, 2));
    assert_eq!(receipt.statement(), (t, after));
    let p = f.peer(g).unwrap();
    assert_eq!((p.boot, p.sequence, p.next_transfer), (id(31), 44, 81));
    assert!(!f.follows(t).unwrap());
    assert!(Rejoin::new(t.target, g, after, None, votes).is_err());
    drop(f);
    let (reopened, proof) = Host::recover_rejoin(&db, plan, id(33), Position::default()).unwrap();
    assert_eq!(proof, Some(unanimous));
    assert_eq!(reopened.status(g).unwrap().progress, after);
}

#[test]
fn follower_rechecks_term_and_even_an_uncommitted_new_tail_before_install() {
    let (_root, _leader, votes, _request, sender) = outbound();
    let t = sender.ticket();
    for term in [1, 2] {
        let dir = tempdir().unwrap();
        let db = dir.path().join("lagging");
        let mut f = lagging(&db);
        let old = f.status(t.group).unwrap().progress;
        let plan = Rejoin::new(t.target, t.group, old, None, votes).unwrap();
        let data = assembling(&sender, votes);
        leader_packet(
            &mut f,
            term,
            if term == 1 {
                vec![entry(2)]
            } else {
                Vec::new()
            },
        );
        let latest = f.status(t.group).unwrap().progress;
        assert_eq!(latest.commit, 1);
        assert_eq!((latest.term, latest.last_index), (term, 3 - term));
        assert!(matches!(
            f.install_rejoin(plan, data, Position::default(), &mut |_| {}),
            Err(Error::Unavailable)
        ));
        assert_eq!(f.status(t.group).unwrap().progress, latest);
        assert_eq!(f.floor(t.group).unwrap(), 0);
        drop(f);
        assert!(Host::recover_rejoin(&db, plan, id(55), Position::default()).is_err());
    }
}

#[test]
fn rejoin_can_only_recover_one_of_the_exact_certified_sides() {
    let (_root, _leader, votes, _request, sender) = outbound();
    let t = sender.ticket();
    for phase in [
        RollPhase::GenerationDurable,
        RollPhase::PointerStaged,
        RollPhase::PointerDurable,
    ] {
        let dir = tempdir().unwrap();
        let db = dir.path().join("lagging");
        let mut f = lagging(&db);
        let old = f.status(t.group).unwrap().progress;
        let prior = Certificate::unanimous(&certificate(&mut f)).unwrap();
        f.compact_certified(t.group, &prior).unwrap();
        let plan = Rejoin::new(t.target, t.group, old, Some(&prior), votes).unwrap();
        let failed = catch_unwind(AssertUnwindSafe(|| {
            f.install_rejoin(
                plan,
                assembling(&sender, votes),
                Position::default(),
                &mut |at| {
                    assert_ne!(at, phase, "injected stop");
                },
            )
            .unwrap();
        }));
        assert!(failed.is_err());
        assert!(f.local().is_err());
        drop(f);
        let (host, installed) =
            Host::recover_rejoin(&db, plan, id(56), Position::default()).unwrap();
        let published = phase == RollPhase::PointerDurable;
        assert_eq!(installed.is_some(), published);
        assert_eq!(host.floor(t.group).unwrap(), 1 + u64::from(published));
        assert_eq!(host.status(t.group).unwrap().progress.vote, 2);
        assert_eq!(host.local().unwrap().index, host.floor(t.group).unwrap());
    }
}

#[test]
fn invalid_application_disk_or_identity_cannot_make_a_rejoin_visible() {
    let (_tmp, _leader, votes, _, sender) = outbound();
    let t = sender.ticket();
    for mode in 0..4 {
        let dir = tempdir().unwrap();
        let db = dir.path().join("target");
        let mut h = lagging(&db);
        let tip = h.status(t.group).unwrap().progress;
        let plan = Rejoin::new(t.target, t.group, tip, None, votes).unwrap();
        if mode == 0 {
            h.isolated = true;
        }
        if mode == 2 {
            std::fs::write(db.join("foreign"), [0]).unwrap();
        }
        let outcome = h.install_rejoin(
            plan,
            assembling(&sender, votes),
            Position {
                fail_restore: mode == 1,
                ..Default::default()
            },
            &mut |_| {},
        );
        if mode < 3 {
            assert!(outcome.is_err());
            assert!(h.local().is_err());
        } else {
            outcome.unwrap();
        }
        drop(h);
        if mode == 1 {
            assert!(
                Host::recover_rejoin(
                    &db,
                    plan,
                    id(80),
                    Position {
                        refuse_entry: true,
                        ..Default::default()
                    }
                )
                .is_err()
            );
        }
        if mode == 3 {
            assert!(
                Host::recover_rejoin(
                    &db,
                    plan,
                    id(81),
                    Position {
                        fail_restore: true,
                        ..Default::default()
                    }
                )
                .is_err()
            );
        }
    }
}

#[test]
fn an_attested_pre_ready_export_is_bound_to_the_actual_durable_leader_and_flight() {
    let (_tmp, mut host, cert, req, sender) = outbound();
    let (_old_root, mut old) = single(1, 1);
    let wrong = quorum(&mut old);
    let g = req.group;
    let peer = host.peers.get_mut(&g).unwrap();
    peer.transfers.get_mut(&req.target).unwrap().ticket = None;
    peer.applied_term = 0;
    let expected = |local: Identity, votes: &Certificate| local == identity(1) && votes == &cert;
    let cases = [
        Request {
            group: group(2),
            ..req
        },
        Request { target: 2, ..req },
        Request {
            sequence: req.sequence + 1,
            ..req
        },
        Request {
            term: req.term + 1,
            ..req
        },
        Request {
            boot: id(19),
            ..req
        },
    ];
    for stale in cases {
        assert!(
            host.open_attested_snapshot(stale, &cert, &expected)
                .is_err()
        );
    }
    for fault in 0..=10 {
        let peer = host.peers.get_mut(&g).unwrap();
        peer.node.raft.state = StateRole::Leader;
        peer.node.raft.leader_id = 1;
        peer.node.raft.term = req.term;
        peer.progress.term = req.term;
        peer.progress.commit = req.index;
        peer.applied = req.index;
        peer.boot = req.boot;
        peer.floor = req.index;
        let mut supply = &cert;
        match fault {
            0 => peer.node.raft.state = StateRole::Follower,
            1 => peer.node.raft.leader_id = 2,
            2 => peer.node.raft.term += 1,
            3 => peer.progress.term -= 1,
            4 => peer.boot = id(99),
            5 => peer.floor -= 1,
            6 => supply = &wrong,
            7 => peer.progress.commit -= 1,
            8 => peer.applied -= 1,
            _ => {}
        }
        assert!(matches!(
            host.open_snapshot(req, &cert),
            Err(Error::Unavailable)
        ));
        let result = host.open_attested_snapshot(req, supply, &|local, votes| {
            fault != 9 && expected(local, votes)
        });
        if fault == 10 {
            assert_eq!(result.unwrap().ticket(), sender.ticket());
        } else {
            assert!(matches!(result, Err(Error::Unavailable)), "case {fault}");
        }
        for event in [Event::Read, Event::Propose(vec![1])] {
            assert!(matches!(host.drive(g, event), Err(Error::Unavailable)));
        }
    }
    assert!(matches!(
        host.open_attested_snapshot(req, &cert, &expected),
        Err(Error::Busy)
    ));
    assert!(!host.status(g).unwrap().ready);
}
