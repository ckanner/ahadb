#![cfg(test)]
use super::*;
use raft::Machine;
use std::{collections::VecDeque, num::NonZeroU32};
use tempfile::{TempDir, tempdir};

fn id(x: u128) -> Id {
    Id::new(x).unwrap()
}
fn authority() -> Authority {
    Authority {
        scope: Scope {
            deployment: id(10),
            tenant: id(20),
            database: id(30),
            branch: id(40),
            incarnation: id(50),
            generation: id(60),
        },
        group: id(70),
        group_incarnation: id(80),
        owner: id(1),
        placement_epoch: 1,
        owner_epoch: 2,
        policy_epoch: 3,
        acl_version: 4,
        schema_version: 5,
    }
}
fn identity(i: u128) -> Identity {
    Identity {
        node: id(i),
        deployment: id(10),
        volume_incarnation: id(700 + i),
    }
}
fn lim(n: u32) -> Limits {
    Limits {
        max_members: NonZeroU32::new(16).unwrap(),
        max_entries: NonZeroU32::new(n).unwrap(),
        max_cancellations: NonZeroU32::new(2).unwrap(),
        max_batch_bytes: 131072,
        max_retained_bytes: 1024 * 1024,
    }
}
fn seed() -> Seed {
    Seed::new(
        authority(),
        BTreeMap::from([(id(90), 1), (id(91), 2)]),
        lim(64),
        16,
    )
    .unwrap()
}
fn write(n: u128, task: u16, expected: u32) -> Write {
    Claim {
        task,
        expected,
        operation: id(1000 + n),
    }
    .bind(Key {
        subject: id(90),
        epoch: 1,
        request: id(n),
    })
}
fn lookup(w: Write) -> Query {
    Query::Lookup {
        scope: authority().scope,
        subject: w.request.key.subject,
        request: w.request,
    }
}

struct Cluster {
    nodes: BTreeMap<u64, Node>,
    dir: TempDir,
    seed: Seed,
}

type Reply = std::result::Result<Answer, Reject>;

impl Cluster {
    fn new(seed: Seed) -> Self {
        let dir = tempdir().unwrap();
        let mut nodes = BTreeMap::new();
        for i in 1u64..=3 {
            nodes.insert(
                i,
                Node::open(
                    &dir.path().join(i.to_string()),
                    identity(i.into()),
                    id(i.into()),
                    seed.clone(),
                    seed.digest(),
                    Open::Create,
                )
                .unwrap(),
            );
        }
        let mut c = Self { nodes, dir, seed };
        let o = c.node(1).campaign().unwrap();
        assert!(!c.node(1).status().unwrap().ready);
        assert!(c.pump(o, 0).is_none());
        assert!(c.node(1).status().unwrap().ready);
        c
    }
    fn node(&mut self, n: u64) -> &mut Node {
        self.nodes.get_mut(&n).unwrap()
    }
    fn pump(&mut self, out: Output, exclude: u64) -> Option<(ReadId, Reply)> {
        let mut answers = out.answer;
        let mut q = VecDeque::from(out.packets);
        let mut count = 0;
        while let Some(p) = q.pop_front() {
            let m = &p.packet.message;
            if m.from == exclude || m.to == exclude {
                continue;
            }
            count += 1;
            assert!(count < 512);
            let next = self.node(m.to).receive(m.from, p).unwrap();
            if let Some(answer) = next.answer {
                assert!(answers.replace(answer).is_none());
            }
            q.extend(next.packets);
        }
        answers
    }
    fn check(&mut self, n: u64, query: Query) -> Reply {
        let out = self.node(n).read(query).unwrap();
        assert!(out.answer.is_none());
        let id = out.read.unwrap();
        let (actual, answer) = self.pump(out, 0).unwrap();
        assert_eq!(actual, id);
        answer
    }
    fn view(&mut self, n: u64) -> (Head, bool) {
        match self.check(n, Query::Inspect).unwrap() {
            Answer::View { head, active } => (head, active),
            a => panic!("unexpected {a:?}"),
        }
    }
    fn commit(&mut self, out: Output) -> Ticket {
        let ticket = out.admission.unwrap();
        assert!(self.pump(out, 0).is_none());
        ticket
    }
}

#[test]
fn contract_is_canonical_before_private_execution() {
    let input = write(1, 1, 0);
    assert_eq!(
        input.claim.bytes(),
        br#"{"claim":{"task":1,"expected":0,"operation":"1001"}}"#
    );
    let fingerprint = input
        .request
        .fingerprint
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect::<String>();
    assert_eq!(
        fingerprint,
        "868d8a1736be7223428a98997bcd8ed5f3431f64065dd74f578d3073da73d745"
    );
    let upper = Claim {
        task: 256,
        expected: u32::MAX,
        operation: Id::MAX,
    };
    assert_eq!(Claim::parse(&upper.bytes()).unwrap(), upper);
    for malformed in [
        &b"\xff"[..],
        b"{}",
        br#"{"claim":{"task":1"}}"#,
        br#"{"claim":{"task":1,"expected":0}}"#,
        br#"{"claim":{"task":x,"expected":0,"operation":"1"}}"#,
        br#"{"claim":{"task":0,"expected":0,"operation":"1"}}"#,
        br#"{"claim":{"task":1,"expected":4294967296,"operation":"1"}}"#,
        br#"{"claim":{"task":1,"expected":0,"operation":"0"}}"#,
        br#"{"claim":{"task":1,"expected":0,"operation":"001"}}"#,
        br#"{"claim":{"task":1,"expected":0,"operation":"1"}}"#.split_last().unwrap().1,
    ] {
        assert!(Claim::parse(malformed).is_err());
    }
    let r = Receipt {
        cut: 3,
        ordinal: 1,
        result: vec![0, 15, 16, 255].into_boxed_slice(),
    };
    assert_eq!(r.json(), br#"{"cut":"3","ordinal":1,"result":"000f10ff"}"#);
}

#[test]
fn common_physical_seed_binds_policy_installation_and_replica_frames() {
    let s = seed();
    let try_seed = |a, w, limits| Seed::from_baseline(a, w, limits, s.baseline().clone());
    assert_eq!(
        s.digest(),
        try_seed(s.authority, s.windows.clone(), s.limits)
            .unwrap()
            .digest()
    );
    let mut other = s.authority;
    other.scope.branch = id(3);
    assert!(try_seed(other, s.windows.clone(), s.limits).is_err());
    other = s.authority;
    other.owner = id(4);
    assert!(try_seed(other, s.windows.clone(), s.limits).is_err());
    assert!(try_seed(s.authority, BTreeMap::new(), s.limits).is_err());
    assert!(
        try_seed(
            s.authority,
            (1..=1025).map(|n| (id(n), 1)).collect(),
            s.limits
        )
        .is_err()
    );
    assert!(try_seed(s.authority, BTreeMap::from([(id(90), 0)]), s.limits).is_err());
    assert_ne!(
        s.digest(),
        try_seed(s.authority, s.windows.clone(), lim(8))
            .unwrap()
            .digest()
    );
    assert_ne!(
        s.digest(),
        try_seed(s.authority, BTreeMap::from([(id(90), 1)]), s.limits)
            .unwrap()
            .digest()
    );
    let dir = tempdir().unwrap();
    let open = |identity, expected| {
        Node::open(
            &dir.path().join("db"),
            identity,
            id(73),
            s.clone(),
            expected,
            Open::Create,
        )
    };
    assert!(matches!(
        open(identity(1), [0; 32]),
        Err(Error::Inconsistent)
    ));
    assert!(matches!(
        open(
            Identity {
                deployment: id(99),
                ..identity(1)
            },
            s.digest()
        ),
        Err(Error::Inconsistent)
    ));
    let mut c = Cluster::new(s);
    let mut pkt = c.node(1).tick().unwrap().packets.remove(0);
    pkt.seed = [1; 32];
    assert!(matches!(
        c.node(2).receive(1, pkt),
        Err(Error::Inconsistent)
    ));
}

#[test]
fn confirmed_update_and_miss_survive_lost_reply_and_exact_restart() {
    let mut c = Cluster::new(seed());
    let (before, active) = c.view(1);
    assert!(active);
    let a = write(1, 2, 0);
    let b = write(2, 1, 9);
    assert_eq!(c.check(1, lookup(a)), Ok(Answer::Unknown));
    assert!(matches!(
        c.node(2).write(before, &[a]),
        Err(Error::Unavailable)
    ));
    let out = c.node(1).write(before, &[a, b]).unwrap();
    assert!(out.answer.is_none());
    assert!(matches!(
        c.node(1).write(before, &[a]),
        Err(Error::Unavailable)
    ));
    let ticket = c.commit(out);
    let after = c.view(1).0;
    assert_eq!(after.cut, 1);
    assert_ne!(before.root, after.root);
    assert_eq!(
        c.check(1, Query::Outcome(ticket)),
        Ok(Answer::Applied(Ok(after)))
    );
    assert_eq!(
        c.check(
            1,
            Query::Outcome(Ticket {
                index: 90,
                ..ticket
            })
        ),
        Ok(Answer::Unknown)
    );
    assert_eq!(
        c.check(
            1,
            Query::Outcome(Ticket {
                digest: [0; 32],
                ..ticket
            })
        ),
        Ok(Answer::Superseded)
    );
    let mut saved = vec![];
    for (w, kind, n) in [(a, 1, 15), (b, 0, 9)] {
        let Answer::Committed(r) = c.check(1, lookup(w)).unwrap() else {
            panic!()
        };
        assert_eq!((r.cut, r.result[0], r.result.len()), (1, kind, n));
        assert_eq!(
            c.check(
                1,
                Query::Resolve {
                    scope: before.authority.scope,
                    subject: id(90),
                    claim: w.claim
                }
            ),
            Ok(Answer::Operation(state::Resolution::Existing {
                cut: 1,
                ordinal: r.ordinal
            }))
        );
        assert!(matches!(
            c.node(1).write(after, &[w]),
            Err(Error::LookupRequired)
        ));
        assert!(matches!(
            c.node(1).write(
                after,
                &[w.claim.bind(Key {
                    request: id(98),
                    ..w.request.key
                })]
            ),
            Err(Error::LookupRequired)
        ));
        saved.push(r);
    }
    assert_ne!(saved[0].ordinal, saved[1].ordinal);
    assert_eq!(
        c.check(1, lookup(write(1, 1, 0))),
        Err(Reject::IdentityMismatch)
    );
    let q = Query::Lookup {
        scope: Scope {
            generation: id(808),
            ..before.authority.scope
        },
        subject: id(90),
        request: a.request,
    };
    assert_eq!(c.check(1, q), Err(Reject::Denied));
    let o = c
        .node(1)
        .cancel(after.authority, id(90), a.request)
        .unwrap();
    let ticket = c.commit(o);
    assert_eq!(
        c.check(1, Query::Outcome(ticket)),
        Ok(Answer::Applied(Err(Reject::AlreadyCommitted)))
    );
    let progress = c.node(1).status().unwrap().progress;
    c.nodes.clear();
    for i in 1u64..=3 {
        c.nodes.insert(
            i,
            Node::open(
                &c.dir.path().join(i.to_string()),
                identity(i.into()),
                id(100 + u128::from(i)),
                c.seed.clone(),
                c.seed.digest(),
                if i == 1 {
                    Open::Exact(progress)
                } else {
                    Open::Fenced
                },
            )
            .unwrap(),
        );
    }
    let o = c.node(1).campaign().unwrap();
    c.pump(o, 0);
    for (w, r) in [a, b].into_iter().zip(saved) {
        assert_eq!(c.check(1, lookup(w)), Ok(Answer::Committed(r)));
    }
}

#[test]
fn cancel_before_write_and_revoke_remove_every_disclosure_path() {
    let mut c = Cluster::new(seed());
    let before = c.view(1).0;
    let a = write(7, 7, 0);
    let b = write(8, 8, 0);
    let o = c
        .node(1)
        .cancel(before.authority, id(90), a.request)
        .unwrap();
    let ticket = c.commit(o);
    assert_eq!(
        c.check(1, Query::Outcome(ticket)),
        Ok(Answer::Applied(Ok(before)))
    );
    assert_eq!(c.check(1, lookup(a)), Ok(Answer::Cancelled));
    assert!(matches!(
        c.node(1).write(before, &[a]),
        Err(Error::LookupRequired)
    ));
    let o = c.node(1).write(before, &[b]).unwrap();
    c.commit(o);
    let after = c.view(1).0;
    assert!(matches!(c.check(1, lookup(b)), Ok(Answer::Committed(_))));
    assert!(matches!(
        c.node(1).control(after, Control::Fence(id(4))),
        Err(Error::Invalid)
    ));
    let old = c.node(1).control(before, Control::Fence(id(2))).unwrap();
    let ticket = c.commit(old);
    assert_eq!(
        c.check(1, Query::Outcome(ticket)),
        Ok(Answer::Applied(Err(Reject::Fenced)))
    );
    let revoke = c.node(1).control(after, Control::Revoke(id(90))).unwrap();
    c.commit(revoke);
    for w in [a, b] {
        assert_eq!(c.check(1, lookup(w)), Err(Reject::Denied));
    }
    let head = c.view(1).0;
    assert!(matches!(
        c.node(1).write(head, &[a]),
        Err(Error::Rejected(Reject::Denied))
    ));
    assert_eq!(head.authority.acl_version, after.authority.acl_version + 1);
}

#[test]
fn activation_is_conditional_and_fenced_owners_cannot_write() {
    let mut c = Cluster::new(seed());
    let (base, _) = c.view(1);
    let a = write(7, 1, 0);
    let o = c.node(1).write(base, &[a]).unwrap();
    c.commit(o);
    let after = c.view(1).0;
    let original = c.check(1, lookup(a)).unwrap();
    let o = c.node(1).control(after, Control::Fence(id(1))).unwrap();
    c.commit(o);
    let (fenced, active) = c.view(1);
    assert!(!active);
    assert_eq!(c.check(1, lookup(a)), Ok(Answer::PendingApply));
    assert!(matches!(
        c.node(1).write(fenced, &[a]),
        Err(Error::Unavailable)
    ));
    let o = c.node(1).control(after, Control::Activate).unwrap();
    let t = c.commit(o);
    assert_eq!(
        c.check(1, Query::Outcome(t)),
        Ok(Answer::Applied(Err(Reject::Fenced)))
    );
    let o = c.node(1).control(fenced, Control::Activate).unwrap();
    c.commit(o);
    assert_eq!(c.view(1), (fenced, true));
    assert_eq!(c.check(1, lookup(a)), Ok(original));
    let o = c.node(1).control(fenced, Control::Fence(id(2))).unwrap();
    c.commit(o);
    let second = c.view(1).0;
    assert!(matches!(
        c.node(1).control(second, Control::Activate),
        Err(Error::Unavailable)
    ));
    assert!(matches!(
        c.node(1).write(second, &[a]),
        Err(Error::Unavailable)
    ));
}

fn entry(index: u64, data: Vec<u8>) -> raft::Entry {
    raft::Entry {
        term: 1,
        index,
        data: data.into(),
        ..Default::default()
    }
}

#[test]
fn ordered_rejection_releases_only_the_exact_pin_and_never_leaks_a_prefix() {
    let mut s = seed();
    s = Seed::from_baseline(s.authority, s.windows.clone(), lim(1), s.baseline.clone()).unwrap();
    let g = s.group();
    let mut p = Projection::open(s.clone()).unwrap();
    let a = write(100, 1, 0);
    let b = write(101, 2, 0);
    let base = p.head();
    let data = p.prepare(id(1), 1, base, &[a, b]).unwrap();
    assert!(matches!(
        p.prepare(id(1), 1, base, &[a]),
        Err(Error::Sql(sql::Error::Pending))
    ));
    p.apply(g, &entry(1, data)).unwrap();
    assert_eq!(p.head(), base);
    for w in [a, b] {
        assert_eq!(p.read(lookup(w)), Ok(Answer::Unknown));
    }
    let abandoned = p.prepare(id(1), 2, base, &[a]).unwrap();
    p.apply(g, &entry(2, vec![])).unwrap();
    assert_eq!(
        p.read(Query::Outcome(Ticket::new(2, &abandoned))),
        Ok(Answer::Superseded)
    );
    let approved = p.prepare(id(1), 3, base, &[b]).unwrap();
    p.apply(g, &entry(3, approved)).unwrap();
    assert!(matches!(p.read(lookup(b)), Ok(Answer::Committed(_))));
    assert_eq!(p.read(lookup(a)), Ok(Answer::Unknown));
    assert_eq!(p.head().cut, 1);
    p.apply(g, &entry(4, abandoned)).unwrap();
    assert_eq!(p.head().cut, 1);
    assert_eq!(p.read(lookup(a)), Ok(Answer::Unknown));
}

#[test]
fn malformed_or_duplicate_inputs_never_stage_a_transaction() {
    let s = seed();
    let p = Projection::open(s.clone()).unwrap();
    let a = write(1, 2, 0);
    assert!(matches!(
        p.prepare(id(2), 1, p.head(), &[a]),
        Err(Error::Unavailable)
    ));
    let mut bad = a;
    bad.request.fingerprint = [0; 32];
    for writes in [&[][..], &[a, a], &[bad], &[a; 17]] {
        assert!(matches!(
            p.prepare(id(1), 1, p.head(), writes),
            Err(Error::Invalid)
        ));
    }
    let same = write(2, 2, 0);
    assert!(matches!(
        p.prepare(id(1), 1, p.head(), &[a, same]),
        Err(Error::Sql(sql::Error::InvalidClaim))
    ));
    let data = p
        .prepare(id(1), 1, p.head(), &[write(3, 3, 0), write(4, 4, 1)])
        .unwrap();
    assert!(matches!(
        p.prepare(id(1), 1, Head { cut: 1, ..p.head() }, &[a]),
        Err(Error::Unavailable)
    ));
    // Every prefix, trailing junk, invalid operation type, member count,
    // result tag, magic, seed, and zero principal must be rejected.
    for n in 0..data.len() {
        assert!(wire::decode(&data[..n], s.digest()).is_err(), "{n}");
    }
    let (basis, action) = wire::decode(&data, s.digest()).unwrap();
    assert_eq!(basis, action.basis(p.head()));
    assert_eq!(data, action.encode(s.digest(), p.head()));
    assert!(wire::decode(&data, [0; 32]).is_err());
    assert!(wire::decode(&[data.as_slice(), &[0]].concat(), s.digest()).is_err());
    assert!(wire::decode(&vec![0; raft::MAX_COMMAND + 1], s.digest()).is_err());
    for (offset, value) in [(0, 0), (72, 250), (113, 0), (113, 17), (129, 0), (176, 2)] {
        let mut damaged = data.clone();
        damaged[offset] = value;
        assert!(wire::decode(&damaged, s.digest()).is_err(), "{offset}");
    }
}

#[test]
fn wrong_position_and_corrupt_committed_commands_isolate_instead_of_rewriting() {
    let s = seed();
    let g = s.group();
    let open = || Projection::open(s.clone()).unwrap();
    assert!(
        open()
            .apply(Group { group: id(6), ..g }, &entry(1, vec![]))
            .is_err()
    );
    assert!(open().apply(g, &entry(2, vec![])).is_err());
    assert!(open().apply(g, &entry(1, vec![9])).is_err());
    let mut p = open();
    let data = p.prepare(id(1), 2, p.head(), &[write(1, 1, 0)]).unwrap();
    assert!(p.apply(g, &entry(1, data.clone())).is_err());
    let mut delayed = open();
    let fence = Action::Change(Control::Fence(id(5))).encode(s.digest(), delayed.head());
    assert!(delayed.apply(g, &entry(1, fence)).is_err());
    let mut invalid = data;
    invalid[81] ^= 1;
    assert!(open().apply(g, &entry(1, invalid)).is_err());
}

#[test]
fn no_answer_when_read_context_is_missing_or_mismatched() {
    let mut c = Cluster::new(seed());
    let n = c.node(1);
    let read = ReadId {
        boot: id(11),
        sequence: 1,
        term: 1,
    };
    let barrier = raft::Barrier { read, index: 1 };
    for result in [
        raft::Output {
            read: Some(read),
            ..Default::default()
        },
        raft::Output {
            proposed: Some(1),
            ..Default::default()
        },
        raft::Output {
            barrier: Some(barrier),
            ..Default::default()
        },
    ] {
        assert!(matches!(
            n.finish(result, None, None),
            Err(Error::Inconsistent)
        ));
    }
    let o = n.read(Query::Inspect).unwrap();
    assert!(o.answer.is_none());
    assert!(matches!(
        n.read(Query::Inspect),
        Err(Error::Raft(raft::Error::Busy))
    ));
    assert!(matches!(
        n.finish(
            raft::Output {
                barrier: Some(barrier),
                ..Default::default()
            },
            None,
            None
        ),
        Err(Error::Inconsistent)
    ));
}

#[test]
fn opening_and_recovery_refuse_corrupt_missing_or_double_owned_storage() {
    let s = seed();
    let d = tempdir().unwrap();
    let root = d.path().join("node");
    let open = |x: Seed, mode| Node::open(&root, identity(1), id(10), x.clone(), x.digest(), mode);
    let mut broken = s.clone();
    broken.baseline.image = vec![].into_boxed_slice();
    assert!(Seed::new(s.authority, s.windows.clone(), s.limits, 0).is_err());
    assert!(
        Seed::from_baseline(
            s.authority,
            s.windows.clone(),
            s.limits,
            broken.baseline.clone()
        )
        .is_err()
    );
    assert!(open(broken.clone(), Open::Create).is_err());
    broken.baseline.image = b"garbled".to_vec().into_boxed_slice();
    assert!(open(broken, Open::Create).is_err());
    assert!(open(s.clone(), Open::Fenced).is_err());
    let n = open(s.clone(), Open::Create).unwrap();
    let previous = n.status().unwrap().progress;
    assert!(open(s.clone(), Open::Create).is_err());
    assert!(open(s, Open::Exact(previous)).is_err());
}

#[test]
fn reusing_operation_with_different_semantics_fails_before_execution_and_resolution() {
    let mut c = Cluster::new(seed());
    let a = write(1, 1, 0);
    let mut b = write(2, 2, 0);
    b = Claim {
        operation: a.claim.operation,
        ..b.claim
    }
    .bind(b.request.key);
    let head = c.view(1).0;
    let out = c.node(1).write(head, &[a]).unwrap();
    c.commit(out);
    let head = c.view(1).0;
    assert!(matches!(
        c.node(1).write(head, &[b]),
        Err(Error::Rejected(Reject::OperationConflict))
    ));
    assert_eq!(
        c.check(
            1,
            Query::Resolve {
                scope: head.authority.scope,
                subject: b.request.key.subject,
                claim: b.claim
            }
        ),
        Err(Reject::OperationConflict)
    );
}

#[test]
fn corruption_on_quorum_apply_stops_all_following_work() {
    let mut c = Cluster::new(seed());
    let head = c.view(1).0;
    let g = c.seed.group();
    let out = c
        .node(1)
        .host
        .drive(g, raft::Event::Propose(vec![255]))
        .unwrap();
    let mut q = VecDeque::from(out.packets);
    let mut isolated = false;
    while let Some(p) = q.pop_front() {
        let to = p.message.to;
        let from = p.message.from;
        let g = p.group;
        match c.node(to).host.drive(
            g,
            raft::Event::Receive {
                from,
                packet: Box::new(p),
            },
        ) {
            Ok(o) => q.extend(o.packets),
            Err(raft::Error::Application) if to == 1 => {
                isolated = true;
                break;
            }
            Err(e) => panic!("{e:?}"),
        }
    }
    assert!(isolated);
    let node = c.node(1);
    assert!(node.status().is_err());
    let w = write(1, 1, 0);
    assert!(node.write(head, &[w]).is_err());
    assert!(
        node.cancel(head.authority, w.request.key.subject, w.request)
            .is_err()
    );
    assert!(node.finish(raft::Output::default(), None, None).is_err());
}

#[test]
fn full_log_preserves_term_reserve_before_staging_sql() {
    let mut c = Cluster::new(seed());
    let head = c.view(1).0;
    let w = write(1, 1, 0);
    for prior in 1..raft::PROPOSAL_LIMIT {
        assert_eq!(c.node(1).status().unwrap().applied, prior);
        let o = c
            .node(1)
            .cancel(head.authority, w.request.key.subject, w.request)
            .unwrap();
        c.commit(o);
    }
    assert!(matches!(
        c.node(1).write(head, &[write(2, 2, 0)]),
        Err(Error::Unavailable)
    ));
    assert_eq!(c.check(1, lookup(w)), Ok(Answer::Cancelled));
}

#[test]
fn row_at_fresh_barrier_matches_exact_original_stamp_and_checks_access_today() {
    let mut c = Cluster::new(seed());
    let before = c.view(1).0;
    let task = |subject, task| Query::Task {
        scope: before.authority.scope,
        subject,
        task,
    };
    assert_eq!(
        c.check(1, task(id(90), 0)),
        Ok(Answer::Task { cut: 0, row: None })
    );
    assert_eq!(
        c.check(1, task(id(90), 17)),
        Ok(Answer::Task { cut: 0, row: None })
    );
    assert_eq!(c.check(1, task(id(33), 1)), Err(Reject::Denied));
    let a = write(1, 1, 0);
    let o = c.node(1).write(before, &[a]).unwrap();
    c.commit(o);
    let Answer::Committed(reply) = c.check(1, lookup(a)).unwrap() else {
        panic!()
    };
    let stamp = i64::from_be_bytes(reply.result[7..].try_into().unwrap());
    assert_eq!(
        c.check(1, task(id(90), 1)),
        Ok(Answer::Task {
            cut: 1,
            row: Some(Row {
                task: 1,
                version: 1,
                stamp
            })
        })
    );
    let base = c.view(1).0;
    let o = c.node(1).control(base, Control::Revoke(id(90))).unwrap();
    c.commit(o);
    assert_eq!(c.check(1, task(id(90), 1)), Err(Reject::Denied));
}

#[test]
fn damaged_proof_cannot_release_a_different_private_candidate() {
    for overwritten in [false, true] {
        let s = seed();
        let limits = Limits {
            max_batch_bytes: 1,
            ..s.limits
        };
        let s = Seed::from_baseline(s.authority, s.windows, limits, s.baseline).unwrap();
        let mut p = Projection::open(s).unwrap();
        let data = p.prepare(Id::MIN, 1, p.head(), &[write(1, 1, 0)]).unwrap();
        p.local.get_mut().pinned.as_mut().unwrap().1.root[0] ^= 1;
        let data = if overwritten { vec![] } else { data };
        assert!(matches!(
            p.apply_entry(p.group, &entry(1, data)),
            Err(Error::Sql(sql::Error::Inconsistent))
        ));
        assert_eq!(p.applied, 0);
        assert_eq!(p.head().cut, 0);
    }
}

#[test]
fn eligibility_depends_on_applied_physical_cut_and_valid_frame_charge() {
    let s = seed();
    let mut p = Projection::open(s.clone()).unwrap();
    p.adopted.cut += 1;
    assert!(p.adopted_head().is_none());
    assert!(matches!(
        p.decide(
            Action::Change(Control::Activate).basis(p.head()),
            Action::Change(Control::Activate)
        ),
        Err(Error::Inconsistent)
    ));
    p.adopted.cut -= 1;
    p.adopted.root[0] ^= 1;
    assert!(p.adopted_head().is_none());
    let data = p.prepare(Id::MIN, 1, p.head(), &[write(1, 1, 0)]).unwrap();
    let (basis, Action::Write(keys, mut candidate)) = wire::decode(&data, s.digest()).unwrap()
    else {
        panic!()
    };
    candidate.base.cut = sql::MAX_CUT;
    assert!(matches!(
        p.decide(basis, Action::Write(keys, candidate)),
        Err(Error::Sql(sql::Error::Limit))
    ));
}

#[test]
fn controls_close_on_missing_principal_or_epoch_exhaustion() {
    let s = seed();
    let a = Authority {
        owner_epoch: u64::MAX,
        ..s.authority
    };
    let mut p =
        Projection::open(Seed::from_baseline(a, s.windows, s.limits, s.baseline).unwrap()).unwrap();
    for (change, expected) in [
        (Control::Fence(Id::MIN), Reject::Exhausted),
        (Control::Revoke(Id::MIN), Reject::Denied),
    ] {
        let action = Action::Change(change);
        assert!(
            matches!(p.decide(action.basis(p.head()),action),Err(Error::Rejected(r)) if r==expected)
        );
    }
    assert_eq!(p.head().authority, a);
    assert!(p.active);
}

#[test]
fn explicit_control_and_cancel_frames_reject_every_truncated_prefix() {
    let s = seed();
    let p = Projection::open(s.clone()).unwrap();
    let w = write(1, 1, 0);
    for action in [
        Action::Change(Control::Activate),
        Action::Change(Control::Fence(Id::MIN)),
        Action::Change(Control::Revoke(w.request.key.subject)),
        Action::Cancel(w.request.key.subject, w.request),
    ] {
        let d = action.encode(s.digest(), p.head());
        for n in 0..d.len() {
            assert!(wire::decode(&d[..n], s.digest()).is_err());
        }
        let (basis, decoded) = wire::decode(&d, s.digest()).unwrap();
        assert_eq!(basis, action.basis(p.head()));
        assert_eq!(decoded.encode(s.digest(), p.head()), d);
    }
}

#[test]
fn data_reads_stop_on_divergent_or_isolated_projection() {
    let s = seed();
    let mut p = Projection::open(s.clone()).unwrap();
    let query = Query::Task {
        scope: s.authority.scope,
        subject: write(1, 1, 0).request.key.subject,
        task: 1,
    };
    p.adopted.cut += 1;
    assert_eq!(p.read(query), Ok(Answer::PendingApply));
    let candidate = sql::Candidate {
        base: p.adopted,
        members: vec![].into_boxed_slice(),
    };
    assert!(
        p.local
            .get_mut()
            .owner
            .apply(&candidate, p.adopted)
            .is_err()
    );
    assert_eq!(p.read(query), Err(Reject::Inactive));
}

#[test]
fn logical_head_ahead_of_intact_engine_cannot_authorize_rows() {
    let s = seed();
    let mut p = Projection::open(s.clone()).unwrap();
    let a = write(1, 1, 0);
    let data = p.prepare(Id::MIN, 1, p.head(), &[a]).unwrap();
    let (_, Action::Write(keys, candidate)) = wire::decode(&data, s.digest()).unwrap() else {
        panic!()
    };
    let approved = candidate.commitment().unwrap();
    let decision = batch(p.head(), keys, &candidate, approved);
    p.ledger.apply(&decision).unwrap();
    assert_eq!(p.head().cut, 1);
    assert_eq!(p.local.borrow().owner.head().unwrap(), p.adopted);
    assert_eq!(p.adopted.cut, 0);
    assert_eq!(p.read(lookup(a)), Ok(Answer::PendingApply));
    assert_eq!(
        p.read(Query::Task {
            scope: s.authority.scope,
            subject: a.request.key.subject,
            task: 1
        }),
        Ok(Answer::PendingApply)
    );
    let other = Scope {
        generation: id(100),
        ..s.authority.scope
    };
    assert_eq!(
        p.read(Query::Task {
            scope: other,
            subject: a.request.key.subject,
            task: 1
        }),
        Err(Reject::Denied)
    );
    assert_eq!(
        p.read(Query::Resolve {
            scope: other,
            subject: a.request.key.subject,
            claim: a.claim
        }),
        Err(Reject::Denied)
    );
}
