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
    assert!(node.control(head, Control::Revoke(id(90))).is_err());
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
            &Action::Change(Control::Activate)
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
    candidate.base.cut = u64::MAX;
    assert!(matches!(
        p.decide(basis, &Action::Write(keys, candidate)),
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
            matches!(p.decide(action.basis(p.head()),&action),Err(Error::Rejected(r)) if r==expected)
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
        Action::Change(Control::Freeze(id(42))),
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
    let decision = batch(p.head(), &keys, &candidate, approved);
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

fn private_change(task: u16) -> Change {
    let mut embedding = vec![0_u8; 6144];
    embedding[..4].copy_from_slice(&f32::from(task).to_le_bytes());
    embedding[6140..].copy_from_slice(&(-1.0f32).to_le_bytes());
    Change::Put {
        project: id(200),
        model: id(201),
        tag: id(202),
        content: format!("记忆-{task}").into_bytes().into(),
        embedding: embedding.into(),
        payload: task.to_be_bytes().into(),
    }
}

fn attached(n: u128, task: u16, expected: u32) -> EventWrite {
    let w = write(n, task, expected);
    EventWrite::new(w.request.key, w.claim, private_change(task)).unwrap()
}

fn access(head: Head) -> Access {
    Access {
        head,
        subject: id(90),
        project: id(200),
        dispatch: true,
    }
}

fn event_lookup(w: &EventWrite) -> Query {
    Query::Lookup {
        scope: authority().scope,
        subject: w.request().key.subject,
        request: w.request(),
    }
}

fn watch(a: Access, previous: Option<[u8; CURSOR_BYTES]>, limit: u16) -> EventQuery {
    EventQuery::Watch {
        access: a,
        previous,
        limit,
    }
}

fn find(a: Access, k: u16, bytes: usize) -> EventQuery {
    let mut embedding = vec![0; bytes];
    embedding[..4].copy_from_slice(&1f32.to_le_bytes());
    EventQuery::Search {
        access: a,
        model: id(201),
        tag: Some(id(202)),
        embedding: embedding.into(),
        k,
    }
}

impl Cluster {
    fn event(&mut self, q: EventQuery) -> events::Result<EventAnswer> {
        let out = self.node(1).read_events(q).unwrap();
        let id = out.read.unwrap();
        assert!(out.answer.is_none() && out.events.is_none());
        assert!(matches!(
            self.node(1).read(Query::Inspect),
            Err(Error::Raft(raft::Error::Busy))
        ));
        let mut queue = VecDeque::from(out.packets);
        let mut result = None;
        let mut hops = 0;
        while let Some(p) = queue.pop_front() {
            hops += 1;
            assert!(hops <= 256);
            let (source, to) = (p.packet.message.from, p.packet.message.to);
            let next = self.node(to).receive(source, p).unwrap();
            assert!(next.answer.is_none());
            if let Some((got, reply)) = next.events {
                assert_eq!((to, got), (1, id));
                assert!(result.replace(reply).is_none());
            }
            queue.extend(next.packets);
        }
        result.unwrap()
    }
}

#[test]
fn event_request_and_wire_are_canonical_bounded_and_version_separated() {
    let old = write(1, 1, 0);
    let cmd = attached(1, 1, 0);
    assert_eq!(cmd.claim(), old.claim);
    assert!(!cmd.is_content());
    let note = EventWrite::new(
        old.request.key,
        old.claim,
        Change::Content {
            project: cmd.project(),
            content: vec![0, 255].into(),
            payload: vec![1].into(),
        },
    )
    .unwrap();
    assert!(note.is_content());
    let restored = EventWrite::parse(old.request.key, note.bytes()).unwrap();
    assert!(note == restored && restored.is_content());
    assert_ne!(note.request().fingerprint, cmd.request().fingerprint);
    assert_eq!(cmd.request().key, old.request.key);
    assert_ne!(cmd.request().fingerprint, old.request.fingerprint);
    assert_eq!(
        cmd.request().fingerprint,
        private_change(1).fingerprint(1, 0, id(1001)).unwrap()
    );
    let body = cmd.bytes();
    assert_eq!(&body[0..2], &1u16.to_be_bytes());
    assert_eq!(&body[2..6], &0u32.to_be_bytes());
    assert_eq!(&body[6..22], &1001u128.to_be_bytes());
    assert_eq!(&body[22..], &*private_change(1).encode().unwrap());
    assert!(EventWrite::parse(old.request.key, body).unwrap() == cmd);
    for n in [0, 21, 22, body.len() - 1] {
        assert!(EventWrite::parse(old.request.key, &body[..n]).is_err());
    }
    for range in [0..2, 6..22] {
        let mut bad = body.to_vec();
        bad[range].fill(0);
        assert!(EventWrite::parse(old.request.key, &bad).is_err());
    }
    assert!(EventWrite::parse(old.request.key, &[body, &[0]].concat()).is_err());
    let malformed = Change::Delete {
        project: id(1),
        payload: Box::default(),
    };
    assert!(EventWrite::new(old.request.key, old.claim, malformed).is_err());
    let s = seed();
    let p = Projection::open(s.clone()).unwrap();
    let data = p
        .prepare_events(Id::MIN, 1, p.head(), &[cmd, attached(2, 2, 99)])
        .unwrap();
    assert_eq!(&data[..8], b"AHATXN02");
    let (basis, action) = wire::decode(&data, s.digest()).unwrap();
    assert_eq!(basis, action.basis(p.head()));
    assert_eq!(action.encode(s.digest(), p.head()), data);
    let Action::Events(items, candidate) = action else {
        panic!()
    };
    assert_eq!(items.len(), 2);
    assert_eq!(items[1].bytes(), attached(2, 2, 99).bytes());
    assert!(matches!(candidate.members[1].reply, sql::Reply::Miss(_)));
    let first = 114 + 40 + 2 + 4 + 16 + 15 + 8 + 4 + candidate.members[0].delta.len();
    for n in [first, first + 1, first + 2, data.len() - 1] {
        assert!(wire::decode(&data[..n], s.digest()).is_err());
    }
    for (i, v) in [(7, b'1'), (72, 2), (first, 255), (first + 2, 0)] {
        let mut broken = data.clone();
        broken[i] = v;
        assert!(wire::decode(&broken, s.digest()).is_err());
    }
    let mut large = data;
    large.resize(raft::MAX_COMMAND + 1, 0);
    assert!(wire::decode(&large, s.digest()).is_err());
}

#[test]
fn event_group_capacity_and_permission_checks_precede_any_private_sql() {
    let mut c = Cluster::new(seed());
    let base = c.view(1).0;
    let group: Vec<_> = (1..=16).map(|n| attached(n, n as u16, 0)).collect();
    let before = c.node(1).status().unwrap().progress;
    assert!(matches!(
        c.node(2).write_events(base, &group[..1]),
        Err(Error::Unavailable)
    ));
    assert!(matches!(
        c.node(1).write_events(base, &[]),
        Err(Error::Invalid)
    ));
    assert!(matches!(
        c.node(1).write_events(base, &group),
        Err(Error::Rejected(Reject::Capacity))
    ));
    assert_eq!(before, c.node(1).status().unwrap().progress);
    let out = c.node(1).write_events(base, &group[..2]).unwrap();
    c.commit(out);
    let h = c.view(1).0;
    let a = access(h);
    assert_eq!(h.cut, 1);
    let mut foreign = write(4, 1, 1);
    foreign.request.key.subject = id(91);
    foreign.request.key.epoch = 2;
    let peer = EventWrite::new(foreign.request.key, foreign.claim, private_change(1)).unwrap();
    assert!(matches!(
        c.node(1).write_events(h, &[peer]),
        Err(Error::Rejected(Reject::Denied))
    ));
    assert!(matches!(
        c.node(1).write(h, &[write(3, 1, 1)]),
        Err(Error::Rejected(Reject::Denied))
    ));
    assert_eq!(
        c.check(
            1,
            Query::Task {
                scope: h.authority.scope,
                subject: a.subject,
                task: 1
            }
        ),
        Err(Reject::Denied)
    );
    assert!(matches!(
        c.node(1).write_events(h, &group[..1]),
        Err(Error::LookupRequired)
    ));
    assert!(matches!(
        c.node(1).write_events(base, &group[..1]),
        Err(Error::Unavailable)
    ));
    assert_eq!(c.view(1).0, h);
}

#[test]
fn event_barrier_gates_private_vectors_misses_lookup_and_complete_snapshots() {
    let mut c = Cluster::new(seed());
    let base = c.view(1).0;
    let old = write(9, 1, 0);
    let out = c.node(1).write(base, &[old]).unwrap();
    c.commit(out);
    let h = c.view(1).0;
    let attempted = [attached(1, 1, 1), attached(2, 2, 0), attached(3, 3, 11)];
    let out = c.node(1).write_events(h, &attempted).unwrap();
    c.commit(out);
    let h = c.view(1).0;
    assert_eq!(h.cut, 2);
    let a = access(h);
    for (i, w) in attempted.iter().enumerate() {
        let Ok(Answer::Committed(receipt)) = c.check(1, event_lookup(w)) else {
            panic!()
        };
        assert_eq!(receipt.cut, 2);
        assert_eq!(receipt.ordinal, i as u32);
        assert_eq!(receipt.result.len(), if i == 2 { 9 } else { 15 });
        assert_eq!(
            c.event(EventQuery::Resolve {
                access: a,
                write: w.clone()
            }),
            Ok(EventAnswer::Operation(Resolution::Existing {
                cut: 2,
                ordinal: i as u32
            }))
        );
        assert_eq!(
            c.check(
                1,
                lookup(write(
                    w.request().key.request.get(),
                    w.claim().task,
                    w.claim().expected
                ))
            ),
            Err(Reject::IdentityMismatch)
        );
    }
    let w = &attempted[0];
    let EventAnswer::Row(Some(item)) = c.event(EventQuery::Row { access: a, task: 1 }).unwrap()
    else {
        panic!()
    };
    assert_eq!(
        (item.revision, item.operation, item.change.clone()),
        (2, w.operation(), private_change(1))
    );
    let EventAnswer::Hits(hits) = c.event(find(a, 2, 6144)).unwrap() else {
        panic!()
    };
    assert_eq!(
        hits.iter().map(|hit| hit.task).collect::<Vec<_>>(),
        vec![2, 1]
    );
    assert_eq!(hits[1].revision, 2);
    assert_eq!(hits[1].stamp, item.stamp);
    assert_eq!(hits[1].score, 1.0 / 2.0f64.sqrt());
    assert_eq!(c.event(find(a, 0, 6144)), Err(EventError::Invalid));
    assert!(matches!(
        c.node(1).read_events(find(a, 1, 4096)),
        Err(Error::Invalid)
    ));
    let EventAnswer::Page {
        resume,
        covered_through,
        events,
        ..
    } = c.event(watch(a, None, 1)).unwrap()
    else {
        panic!()
    };
    assert!(!covered_through.is_end());
    assert_eq!(events.as_ref(), std::slice::from_ref(&*item));
    let EventAnswer::Page {
        events,
        covered_through,
        snapshot_cut,
        ..
    } = c.event(watch(a, Some(resume), 2)).unwrap()
    else {
        panic!()
    };
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].task, 2);
    assert_eq!(snapshot_cut, 2);
    assert!(covered_through.is_end());
    assert_eq!(c.event(watch(a, Some([0; 56]), 1)), Err(EventError::Cursor));
    for grant in [
        Access {
            subject: id(91),
            ..a
        },
        Access {
            project: id(999),
            ..a
        },
    ] {
        assert_eq!(
            c.event(EventQuery::Row {
                access: grant,
                task: 1
            }),
            Ok(EventAnswer::Row(None))
        );
        assert_eq!(
            c.event(EventQuery::Resolve {
                access: grant,
                write: w.clone()
            }),
            Err(EventError::Denied)
        );
    }
    let conflict = attached(1, 1, 4);
    assert_eq!(
        c.event(EventQuery::Resolve {
            access: a,
            write: conflict
        }),
        Err(EventError::Decision(Reject::OperationConflict))
    );
    let out = c.node(1).control(h, Control::Revoke(a.subject)).unwrap();
    c.commit(out);
    assert_eq!(
        c.event(EventQuery::Row { access: a, task: 1 }),
        Err(EventError::Decision(Reject::Fenced))
    );
    assert_eq!(
        c.event(EventQuery::Resolve {
            access: a,
            write: w.clone()
        }),
        Err(EventError::Decision(Reject::Fenced))
    );
    let revoked = access(c.view(1).0);
    assert_eq!(
        c.event(watch(revoked, None, 1)),
        Err(EventError::Decision(Reject::Denied))
    );
    assert_eq!(c.check(1, event_lookup(w)), Err(Reject::Denied));
}

#[test]
fn event_delivery_requires_a_new_barrier_and_durable_recipient_position() {
    use std::fs;
    let mut c = Cluster::new(seed());
    let base = c.view(1).0;
    let writes = [attached(1, 1, 0), attached(2, 2, 0)];
    let out = c.node(1).write_events(base, &writes).unwrap();
    c.commit(out);
    let a = access(c.view(1).0);
    let path = c.dir.path().join("sink");
    let install = |path| EventQuery::Install { access: a, path };
    for bad in ["relative".into(), format!("/{}", "x".repeat(4097)).into()] {
        assert!(matches!(
            c.node(1).read_events(install(bad)),
            Err(Error::Invalid)
        ));
    }
    assert!(matches!(
        c.node(2).read_events(install(path.clone())),
        Err(Error::Unavailable)
    ));
    assert!(!path.exists());
    let EventAnswer::Installed(genesis) = c.event(install(path.clone())).unwrap() else {
        panic!()
    };
    assert_eq!(
        c.event(install(path.clone())),
        Err(EventError::Storage(std::io::ErrorKind::AlreadyExists))
    );
    let deliver = |minimum, limit| EventQuery::Deliver {
        access: a,
        path: path.clone(),
        minimum,
        limit,
    };
    assert_eq!(c.event(deliver([0; 32], 1)), Err(EventError::Inconsistent));
    assert_eq!(c.event(deliver(genesis, 0)), Err(EventError::Invalid));
    let EventAnswer::Delivered {
        receipt: Delivery::Applied(one),
        resume,
        count,
    } = c.event(deliver(genesis, 1)).unwrap()
    else {
        panic!()
    };
    assert_eq!(count, 1);
    let EventAnswer::Page {
        resume: expected, ..
    } = c.event(watch(a, None, 1)).unwrap()
    else {
        panic!()
    };
    assert_eq!(resume, expected);
    let pristine = fs::read(&path).unwrap();
    // A trusted-file fault preserved the framing checksum but inserted an
    // effect belonging to the next page. Dispatch must surface the conflict.
    let mut damaged = pristine.clone();
    let start = 32 + 4 + CURSOR_BYTES + 2;
    damaged[start..start + 16].copy_from_slice(&writes[1].claim().operation.get().to_be_bytes());
    let end = damaged.len() - 32;
    let hash = Sha256::new()
        .chain_update(b"ahadb/inbox/1\0")
        .chain_update(&damaged[..end])
        .finalize();
    damaged[end..].copy_from_slice(&hash);
    fs::write(&path, &damaged).unwrap();
    assert_eq!(c.event(deliver(genesis, 1)), Err(EventError::Conflict));
    assert_eq!(fs::read(&path).unwrap(), damaged);
    fs::write(&path, &pristine).unwrap();
    let EventAnswer::Delivered {
        receipt: Delivery::Applied(two),
        count,
        ..
    } = c.event(deliver(genesis, 1)).unwrap()
    else {
        panic!()
    };
    assert_ne!(one, two);
    assert_eq!(count, 2);
    assert!(
        matches!(c.event(deliver(two,1)),Ok(EventAnswer::Delivered{receipt:Delivery::Duplicate(hash),count:2,..}) if hash==two)
    );
    let before = fs::read(&path).unwrap();
    let out = c.node(1).read_events(deliver(two, 1)).unwrap();
    assert!(out.events.is_none() && out.answer.is_none() && out.read.is_some());
    assert!(!out.packets.is_empty());
    // No packets returned to the pending dispatcher. A second request cannot
    // steal its read, and no effect is accepted without the original barrier.
    assert!(matches!(
        c.node(1).read_events(deliver(two, 1)),
        Err(Error::Raft(raft::Error::Busy))
    ));
    assert_eq!(fs::read(&path).unwrap(), before);
}

#[test]
fn event_reject_releases_only_exact_sql_pending_slot_and_replays_nothing() {
    let mut c = Cluster::new(seed());
    let base = c.view(1).0;
    let first = write(1, 1, 0);
    let bad_delete = EventWrite::new(
        first.request.key,
        first.claim,
        Change::Delete {
            project: id(200),
            payload: vec![1].into(),
        },
    )
    .unwrap();
    let output = c
        .node(1)
        .write_events(base, &[attached(2, 2, 0), bad_delete])
        .unwrap();
    let ticket = c.commit(output);
    assert_eq!(
        c.check(1, Query::Outcome(ticket)),
        Ok(Answer::Applied(Err(Reject::OperationConflict)))
    );
    assert_eq!(
        c.check(1, event_lookup(&attached(2, 2, 0))),
        Ok(Answer::Unknown)
    );
    assert_eq!(c.view(1).0, base);
    let old = attached(3, 2, 0);
    let cancel = c
        .node(1)
        .cancel(base.authority, id(90), old.request())
        .unwrap();
    c.commit(cancel);
    assert_eq!(c.check(1, event_lookup(&old)), Ok(Answer::Cancelled));
    assert!(matches!(
        c.node(1).write_events(base, &[old]),
        Err(Error::LookupRequired)
    ));
    let update = c.node(1).write_events(base, &[attached(4, 2, 0)]).unwrap();
    c.commit(update);
    let h = c.view(1).0;
    let delete = write(5, 2, 1);
    let delete = EventWrite::new(
        delete.request.key,
        delete.claim,
        Change::Delete {
            project: id(200),
            payload: vec![7].into(),
        },
    )
    .unwrap();
    let op = c.node(1).write_events(h, &[delete]).unwrap();
    c.commit(op);
    let h = c.view(1).0;
    assert_eq!(h.cut, 2);
    assert_eq!(
        c.event(EventQuery::Row {
            access: access(h),
            task: 2
        }),
        Ok(EventAnswer::Row(None))
    );
    assert!(matches!(
        c.node(1).write(h, &[write(6, 2, 2)]),
        Err(Error::Rejected(Reject::Denied))
    ));
    let EventAnswer::Page { events, .. } = c.event(watch(access(h), None, 15)).unwrap() else {
        panic!()
    };
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].revision, 1);
    assert_eq!(events[1].revision, 2);
    assert!(matches!(events[1].change, Change::Delete { .. }));
}

#[test]
fn event_projection_rejects_capacity_but_isolates_an_invalid_physical_command() {
    let s = seed();
    let limited =
        Seed::from_baseline(s.authority, s.windows.clone(), lim(1), s.baseline.clone()).unwrap();
    let mut p = Projection::open(limited).unwrap();
    let first = p
        .prepare_events(Id::MIN, 1, p.head(), &[attached(1, 1, 0)])
        .unwrap();
    p.apply_entry(p.group, &entry(1, first)).unwrap();
    let head = p.head();
    let other = p
        .prepare_events(Id::MIN, 2, head, &[attached(2, 2, 0)])
        .unwrap();
    p.apply_entry(p.group, &entry(2, other)).unwrap();
    assert_eq!(p.head(), head);
    assert_eq!(p.outcomes[&2].1, Err(Reject::Capacity));
    p.adopted.cut = 0;
    assert_eq!(
        p.read_events(watch(access(head), None, 1)),
        Err(EventError::Inconsistent)
    );

    let mut p = Projection::open(s.clone()).unwrap();
    let first = p
        .prepare_events(Id::MIN, 1, p.head(), &[attached(1, 1, 0)])
        .unwrap();
    p.apply_entry(p.group, &entry(1, first)).unwrap();
    let head = p.head();
    let second = p
        .prepare_events(Id::MIN, 2, head, &[attached(2, 1, 1)])
        .unwrap();
    let (basis, Action::Events(items, mut candidate)) = wire::decode(&second, s.digest()).unwrap()
    else {
        panic!()
    };
    let mut key = items[0].request().key;
    key.subject = id(91);
    key.epoch = 2;
    let foreign = EventWrite::new(key, items[0].claim(), private_change(1)).unwrap();
    assert!(matches!(
        p.decide(basis, &Action::Events(vec![foreign], candidate.clone())),
        Err(Error::Rejected(Reject::Denied))
    ));
    let mut too_large = candidate.clone();
    too_large.base.cut = u64::MAX;
    assert!(matches!(
        p.decide(basis, &Action::Events(items.clone(), too_large)),
        Err(Error::Sql(sql::Error::Limit))
    ));
    candidate.members[0].offset += 1;
    assert!(matches!(
        p.decide(basis, &Action::Events(items, candidate)),
        Err(Error::Inconsistent)
    ));
    assert_eq!(p.head(), head);
}

#[test]
fn event_missing_prefix_cannot_ack_an_otherwise_recovered_sql_row() {
    let seed = seed();
    let mut replica = Projection::open(seed.clone()).unwrap();
    let write = attached(7, 1, 0);
    let data = replica
        .prepare_events(Id::MIN, 1, replica.head(), std::slice::from_ref(&write))
        .unwrap();
    replica.apply_entry(replica.group, &entry(1, data)).unwrap();
    let head = replica.head();
    assert_eq!(replica.adopted_head(), Some(head));
    replica.events = Projection::open(seed).unwrap().events;
    assert_eq!(replica.adopted_head(), None);
    assert_eq!(replica.read(event_lookup(&write)), Ok(Answer::PendingApply));
    assert_eq!(
        replica.read_events(watch(access(head), None, 2)),
        Err(EventError::Inconsistent)
    );
}

impl Cluster {
    fn batch_result(&mut self, mut start: Output) -> Option<Receipts> {
        assert!(start.answer.is_none() && start.events.is_none());
        let mut answer = start.receipts.take();
        let mut q = VecDeque::from(start.packets);
        let mut bound = 0;
        while let Some(p) = q.pop_front() {
            bound += 1;
            assert!(bound < 512);
            let m = &p.packet.message;
            let next = self.node(m.to).receive(m.from, p).unwrap();
            assert!(next.answer.is_none() && next.events.is_none());
            if let Some(got) = next.receipts {
                assert!(answer.replace(got).is_none());
            }
            q.extend(next.packets);
        }
        answer
    }
}

#[test]
fn receipts_share_one_new_barrier_but_not_authentication_or_results() {
    let mut c = Cluster::new(seed());
    let before = c.view(1).0;
    let one = write(1, 1, 0);
    let two = write(2, 2, 0);
    let o = c.node(1).write(before, &[one, two]).unwrap();
    c.commit(o);
    let head = c.view(1).0;
    let first = c.check(1, lookup(one));
    let second = c.check(1, lookup(two));
    assert!(matches!(first, Ok(Answer::Committed(_))) && first != second);
    let a = Lookup {
        scope: head.authority.scope,
        subject: id(90),
        request: one.request,
    };
    let b = Lookup {
        request: two.request,
        ..a
    };
    let wrong = Lookup {
        scope: Scope {
            tenant: id(99),
            ..a.scope
        },
        ..a
    };
    let other = Lookup {
        subject: id(91),
        ..a
    };
    let update = Lookup {
        request: Request {
            fingerprint: [6; 32],
            ..a.request
        },
        ..a
    };
    let future = Lookup {
        request: write(3, 3, 0).request,
        ..a
    };
    let mut requests = vec![b, wrong, a, other, update, future];
    requests.resize(16, b);
    assert!(matches!(c.node(1).read_receipts(&[]), Err(Error::Invalid)));
    assert!(matches!(
        c.node(1).read_receipts(&[a; 17]),
        Err(Error::Invalid)
    ));
    let out = c.node(1).read_receipts(&requests).unwrap();
    let read = out.read.unwrap();
    assert!(out.receipts.is_none());
    assert!(matches!(
        c.node(1).read_receipts(&[future]),
        Err(Error::Raft(raft::Error::Busy))
    ));
    let snapshot = requests.clone();
    requests.fill(future);
    let answers = c.batch_result(out).unwrap();
    assert_eq!(answers.read, read);
    assert_eq!(answers.head, head);
    assert!(answers.active);
    assert_eq!(answers.decisions.len(), 16);
    for (d, expected) in answers.decisions.iter().zip(&snapshot) {
        assert_eq!(&d.lookup, expected);
    }
    let got: Vec<_> = answers
        .decisions
        .into_vec()
        .into_iter()
        .map(|d| d.result)
        .collect();
    assert_eq!(got[0], second);
    assert_eq!(got[1], Err(Reject::Denied));
    assert_eq!(got[2], first);
    assert_eq!(got[3], Err(Reject::Denied));
    assert_eq!(got[4], Err(Reject::IdentityMismatch));
    assert_eq!(got[5], Ok(Answer::Unknown));
    assert!(got[6..].iter().all(|row| row == &second));
    let out = c.node(1).control(head, Control::Revoke(id(90))).unwrap();
    c.commit(out);
    let out = c.node(1).read_receipts(&[a]).unwrap();
    let next = c.batch_result(out).unwrap();
    assert_ne!(next.read, read);
    assert_ne!(next.head.authority, head.authority);
    assert_eq!(next.decisions[0].result, Err(Reject::Denied));
}

#[test]
fn isolated_receipt_set_has_no_success_without_a_new_majority() {
    let mut c = Cluster::new(seed());
    let a = Lookup {
        scope: authority().scope,
        subject: id(90),
        request: write(1, 1, 0).request,
    };
    let out = c.node(1).read_receipts(&[a]).unwrap();
    assert!(out.read.is_some() && out.receipts.is_none());
    let dropped = out.packets;
    for _ in 0..40 {
        let o = c.node(1).tick().unwrap();
        assert!(o.receipts.is_none());
    }
    assert!(!c.node(1).status().unwrap().ready);
    assert!(c.node(1).pending.is_none());
    for p in dropped {
        let m = &p.packet.message;
        let out = c.node(m.to).receive(m.from, p).unwrap();
        assert!(c.batch_result(out).is_none());
    }
}

fn apply_command(p: &mut Projection, action: Action) -> Ticket {
    let data = action.encode(p.seed, p.head());
    let n = p.applied + 1;
    let ticket = Ticket::new(n, &data);
    p.apply(p.group, &entry(n, data)).unwrap();
    ticket
}

fn section_offsets(bytes: &[u8]) -> (usize, usize, usize, usize) {
    let advance =
        |p: usize| p + 4 + u32::from_be_bytes(bytes[p..p + 4].try_into().unwrap()) as usize;
    let physical = 80;
    let ledger = advance(physical);
    let events = advance(ledger);
    let outcomes = advance(events);
    (physical + 4, ledger + 4, events + 4, outcomes)
}

#[test]
fn certified_data_boundary_includes_cancellation_operation_and_all_prior_admin_tickets() {
    let s = seed();
    let g = s.group();
    let mut p = Projection::open(s.clone()).unwrap();
    p.apply(g, &entry(1, vec![])).unwrap();
    let event = attached(1, 1, 0);
    let miss = attached(2, 2, 77);
    let command = p
        .prepare_events(id(1), 2, p.head(), &[event.clone(), miss.clone()])
        .unwrap();
    let approved = Ticket::new(2, &command);
    p.apply(g, &entry(2, command)).unwrap();
    let first = p.head();
    let original = p.read(event_lookup(&event)).unwrap();
    let random = p.read(event_lookup(&miss)).unwrap();
    assert!(matches!(&random,Answer::Committed(r) if r.result[0]==0 && r.ordinal==1 && r.cut==1));
    let initial_page = p.read_events(watch(access(first), None, 8)).unwrap();
    let cancelled = write(3, 3, 0);
    let cancel = apply_command(&mut p, Action::Cancel(id(90), cancelled.request));
    let rejected = apply_command(&mut p, Action::Cancel(id(90), event.request()));
    assert_eq!(
        p.read(Query::Outcome(rejected)),
        Ok(Answer::Applied(Err(Reject::AlreadyCommitted)))
    );
    let revoke = apply_command(&mut p, Action::Change(Control::Revoke(id(91))));
    let fence = apply_command(&mut p, Action::Change(Control::Fence(id(2))));
    let index = p.applied;
    let frozen = p.snapshot(g, index).unwrap();
    let mut fresh = Projection::open(s.clone()).unwrap();
    fresh.restore(g, index, &frozen).unwrap();
    assert_eq!(fresh.snapshot(g, index).unwrap(), frozen);
    assert_eq!(fresh.read(event_lookup(&event)), Ok(Answer::PendingApply));
    assert_eq!(fresh.read(lookup(cancelled)), Ok(Answer::Cancelled));
    assert!(!fresh.active);
    assert_eq!(fresh.head().authority.owner, id(2));
    assert_eq!(
        fresh.ledger.authorize(fresh.head(), id(91)),
        Err(Reject::Inactive)
    );
    for t in [approved, cancel, rejected, revoke, fence] {
        assert_eq!(fresh.read(Query::Outcome(t)), p.read(Query::Outcome(t)));
    }
    assert_eq!(
        fresh.read(Query::Outcome(approved)),
        Ok(Answer::Applied(Ok(first)))
    );
    let activate = apply_command(&mut fresh, Action::Change(Control::Activate));
    assert_eq!(fresh.read(event_lookup(&event)).unwrap(), original);
    assert_eq!(fresh.read(event_lookup(&miss)).unwrap(), random);
    assert_eq!(
        fresh.ledger.authorize(fresh.head(), id(91)),
        Err(Reject::Denied)
    );
    let mut replay = event.clone();
    let mut key = replay.request().key;
    key.request = id(800);
    replay = EventWrite::new(key, replay.claim(), private_change(1)).unwrap();
    assert!(matches!(
        fresh.prepare_events(id(2), 8, fresh.head(), &[replay]),
        Err(Error::LookupRequired)
    ));
    assert!(matches!(
        fresh.prepare(id(2), 8, fresh.head(), &[write(4, 1, 1)]),
        Err(Error::Rejected(Reject::Denied))
    ));
    let page = fresh
        .read_events(watch(access(fresh.head()), None, 8))
        .unwrap();
    let (EventAnswer::Page { events: before, .. }, EventAnswer::Page { events: after, .. }) =
        (initial_page, page)
    else {
        panic!()
    };
    assert_eq!(after, before);
    assert_eq!(
        fresh.read(Query::Outcome(activate)),
        Ok(Answer::Applied(Ok(fresh.head())))
    );
    let second = fresh.snapshot(g, activate.index).unwrap();
    let mut again = Projection::open(s).unwrap();
    again.restore(g, activate.index, &second).unwrap();
    assert_eq!(again.snapshot(g, activate.index).unwrap(), second);
    assert_eq!(again.read(event_lookup(&miss)).unwrap(), random);
    assert_eq!(again.read(lookup(cancelled)), Ok(Answer::Cancelled));
}

#[test]
fn accepted_generations_hold_absolute_frame_offsets_and_the_original_random_values() {
    let mut s = seed();
    s = Seed::from_baseline(s.authority, s.windows, lim(256), s.baseline).unwrap();
    let g = s.group();
    let mut p = Projection::open(s.clone()).unwrap();
    let mut replica = Projection::open(s.clone()).unwrap();
    let mut earliest = None;
    let mut prefix = 0;
    for i in 0..=sql::MAX_CUT {
        let n = u128::from(i + 1);
        let claims = [write(n, 1, i as u32), write(500 + n, 2, 88)];
        let data = p.prepare(id(1), i + 1, p.head(), &claims).unwrap();
        let e = entry(i + 1, data);
        p.apply(g, &e).unwrap();
        replica.apply(g, &e).unwrap();
        if i == 0 {
            earliest = Some((
                p.read(lookup(claims[0])).unwrap(),
                p.read(lookup(claims[1])).unwrap(),
            ));
        }
        let retained = p.ledger.retention();
        assert!(retained.offset > prefix);
        prefix = retained.offset;
        if i + 1 == sql::MAX_CUT {
            assert_eq!(retained.materialized_cut, sql::MAX_CUT);
            assert_eq!(retained.materialized_offset, prefix);
            let image = p.snapshot(g, i + 1).unwrap();
            assert_eq!(replica.snapshot(g, i + 1).unwrap(), image);
            replica = Projection::open(s.clone()).unwrap();
            replica.restore(g, i + 1, &image).unwrap();
        }
    }
    assert_eq!(p.head().cut, 65);
    assert_eq!(p.snapshot(g, 65).unwrap(), replica.snapshot(g, 65).unwrap());
    let (updated, miss) = earliest.unwrap();
    assert_eq!(replica.read(lookup(write(1, 1, 0))).unwrap(), updated);
    assert_eq!(replica.read(lookup(write(501, 2, 88))).unwrap(), miss);
    assert_eq!(replica.local.borrow().owner.rows().unwrap()[0].version, 65);
}

#[test]
fn snapshot_preserves_the_distinction_between_all_ordered_rejections_and_empty_entries() {
    let s = seed();
    let mut p = Projection::open(s.clone()).unwrap();
    p.history = None; // Legacy AHATXS01 layout.
    let rejections = [
        Reject::Fenced,
        Reject::Inactive,
        Reject::StaleBase,
        Reject::Denied,
        Reject::WrongWindow,
        Reject::IdentityMismatch,
        Reject::Cancelled,
        Reject::AlreadyCommitted,
        Reject::DuplicateRequest,
        Reject::OperationConflict,
        Reject::GuardConflict,
        Reject::Empty,
        Reject::Capacity,
        Reject::Exhausted,
    ];
    for (n, r) in rejections.into_iter().enumerate() {
        let index = n as u64 * 2 + 1;
        p.outcomes.insert(index, ([n as u8; 32], Err(r)));
        p.applied = index + 1;
    }
    let image = p.snapshot(p.group, p.applied).unwrap();
    let mut restored = Projection::open(s).unwrap();
    restored.restore(p.group, p.applied, &image).unwrap();
    assert_eq!(restored.outcomes, p.outcomes);
    assert_eq!(
        restored.read(Query::Outcome(Ticket::new(2, &[]))),
        Ok(Answer::Superseded)
    );
}

#[test]
fn recovery_rejects_truncation_wrong_binding_and_mixed_projection_sections_atomically() {
    let s = seed();
    let g = s.group();
    let mut source = Projection::open(s.clone()).unwrap();
    source.history = None; // Legacy AHATXS01 layout.
    let other = Group { group: id(99), ..g };
    assert!(source.snapshot(g, 0).is_err());
    for n in 1..=2 {
        let data = source
            .prepare(id(1), n, source.head(), &[write(n.into(), 1, n as u32 - 1)])
            .unwrap();
        source.apply(g, &entry(n, data)).unwrap();
    }
    let index = 2;
    assert!(source.snapshot(other, index).is_err());
    assert!(source.snapshot(g, 1).is_err());
    let bytes = source.snapshot(g, index).unwrap();
    let (physical, ledger, history, outcomes) = section_offsets(&bytes);
    let mut empty = Projection::open(s.clone()).unwrap();
    assert!(empty.restore(other, index, &bytes).is_err());
    assert!(empty.restore(g, 0, &bytes).is_err());
    assert!(source.restore(g, index, &bytes).is_err());
    assert!(matches!(
        empty.install(g, index, &vec![0; ahadb_snapshot::MAX_BYTES + 1]),
        Err(Error::Rejected(Reject::Capacity))
    ));
    let mut refuse = |bad: &[u8]| {
        assert!(empty.restore(g, index, bad).is_err());
        assert_eq!(empty.applied, 0);
        assert_eq!(empty.head().cut, 0);
        assert_eq!(empty.local.borrow().owner.rows().unwrap()[0].version, 0);
    };
    // Cover the envelope and the complete fixed outcome shape. A truncated
    // variable section is rejected by the outer length before engine open.
    let edges = [
        physical,
        ledger - 3,
        ledger,
        history - 3,
        history,
        outcomes - 1,
    ];
    for n in (0..84).chain(edges).chain(outcomes..outcomes + 4 + 113) {
        refuse(&bytes[..n]);
    }
    let mut trailing = bytes.clone();
    trailing.push(1);
    refuse(&trailing);
    let first = outcomes + 4;
    for at in [
        0,
        8,
        40,
        56,
        79,
        physical,
        ledger,
        history,
        physical + 48, // approved physical root differs from the latest seal
        ledger + 120,  // premature retirement with an otherwise valid ledger
        history + 144 + 8 + 2 + 2 + 3, // version beyond the head
        first + 7,
        first + 40,
        first + 48,
        first + 49,
        first + 104,
    ] {
        let mut wrong = bytes.clone();
        wrong[at] ^= 1;
        refuse(&wrong);
    }
    for (at, value) in [
        (history + 144 + 8 + 2 + 2 + 3, 1), // individually valid but older than the native row
        (first + 7, 3),                     // later than exact applied index
        (first + 40, 255),                  // unknown rejection
        (first + 96, 4),                    // invalid voter
        (first + 96, 2),                    // owner changed without a fence
    ] {
        let mut bad = bytes.clone();
        bad[at] = value;
        refuse(&bad);
    }
    let mut wrong = bytes.clone();
    wrong[outcomes..outcomes + 4].fill(0);
    refuse(&wrong[..outcomes + 4]);
    // Keep ledger and event absolute offsets consistent with each other
    // while disagreeing with the independent native frame boundary.
    let mut wrong = bytes.clone();
    for at in [ledger + 246, history + 144] {
        let old = u64::from_be_bytes(wrong[at..at + 8].try_into().unwrap());
        wrong[at..at + 8].copy_from_slice(&(old + 1).to_be_bytes());
    }
    refuse(&wrong);
    empty.restore(g, index, &bytes).unwrap();
    assert_eq!(empty.snapshot(g, index).unwrap(), bytes);
    assert_eq!(empty.outcomes, source.outcomes);
    let mut pending = Projection::open(s).unwrap();
    pending
        .prepare(id(1), 1, pending.head(), &[write(40, 1, 0)])
        .unwrap();
    assert!(pending.restore(g, index, &bytes).is_err());
}

#[test]
fn quiet_image_requires_an_adopted_internally_consistent_owner() {
    let s = seed();
    let g = s.group();
    let mut p = Projection::open(s.clone()).unwrap();
    p.history = None; // Legacy AHATXS01 layout.
    p.apply(g, &entry(1, vec![])).unwrap();
    let image = p.snapshot(g, 1).unwrap();
    assert_eq!(section_offsets(&image).3 + 4, image.len());
    p.active = false;
    assert!(p.image(g, 1).is_err());
    p.active = true;
    p.adopted.cut = 1;
    assert!(p.image(g, 1).is_err());
    p.adopted.cut = 0;
    let data = p.prepare(id(1), 2, p.head(), &[write(1, 1, 0)]).unwrap();
    assert!(p.image(g, 1).is_err());
    p.local.get_mut().pinned = None;
    assert!(p.image(g, 1).is_err());
    let (_, Action::Write(_, candidate)) = wire::decode(&data, s.digest()).unwrap() else {
        panic!()
    };
    let old = p.adopted;
    assert!(p.local.get_mut().owner.apply(&candidate, old).is_err());
    assert!(p.image(g, 1).is_err());
    assert!(p.release_frames().is_err());
    let mut inactive = Projection::open(s).unwrap();
    inactive
        .ledger
        .fence(inactive.head().authority, id(3))
        .unwrap();
    assert!(matches!(
        inactive.release_frames(),
        Err(Error::Inconsistent)
    ));
}

#[test]
fn admission_reserves_enough_space_for_controls_and_the_unapplied_tail() {
    let s = seed();
    let limits = Limits {
        max_cancellations: NonZeroU32::MAX,
        ..s.limits
    };
    let huge =
        Seed::from_baseline(s.authority, s.windows.clone(), limits, s.baseline.clone()).unwrap();
    let p = Projection::open(huge).unwrap();
    assert!(matches!(
        p.prepare(id(1), 1, p.head(), &[write(1, 1, 0)]),
        Err(Error::Rejected(Reject::Capacity))
    ));
    assert!(p.local.borrow().pinned.is_none());
    p.reserve_control(0).unwrap();
    let mut c = Cluster::new(s);
    let head = c.view(1).0;
    let original = write(1, 1, 0);
    let mut outstanding = 0;
    loop {
        let before = c.node(1).status().unwrap();
        let result = c.node(1).cancel(head.authority, id(90), original.request);
        if matches!(result, Err(Error::Rejected(Reject::Capacity))) {
            assert_eq!(c.node(1).status().unwrap().progress, before.progress);
            assert!(outstanding > 1 && outstanding < raft::PROPOSAL_LIMIT);
            break;
        }
        assert!(result.unwrap().admission.is_some());
        outstanding += 1;
        assert_eq!(before.applied, 1);
    }
}

#[test]
fn detached_projection_requires_the_certified_cut_and_quarantines_bad_suffixes() {
    fn sendable<T: Send>() {}
    sendable::<Replay>();
    let s = seed();
    let g = s.group();
    let open = || s.clone().project(s.digest()).unwrap();
    assert!(s.clone().project([2; 32]).is_err());
    let mut broken = s.clone();
    broken.baseline.image = Box::default();
    assert!(broken.project(s.digest()).is_err());
    let mut origin = Projection::open(s.clone()).unwrap();
    let w = write(1, 1, 0);
    let bytes = origin.prepare(id(1), 1, origin.head(), &[w]).unwrap();
    let first = entry(1, bytes);
    origin.apply(g, &first).unwrap();
    let image = origin.snapshot(g, 1).unwrap();
    let digest = ahadb_checkpoint::image_digest(&image);
    let Answer::Committed(original) = origin.read(lookup(w)).unwrap() else {
        panic!()
    };
    let key = Lookup {
        scope: s.authority.scope,
        subject: id(90),
        request: w.request,
    };
    let mut full = open();
    assert!(!full.matches_receipt(key, &original));
    full.apply(g, &first).unwrap();
    assert!(full.matches_receipt(key, &original));
    assert_eq!(full.snapshot(g, 1).unwrap(), image);
    let mut from_cut = open();
    assert!(from_cut.expect_snapshot(0, digest).is_err());
    from_cut.expect_snapshot(1, digest).unwrap();
    assert!(from_cut.expect_snapshot(1, digest).is_err());
    assert!(from_cut.snapshot(g, 1).is_err());
    assert!(from_cut.apply(g, &first).is_err());
    from_cut.restore(g, 1, &image).unwrap();
    assert!(from_cut.matches_receipt(key, &original));
    let mut wrong = original.clone();
    wrong.result[0] ^= 1;
    assert!(!from_cut.matches_receipt(key, &wrong));
    let other = Lookup {
        subject: id(91),
        ..key
    };
    assert!(!from_cut.matches_receipt(other, &original));
    let revoke = entry(
        2,
        Action::Change(Control::Revoke(id(90))).encode(s.digest(), origin.head()),
    );
    for worker in [&mut full, &mut from_cut] {
        worker.apply(g, &revoke).unwrap();
        assert!(!worker.matches_receipt(key, &original));
    }
    assert_eq!(
        full.snapshot(g, 2).unwrap(),
        from_cut.snapshot(g, 2).unwrap()
    );
    assert!(full.apply(g, &entry(4, vec![])).is_err());
    assert!(full.snapshot(g, 2).is_err());
    assert!(full.apply(g, &entry(3, vec![])).is_err());
    assert!(open().restore(g, 1, &image).is_err());
    for (n, d, data) in [
        (2, digest, &image[..]),
        (1, [0; 32], &image[..]),
        (1, digest, &vec![0; raft::MAX_SNAPSHOT_BYTES + 1][..]),
        (1, ahadb_checkpoint::image_digest(b"bad"), &b"bad"[..]),
    ] {
        let mut failed = open();
        failed.expect_snapshot(1, d).unwrap();
        assert!(failed.restore(g, n, data).is_err());
        assert!(failed.expect_snapshot(1, digest).is_err());
        assert!(failed.apply(g, &first).is_err());
        assert!(failed.snapshot(g, 1).is_err());
    }
}

fn certificates(c: &mut Cluster) -> [Proof; 3] {
    let proofs = [1, 2, 3].map(|n| c.node(n).prove().unwrap());
    let first = proofs[0].statement();
    for (i, proof) in proofs.iter().enumerate() {
        let statement = proof.statement();
        let identity = identity(i as u128 + 1);
        assert_eq!(statement, Statement { identity, ..first });
    }
    proofs
}

#[test]
fn certified_compaction_keeps_a_committed_tail_and_recovers_through_either_certificate() {
    let s = seed();
    let mut c = Cluster::new(s.clone());
    let head = c.view(1).0;
    let event = attached(1, 1, 0);
    let miss = attached(2, 2, 5);
    let out = c
        .node(1)
        .write_events(head, &[event.clone(), miss.clone()])
        .unwrap();
    let ticket = c.commit(out);
    let first = c.view(1).0;
    let original = c.check(1, event_lookup(&event));
    let nonce = c.check(1, event_lookup(&miss));
    let one = certificates(&mut c);
    let before = c.node(1).status().unwrap().progress;
    assert!(c.node(1).compact(&[one[0]; 3]).is_err());
    let tail = write(3, 3, 0);
    let out = c.node(1).write(first, &[tail]).unwrap();
    c.commit(out);
    let second = c.view(1).0;
    let tail_receipt = c.check(1, lookup(tail));
    let tip = c.node(3).status().unwrap().progress;
    drop(c.nodes.remove(&3));
    let mut voter = Node::open(
        &c.dir.path().join("3"),
        identity(3),
        id(33),
        s.clone(),
        s.digest(),
        Open::Exact(tip),
    )
    .unwrap();
    assert!(voter.compact(&one).is_err());
    let mut damaged = s.clone();
    damaged.baseline.image = Box::default();
    assert!(voter.rebuild_candidate(&one, damaged).is_err());
    let mut wrong_seed = s.clone();
    wrong_seed.digest[0] ^= 1;
    assert!(voter.rebuild_candidate(&one, wrong_seed).is_err());
    voter.rebuild_candidate(&one, s.clone()).unwrap();
    c.nodes.insert(3, voter);
    for n in 1..=3 {
        c.node(n).compact(&one).unwrap();
        assert_eq!(
            c.node(n).host.floor(s.group()).unwrap(),
            one[0].statement().index
        );
    }
    let progress = [1, 2, 3].map(|n| c.node(n).status().unwrap().progress);
    c.nodes.clear();
    let open = |i: u64, p: Progress, mode: Recovery<'_>| {
        Node::recover_at(
            &c.dir.path().join(i.to_string()),
            identity(i.into()),
            id(u128::from(i) + 50),
            s.clone(),
            s.digest(),
            p,
            mode,
        )
    };
    assert!(open(1, before, Recovery::Compacted(&one)).is_err());
    assert!(
        open(
            2,
            progress[1],
            Recovery::Transition {
                previous: None,
                next: &[one[0]; 3]
            }
        )
        .is_err()
    );
    for i in 1u64..=3 {
        let p = progress[i as usize - 1];
        let node = open(i, p, Recovery::Compacted(&one)).unwrap();
        assert_eq!(node.status().unwrap().progress, p);
        assert!(!node.status().unwrap().ready);
        c.nodes.insert(i, node);
    }
    let out = c.node(1).campaign().unwrap();
    c.pump(out, 0);
    assert_eq!(c.view(1), (second, true));
    assert_eq!(c.check(1, event_lookup(&event)), original);
    assert_eq!(c.check(1, event_lookup(&miss)), nonce);
    assert_eq!(c.check(1, lookup(tail)), tail_receipt);
    assert_eq!(
        c.check(1, Query::Outcome(ticket)),
        Ok(Answer::Applied(Ok(first)))
    );
    let two = certificates(&mut c);
    assert!(two[0].statement().index > one[0].statement().index);
    // One replica has switched, a second still has the previous certificate.
    c.node(1).compact(&two).unwrap();
    for i in 1u64..=2 {
        let p = c.node(i).status().unwrap().progress;
        drop(c.nodes.remove(&i));
        let node = Node::recover_at(
            &c.dir.path().join(i.to_string()),
            identity(i.into()),
            id(u128::from(i) + 60),
            s.clone(),
            s.digest(),
            p,
            Recovery::Transition {
                previous: Some(&one),
                next: &two,
            },
        )
        .unwrap();
        let floor = node.host.floor(s.group()).unwrap();
        assert_eq!(
            floor,
            if i == 1 {
                two[0].statement().index
            } else {
                one[0].statement().index
            }
        );
        assert_eq!(node.status().unwrap().progress, p);
        c.nodes.insert(i, node);
    }
    c.node(2).rebuild_candidate(&two, s).unwrap();
    c.node(2).compact(&two).unwrap();
    c.node(3).compact(&two).unwrap();
    let out = c.node(1).campaign().unwrap();
    c.pump(out, 0);
    assert_eq!(c.check(1, event_lookup(&event)), original);
    assert_eq!(c.check(1, lookup(tail)), tail_receipt);
}

#[test]
fn archive_exports_only_certified_images_and_the_applied_committed_suffix() {
    let s = seed();
    let mut c = Cluster::new(s.clone());
    let g = s.group();
    let first = write(1, 1, 0);
    let before = c.view(1).0;
    let out = c.node(1).write(before, &[first]).unwrap();
    c.commit(out);
    let approved = c.view(1).0;
    let Answer::Committed(original) = c.check(1, lookup(first)).unwrap() else {
        panic!()
    };
    let votes = certificates(&mut c);
    let trusted = [1, 2, 3].map(identity);
    let cut = raft::Certificate::new(trusted, &votes[..2]).unwrap();
    assert!(c.node(1).export_snapshot(&cut).is_err());
    for i in 1..=3 {
        c.node(i).compact(&votes).unwrap();
    }
    let image = c.node(2).export_snapshot(&cut).unwrap();
    assert_eq!(ahadb_checkpoint::image_digest(&image), cut.anchor().state);
    assert!(c.node(1).committed_entry(cut.index()).is_err());
    let tail = attached(2, 2, 0);
    let out = c
        .node(1)
        .write_events(approved, std::slice::from_ref(&tail))
        .unwrap();
    assert!(c.node(1).committed_entry(cut.index() + 1).is_err());
    c.commit(out);
    let head = c.view(1).0;
    let out = c.node(1).control(head, Control::Fence(id(2))).unwrap();
    c.commit(out);
    let inactive = c.view(1).0;
    let two = certificates(&mut c);
    let end = raft::Certificate::new(trusted, &two[1..]).unwrap();
    assert!(c.node(1).export_snapshot(&end).is_err());
    let mut worker = s.clone().project(s.digest()).unwrap();
    worker
        .expect_snapshot(cut.index(), cut.anchor().state)
        .unwrap();
    worker.restore(g, cut.index(), &image).unwrap();
    let key = Lookup {
        scope: before.authority.scope,
        subject: id(90),
        request: first.request,
    };
    assert!(worker.matches_receipt(key, &original));
    for i in cut.index() + 1..=end.index() {
        let entry = c.node(3).committed_entry(i).unwrap();
        assert_eq!(entry.index, i);
        worker.apply(g, &entry).unwrap();
    }
    assert!(!worker.matches_receipt(key, &original));
    let final_image = worker.snapshot(g, end.index()).unwrap();
    assert_eq!(
        ahadb_checkpoint::image_digest(&final_image),
        end.anchor().state
    );
    assert_eq!(inactive.authority.owner, id(2));
    assert!(!c.view(1).1);
    assert!(c.node(3).committed_entry(end.index() + 1).is_err());
}

#[test]
fn two_voters_install_verified_sql_and_events_then_resume_the_committed_tail() {
    let s = seed();
    let mut c = Cluster::new(s.clone());
    let g = s.group();
    let first = attached(10, 1, 0);
    let head = c.view(1).0;
    let out = c
        .node(1)
        .write_events(head, std::slice::from_ref(&first))
        .unwrap();
    c.commit(out);
    let original = c.check(1, event_lookup(&first)).unwrap();
    let proofs = certificates(&mut c);
    let prior = raft::Certificate::unanimous(&proofs).unwrap();
    for i in 1..=3 {
        c.node(i).compact_certified(&prior).unwrap();
    }
    let original_tip = c.node(3).status().unwrap().progress;
    drop(c.nodes.remove(&3).unwrap());
    let write_majority = |c: &mut Cluster, w: Write| {
        let base = c.node(1).host.local().unwrap().head();
        let out = c.node(1).write(base, &[w]).unwrap();
        assert!(out.admission.is_some());
        c.pump(out, 3);
        for _ in 0..2 {
            let t = c.node(1).tick().unwrap();
            c.pump(t, 3);
        }
    };
    let updated = write(11, 2, 0);
    write_majority(&mut c, updated);
    let compacted = c
        .node(2)
        .host
        .local()
        .unwrap()
        .read(lookup(updated))
        .unwrap();
    assert!(matches!(compacted, Answer::Committed(_)));
    let two = [1, 2].map(|n| c.node(n).prove().unwrap());
    let next = raft::Certificate::new([1, 2, 3].map(identity), &two).unwrap();
    c.node(1).compact_certified(&next).unwrap();
    let p = c.node(2).status().unwrap().progress;
    drop(c.nodes.remove(&2).unwrap());
    assert!(
        Node::recover_certified(
            &c.dir.path().join("2"),
            identity(2),
            id(20),
            s.clone(),
            s.digest(),
            p,
            Certified::Transition {
                previous: None,
                next: &next
            }
        )
        .is_err()
    );
    let mut rebuilt = Node::recover_certified(
        &c.dir.path().join("2"),
        identity(2),
        id(22),
        s.clone(),
        s.digest(),
        p,
        Certified::Transition {
            previous: Some(&prior),
            next: &next,
        },
    )
    .unwrap();
    assert_eq!(rebuilt.floor().unwrap(), prior.index());
    assert!(rebuilt.compact_certified(&next).is_err());
    let mut other = s.clone();
    other.digest[1] ^= 1;
    assert!(rebuilt.rebuild_certified(&next, other).is_err());
    rebuilt.rebuild_certified(&next, s.clone()).unwrap();
    rebuilt.compact_certified(&next).unwrap();
    c.nodes.insert(2, rebuilt);
    let last = write(12, 3, 5);
    write_majority(&mut c, last);
    let tail = c.node(1).host.local().unwrap().read(lookup(last)).unwrap();
    assert!(matches!(tail, Answer::Committed(_)));
    let path = c.dir.path().join("3");
    assert!(
        Node::recover_certified(
            &path,
            identity(3),
            id(31),
            s.clone(),
            s.digest(),
            original_tip,
            Certified::Compacted(&next)
        )
        .is_err()
    );
    let stale = Node::recover_certified(
        &path,
        identity(3),
        id(33),
        s.clone(),
        s.digest(),
        original_tip,
        Certified::Compacted(&prior),
    )
    .unwrap();
    c.nodes.insert(3, stale);
    let request = |c: &mut Cluster| {
        for _ in 0..40 {
            let o = c.node(1).tick().unwrap();
            c.pump(o, 0);
            if let Some(req) = c
                .node(1)
                .snapshot_requests()
                .unwrap()
                .into_iter()
                .find(|r| r.target == 3)
            {
                return req;
            }
        }
        panic!("missing catch-up request")
    };
    let first_request = request(&mut c);
    c.node(1).snapshot_failed(first_request).unwrap();
    let req = request(&mut c);
    assert_ne!(req.sequence, first_request.sequence);
    assert!(
        c.node(1)
            .open_attested_snapshot(req, &next, &|_, _| false)
            .is_err()
    );
    let data = c.node(1).open_snapshot(req, &next).unwrap();
    let before = c.node(3).status().unwrap().progress;
    assert!(
        Transfer::new(
            identity(3),
            (g, before),
            Some(&prior),
            identity(2),
            &next,
            data.ticket()
        )
        .is_err()
    );
    let plan = Transfer::new(
        identity(3),
        (g, before),
        Some(&prior),
        identity(1),
        &next,
        data.ticket(),
    )
    .unwrap();
    assert!(plan.begin(&path).is_err());
    assert!(
        plan.reconcile(&path, id(34), s.clone(), s.digest())
            .is_err()
    );
    drop(c.nodes.remove(&3).unwrap());
    let mut wrong = s.clone();
    wrong.authority.group = id(123);
    assert!(plan.reconcile(&path, id(35), wrong, s.digest()).is_err());
    assert!(
        plan.reconcile(&path, id(36), s.clone(), s.digest())
            .unwrap()
            .is_none()
    );
    assert!(
        plan.begin(&path)
            .unwrap()
            .finish(id(40), s.clone(), [0; 32])
            .is_err()
    );
    let mut partial = plan.begin(&path).unwrap();
    assert!(
        partial
            .push(identity(2), data.fragments().next().unwrap())
            .is_err()
    );
    assert!(partial.finish(id(37), s.clone(), s.digest()).is_err());
    let mut install = plan.begin(&path).unwrap();
    for f in data.fragments() {
        install.push(identity(1), f).unwrap();
    }
    let (node, receipt) = install.finish(id(38), s.clone(), s.digest()).unwrap();
    assert_eq!(node.floor().unwrap(), next.index());
    assert_eq!(node.status().unwrap().progress, plan.progress());
    assert!(!node.status().unwrap().ready);
    drop(node);
    let (mut node, again) = plan
        .reconcile(&path, id(39), s.clone(), s.digest())
        .unwrap()
        .unwrap();
    assert_eq!(receipt, again);
    assert_eq!(
        receipt,
        node.confirm_snapshot(identity(1), &next, data.ticket())
            .unwrap()
    );
    c.nodes.insert(3, node);
    c.node(1).snapshot_accepted(again).unwrap();
    assert!(c.node(1).snapshot_accepted(again).is_err());
    for _ in 0..6 {
        let o = c.node(1).tick().unwrap();
        c.pump(o, 0);
    }
    let installed = c.node(3).host.local().unwrap();
    assert_eq!(installed.read(event_lookup(&first)).unwrap(), original);
    assert_eq!(installed.read(lookup(updated)).unwrap(), compacted);
    assert_eq!(installed.read(lookup(last)).unwrap(), tail);
    assert_eq!(
        c.node(1).prove().unwrap().statement().state,
        c.node(3).prove().unwrap().statement().state
    );
}

// Synthetic follower-side log fixture. No DML is issued and no claim is made
// about execution throughput. Each sealed Miss has an exact original nonce,
// an unchanged physical offset and a valid nonmatching expected version.
fn recorded_miss(p: &mut Projection, n: u64) {
    let item = write(n.into(), 1, 0);
    let offset = p.local.borrow().owner.offset().unwrap();
    let candidate = sql::Candidate {
        base: p.adopted,
        members: vec![sql::Member {
            claim: sql::Claim {
                task: 1,
                expected: 0,
                token: item.claim.operation,
            },
            reply: sql::Reply::Miss(-(n as i64)),
            offset,
            delta: Box::default(),
        }]
        .into(),
    };
    let ticket = apply_command(p, Action::Write(vec![item.request.key], candidate));
    assert_eq!(
        p.read(Query::Outcome(ticket)),
        Ok(Answer::Applied(Ok(p.head())))
    );
}

#[test]
fn journal_retains_57600_outcomes_then_limits_new_work_before_sql() {
    use std::time::Instant;
    const COUNT: u64 = 57_600;
    let mut limits = lim(70_000);
    limits.max_retained_bytes = 5 * 1024 * 1024;
    limits.max_cancellations = 1024.try_into().unwrap();
    let s = Seed::new(
        authority(),
        BTreeMap::from([(id(90), 1), (id(91), 2)]),
        limits,
        16,
    )
    .unwrap();
    let g = s.group();
    let mut p = Projection::open(s.clone()).unwrap();
    let first = write(1, 1, 0);
    let data = p.prepare(id(1), 1, p.head(), &[first]).unwrap();
    let ticket = Ticket::new(1, &data);
    p.apply(g, &entry(1, data)).unwrap();
    let first_reply = p.read(lookup(first)).unwrap();
    let first_head = p.head();
    let started = Instant::now();
    let mut prefix = Vec::new();
    for i in 2..=COUNT {
        p.reserve_write(1, 0).unwrap();
        recorded_miss(&mut p, i);
        if i == 511 {
            let early = p.snapshot(g, i).unwrap();
            prefix = early[152..152 + i as usize * 116].to_vec();
        }
    }
    let ingest = started.elapsed();
    assert_eq!(p.head().cut, COUNT);
    assert_eq!(p.ledger.retention().materialized_cut, COUNT);
    assert_eq!(p.outcomes.len(), COUNT as usize);
    assert_eq!(p.history.as_ref().unwrap().len(), COUNT as usize * 116);
    let start = Instant::now();
    let image = p.snapshot(g, COUNT).unwrap();
    let snapshot = start.elapsed();
    let native = p.local.borrow().owner.snapshot().unwrap();
    assert_eq!(image.len(), 152 + native.len() + COUNT as usize * 116);
    assert!(image.ends_with(&native));
    assert_eq!(prefix.len(), 511 * 116);
    assert_eq!(prefix, &image[152..152 + prefix.len()]);
    assert!(image.len() <= ahadb_snapshot::MAX_BYTES);
    let before = p.head();
    let start = Instant::now();
    let hash = ahadb_checkpoint::image_digest(&image);
    let hash_elapsed = start.elapsed();
    let mut cold = Projection::open(s).unwrap();
    let start = Instant::now();
    cold.restore(g, COUNT, &image).unwrap();
    let recovery = start.elapsed();
    assert_eq!(before, cold.head());
    assert_eq!(cold.ledger.retention(), p.ledger.retention());
    assert_eq!(cold.local.borrow().owner.snapshot().unwrap(), native);
    assert_eq!(
        cold.events.snapshot().unwrap(),
        p.events.snapshot().unwrap()
    );
    assert_eq!(cold.outcomes, p.outcomes);
    let start = Instant::now();
    let again = cold.snapshot(g, COUNT).unwrap();
    let resnapshot = start.elapsed();
    assert_eq!(again, image);
    assert_eq!(ahadb_checkpoint::image_digest(&again), hash);
    assert_eq!(cold.read(lookup(first)), Ok(first_reply));
    assert_eq!(
        cold.read(Query::Outcome(ticket)),
        Ok(Answer::Applied(Ok(first_head)))
    );
    for i in 2..=COUNT {
        let w = write(i.into(), 1, 0);
        assert_eq!(
            cold.read(lookup(w)),
            Ok(Answer::Committed(Receipt {
                cut: i,
                ordinal: 0,
                result: sql::Reply::Miss(-(i as i64)).bytes().into()
            }))
        );
        assert_eq!(
            cold.read(Query::Resolve {
                scope: authority().scope,
                subject: id(90),
                claim: w.claim
            }),
            Ok(Answer::Operation(Resolution::Existing {
                cut: i,
                ordinal: 0
            }))
        );
    }
    println!(
        "codec_synthetic n={COUNT} native={} bytes={} ingest={ingest:?} capture={snapshot:?} sha={hash_elapsed:?} restore={recovery:?} recapture={resnapshot:?}",
        native.len(),
        image.len()
    );
    drop(p);
    drop(again);
    drop(image);

    // Exhaust the configured journal reserve. Duplicate operations still
    // resolve to the original request before a new private SQL attempt.
    let mut n = COUNT;
    while cold.reserve_write(1, 0).is_ok() {
        n += 1;
        assert!(n < 62_000);
        recorded_miss(&mut cold, n);
    }
    assert!(n > COUNT);
    assert!(matches!(
        cold.prepare(id(1), n + 1, cold.head(), &[first]),
        Err(Error::LookupRequired)
    ));
    let other = first.claim.bind(Key {
        request: id(1_000_000),
        ..first.request.key
    });
    assert!(matches!(
        cold.prepare(id(1), n + 1, cold.head(), &[other]),
        Err(Error::LookupRequired)
    ));
    let new = write(2_000_000, 1, 1);
    assert!(matches!(
        cold.prepare(id(1), n + 1, cold.head(), &[new]),
        Err(Error::Rejected(Reject::Capacity))
    ));
    assert!(cold.local.borrow().pinned.is_none());
    cold.reserve_control(0).unwrap();
    apply_command(&mut cold, Action::Cancel(id(90), new.request));
    assert_eq!(cold.read(lookup(new)), Ok(Answer::Cancelled));
    // A malformed producer trying to bypass the control admission limit
    // must stop the state machine before issuing any success for that slot.
    let control = Action::Change(Control::Activate).encode(cold.seed, cold.head());
    let mut controls = 0;
    while cold
        .apply(g, &entry(cold.applied + 1, control.clone()))
        .is_ok()
    {
        controls += 1;
        assert!(controls < 7000);
    }
    assert!(controls > 0);
    assert!(cold.reserve_control(0).is_err());
}

#[test]
fn legacy_certificate_reopens_byte_for_byte_and_preserves_its_suffix_encoding() {
    let s = seed();
    let g = s.group();
    let mut source = Projection::open(s.clone()).unwrap();
    source.history = None;
    let w = attached(1, 1, 0);
    let data = source
        .prepare_events(id(1), 1, source.head(), std::slice::from_ref(&w))
        .unwrap();
    source.apply(g, &entry(1, data)).unwrap();
    let receipt = source.read(event_lookup(&w)).unwrap();
    apply_command(&mut source, Action::Change(Control::Fence(id(2))));
    let first = source.snapshot(g, 2).unwrap();
    assert!(first.starts_with(b"AHATXS01"));
    let mut cold = Projection::open(s.clone()).unwrap();
    cold.restore(g, 2, &first).unwrap();
    assert_eq!(cold.snapshot(g, 2).unwrap(), first);
    apply_command(&mut cold, Action::Change(Control::Activate));
    let tail = write(2, 2, 0);
    let data = cold.prepare(id(2), 4, cold.head(), &[tail]).unwrap();
    cold.apply(g, &entry(4, data)).unwrap();
    let second = cold.snapshot(g, 4).unwrap();
    assert!(second.starts_with(b"AHATXS01"));
    let mut recovered = Projection::open(s).unwrap();
    recovered.restore(g, 4, &second).unwrap();
    assert_eq!(recovered.snapshot(g, 4).unwrap(), second);
    assert_eq!(recovered.read(event_lookup(&w)).unwrap(), receipt);
    assert_eq!(recovered.read(lookup(tail)), cold.read(lookup(tail)));
    assert!(recovered.requires_original(1));
    assert!(recovered.requires_original(2));
}

#[test]
fn journal_refuses_malformed_receipts_authorizations_boundaries_and_generation_totals() {
    let s = seed();
    let g = s.group();
    let mut p = Projection::open(s.clone()).unwrap();
    p.apply(g, &entry(1, vec![])).unwrap();
    let event = attached(1, 1, 0);
    let miss = attached(2, 2, 99);
    let data = p
        .prepare_events(id(1), 2, p.head(), &[event.clone(), miss.clone()])
        .unwrap();
    p.apply(g, &entry(2, data)).unwrap();
    p.apply(g, &entry(3, vec![])).unwrap();
    apply_command(&mut p, Action::Cancel(id(90), write(3, 3, 0).request));
    apply_command(&mut p, Action::Change(Control::Revoke(id(91))));
    apply_command(&mut p, Action::Change(Control::Fence(id(2))));
    apply_command(&mut p, Action::Change(Control::Activate));
    apply_command(&mut p, Action::Cancel(id(90), event.request()));
    p.apply(g, &entry(9, vec![])).unwrap();
    let n = p.applied;
    let image = p.snapshot(g, n).unwrap();
    assert!(image.starts_with(b"AHATXS02"));
    let raw_len = u32::from_be_bytes(image[80..84].try_into().unwrap()) as usize;
    let roots = 84;
    let native = image.len() - raw_len;
    let entries = roots + 68;
    let first = entries + 1 + 8 + 32 + 32;
    let second = first + 51 + 4 + event.change_bytes().len();
    let cancel = second + 51 + 32;
    let revoke = cancel + 1 + 8 + 32 + 2 + 16 + 32;
    let fence = revoke + 35;
    let activate = fence + 34;
    let rejected = activate + 33;
    assert_eq!(native, rejected + 33);
    assert_eq!(
        [
            image[entries],
            image[cancel],
            image[revoke],
            image[fence],
            image[activate],
            image[rejected]
        ],
        [128 + 18, 128 + 33, 34, 35, 36, 64 + 7]
    );
    let mut cold = Projection::open(s.clone()).unwrap();
    let mut refuse = |bytes: &[u8]| {
        assert!(
            cold.restore(g, n, bytes).is_err(),
            "accepted malformed journal len={}",
            bytes.len()
        );
        assert_eq!(cold.applied, 0);
        assert_eq!(cold.head(), cold.genesis);
        assert_eq!(cold.history.as_ref().unwrap().len(), 0);
        assert_eq!(cold.local.borrow().owner.rows().unwrap()[0].version, 0);
    };
    refuse(&image[..80]);
    refuse(&image[..84]);
    for end in [
        roots,
        roots + 32,
        roots + 64,
        entries,
        entries + 1,
        entries + 9,
        entries + 41,
        first,
        first + 2,
        first + 18,
        first + 34,
        first + 36,
        first + 40,
        first + 42,
        first + 43,
        first + 51,
        first + 55,
        second + 51,
        cancel + 41,
        cancel + 59,
        revoke + 33,
        fence + 33,
        rejected + 32,
    ] {
        let mut truncated = image[..end].to_vec();
        truncated.extend_from_slice(&image[native..]);
        refuse(&truncated);
    }
    let mut extra = image.clone();
    extra.push(1);
    refuse(&extra);
    let mut huge = image[..entries].to_vec();
    huge.resize(
        entries + ahadb_snapshot::MAX_BYTES - 152 - sql::MAX_IMAGE_BYTES + 1,
        0,
    );
    huge.extend_from_slice(&image[native..]);
    refuse(&huge);
    for (at, range) in [
        (native, vec![0]),
        (roots, vec![image[roots] ^ 1]),
        (roots + 32, vec![image[roots + 32] ^ 1]),
        (entries + 1, vec![0; 8]), // zero-length noncanonical gap
        (entries + 1, vec![255; 8]),
        (first, vec![255; 2]),
        (first + 34, vec![0; 2]),
        (first + 36, vec![255; 4]),
        (first + 40, vec![255; 2]), // over-wide frame, also accounting for headers
        (first + 41, vec![image[first + 41] ^ 1]),
        (first + 42, vec![2]),
        (first + 43, vec![image[first + 43] ^ 1]),
        (first + 55, vec![0]),
        (second + 34, vec![0, 1]),  // duplicate task even for a Miss
        (cancel + 1, vec![255; 8]), // gap arithmetic would wrap
        (cancel + 9, vec![image[cancel + 9] ^ 1]),
        (cancel + 43, 1u128.to_be_bytes().to_vec()), // conflict with committed request
        (fence + 33, vec![4]),
        (activate, vec![63]),
        (rejected, vec![127]),
    ] {
        let mut broken = image.clone();
        broken[at..at + range.len()].copy_from_slice(&range);
        refuse(&broken);
    }
    let mut no_roster = Projection::open(s.clone()).unwrap();
    no_roster.history = None;
    assert!(no_roster.restore(g, n, &image).is_err());
    let mut wrong = Projection::open(s.clone()).unwrap();
    wrong.genesis.cut = 1;
    assert!(wrong.restore(g, n, &image).is_err());

    // Nonces and historical tickets have no second copy. Authentication
    // must bind the exact image before the private decoder can see it.
    let mut forged = image.clone();
    forged[second + 43] ^= 1;
    let mut replay = s.clone().project(s.digest()).unwrap();
    replay
        .expect_snapshot(n, ahadb_checkpoint::image_digest(&image))
        .unwrap();
    assert!(replay.restore(g, n, &forged).is_err());
    assert!(replay.snapshot(g, n).is_err());
    cold.restore(g, n, &image).unwrap();
    assert_eq!(cold.snapshot(g, n).unwrap(), image);
    assert_eq!(
        cold.events.snapshot().unwrap(),
        p.events.snapshot().unwrap()
    );
    assert_eq!(
        cold.ledger.snapshot().unwrap(),
        p.ledger.snapshot().unwrap()
    );
    assert_eq!(cold.outcomes, p.outcomes);
    let next = write(7, 5, 0);
    let bytes = cold.prepare(id(2), n + 1, cold.head(), &[next]).unwrap();
    cold.apply(g, &entry(n + 1, bytes)).unwrap();
    let mut replay = Projection::open(s).unwrap();
    replay
        .restore(g, n + 1, &cold.snapshot(g, n + 1).unwrap())
        .unwrap();
    assert_eq!(replay.read(lookup(next)), cold.read(lookup(next)));
    let _ = cold
        .prepare(id(2), n + 2, cold.head(), &[write(8, 6, 0)])
        .unwrap();
    cold.local.get_mut().pinned = None;
    assert!(cold.image(g, n + 1).is_err());
}

#[test]
fn empty_term_runs_keep_absolute_tickets_and_maximum_groups_keep_ordinals() {
    let s = seed();
    let g = s.group();
    let mut p = Projection::open(s.clone()).unwrap();
    for i in 1..=1024 {
        p.apply(g, &entry(i, vec![])).unwrap();
    }
    let empty = p.snapshot(g, 1024).unwrap();
    assert_eq!(
        empty.len(),
        152 + p.local.borrow().owner.snapshot().unwrap().len()
    );
    let mut q = Projection::open(s.clone()).unwrap();
    q.restore(g, 1024, &empty).unwrap();
    let members: Vec<_> = (1..=16u16).map(|i| write(i.into(), i, 1)).collect();
    let data = q.prepare(id(1), 1025, q.head(), &members).unwrap();
    let ticket = Ticket::new(1025, &data);
    q.apply(g, &entry(1025, data)).unwrap();
    let image = q.snapshot(g, 1025).unwrap();
    assert_eq!(image.len(), empty.len() + 65 + 8 + 16 * 51);
    let mut restored = Projection::open(s).unwrap();
    restored.restore(g, 1025, &image).unwrap();
    assert_eq!(restored.snapshot(g, 1025).unwrap(), image);
    assert_eq!(
        restored.read(Query::Outcome(ticket)),
        Ok(Answer::Applied(Ok(q.head())))
    );
    assert_eq!(
        restored.read(Query::Outcome(Ticket::new(1012, &[]))),
        Ok(Answer::Superseded)
    );
    for (i, w) in members.into_iter().enumerate() {
        let original = q.read(lookup(w));
        assert!(
            matches!(&original,Ok(Answer::Committed(r)) if r.ordinal==i as u32 && r.cut==1 && r.result[0]==0)
        );
        assert_eq!(restored.read(lookup(w)), original);
    }
}

#[test]
fn installation_policy_is_part_of_the_replica_identity() {
    let common = seed();
    let digest = common.digest();
    let bound = common.clone().with_policy([7; 32]);
    assert_ne!(digest, bound.digest());
    assert_eq!(bound.digest(), common.clone().with_policy([7; 32]).digest());
    assert_ne!(bound.digest(), common.clone().with_policy([8; 32]).digest());
    assert_ne!(bound.digest(), bound.clone().with_policy([7; 32]).digest());
    assert_eq!(bound.group(), common.group());
    assert_eq!(bound.baseline().image, common.baseline().image);
}

#[test]
fn detached_replay_and_live_projection_issue_identical_cut() {
    let s = seed();
    let mut c = Cluster::new(s.clone());
    let head = c.view(1).0;
    let out = c.node(1).write(head, &[write(8, 1, 0)]).unwrap();
    c.commit(out);
    let voter = c.node(1);
    let live = voter.prove().unwrap();
    let mut detached = s.clone().project(s.digest()).unwrap();
    let cut = live.statement().index;
    let prepared = voter.segment(cut).unwrap().replay(&mut detached).unwrap();
    assert_eq!(voter.stage(prepared).unwrap(), live);
}

#[test]
fn evidence_tracks_only_committed_data_cuts_including_an_all_miss_event_after_restart() {
    let s = seed();
    let g = s.group();
    let mut p = Projection::open(s.clone()).unwrap();
    let plain = write(1, 1, 0);
    let event = attached(2, 2, 12);
    let next = write(3, 3, 0);
    assert_eq!(event.batch_bytes(), event.bytes().len() - 22 + 91);
    assert_eq!(
        EventWrite::BATCH_BYTES,
        raft::MAX_COMMAND - sql::MAX_BATCH_BYTES - 114
    );
    assert_eq!(EventWrite::MAX_BYTES, 8214);
    let command = p.prepare(id(1), 1, p.head(), &[plain]).unwrap();
    p.apply(g, &entry(1, command)).unwrap();
    p.apply(g, &entry(2, vec![])).unwrap();
    apply_command(&mut p, Action::Cancel(id(90), write(4, 4, 0).request));
    apply_command(&mut p, Action::Cancel(id(90), plain.request));
    let command = p
        .prepare_events(id(1), 5, p.head(), std::slice::from_ref(&event))
        .unwrap();
    p.apply(g, &entry(5, command)).unwrap();
    let command = p.prepare(id(1), 6, p.head(), &[next]).unwrap();
    p.apply(g, &entry(6, command)).unwrap();
    let image = p.snapshot(g, 6).unwrap();
    assert!(image.starts_with(b"AHATXS02"));
    let mut restored = Projection::open(s).unwrap();
    restored.restore(g, 6, &image).unwrap();
    assert_eq!(restored.snapshot(g, 6).unwrap(), image);
    for state in [&p, &restored] {
        assert_eq!(state.head().cut, 3);
        assert!(state.requires_original(0));
        assert!(!state.requires_original(1));
        assert!(state.requires_original(2));
        assert!(!state.requires_original(3));
        assert!(state.requires_original(u64::MAX));
        assert!(
            matches!(state.read(event_lookup(&event)), Ok(Answer::Committed(r)) if r.cut == 2 && r.result[0] == 0)
        );
        assert_eq!(
            state.read_events(EventQuery::Row {
                access: access(state.head()),
                task: 2
            }),
            Ok(EventAnswer::Row(None))
        );
    }
}

#[test]
fn pending_write_targets_only_narrow_an_unknown_under_the_same_barrier() {
    let mut c = Cluster::new(seed());
    let base = c.view(1).0;
    let original = write(1, 1, 0);
    let out = c.node(1).write(base, &[original]).unwrap();
    c.commit(out);
    let head = c.view(1).0;
    let cancelled = write(2, 1, 1);
    let out = c
        .node(1)
        .cancel(head.authority, id(90), cancelled.request)
        .unwrap();
    c.commit(out);
    let head = c.view(1).0;
    let bound = attached(3, 1, 1);
    let out = c
        .node(1)
        .write_events(head, std::slice::from_ref(&bound))
        .unwrap();
    c.commit(out);
    let head = c.view(1).0;
    let query = |request: Request, attempted| ReceiptCheck {
        lookup: Lookup {
            scope: head.authority.scope,
            subject: id(90),
            request,
        },
        attempted,
    };
    let plain = Some(WriteTarget {
        task: 1,
        project: None,
    });
    let target = |project| {
        Some(WriteTarget {
            task: 1,
            project: Some(id(project)),
        })
    };
    let future = write(4, 1, 2).request;
    let known = c.check(1, lookup(original));
    let event = c.check(1, event_lookup(&bound));
    assert!(matches!(known, Ok(Answer::Committed(_))) && matches!(event, Ok(Answer::Committed(_))));
    let mut checks = [
        query(original.request, plain),
        query(cancelled.request, plain),
        query(bound.request(), target(200)),
        query(write(3, 1, 2).request, plain),
        query(future, plain),
        query(future, None),
        query(attached(5, 1, 2).request(), target(200)),
        query(future, target(201)),
        query(
            write(6, 2, 0).request,
            Some(WriteTarget {
                task: 2,
                project: None,
            }),
        ),
    ];
    assert!(matches!(c.node(1).read_attempts(&[]), Err(Error::Invalid)));
    assert!(matches!(
        c.node(1).read_attempts(&[checks[0]; 17]),
        Err(Error::Invalid)
    ));
    let issued = checks;
    let output = c.node(1).read_attempts(&checks).unwrap();
    assert!(output.receipts.is_none());
    checks[4].attempted = None;
    checks[5].attempted = plain;
    let receipts = c.batch_result(output).unwrap();
    assert!(receipts.active);
    assert_eq!(receipts.head, head);
    let answers = [
        known,
        Ok(Answer::Cancelled),
        event,
        Err(Reject::IdentityMismatch),
        Err(Reject::Denied),
        Ok(Answer::Unknown),
        Ok(Answer::Unknown),
        Err(Reject::Denied),
        Ok(Answer::Unknown),
    ];
    assert_eq!(receipts.decisions.len(), answers.len());
    for (i, decision) in receipts.decisions.iter().enumerate() {
        assert_eq!(decision.lookup, issued[i].lookup);
        assert_eq!(decision.result, answers[i]);
        assert_eq!(decision.requires_original, i == 2);
    }
    let next = c.node(1).read_attempts(&checks[4..6]).unwrap();
    let again = c.batch_result(next).unwrap();
    assert_ne!(receipts.read, again.read);
    assert_eq!(again.decisions[0].result, Ok(Answer::Unknown));
    assert_eq!(again.decisions[1].result, Err(Reject::Denied));
    assert_eq!(c.view(1).0, head);
    let stop = c.node(1).control(head, Control::Freeze(id(901))).unwrap();
    c.commit(stop);
    let out = c.node(1).read_attempts(&issued).unwrap();
    let after = c.batch_result(out).unwrap();
    assert_eq!(after.decisions.len(), answers.len());
    for (item, expected) in after.decisions.iter().zip(&answers) {
        let next = match expected {
            Ok(Answer::Unknown) => Ok(Answer::FrozenAbsent),
            _ => expected.clone(),
        };
        assert_eq!(item.result, next);
    }
}

#[test]
fn freeze_requires_quorum_and_keeps_the_data_head_and_every_terminal() {
    let mut c = Cluster::new(seed());
    let start = c.view(1).0;
    let w = write(1, 1, 0);
    let out = c.node(1).write(start, &[w]).unwrap();
    c.commit(out);
    let h = c.view(1).0;
    let first = c.check(1, lookup(w)).unwrap();
    let original = write(2, 2, 0);
    let out = c
        .node(1)
        .cancel(h.authority, id(90), original.request)
        .unwrap();
    c.commit(out);
    let query = Query::FreezeStatus;
    assert_eq!(
        c.check(1, query),
        Ok(Answer::FreezeStatus {
            head: h,
            frozen: None
        })
    );
    let change = Control::Freeze(id(232));
    // A caller whose read raced a completed batch must obtain a new head.
    let out = c.node(1).control(start, change).unwrap();
    let stale = c.commit(out);
    assert_eq!(
        c.check(1, Query::Outcome(stale)),
        Ok(Answer::Applied(Err(Reject::Fenced)))
    );
    let out = c.node(1).control(h, change).unwrap();
    assert!(out.answer.is_none());
    assert!(c.node(1).status().unwrap().applied < out.admission.unwrap().index);
    let stop = c.commit(out);
    let expected = Answer::FreezeStatus {
        head: h,
        frozen: Some(Freeze {
            id: id(232),
            index: stop.index,
        }),
    };
    assert_eq!(c.check(1, Query::Outcome(stop)), Ok(Answer::Applied(Ok(h))));
    assert_eq!(c.check(1, query), Ok(expected.clone()));
    assert_eq!(c.check(1, lookup(w)), Ok(first));
    assert_eq!(c.check(1, lookup(original)), Ok(Answer::Cancelled));
    let empty = write(3, 3, 0);
    let before = c.node(1).status().unwrap().progress;
    let n = c.node(1);
    for result in [
        n.write(h, &[empty]),
        n.write_events(h, &[attached(4, 4, 0)]),
        n.cancel(h.authority, id(90), empty.request),
        n.control(h, change),
        n.control(h, Control::Freeze(id(233))),
    ] {
        assert!(matches!(result, Err(Error::Rejected(Reject::Fenced))));
    }
    assert_eq!(c.node(1).status().unwrap().progress, before);
    assert_eq!(c.check(1, lookup(empty)), Ok(Answer::Unknown));
    assert_eq!(c.check(1, query), Ok(expected));
    let unconfirmed = c.node(1).read(query).unwrap();
    assert!(unconfirmed.answer.is_none() && unconfirmed.read.is_some());
}

#[test]
fn freeze_also_rejects_commands_encoded_before_it_with_an_unchanged_basis() {
    let s = seed();
    let mut sealed = Projection::open(s.clone()).unwrap();
    let h = sealed.head();
    let item = write(2, 2, 0);
    let event = attached(3, 3, 0);
    let old = [
        Projection::open(s.clone())
            .unwrap()
            .prepare(id(1), 1, h, &[item])
            .unwrap(),
        Projection::open(s.clone())
            .unwrap()
            .prepare_events(id(1), 1, h, std::slice::from_ref(&event))
            .unwrap(),
        Action::Cancel(id(90), item.request).encode(s.digest(), h),
        Action::Change(Control::Freeze(id(4))).encode(s.digest(), h),
        Action::Change(Control::Freeze(id(5))).encode(s.digest(), h),
    ];
    let stop = apply_command(&mut sealed, Action::Change(Control::Freeze(id(4))));
    for data in old {
        let at = sealed.applied + 1;
        let t = Ticket::new(at, &data);
        sealed.apply(s.group(), &entry(at, data)).unwrap();
        assert_eq!(
            sealed.read(Query::Outcome(t)),
            Ok(Answer::Applied(Err(Reject::Fenced)))
        );
    }
    assert_eq!(sealed.read(lookup(item)), Ok(Answer::Unknown));
    assert_eq!(sealed.read(event_lookup(&event)), Ok(Answer::Unknown));
    assert_eq!(
        sealed.read(Query::FreezeStatus),
        Ok(Answer::FreezeStatus {
            head: h,
            frozen: Some(Freeze {
                id: id(4),
                index: stop.index
            })
        })
    );
    let image = sealed.snapshot(s.group(), sealed.applied).unwrap();
    let mut copy = Projection::open(s.clone()).unwrap();
    copy.restore(s.group(), sealed.applied, &image).unwrap();
    assert_eq!(copy.snapshot(s.group(), sealed.applied).unwrap(), image);
}

#[test]
fn freeze_survives_both_encodings_with_controls_while_bad_markers_fail_atomically() {
    let s = seed();
    let g = s.group();
    for legacy in [false, true] {
        let mut p = Projection::open(s.clone()).unwrap();
        if legacy {
            p.history = None;
        }
        let w = write(1, 1, 0);
        let command = p.prepare(id(1), 1, p.head(), &[w]).unwrap();
        p.apply(g, &entry(1, command)).unwrap();
        let previous = p.read(lookup(w));
        let stamp = write(2, 2, 0);
        apply_command(&mut p, Action::Cancel(id(90), stamp.request));
        let stop = apply_command(&mut p, Action::Change(Control::Freeze(Id::MAX)));
        let head = p.head();
        for change in [
            Control::Fence(id(2)),
            Control::Activate,
            Control::Revoke(id(91)),
        ] {
            let t = apply_command(&mut p, Action::Change(change));
            assert_eq!(p.read(Query::Outcome(t)), Ok(Answer::Applied(Ok(p.head()))));
        }
        let n = p.applied;
        let image = p.snapshot(g, n).unwrap();
        let format = if legacy { b"AHATXS04" } else { b"AHATXS03" };
        assert_eq!(&image[..8], format);
        let mut copy = Projection::open(s.clone()).unwrap();
        let at = image
            .windows(32)
            .position(|value| value == stop.digest)
            .unwrap();
        let start = at + 32 + usize::from(legacy);
        // A torn freeze ID, a zero ID and a valid but substituted identity must fail.
        for offset in 0..16 {
            assert!(copy.restore(g, n, &image[..start + offset]).is_err());
        }
        for value in [0, 22] {
            let mut bad = image.clone();
            bad[start..start + 16].copy_from_slice(&u128::to_be_bytes(value));
            assert!(copy.restore(g, n, &bad).is_err());
        }
        let mut old = image.clone();
        old[..8].copy_from_slice(if legacy { b"AHATXS01" } else { b"AHATXS02" });
        assert!(copy.restore(g, n, &old).is_err());
        let mut bad = image.clone();
        bad[at] ^= 1;
        assert!(copy.restore(g, n, &bad).is_err());
        assert_eq!(copy.applied, 0);
        assert_eq!(copy.frozen, None);
        copy.restore(g, n, &image).unwrap();
        assert_eq!(copy.snapshot(g, n).unwrap(), image);
        assert_eq!(
            copy.read(Query::Outcome(stop)),
            Ok(Answer::Applied(Ok(head)))
        );
        assert_eq!(
            copy.read(Query::FreezeStatus),
            Ok(Answer::FreezeStatus {
                head: p.head(),
                frozen: Some(Freeze {
                    id: Id::MAX,
                    index: stop.index
                })
            })
        );
        assert_eq!(copy.head().root, head.root);
        assert_eq!(copy.head().cut, head.cut);
        assert_eq!(copy.read(lookup(w)), previous);
        assert_eq!(copy.read(lookup(stamp)), Ok(Answer::Cancelled));
        assert_eq!(
            copy.ledger.authorize(copy.head(), id(91)),
            Err(Reject::Denied)
        );
        assert!(matches!(
            copy.prepare(id(2), n + 1, copy.head(), &[write(4, 4, 0)]),
            Err(Error::Rejected(Reject::Fenced))
        ));
    }
}

#[test]
fn freeze_recovery_rejects_successful_data_or_cancellation_after_the_stop() {
    let s = seed();
    let g = s.group();
    for legacy in [false, true] {
        for variant in 0..3 {
            let mut p = Projection::open(s.clone()).unwrap();
            if legacy {
                p.history = None;
            }
            apply_command(&mut p, Action::Change(Control::Freeze(id(66))));
            // Disable the fence only while constructing a contradictory
            // image in this test. All child digests must remain valid.
            let original = p.frozen.take();
            let w = write(1, 1, 0);
            match variant {
                0 => {
                    let command = p.prepare(id(1), 2, p.head(), &[w]).unwrap();
                    p.apply(g, &entry(2, command)).unwrap();
                }
                1 => {
                    apply_command(&mut p, Action::Cancel(id(90), w.request));
                }
                _ => {
                    apply_command(&mut p, Action::Change(Control::Freeze(id(66))));
                }
            }
            p.frozen = original;
            let mut image = p.snapshot(g, 2).unwrap();
            if legacy && variant == 2 {
                let first = section_offsets(&image).3 + 4;
                assert_eq!(image[first + 40], 128);
                let second = first + 57;
                image.truncate(second + 40);
                image.push(128);
                image.extend(66u128.to_be_bytes());
            }
            let mut dst = Projection::open(s.clone()).unwrap();
            assert!(dst.restore(g, 2, &image).is_err());
            assert_eq!(dst.applied, 0);
            assert_eq!(dst.frozen, None);
        }
    }
}
