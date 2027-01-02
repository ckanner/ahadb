#![cfg(test)]
use super::*;
use ahadb_catalog::{
    Budget, Capacity, Catalog, Credential, Fact, Limits as BudgetLimits, Plan as Quota, Rights,
    Transition,
};
use ahadb_dispatch::Router;
use ahadb_gateway::{Action, Backend, Command, Outcome, Target};
use ahadb_transaction::{Claim, Decision, Key, Limits, Progress, Scope};
use std::{
    collections::{BTreeMap, VecDeque},
    num::{NonZeroU16, NonZeroU64},
    time::Duration,
};
use tempfile::{TempDir, tempdir};
use tokio::{
    task::JoinHandle,
    time::{Instant, timeout},
};

type Service = Router<fn(&str) -> Option<Credential>>;
type Reply = std::result::Result<Box<[u8]>, Outcome>;
fn id(n: u128) -> Id {
    n.try_into().unwrap()
}
fn width() -> NonZeroU8 {
    16.try_into().unwrap()
}
fn n(v: u16) -> NonZeroU16 {
    v.try_into().unwrap()
}
fn authority() -> Authority {
    Authority {
        scope: Scope {
            deployment: id(1),
            tenant: id(2),
            database: id(3),
            branch: id(4),
            incarnation: id(5),
            generation: id(6),
        },
        group: id(7),
        group_incarnation: id(8),
        owner: id(1),
        owner_epoch: 1,
        placement_epoch: 1,
        policy_epoch: 1,
        acl_version: 1,
        schema_version: 1,
    }
}
fn token(_: &str) -> Option<Credential> {
    Some(Credential {
        scope: authority().scope,
        subject: id(9),
        policy_epoch: 1,
        acl_version: 1,
        request_epoch: NonZeroU64::MIN,
        expires_at: Instant::now() + Duration::from_secs(120),
    })
}
fn group() -> Group {
    Group {
        group: id(7),
        group_incarnation: id(8),
    }
}
fn head() -> Head {
    Head {
        authority: authority(),
        cut: 0,
        root: [24; 32],
    }
}
fn ready(term: u64) -> Status {
    Status {
        ready: true,
        leader: true,
        applied: 1,
        progress: Progress {
            term,
            last_index: 1,
            ..Progress::default()
        },
    }
}
fn barrier(n: u64) -> ReadId {
    ReadId {
        term: 1,
        boot: id(7),
        sequence: n,
    }
}
fn installed() -> (Arc<Catalog>, Arc<Service>, Inbox) {
    let cap = Capacity {
        node: n(32),
        tenant: n(32),
        database: n(32),
    };
    let budget = Budget {
        running: cap,
        outstanding: cap,
    };
    let cat = Catalog::new(
        id(1),
        0,
        BudgetLimits {
            tenants: n(1),
            write: budget,
            query: budget,
            resolution: budget,
        },
    )
    .unwrap();
    let mut a = authority();
    a.acl_version = 0;
    let change = |transition| Fact::Changed {
        expected: a,
        transition,
    };
    let operation = id(11);
    for (index, fact) in [
        Fact::Tenant {
            tenant: id(2),
            policy: NonZeroU64::MIN,
            plan: Quota {
                weight: NonZeroU8::MIN,
                scopes: n(1),
                subjects_per_scope: n(1),
            },
        },
        Fact::Reserved {
            authority: a,
            operation,
        },
        change(Transition::CreatedInactive(operation)),
        change(Transition::Activated(operation)),
        change(Transition::Granted {
            subject: id(9),
            window: NonZeroU64::MIN,
            rights: Rights {
                write: true,
                lookup: true,
                cancel: true,
                query: true,
            },
        }),
    ]
    .into_iter()
    .enumerate()
    {
        cat.observe(((index + 1) as u64).try_into().unwrap(), fact)
            .unwrap();
    }
    let mut router =
        Service::new(cat.clone(), token).with_projects(|route, subject, project, _| {
            route.scope == authority().scope && subject == id(9) && project == id(200)
        });
    let inbox = router
        .register(group(), a.scope, n(16), n(16), n(16))
        .unwrap();
    (cat, Arc::new(router), inbox)
}
fn claim(task: u16) -> Claim {
    Claim {
        task,
        expected: 0,
        operation: id(u128::from(task) * 909),
    }
}
fn key(task: u16) -> Key {
    Key {
        subject: id(9),
        epoch: 1,
        request: id(u128::from(task)),
    }
}
fn lookup(task: u16) -> Lookup {
    Lookup {
        subject: id(9),
        scope: authority().scope,
        request: claim(task).bind(key(task)).request,
    }
}
async fn enqueue(
    service: &Arc<Service>,
    wake: Arc<Notify>,
    action: Action,
    task: u16,
) -> JoinHandle<Reply> {
    let body: Box<[u8]> = if action == Action::Transaction {
        claim(task).bytes().into()
    } else {
        Box::new([])
    };
    submit(service, wake, action, lookup(task).request, body).await
}

async fn submit(
    service: &Arc<Service>,
    wake: Arc<Notify>,
    action: Action,
    request: ahadb_transaction::Request,
    body: Box<[u8]>,
) -> JoinHandle<Reply> {
    // A notification is a wake-up, not a permit. Only the consumer pops work.
    let scope = authority().scope;
    let target = Target {
        database: scope.database,
        branch: scope.branch,
        incarnation: scope.incarnation,
        generation: scope.generation,
    };
    let deadline = Instant::now() + Duration::from_secs(30);
    let proof = service
        .authorize("valid", target, action, deadline)
        .await
        .unwrap()
        .proof;
    let cmd = Command {
        scope,
        action,
        request,
        deadline,
        body,
    };
    let router = service.clone();
    let job = tokio::spawn(async move { router.dispatch(cmd, proof).await });
    timeout(Duration::from_secs(2), wake.notified())
        .await
        .expect("not enqueued");
    job
}
fn seed() -> Seed {
    Seed::new(
        authority(),
        BTreeMap::from([(id(9), 1)]),
        Limits {
            max_members: 16.try_into().unwrap(),
            max_entries: 64.try_into().unwrap(),
            max_cancellations: 32.try_into().unwrap(),
            max_batch_bytes: 128 * 1024,
            max_retained_bytes: 1024 * 1024,
        },
        16,
    )
    .unwrap()
}
fn installation(node: u64, seed: Seed) -> Installation {
    let who = id(node.into());
    Installation {
        identity: Identity {
            node: who,
            deployment: id(1),
            volume_incarnation: id(40 + u128::from(node)),
        },
        boot: who,
        expected: seed.digest(),
        seed,
        open: Open::Create,
        ownership: Ownership::Election,
        width: width(),
    }
}
#[test]
fn only_rejoin_installations_can_handle_catchup_and_a_failed_turn_fences_the_replica() {
    let root = tempdir().unwrap();
    let s = seed();
    let roster = [1, 2, 3].map(|i| installation(i, s.clone()).identity);
    let mut plain = Replica::open(
        &root.path().join("old"),
        installation(3, s.clone()),
        installed().2,
    )
    .unwrap();
    assert!(!plain.rejoining());
    assert!(plain.offer_snapshot(0).is_err());
    let mut replica = Replica::open_rotating(
        &root.path().join("live"),
        installation(3, s.clone()),
        installed().2,
        Workspace::local(root.path().join("witness"), roster).with_rejoin(),
    )
    .unwrap();
    assert!(replica.rejoining());
    assert!(replica.offer_snapshot(0).unwrap().is_none());
    let request = ahadb_consensus::Request {
        group: s.group(),
        target: 2,
        boot: id(3),
        sequence: 1,
        term: 1,
        index: 1,
    };
    replica.report_snapshot(request, None).unwrap();
    let mut invalid = request;
    invalid.group.group = id(884);
    assert!(replica.report_snapshot(invalid, None).is_err());
    assert!(replica.status().is_err());
    assert!(replica.offer_snapshot(0).is_err());
}

struct Cluster {
    peers: BTreeMap<u64, Replica>,
    catalogs: BTreeMap<u64, Arc<Catalog>>,
    clients: BTreeMap<u64, Arc<Service>>,
    _dir: TempDir,
    closed: u64,
    publish: bool,
}
impl Cluster {
    fn new() -> Self {
        Self::build(false)
    }
    fn build(rolling: bool) -> Self {
        let _dir = tempdir().unwrap();
        let mut peers = BTreeMap::new();
        let mut catalogs = BTreeMap::new();
        let mut clients = BTreeMap::new();
        let origin = seed();
        for who in 1..=3 {
            let (cat, router, queue) = installed();
            let path = _dir.path().join(who.to_string());
            let install = installation(who, origin.clone());
            let r = if rolling {
                let workspace = Workspace::local(
                    _dir.path().join(format!("ref-{who}")),
                    [1, 2, 3].map(|i| installation(i, origin.clone()).identity),
                );
                Replica::open_rotating(&path, install, queue, workspace).unwrap()
            } else {
                Replica::open(&path, install, queue).unwrap()
            };
            assert_eq!(r.group(), group());
            peers.insert(who, r);
            catalogs.insert(who, cat);
            clients.insert(who, router);
        }
        let mut group = Self {
            peers,
            catalogs,
            clients,
            _dir,
            closed: 0,
            publish: true,
        };
        group.run(1, Input::Campaign);
        assert!(group.peers[&1].status().unwrap().ready);
        group.poll(1);
        group
    }
    fn step(&mut self, n: u64, event: Input) -> Turn {
        let publish = self.publish;
        self.peers
            .get_mut(&n)
            .unwrap()
            .drive(event, &mut |_| publish)
            .unwrap()
    }
    fn run(&mut self, n: u64, event: Input) -> bool {
        let turn = self.step(n, event);
        let mut q = VecDeque::from(turn.packets);
        let mut turns = 0;
        while let Some(packet) = q.pop_front() {
            turns += 1;
            assert!(turns < 1024);
            let from = packet.packet.message.from;
            let to = packet.packet.message.to;
            if from == self.closed || to == self.closed {
                continue;
            }
            let next = self.step(
                to,
                Input::Receive {
                    from,
                    packet: Box::new(packet),
                },
            );
            q.extend(next.packets);
        }
        turn.again
    }
    fn poll(&mut self, n: u64) {
        for _ in 0..32 {
            if !self.run(n, Input::Poll) {
                return;
            }
        }
        panic!("non-quiescent foreground");
    }
    async fn enqueue(&self, n: u64, action: Action, task: u16) -> JoinHandle<Reply> {
        enqueue(&self.clients[&n], self.peers[&n].notifier(), action, task).await
    }
    fn switch(&mut self) {
        self.closed = 1;
        for _ in 0..70 {
            self.run(2, Input::Tick);
            self.run(3, Input::Tick);
            if self.peers[&2].status().unwrap().ready || self.peers[&3].status().unwrap().ready {
                return;
            }
        }
        panic!("election did not settle")
    }
    fn leader(&self) -> u64 {
        [2, 3]
            .into_iter()
            .find(|n| self.peers[n].status().unwrap().ready)
            .unwrap()
    }
}
fn observe_owner(cat: &Catalog, owner: Id) {
    let old = authority();
    let new = Authority {
        owner,
        owner_epoch: 2,
        ..old
    };
    cat.observe(
        6.try_into().unwrap(),
        Fact::Changed {
            expected: old,
            transition: Transition::Fenced(owner),
        },
    )
    .unwrap();
    cat.observe(
        7.try_into().unwrap(),
        Fact::Changed {
            expected: new,
            transition: Transition::Recovered,
        },
    )
    .unwrap();
}
#[tokio::test]
async fn every_completed_member_matches_the_single_approved_batch_and_original_receipt() {
    let mut c = Cluster::new();
    let mut replies = Vec::new();
    for task in 1..=16 {
        replies.push(c.enqueue(1, Action::Transaction, task).await);
    }
    let before = c.peers[&1].status().unwrap().applied;
    assert!(c.run(1, Input::Poll)); // commit and adoption, but no receipt read
    assert_eq!(c.peers[&1].status().unwrap().applied, before + 1);
    assert!(replies.iter().all(|r| !r.is_finished()));
    let mut bytes = Vec::new();
    c.poll(1);
    for (index, r) in replies.into_iter().enumerate() {
        let data = r.await.unwrap().unwrap();
        let prefix = format!(r#"{{"cut":"1","ordinal":{},"result":"01"#, index);
        assert!(data.starts_with(prefix.as_bytes()));
        bytes.push(data);
    }
    let second = c.enqueue(1, Action::Transaction, 7).await;
    c.poll(1);
    assert_eq!(second.await.unwrap().unwrap(), bytes[6]);
    let lookup = c.enqueue(1, Action::Lookup, 7).await;
    c.poll(1);
    assert_eq!(lookup.await.unwrap().unwrap(), bytes[6]);
    assert_eq!(c.peers[&1].status().unwrap().applied, before + 1);
    let cancel = c.enqueue(1, Action::Cancel, 7).await;
    c.poll(1);
    assert_eq!(cancel.await.unwrap().unwrap(), bytes[6]);
    let rejected = c.enqueue(2, Action::Lookup, 7).await;
    c.poll(2);
    assert_eq!(rejected.await.unwrap(), Err(Outcome::NotAdmitted));
    c.publish = false;
    let no_route = c.enqueue(1, Action::Lookup, 7).await;
    c.poll(1);
    assert_eq!(no_route.await.unwrap(), Err(Outcome::NotAdmitted));
}

#[tokio::test]
async fn minority_loses_its_waiters_then_the_new_owner_fences_recovers_and_activates() {
    let mut c = Cluster::new();
    let original = c.enqueue(1, Action::Transaction, 1).await;
    c.poll(1);
    let receipt = original.await.unwrap().unwrap();
    let cancelled = c.enqueue(1, Action::Cancel, 2).await;
    c.poll(1);
    assert_eq!(cancelled.await.unwrap(), Err(Outcome::Cancelled));
    let same = c.enqueue(1, Action::Transaction, 2).await;
    c.poll(1);
    assert_eq!(same.await.unwrap(), Err(Outcome::Cancelled));
    c.closed = 1;
    let read = c.enqueue(1, Action::Lookup, 1).await;
    assert!(c.run(1, Input::Poll));
    assert!(!c.run(1, Input::Poll));
    assert!(!read.is_finished());
    for _ in 0..40 {
        c.run(1, Input::Tick);
    }
    assert_eq!(read.await.unwrap(), Err(Outcome::Unknown));
    c.switch();
    let leader = c.leader();
    c.poll(leader);
    let (new, active) = c.peers[&leader].flow.round.verified.unwrap();
    assert!(active);
    assert_eq!(
        (new.authority.owner_epoch, new.authority.owner),
        (2, id(leader.into()))
    );
    let stale = c.enqueue(leader, Action::Lookup, 1).await;
    c.poll(leader);
    assert_eq!(stale.await.unwrap(), Err(Outcome::NotAdmitted));
    observe_owner(&c.catalogs[&leader], id(leader.into()));
    let result = c.enqueue(leader, Action::Lookup, 1).await;
    c.poll(leader);
    assert_eq!(result.await.unwrap().unwrap(), receipt);
    let result = c.enqueue(leader, Action::Lookup, 2).await;
    c.poll(leader);
    assert_eq!(result.await.unwrap(), Err(Outcome::Cancelled));
    let tail = c.enqueue(leader, Action::Transaction, 3).await;
    let other = if leader == 2 { 3 } else { 2 };
    let out = c.step(leader, Input::Poll); // do not forward this proposal
    assert!(out.packets.iter().any(|e| e.packet.message.to == other));
    assert!(!c.step(leader, Input::Poll).again);
    for _ in 0..40 {
        c.step(leader, Input::Tick);
    }
    assert_eq!(tail.await.unwrap(), Err(Outcome::Unknown));
}

#[tokio::test]
async fn a_failed_replica_drops_waiters_and_cannot_be_reused() {
    let mut c = Cluster::new();
    let pending = c.enqueue(1, Action::Lookup, 1).await;
    let out = c.step(1, Input::Poll);
    let mut packet = out.packets.into_iter().next().unwrap();
    packet.seed[2] ^= 1;
    let r = c.peers.get_mut(&1).unwrap();
    assert!(matches!(
        r.drive(
            Input::Receive {
                from: 2,
                packet: Box::new(packet)
            },
            &mut |_| true
        ),
        Err(Error::Inconsistent)
    ));
    assert_eq!(pending.await.unwrap(), Err(Outcome::Unknown));
    assert!(r.status().is_err());
    assert!(r.drive(Input::Tick, &mut |_| true).is_err());
    let (_, _, inbox) = installed();
    let mut install = installation(1, seed());
    install.expected[5] ^= 1;
    assert!(Replica::open(&c._dir.path().join("bad"), install, inbox).is_err());
}

fn output(answers: Option<Receipts>) -> Result<Output> {
    Ok(Output {
        receipts: answers,
        ..Output::default()
    })
}
fn view(
    read: ReadId,
) -> (
    ReadId,
    std::result::Result<Answer, ahadb_transaction::Reject>,
) {
    (
        read,
        Ok(Answer::View {
            head: head(),
            active: true,
        }),
    )
}
fn answers(nums: &[u16]) -> Receipts {
    Receipts {
        read: barrier(1),
        head: head(),
        active: true,
        decisions: nums
            .iter()
            .map(|i| Decision {
                lookup: lookup(*i),
                requires_original: false,
                result: Ok(Answer::Cancelled),
            })
            .collect(),
    }
}

#[test]
fn only_the_exact_pending_read_may_change_the_known_owner() {
    let mut f = Flow::new(id(1), Ownership::Election, width());
    let st = ready(1);
    let b = barrier(1);
    for out in [
        Output {
            read: Some(ReadId { term: 2, ..b }),
            ..Output::default()
        },
        Output {
            answer: Some(view(b)),
            ..Output::default()
        },
        Output {
            read: Some(b),
            answer: Some(view(barrier(2))),
            ..Output::default()
        },
        Output {
            read: Some(b),
            answer: Some((b, Ok(Answer::Unknown))),
            ..Output::default()
        },
        Output {
            read: Some(b),
            receipts: Some(answers(&[1])),
            ..Output::default()
        },
        Output {
            read: Some(b),
            receipts: Some(Receipts {
                read: barrier(2),
                ..answers(&[])
            }),
            ..Output::default()
        },
    ] {
        f.reset();
        assert!(matches!(
            f.finish(false, Ok(out), st),
            Err(Error::Inconsistent)
        ));
        assert!(f.round.verified.is_none());
    }
    f.reset();
    let start = || {
        Ok(Output {
            read: Some(b),
            ..Output::default()
        })
    };
    f.finish(false, start(), st).unwrap();
    assert!(f.finish(false, start(), st).is_err());
    assert!(f.finish(false, Err(Error::Invalid), st).is_err());
    let (_, _, mut inbox) = installed();
    for (owner, active, epoch, policy) in [
        (1, false, 1, Ownership::Pinned),
        (2, true, 1, Ownership::Pinned),
        (2, true, u64::MAX, Ownership::Election),
    ] {
        f.reset();
        f.policy = policy;
        let mut h = head();
        h.authority.owner = id(owner);
        h.authority.owner_epoch = epoch;
        f.round = Round {
            term: 1,
            verified: Some((h, active)),
            ..Round::default()
        };
        assert!(matches!(
            f.next(st, &mut inbox, &mut |_| true),
            Step::Break(false)
        ));
    }
}

#[tokio::test]
async fn no_disclosure_from_invalid_batch_positions_inactive_installations_or_new_terms() {
    for test in 0..9 {
        let (_, svc, mut inbox) = installed();
        let one = enqueue(&svc, inbox.notifier(), Action::Transaction, 1).await;
        let two = enqueue(&svc, inbox.notifier(), Action::Transaction, 2).await;
        let mut f = Flow::new(id(1), Ownership::Election, width());
        f.round = Round {
            term: 1,
            items: inbox.take(width()),
            barrier: Some(barrier(1)),
            ..Round::default()
        };
        assert_eq!(f.round.items.len(), 2);
        let mut set = answers(&[1, 2]);
        let st = ready(1);
        let result = match test {
            0 => f.finish(false, output(Some(answers(&[1]))), st),
            1 => f.finish(false, output(Some(answers(&[1, 3]))), st),
            2 => f.finish(
                false,
                Ok(Output {
                    answer: Some(view(barrier(1))),
                    ..Output::default()
                }),
                st,
            ),
            3 => {
                set.active = false;
                f.finish(false, output(Some(set)), st)
            }
            4 => {
                set.head.authority.owner = id(2);
                f.finish(false, output(Some(set)), st)
            }
            5 => f.finish(false, output(Some(set)), ready(2)),
            6 => {
                set.decisions[1].lookup.request.fingerprint[0] ^= 1;
                f.finish(false, output(Some(set)), st)
            }
            7 => {
                // The catalog and items still agree, but this replica is
                // no longer the approved owner. Catalog checks alone pass.
                f.local = id(2);
                f.finish(false, output(Some(set)), st)
            }
            _ => {
                set.decisions[1].lookup.subject = id(11);
                f.finish(false, output(Some(set)), st)
            }
        };
        assert_eq!(result.is_ok(), matches!(test, 3 | 4 | 7));
        drop(f);
        for waiter in [one, two] {
            assert_eq!(waiter.await.unwrap(), Err(Outcome::Unknown));
        }
    }
}

#[tokio::test]
async fn proposal_capacity_is_distinct_from_identity_resolution() {
    let (_, svc, mut inbox) = installed();
    let mut f = Flow::new(id(1), Ownership::Election, width());
    let st = ready(1);
    f.align(st);
    // Loss of readiness during control, heartbeat or read processing must
    // fail the driver. Only a proposal can be treated as a local refusal.
    for issue in [
        Error::Unavailable,
        Error::LookupRequired,
        Error::Raft(RaftError::Limit),
    ] {
        assert!(f.finish(false, Err(issue), st).is_err());
    }
    for issue in [
        Error::Unavailable,
        Error::Sql(ahadb_owner::Error::Limit),
        Error::Raft(RaftError::Limit),
    ] {
        let reply = enqueue(&svc, inbox.notifier(), Action::Transaction, 1).await;
        f.round.items = inbox.take(width());
        assert!(f.finish(true, Err(issue), st).unwrap().again);
        assert_eq!(reply.await.unwrap(), Err(Outcome::NotAdmitted));
    }
    for issue in [
        Error::Rejected(ahadb_transaction::Reject::IdentityMismatch),
        Error::LookupRequired,
    ] {
        let reply = enqueue(&svc, inbox.notifier(), Action::Transaction, 1).await;
        f.round.items = inbox.take(width());
        f.finish(true, Err(issue), st).unwrap();
        assert!(matches!(
            f.next(st, &mut inbox, &mut |_| true),
            Step::Continue(Plan::Receipts(_))
        ));
        f.round.items.clear();
        assert_eq!(reply.await.unwrap(), Err(Outcome::Unknown));
    }
}

#[tokio::test]
async fn an_unreadable_committed_entry_isolates_storage_before_any_other_poll() {
    let mut cluster = Cluster::new();
    let result = cluster.enqueue(1, Action::Transaction, 1).await;
    let turn = cluster.step(1, Input::Poll);
    let mut damaged = 0;
    for mut packet in turn.packets {
        let m = &mut packet.packet.message;
        let Some(entry) = m.entries.last_mut() else {
            continue;
        };
        assert!(!entry.data.is_empty());
        // A committed envelope with lost application bytes, with a valid
        // position and framing, must cause storage isolation. Simulate the
        // failure before scheduling a poll and during delivery respectively.
        entry.data = vec![0x42].into();
        m.commit = entry.index;
        let r = cluster.peers.get_mut(&m.to).unwrap();
        let failure = if m.to == 2 {
            assert!(r.node.receive(1, packet).is_err());
            r.drive(Input::Poll, &mut |_| true)
        } else {
            r.drive(
                Input::Receive {
                    from: 1,
                    packet: Box::new(packet),
                },
                &mut |_| true,
            )
        };
        assert!(matches!(failure, Err(Error::Raft(RaftError::Isolated))));
        assert!(r.status().is_err());
        assert!(matches!(
            r.drive(Input::Poll, &mut |_| true),
            Err(Error::Unavailable)
        ));
        damaged += 1;
    }
    assert_eq!(damaged, 2);
    assert!(!result.is_finished());
    drop(cluster);
    assert_eq!(result.await.unwrap(), Err(Outcome::Unknown));
}

fn proof(n: u64) -> Proof {
    let who = installation(n, seed()).identity;
    Proof::authenticated(
        who,
        ahadb_consensus::Statement {
            identity: who,
            group: group(),
            index: 1,
            term: 1,
            digest: [42; 32],
            state: [63; 32],
        },
    )
    .unwrap()
}

#[tokio::test]
async fn independent_progress_must_be_durable_before_replication_or_client_output() {
    let mut c = Cluster::build(true);
    let request = c.enqueue(1, Action::Transaction, 1).await;
    let authority = c._dir.path().join("ref-1/progress");
    std::fs::write(authority, b"torn").unwrap();
    let a = c.peers.get_mut(&1).unwrap();
    let old = a.status().unwrap().progress;
    assert!(matches!(
        a.drive(Input::Poll, &mut |_| true),
        Err(Error::Inconsistent)
    ));
    assert!(a.node.status().unwrap().progress.last_index > old.last_index);
    assert_eq!(request.await.unwrap(), Err(Outcome::Unknown));
    assert!(matches!(a.rotate(false), Err(Error::Unavailable)));
    assert!(matches!(a.accept_proof(proof(2)), Err(Error::Unavailable)));
    assert!(a.status().is_err());
    let roster = [1, 2, 3].map(|i| installation(i, seed()).identity);
    let (_, _, inbox) = installed();
    let path = c._dir.path().join("bad");
    assert!(
        Replica::open_rotating(
            &path,
            installation(1, seed()),
            inbox,
            Workspace::local(path.clone(), roster)
        )
        .is_err()
    );
    let mut legacy = Cluster::new();
    let old = legacy.peers.get_mut(&1).unwrap();
    assert_eq!(old.binding(), None);
    assert!(old.accept_proof(proof(2)).is_err());
    assert_eq!(old.rotate(false).unwrap(), [None; 2]);
}

#[test]
fn rotation_refuses_equivocation_and_retires_the_inbox_on_any_error() {
    let mut c = Cluster::build(true);
    let roster = [1, 2, 3].map(|i| installation(i, seed()).identity);
    let a = c.peers.get_mut(&1).unwrap();
    let seed = a.binding().unwrap().2;
    assert_eq!(a.binding(), Some((roster[0], roster, seed)));
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let p = loop {
        assert!(std::time::Instant::now() < deadline);
        if let Some(p) = a.rotate(false).unwrap()[1] {
            break p;
        }
        std::thread::sleep(Duration::from_millis(1));
    };
    assert_eq!(p.statement().identity, roster[0]);
    a.accept_proof(proof(2)).unwrap();
    assert!(matches!(a.rotate(false), Err(Error::Inconsistent)));
    assert!(a.status().is_err());
    let other = c.peers.get_mut(&2).unwrap();
    assert!(matches!(
        other.accept_proof(proof(2)),
        Err(Error::Inconsistent)
    ));
    assert!(other.status().is_err());
}

fn event_write(task: u16, expected: u32) -> EventWrite {
    EventWrite::new(
        key(task),
        Claim {
            expected,
            ..claim(task)
        },
        ahadb_transaction::Change::Put {
            project: id(200),
            model: id(201),
            tag: id(202),
            content: vec![task as u8].into(),
            embedding: 1.0_f32.to_le_bytes().repeat(1536).into(),
            payload: vec![5, 6].into(),
        },
    )
    .unwrap()
}

async fn event_request(
    c: &Cluster,
    action: Action,
    event: &EventWrite,
    carry: bool,
) -> JoinHandle<Reply> {
    let body = if carry {
        let hex: String = event.bytes().iter().map(|b| format!("{b:02x}")).collect();
        format!(r#"{{"event_claim":"{hex}"}}"#).into_bytes()
    } else {
        Vec::new()
    };
    submit(
        &c.clients[&1],
        c.peers[&1].notifier(),
        action,
        event.request(),
        body.into(),
    )
    .await
}

#[tokio::test]
async fn v2_proposals_are_separate_from_plain_claims_and_use_project_bound_receipts() {
    let mut c = Cluster::new();
    let event = event_write(1, 0);
    let miss = event_write(2, 11);
    let before = c.peers[&1].status().unwrap().applied;
    let one = event_request(&c, Action::Transaction, &event, true).await;
    let two = event_request(&c, Action::Transaction, &miss, true).await;
    let other = c.enqueue(1, Action::Transaction, 3).await;
    assert!(c.run(1, Input::Poll));
    assert!(!one.is_finished() && !two.is_finished() && !other.is_finished());
    assert_eq!(c.peers[&1].status().unwrap().applied, before + 1);
    c.poll(1);
    let first = one.await.unwrap().unwrap();
    let second = two.await.unwrap().unwrap();
    assert!(first.starts_with(br#"{"cut":"1","ordinal":0,"result":"01"#));
    assert!(second.starts_with(br#"{"cut":"1","ordinal":1,"result":"00"#));
    assert!(
        other
            .await
            .unwrap()
            .unwrap()
            .starts_with(br#"{"cut":"2","ordinal":0,"result":"01"#)
    );
    assert_eq!(c.peers[&1].status().unwrap().applied, before + 2);
    for (write, bytes) in [(&event, first), (&miss, second)] {
        for action in [Action::Lookup, Action::Cancel] {
            let raw = event_request(&c, action, write, false).await;
            let proved = event_request(&c, action, write, true).await;
            c.poll(1);
            assert_eq!(raw.await.unwrap(), Err(Outcome::Denied));
            assert_eq!(proved.await.unwrap().unwrap(), bytes);
        }
        let replay = event_request(&c, Action::Transaction, write, true).await;
        c.poll(1);
        assert_eq!(replay.await.unwrap().unwrap(), bytes);
    }
    let cancelled = event_write(4, 0);
    for action in [Action::Cancel, Action::Transaction, Action::Lookup] {
        let attempt = event_request(&c, action, &cancelled, true).await;
        c.poll(1);
        assert_eq!(attempt.await.unwrap(), Err(Outcome::Cancelled));
    }
}

async fn submit_query(service: &Arc<Service>, wake: Arc<Notify>) -> JoinHandle<Reply> {
    // Independent SHA-256 fixture for project 200, task 1.
    let request = ahadb_transaction::Request {
        key: key(11),
        fingerprint: [
            187, 76, 198, 241, 235, 184, 18, 231, 22, 193, 145, 191, 26, 35, 165, 253, 16, 104,
            108, 57, 200, 118, 133, 148, 153, 113, 79, 156, 14, 209, 42, 104,
        ],
    };
    let bytes = br#"{"event_query":"01000000000000000000000000000000c80001"}"#;
    submit(
        service,
        wake,
        Action::Query,
        request,
        bytes.as_slice().into(),
    )
    .await
}

#[tokio::test]
async fn data_reads_use_a_fresh_barrier_without_writing_any_log_position() {
    let mut c = Cluster::new();
    let event = event_write(1, 0);
    let pending = event_request(&c, Action::Transaction, &event, true).await;
    c.poll(1);
    pending.await.unwrap().unwrap();
    let before = c.peers[&1].status().unwrap().applied;
    let read = submit_query(&c.clients[&1], c.peers[&1].notifier()).await;
    c.poll(1);
    let body = read.await.unwrap().unwrap();
    assert!(body.starts_with(br#"{"cut":"1","event_result":"010000000000000001"#));
    assert_eq!(before, c.peers[&1].status().unwrap().applied);
    c.closed = 1;
    let minority = submit_query(&c.clients[&1], c.peers[&1].notifier()).await;
    c.poll(1);
    assert!(!minority.is_finished());
    assert_eq!(before, c.peers[&1].status().unwrap().applied);
    drop(c);
    assert_eq!(minority.await.unwrap(), Err(Outcome::Unknown));
}

#[tokio::test]
async fn mixed_or_uncorrelated_query_outputs_never_release_a_pending_response() {
    let b = barrier(2);
    let st = ready(1);
    let events = || Some((b, Ok(EventAnswer::Row(None))));
    let mut no_waiter = Flow::new(id(1), Ownership::Pinned, width());
    assert!(
        no_waiter
            .finish(
                false,
                Ok(Output {
                    read: Some(b),
                    events: events(),
                    ..Output::default()
                }),
                st
            )
            .is_err()
    );
    for case in 0..7 {
        let (_, service, mut inbox) = installed();
        let pending = submit_query(&service, inbox.notifier()).await;
        let mut f = Flow::new(id(1), Ownership::Pinned, width());
        f.round.term = 1;
        f.round.verified = Some((head(), true));
        assert!(matches!(
            f.next(st, &mut inbox, &mut |_| true),
            Step::Continue(Plan::ReadEvent(_))
        ));
        assert!(matches!(
            f.next(st, &mut inbox, &mut |_| true),
            Step::Break(false)
        ));
        f.finish(
            false,
            Ok(Output {
                read: Some(b),
                ..Output::default()
            }),
            st,
        )
        .unwrap();
        let mut output = Output::default();
        match case {
            0 => output.answer = Some(view(b)),
            1 => output.receipts = Some(answers(&[1])),
            2 => output.events = Some((barrier(1), Ok(EventAnswer::Row(None)))),
            3 => {
                output.events = events();
                output.receipts = Some(answers(&[1]));
            }
            4 => output.events = Some((b, Err(EventError::Cursor))),
            _ => output.events = events(),
        }
        let current = if case == 5 { ready(2) } else { st };
        let answer = f.finish(false, Ok(output), current);
        // A fresh ready term has discarded the entire old round. A late
        // completion for that previous barrier is also inconsistent.
        if matches!(case, 4 | 6) {
            assert!(answer.is_ok(), "case {case}");
        } else {
            assert!(matches!(answer, Err(Error::Inconsistent)), "case {case}");
        }
        if case == 4 {
            assert!(f.round.verified.is_none());
        }
        drop(f);
        let value = pending.await.unwrap();
        match case {
            4 => assert_eq!(value, Err(Outcome::CursorInvalid)),
            6 => assert_eq!(
                value.unwrap().as_ref(),
                br#"{"cut":"0","event_result":"01"}"#
            ),
            _ => assert_eq!(value, Err(Outcome::Unknown)),
        }
    }
}

#[tokio::test]
async fn unknown_receipts_only_deny_the_particular_disallowed_attempt() {
    let mut c = Cluster::new();
    let event = event_write(1, 0);
    let ack = event_request(&c, Action::Transaction, &event, true).await;
    c.poll(1);
    let bytes = ack.await.unwrap().unwrap();
    let before = c.peers[&1].status().unwrap().applied;
    let wrong = Claim {
        task: 1,
        expected: 1,
        ..claim(13)
    };
    let request = wrong.bind(key(13)).request;
    let bound = submit(
        &c.clients[&1],
        c.peers[&1].notifier(),
        Action::Transaction,
        request,
        wrong.bytes().into(),
    )
    .await;
    let unrelated = c.enqueue(1, Action::Transaction, 2).await;
    assert!(c.run(1, Input::Poll));
    assert!(!bound.is_finished() && !unrelated.is_finished());
    c.poll(1);
    assert_eq!(bound.await.unwrap(), Err(Outcome::Denied));
    assert_eq!(unrelated.await.unwrap(), Err(Outcome::Unknown));
    let lookup = submit(
        &c.clients[&1],
        c.peers[&1].notifier(),
        Action::Lookup,
        request,
        Box::new([]),
    )
    .await;
    let earlier = event_request(&c, Action::Lookup, &event, true).await;
    c.poll(1);
    assert_eq!(lookup.await.unwrap(), Err(Outcome::Unknown));
    assert_eq!(earlier.await.unwrap().unwrap(), bytes);
    assert_eq!(c.peers[&1].status().unwrap().applied, before);
}

#[tokio::test]
async fn receipt_targets_belong_to_writes_only_even_with_original_evidence() {
    let mut c = Cluster::new();
    let event = event_write(3, 0);
    for action in [Action::Transaction, Action::Lookup, Action::Cancel] {
        let pending = event_request(&c, action, &event, true).await;
        let items = c
            .peers
            .get_mut(&1)
            .unwrap()
            .inbox
            .as_mut()
            .unwrap()
            .take(width());
        assert_eq!(items.len(), 1);
        let check = receipt_check(&items[0]);
        assert_eq!(check.lookup.request, event.request());
        assert_eq!(
            check.attempted.map(|target| (target.task, target.project)),
            (action == Action::Transaction).then_some((3, Some(id(200))))
        );
        drop(items);
        assert_eq!(pending.await.unwrap(), Err(Outcome::Unknown));
    }
    let pending = c.enqueue(1, Action::Transaction, 7).await;
    let items = c
        .peers
        .get_mut(&1)
        .unwrap()
        .inbox
        .as_mut()
        .unwrap()
        .take(width());
    let check = receipt_check(&items[0]);
    assert_eq!(check.lookup, lookup(7));
    assert_eq!(
        check.attempted.map(|target| (target.task, target.project)),
        Some((7, None))
    );
    drop(items);
    assert_eq!(pending.await.unwrap(), Err(Outcome::Unknown));
}

#[tokio::test]
async fn migration_requires_a_new_quorum_read_before_and_after_the_only_proposal() {
    let mut c = Cluster::new();
    let control = c.peers[&1].coordinator();
    let scope = authority().scope;
    let receipt = c.enqueue(1, Action::Transaction, 1).await;
    assert!(c.run(1, Input::Poll));
    let mut freeze = control.submit(scope, Some(id(333))).unwrap();
    timeout(Duration::from_secs(1), c.peers[&1].notifier().notified())
        .await
        .unwrap();
    assert!(control.submit(scope, None).is_none());
    // Prior data already committed. Its receipt gets its own barrier first.
    let before = c.peers[&1].status().unwrap().applied;
    assert!(c.run(1, Input::Poll));
    let bytes = receipt.await.unwrap().unwrap();
    assert!(c.run(1, Input::Poll));
    assert_eq!(c.peers[&1].status().unwrap().applied, before);
    assert!(c.run(1, Input::Poll));
    assert_eq!(c.peers[&1].status().unwrap().applied, before + 1);
    assert_eq!(
        freeze.try_recv(),
        Err(tokio::sync::oneshot::error::TryRecvError::Empty)
    );
    c.poll(1);
    let state = freeze.await.unwrap();
    let Boundary::Frozen {
        decision,
        cut,
        root,
    } = state
    else {
        panic!()
    };
    assert_eq!(cut, 1);
    assert_eq!(root, c.peers[&1].flow.round.verified.unwrap().0.root);
    assert_eq!((decision.id, decision.index), (id(333), before + 1));
    for requested in [None, Some(id(333)), Some(id(334))] {
        let retry = control.submit(scope, requested).unwrap();
        timeout(Duration::from_secs(1), c.peers[&1].notifier().notified())
            .await
            .unwrap();
        c.poll(1);
        assert_eq!(retry.await.unwrap(), state);
    }
    for action in [Action::Transaction, Action::Cancel] {
        let result = c.enqueue(1, action, 2).await;
        c.poll(1);
        assert_eq!(
            timeout(Duration::from_secs(2), result)
                .await
                .expect("frozen write completion")
                .unwrap(),
            Err(Outcome::NotAdmitted)
        );
    }
    assert_eq!(c.peers[&1].status().unwrap().applied, before + 1);
    c.switch();
    let leader = c.leader();
    c.poll(leader);
    let observed = c.peers[&leader].coordinator().submit(scope, None).unwrap();
    timeout(
        Duration::from_secs(1),
        c.peers[&leader].notifier().notified(),
    )
    .await
    .unwrap();
    c.poll(leader);
    assert_eq!(observed.await.unwrap(), state);
    observe_owner(&c.catalogs[&leader], id(leader.into()));
    let original = c.enqueue(leader, Action::Lookup, 1).await;
    c.poll(leader);
    assert_eq!(original.await.unwrap().unwrap(), bytes);
}

#[tokio::test]
async fn migration_rejects_foreign_disconnected_or_isolated_requests() {
    let mut c = Cluster::build(true);
    let scope = authority().scope;
    let control = c.peers[&1].coordinator();
    let wrong = Scope {
        generation: id(72),
        ..scope
    };
    let wrong_freeze = control.submit(wrong, Some(id(100))).unwrap();
    c.poll(1);
    assert!(wrong_freeze.await.is_err());
    let follower = c.peers[&2].coordinator().submit(scope, None).unwrap();
    c.poll(2);
    assert!(follower.await.is_err());
    let abandoned = control.submit(scope, Some(id(101))).unwrap();
    assert!(c.run(1, Input::Poll));
    drop(abandoned);
    c.poll(1);
    let query = control.submit(scope, None).unwrap();
    c.poll(1);
    assert_eq!(query.await.unwrap(), Boundary::Open);
    // A rejected proposal cannot turn into an OPEN reply.
    let incomplete = control.submit(scope, Some(id(102))).unwrap();
    assert!(c.run(1, Input::Poll));
    let f = &mut c.peers.get_mut(&1).unwrap().flow;
    let mut check = f.round.migration.take().unwrap();
    assert!(matches!(
        check.next(),
        Some(Plan::Control(_, Control::Freeze(_)))
    ));
    assert!(check.observe(head(), None).is_none());
    assert!(
        timeout(Duration::from_secs(1), incomplete)
            .await
            .unwrap()
            .is_err()
    );
    c.closed = 1;
    let mut minority = control.submit(scope, Some(id(103))).unwrap();
    assert!(c.run(1, Input::Poll));
    assert!(!c.run(1, Input::Poll));
    assert!(matches!(
        minority.try_recv(),
        Err(tokio::sync::oneshot::error::TryRecvError::Empty)
    ));
    for _ in 0..40 {
        c.run(1, Input::Tick);
    }
    assert_eq!(
        minority.try_recv(),
        Err(tokio::sync::oneshot::error::TryRecvError::Closed)
    );
    c.switch();
    let leader = c.leader();
    let read = c.peers[&leader].coordinator().submit(scope, None).unwrap();
    c.poll(leader);
    assert_eq!(read.await.unwrap(), Boundary::Open);
    drop(c);
    assert!(control.submit(scope, None).is_none());
}

#[tokio::test]
async fn migration_dropped_confirmation_cannot_unfreeze_or_starve_an_existing_client() {
    let mut c = Cluster::new();
    let control = c.peers[&1].coordinator();
    let wake = c.peers[&1].notifier();
    let scope = authority().scope;
    let freeze = control.submit(scope, Some(id(9))).unwrap();
    timeout(Duration::from_secs(1), wake.notified())
        .await
        .unwrap();
    assert!(c.run(1, Input::Poll));
    assert!(c.run(1, Input::Poll));
    drop(freeze);
    let applied = c.peers[&1].status().unwrap().applied;
    let proposed = c.enqueue(1, Action::Transaction, 1).await;
    let mut query = control.submit(scope, None).unwrap();
    assert!(c.run(1, Input::Poll)); // discard abandoned waiter
    assert!(c.run(1, Input::Poll)); // inspect ownership
    assert!(c.run(1, Input::Poll)); // foreground attempt
    assert!(c.run(1, Input::Poll)); // independent receipt barrier
    assert_eq!(
        timeout(Duration::from_secs(2), proposed)
            .await
            .unwrap()
            .unwrap(),
        Err(Outcome::NotAdmitted)
    );
    assert_eq!(
        query.try_recv(),
        Err(tokio::sync::oneshot::error::TryRecvError::Empty)
    );
    c.poll(1);
    let Boundary::Frozen { decision, cut, .. } = query.await.unwrap() else {
        panic!()
    };
    assert_eq!((decision.id, decision.index, cut), (id(9), applied, 0));
    assert_eq!(c.peers[&1].status().unwrap().applied, applied);
}
