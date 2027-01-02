//! Real loopback mTLS on six independent gRPC streams. No direct transfer
//! of messages between nodes is allowed, even during election or recovery.
mod support;
use ahadb_consensus::{ELECTION_TICKS, Status};
use ahadb_peer::{Binding, Error as PeerError, Lane};
use ahadb_transaction::{
    Answer, Authority, Claim, Control, Error, Group, Head, Id, Identity, Key, Limits, Node, Open,
    Output, Query, ReadId, Receipt, Row, Scope, Seed, Ticket, Write,
};
use std::{collections::BTreeMap, time::Duration};
use support::Fabric;
use tempfile::TempDir;
use tokio::time::timeout;

const ALL: [u64; 3] = [1, 2, 3];
const A: Group = Group {
    group: Id::new(91).unwrap(),
    group_incarnation: Id::new(5).unwrap(),
};
const B: Group = Group {
    group_incarnation: Id::new((1 << 89) + 5).unwrap(),
    ..A
};
const SUB: Id = Id::new((1 << 123) + 9).unwrap();
const WAIT: Duration = Duration::from_secs(12);

fn id(n: u128) -> Id {
    Id::new(n).unwrap()
}
fn identity(node: u64) -> Identity {
    Identity {
        deployment: id(1 << 124),
        node: id(node.into()),
        volume_incarnation: id(21 + u128::from(node)),
    }
}

fn authority(group: Group) -> Authority {
    Authority {
        scope: Scope {
            deployment: identity(1).deployment,
            tenant: id(12),
            database: id(13),
            branch: id(14),
            incarnation: group.group_incarnation,
            generation: id(15),
        },
        group: group.group,
        group_incarnation: group.group_incarnation,
        placement_epoch: 2,
        owner: if group == A { id(1) } else { id(3) },
        owner_epoch: 1,
        policy_epoch: 4,
        acl_version: 5,
        schema_version: 6,
    }
}

fn seed(g: Group) -> Seed {
    let limits = Limits {
        max_members: 16u32.try_into().unwrap(),
        max_entries: 64u32.try_into().unwrap(),
        max_cancellations: 8u32.try_into().unwrap(),
        max_batch_bytes: 128 * 1024,
        max_retained_bytes: 1024 * 1024,
    };
    Seed::new(authority(g), BTreeMap::from([(SUB, 7)]), limits, 16).unwrap()
}

fn write(task: u16, expected: u32, key: u128) -> Write {
    Claim {
        task,
        expected,
        operation: id(100 + key),
    }
    .bind(Key {
        subject: SUB,
        epoch: 7,
        request: id(key),
    })
}

struct Cluster {
    db: BTreeMap<(u64, Group), Node>,
    fabric: Fabric,
    _root: TempDir,
}

impl Cluster {
    async fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let seeds = [seed(A), seed(B)];
        let mut db = BTreeMap::new();
        for n in ALL {
            for (i, s) in seeds.iter().enumerate() {
                let path = root.path().join(format!("volume-{n}-{i}"));
                let boot = id((1 << 93) + u128::from(n) * 3 + (i as u128));
                let node = Node::open(
                    &path,
                    identity(n),
                    boot,
                    s.clone(),
                    s.digest(),
                    Open::Create,
                )
                .unwrap();
                db.insert((n, s.group()), node);
            }
        }
        let bindings = seeds.map(|s| Binding {
            group: s.group(),
            seed: s.digest(),
        });
        let fabric = Fabric::create(&bindings).await;
        Self {
            db,
            fabric,
            _root: root,
        }
    }

    fn node(&mut self, n: u64, g: Group) -> &mut Node {
        self.db.get_mut(&(n, g)).unwrap()
    }
    fn status(&self, n: u64, g: Group) -> Status {
        let s = self.db[&(n, g)].status().unwrap();
        assert_eq!(s.progress.commit, s.applied);
        s
    }

    // Every outbound packet goes to the production transport, including
    // sends attempted while a relay has closed both directions.
    fn dispatch(&self, n: u64, g: Group, out: Output) {
        assert!(out.answer.is_none());
        for p in out.packets {
            assert_eq!(p.packet.group, g);
            let down = self.fabric.isolated && (n == 1 || p.packet.message.to == 1);
            let result = self.fabric.networks[&n].try_send(&p);
            if down {
                assert_eq!(result, Err(PeerError::Stream(ahadb_streams::Error::Closed)));
            } else {
                result.unwrap();
            }
        }
    }

    // The test schedules only public driver events. Queries always wait for
    // their own network barrier. Unexpected or stale answers are failures.
    async fn drive(
        &mut self,
        done: impl Fn(&Self) -> bool,
        waiting: Option<(u64, Group, ReadId)>,
    ) -> Option<Answer> {
        timeout(WAIT, async {
            for _ in 0..8192 {
                if done(self) {
                    return None;
                }
                let mut progressed = false;
                for n in ALL {
                    let Some((from, envelope)) =
                        self.fabric.networks.get_mut(&n).unwrap().try_recv()
                    else {
                        continue;
                    };
                    progressed = true;
                    let g = envelope.packet.group;
                    assert_ne!(from, n);
                    assert_eq!(
                        (envelope.packet.message.from, envelope.packet.message.to),
                        (from, n)
                    );
                    let mut out = self.node(n, g).receive(from, envelope).unwrap();
                    assert!(out.admission.is_none() && out.read.is_none());
                    let answer = out.answer.take();
                    self.dispatch(n, g, out);
                    if let Some((token, value)) = answer {
                        assert_eq!(waiting, Some((n, g, token)));
                        return Some(value.unwrap());
                    }
                }
                if progressed {
                    tokio::task::yield_now().await;
                } else {
                    self.fabric.notified().await;
                }
            }
            panic!("replica event budget exhausted")
        })
        .await
        .unwrap_or_else(|_| {
            let positions = ALL.map(|n| {
                let s = self.status(n, A);
                (n, s.progress.term, s.progress.vote, s.leader, s.applied)
            });
            panic!("network or driver made no progress, waiting={waiting:?}, voters={positions:?}")
        })
    }

    async fn query(&mut self, n: u64, g: Group, query: Query) -> Answer {
        let out = self.node(n, g).read(query).unwrap();
        assert!(!out.packets.is_empty() && out.admission.is_none());
        let request = out.read.unwrap();
        self.dispatch(n, g, out);
        self.drive(|_| false, Some((n, g, request))).await.unwrap()
    }

    async fn head(&mut self, n: u64, g: Group, active: bool) -> Head {
        let Answer::View {
            head,
            active: observed,
        } = self.query(n, g, Query::Inspect).await
        else {
            panic!("no head")
        };
        assert_eq!(active, observed);
        head
    }

    fn propose(&mut self, n: u64, g: Group, attempt: Write, base: Head) -> Ticket {
        let before = self.status(n, g).applied;
        let out = self.node(n, g).write(base, &[attempt]).unwrap();
        let admitted = out.admission.unwrap();
        assert_eq!(admitted.index, before + 1);
        assert_eq!(self.status(n, g).applied, before);
        self.dispatch(n, g, out);
        admitted
    }

    async fn approved(&mut self, n: u64, g: Group, ticket: Ticket) -> Head {
        self.drive(|c| c.status(n, g).applied >= ticket.index, None)
            .await;
        match self.query(n, g, Query::Outcome(ticket)).await {
            Answer::Applied(Ok(head)) => head,
            other => panic!("ticket did not commit: {other:?}"),
        }
    }

    async fn change(&mut self, base: Head, action: Control) -> Head {
        let out = self.node(2, A).control(base, action).unwrap();
        let ticket = out.admission.unwrap();
        self.dispatch(2, A, out);
        self.approved(2, A, ticket).await
    }

    async fn lookup(&mut self, n: u64, g: Group, w: Write) -> Answer {
        self.query(
            n,
            g,
            Query::Lookup {
                scope: authority(g).scope,
                subject: SUB,
                request: w.request,
            },
        )
        .await
    }

    async fn verify(&mut self, n: u64, g: Group, w: Write, cut: u64) -> Receipt {
        let Answer::Committed(r) = self.lookup(n, g, w).await else {
            panic!("receipt missing")
        };
        assert_eq!(
            (r.cut, r.ordinal, r.result.len(), r.result[0]),
            (cut, 0, 15, 1)
        );
        let task = w.claim.task;
        let version = w.claim.expected + 1;
        assert_eq!(r.result[1..3], task.to_be_bytes());
        assert_eq!(r.result[3..7], version.to_be_bytes());
        let stamp = i64::from_be_bytes(r.result[7..].try_into().unwrap());
        let task_read = Query::Task {
            scope: authority(g).scope,
            subject: SUB,
            task,
        };
        assert_eq!(
            self.query(n, g, task_read).await,
            Answer::Task {
                cut,
                row: Some(Row {
                    task,
                    version,
                    stamp
                })
            }
        );
        r
    }

    async fn settle(&mut self, n: u64, g: Group) {
        let out = self.node(n, g).tick().unwrap();
        self.dispatch(n, g, out);
        let goal = self.status(n, g).progress;
        assert_eq!(goal.last_index, goal.commit);
        self.drive(
            |c| {
                ALL.into_iter().all(|peer| {
                    let s = c.status(peer, g);
                    (s.progress.digest, s.applied, s.progress.term, s.leader)
                        == (goal.digest, goal.commit, goal.term, peer == n)
                })
            },
            None,
        )
        .await;
    }
}

#[tokio::test]
async fn elections_read_barriers_and_reconnect() {
    timeout(Duration::from_secs(90), scenario())
        .await
        .expect("scenario timeout");
}

async fn scenario() {
    let mut c = Cluster::new().await;
    let first = c.fabric.generations(1, 2);
    let campaign = c.node(1, A).campaign().unwrap();
    let vote = campaign
        .packets
        .iter()
        .find(|p| p.packet.message.to == 2)
        .unwrap();
    let outbound = &c.fabric.networks[&1];
    // No Tokio task runs until this thread yields. Fill exactly one bounded
    // group queue with a real repeated pre-vote, then demonstrate admission loss.
    for _ in 0..Lane::Control.queue_slots() {
        outbound.try_send(vote).unwrap();
    }
    assert_eq!(
        outbound.try_send(vote),
        Err(PeerError::Stream(ahadb_streams::Error::Full))
    );
    let to_three = campaign
        .packets
        .iter()
        .find(|p| p.packet.message.to == 3)
        .unwrap();
    outbound.try_send(to_three).unwrap();
    let receiver = c.fabric.networks.get_mut(&2).unwrap();
    timeout(WAIT, receiver.notifier().notified()).await.unwrap();
    receiver.reset(1).unwrap();
    assert!(receiver.dropped(1, Lane::Control).unwrap() >= 1);
    assert!(receiver.try_recv().is_none());
    c.fabric.wait_connections().await;
    let after = c.fabric.generations(1, 2);
    assert!(after[0] > first[0] && after[1] > first[1]);
    assert!(c.fabric.networks.get_mut(&2).unwrap().try_recv().is_none());
    println!("PEER,reconnect");

    let other = c.node(3, B).campaign().unwrap();
    c.dispatch(3, B, other);
    c.drive(|c| c.status(1, A).ready && c.status(3, B).ready, None)
        .await;
    c.settle(1, A).await;
    c.settle(3, B).await;
    let (one, two) = (write(1, 0, 1), write(2, 0, 1));
    let base_a = c.head(1, A, true).await;
    let base_b = c.head(3, B, true).await;
    let ta = c.propose(1, A, one, base_a);
    let tb = c.propose(3, B, two, base_b);
    let head_a = c.approved(1, A, ta).await;
    let head_b = c.approved(3, B, tb).await;
    assert_eq!((head_a.cut, head_b.cut), (1, 1));
    assert_ne!(head_a.root, head_b.root);
    let ra = c.verify(1, A, one, 1).await;
    let rb = c.verify(3, B, two, 1).await;
    c.settle(1, A).await;
    c.settle(3, B).await;
    println!("PEER,multiplex");

    let before = c.fabric.generations(1, 3);
    let stable = c.fabric.generations(2, 3);
    c.fabric.isolate_first(true).await;
    let ghost = write(1, 1, 2);
    let pending = c.propose(1, A, ghost, head_a);
    let orphan = c.node(1, A).read(Query::Inspect).unwrap();
    assert!(orphan.read.is_some() && !orphan.packets.is_empty());
    c.dispatch(1, A, orphan);
    assert!(c.status(1, A).ready);
    assert_eq!(c.status(1, A).applied + 1, pending.index);
    assert_eq!(c.verify(3, B, two, 1).await, rb);
    println!("PEER,partition");

    // Make the simultaneous election reproducible. Both candidates vote for
    // themselves in the same term. Neither may serve a fresh read.
    let split = c.status(1, A).progress.term + 1;
    for n in [3, 2] {
        let election = c.node(n, A).campaign().unwrap();
        c.dispatch(n, A, election);
    }
    c.drive(
        |c| {
            [2, 3]
                .into_iter()
                .all(|n| c.status(n, A).progress.term == split)
        },
        None,
    )
    .await;
    for n in [2, 3] {
        let s = c.status(n, A);
        assert_eq!(s.progress.vote, n);
        assert!(!s.leader && !s.ready);
        assert!(matches!(
            c.node(n, A).read(Query::Inspect),
            Err(Error::Raft(ahadb_consensus::Error::Unavailable))
        ));
    }
    // Keep the real randomized election timeout. Advance one voter's
    // clock to its next election while its rival is stalled.
    let mut started = false;
    for _ in 0..2 * ELECTION_TICKS {
        let out = c.node(2, A).tick().unwrap();
        started = !out.packets.is_empty();
        c.dispatch(2, A, out);
        if started {
            break;
        }
    }
    assert!(started);
    c.drive(|c| c.status(2, A).ready, None).await;
    assert!(c.status(2, A).progress.term > split);
    println!("PEER,split_vote");
    assert_eq!(
        c.query(2, A, Query::Outcome(pending)).await,
        Answer::Superseded
    );
    assert_eq!(c.lookup(2, A, ghost).await, Answer::Unknown);
    assert_eq!(c.verify(2, A, one, 1).await, ra);
    assert!(matches!(
        c.node(2, A).write(head_a, &[ghost]),
        Err(Error::Unavailable)
    ));
    let fenced = c.change(head_a, Control::Fence(id(2))).await;
    assert_eq!(c.head(2, A, false).await, fenced);
    assert_eq!(c.lookup(2, A, one).await, Answer::PendingApply);
    assert_eq!(c.change(fenced, Control::Activate).await, fenced);
    let real = write(1, 1, 3);
    let ticket = c.propose(2, A, real, fenced);
    let approved = c.approved(2, A, ticket).await;
    assert_eq!(approved.cut, 2);
    let replacement = c.verify(2, A, real, 2).await;
    assert_eq!(c.fabric.generations(2, 3), stable);
    println!("PEER,takeover");

    c.fabric.isolate_first(false).await;
    let now = c.fabric.generations(1, 3);
    assert!(now[0] > before[0] && now[1] > before[1]);
    c.settle(2, A).await;
    c.settle(3, B).await;
    assert!(matches!(
        c.node(1, A).write(head_a, &[ghost]),
        Err(Error::Unavailable)
    ));
    assert_eq!(
        c.query(2, A, Query::Outcome(pending)).await,
        Answer::Superseded
    );
    assert_eq!(c.lookup(2, A, one).await, Answer::Committed(ra));
    assert_eq!(c.lookup(2, A, ghost).await, Answer::Unknown);
    for _ in 0..16 {
        assert_eq!(c.verify(2, A, real, 2).await, replacement);
        assert_eq!(c.verify(3, B, two, 1).await, rb);
    }
    assert_eq!(c.fabric.generations(2, 3), stable);
    println!("PEER,strong_reads");
}
