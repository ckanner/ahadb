//! Public API integration, in memory. No Raft, SQL, provider, or external traffic.
use std::collections::BTreeSet;
use std::num::{NonZeroU8, NonZeroU64};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ahadb_catalog::{
    Access::{self, Cancel, Lookup, Query, Write},
    Budget, Capacity, Catalog, Credential, Fact, Group, Limits, Movement, Permit, Plan, Reject,
    Rights, Transfer, Transition, Usage, Work,
};
use ahadb_decision::{Authority, Id, Key, Request, Scope};
use ahadb_gateway::{Action, Command, Grant, Target};
use tokio::sync::{Barrier, mpsc};
use tokio::task::{JoinHandle, JoinSet, yield_now};
use tokio::time::{Instant, timeout};

const LIMIT: Duration = Duration::from_secs(12);

fn id(n: u128) -> Id {
    Id::new(n).unwrap()
}

fn seq(n: u64) -> NonZeroU64 {
    n.try_into().unwrap()
}

fn units(n: u8) -> NonZeroU8 {
    n.try_into().unwrap()
}

fn capacity([node, tenant, database]: [u16; 3]) -> Capacity {
    Capacity {
        node: node.try_into().unwrap(),
        tenant: tenant.try_into().unwrap(),
        database: database.try_into().unwrap(),
    }
}

fn limits(running: [u16; 3], outstanding: [u16; 3]) -> Limits {
    let lane = Budget {
        running: capacity(running),
        outstanding: capacity(outstanding),
    };
    Limits {
        tenants: 4.try_into().unwrap(),
        write: lane,
        query: lane,
        resolution: lane,
    }
}

// All tenants deliberately reuse database, branch and subject numbers.
fn route(tenant: u128, database: u128, branch: u128) -> Authority {
    Authority {
        scope: Scope {
            deployment: id(99),
            tenant: id(tenant),
            database: id(database),
            branch: id(branch),
            incarnation: id(88),
            generation: id(77),
        },
        group: id(17),
        group_incarnation: id(2),
        placement_epoch: 11,
        owner: id(18),
        owner_epoch: 12,
        policy_epoch: 5,
        acl_version: 1,
        schema_version: 1,
    }
}

fn request(n: u128) -> Request {
    Request {
        key: Key {
            subject: id(51),
            epoch: 4,
            request: id(n),
        },
        fingerprint: [9; 32],
    }
}

fn verified(a: Authority) -> Credential {
    Credential {
        scope: a.scope,
        subject: id(51),
        request_epoch: seq(4),
        policy_epoch: a.policy_epoch,
        acl_version: a.acl_version,
        expires_at: Instant::now() + LIMIT * 2,
    }
}

fn change(expected: Authority, transition: Transition) -> Fact {
    Fact::Changed {
        expected,
        transition,
    }
}

struct History {
    catalog: Arc<Catalog>,
    facts: Vec<Fact>,
}

impl History {
    fn push(&mut self, fact: Fact) {
        let next = seq(self.facts.len() as u64 + 1);
        self.catalog.observe(next, fact).unwrap();
        self.facts.push(fact);
    }

    fn new(limits: Limits) -> Self {
        let mut h = Self {
            catalog: Catalog::new(id(99), 0, limits).unwrap(),
            facts: Vec::new(),
        };
        for (tenant, weight) in [(1, 3), (2, 1), (3, 1)] {
            h.push(Fact::Tenant {
                tenant: id(tenant),
                policy: seq(5),
                plan: Plan {
                    weight: units(weight),
                    scopes: 4.try_into().unwrap(),
                    subjects_per_scope: 1.try_into().unwrap(),
                },
            });
            for (db, branch) in [(1, 1), (1, 2), (2, 1), (3, 1)] {
                let a = Authority {
                    acl_version: 0,
                    ..route(tenant, db, branch)
                };
                let operation = id(db * 10 + branch);
                h.push(Fact::Reserved {
                    authority: a,
                    operation,
                });
                h.push(change(a, Transition::CreatedInactive(operation)));
                h.push(change(a, Transition::Activated(operation)));
                h.push(change(
                    a,
                    Transition::Granted {
                        subject: id(51),
                        window: seq(4),
                        rights: Rights {
                            write: true,
                            query: true,
                            lookup: true,
                            cancel: true,
                        },
                    },
                ));
            }
        }
        h
    }
}

fn permit(cat: &Arc<Catalog>, a: Authority, action: Access) -> Result<Permit, Reject> {
    cat.authorize(verified(a), a.scope, action, Instant::now() + LIMIT)
}

async fn enter(cat: &Arc<Catalog>, a: Authority, action: Access, n: u128) -> Result<Work, Reject> {
    permit(cat, a, action)?
        .admit(a.scope, request(n), action, units(1))
        .await
}

async fn registered(cat: &Catalog, expected: u16) {
    while cat.usage(Write).outstanding < expected {
        yield_now().await;
    }
    assert_eq!(cat.usage(Write).outstanding, expected);
}

async fn queue(cat: &Arc<Catalog>, a: Authority, n: u128) -> JoinHandle<Result<Work, Reject>> {
    let expected = cat.usage(Write).outstanding + 1;
    let copy = cat.clone();
    let task = tokio::spawn(async move { enter(&copy, a, Write, n).await });
    registered(cat, expected).await;
    assert!(!task.is_finished());
    task
}

fn idle(cat: &Catalog) {
    for action in [Write, Query, Lookup, Cancel] {
        assert_eq!(cat.usage(action), Usage::default());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn weighted_turns_charge_units_and_rotate_databases() {
    timeout(LIMIT, async {
        let cat = History::new(limits([1, 1, 1], [64, 48, 32])).catalog;
        for (cost, width) in [(1, 3), (3, 1)] {
            let guard = enter(&cat, route(3, 1, 1), Write, 500).await.unwrap();
            let (tx, mut rx) = mpsc::channel::<Work>(1);
            let mut workers = JoinSet::new();
            let mut expected = 1;
            for (tenant, count, charge) in [(1, width * 8, cost), (2, 8, 1)] {
                for i in 0..count {
                    let db = if tenant == 1 { 1 + i % 2 } else { 1 };
                    let a = route(tenant, db, 1);
                    let p = permit(&cat, a, Write).unwrap();
                    let tx = tx.clone();
                    let n = tenant * 100 + i;
                    workers.spawn(async move {
                        let w = p
                            .admit(a.scope, request(n), Write, units(charge))
                            .await
                            .unwrap();
                        tx.send(w).await.unwrap();
                    });
                    expected += 1;
                    registered(&cat, expected).await;
                }
            }
            drop(tx);
            drop(guard);
            // A worker hands its live reservation to this observer. There is
            // one running slot. The next winner cannot run until it is dropped.
            for round in 0..8 {
                for i in round * width..(round + 1) * width {
                    let w = rx.recv().await.unwrap();
                    assert_eq!(w.current(), Ok(route(1, 1 + i % 2, 1)));
                    assert_eq!(w.request(), request(100 + i));
                    assert_eq!(cat.usage(Write).running, 1);
                }
                let w = rx.recv().await.unwrap();
                assert_eq!(w.current(), Ok(route(2, 1, 1)));
                assert_eq!(w.request(), request(200 + round));
            }
            assert!(rx.recv().await.is_none());
            while let Some(result) = workers.join_next().await {
                result.unwrap();
            }
            idle(&cat);
        }
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hot_branches_share_quota_and_cancellation_recovers_each_lane() {
    timeout(LIMIT, async {
        let cat = History::new(limits([3, 2, 1], [8, 5, 3])).catalog;
        let hot = route(1, 1, 1);
        let branch = route(1, 1, 2);
        let a = enter(&cat, hot, Write, 1).await.unwrap();
        let first = queue(&cat, branch, 2).await;
        let second = queue(&cat, hot, 3).await;
        assert_eq!(
            enter(&cat, branch, Write, 4).await.err(),
            Some(Reject::Full)
        );
        let b = enter(&cat, route(1, 2, 1), Write, 5).await.unwrap();
        let third = queue(&cat, route(1, 3, 1), 6).await;
        assert_eq!(
            enter(&cat, route(1, 3, 1), Write, 7).await.err(),
            Some(Reject::Full)
        );
        let c = enter(&cat, route(2, 1, 1), Write, 8).await.unwrap();
        let fourth = queue(&cat, route(3, 1, 1), 9).await;
        let fifth = queue(&cat, route(3, 2, 1), 10).await;
        assert_eq!(
            enter(&cat, route(3, 3, 1), Write, 11).await.err(),
            Some(Reject::Full)
        );
        assert_eq!(
            cat.usage(Write),
            Usage {
                running: 3,
                outstanding: 8
            }
        );
        let read = enter(&cat, hot, Query, 12).await.unwrap();
        let check = enter(&cat, hot, Lookup, 1).await.unwrap();
        let cancel = enter(&cat, route(2, 1, 1), Cancel, 8).await.unwrap();
        assert_eq!(cat.usage(Query).running, 1);
        assert_eq!(cat.usage(Cancel).running, 2);
        assert_eq!(cat.usage(Cancel), cat.usage(Lookup));
        first.abort();
        assert!(first.await.err().unwrap().is_cancelled());
        let revived = queue(&cat, branch, 13).await;
        for task in [second, third, fourth, fifth] {
            task.abort();
            assert!(task.await.err().unwrap().is_cancelled());
        }
        assert_eq!(
            cat.usage(Write),
            Usage {
                running: 3,
                outstanding: 4
            }
        );
        drop(a);
        let admitted = revived.await.unwrap().unwrap();
        assert_eq!(admitted.current(), Ok(branch));
        assert_eq!(admitted.request(), request(13));
        drop((b, c, admitted, read, check, cancel));
        idle(&cat);
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn revocation_fences_queue_output_and_token_reuse() {
    timeout(LIMIT, async {
        let mut h = History::new(limits([1, 1, 1], [8, 5, 3]));
        let a = route(1, 1, 1);
        let held = enter(&h.catalog, a, Write, 1).await.unwrap();
        let waiting = queue(&h.catalog, a, 2).await;
        h.push(change(a, Transition::Revoked(id(51))));
        assert_eq!(held.current(), Err(Reject::Denied));
        drop(held);
        assert_eq!(waiting.await.unwrap().err(), Some(Reject::Denied));
        let bumped = Authority {
            acl_version: 2,
            ..a
        };
        for action in [Write, Query, Lookup, Cancel] {
            assert_eq!(permit(&h.catalog, a, action).err(), Some(Reject::Denied));
            assert_eq!(
                permit(&h.catalog, bumped, action).err(),
                Some(Reject::Denied)
            );
        }
        // A reused request identity in an unrelated tenant is separately scoped.
        let other = route(2, 1, 1);
        assert_eq!(
            enter(&h.catalog, other, Write, 1).await.unwrap().current(),
            Ok(other)
        );
        h.push(Fact::Disabling {
            tenant: id(2),
            policy: seq(6),
        });
        assert_eq!(h.catalog.pending_barriers(id(2)), Ok(Some(1)));
        assert_eq!(permit(&h.catalog, other, Query).err(), Some(Reject::Denied));
        h.push(Fact::PolicyApplied {
            tenant: id(2),
            policy: seq(6),
            group: Group {
                id: other.group,
                incarnation: other.group_incarnation,
            },
        });
        assert_eq!(h.catalog.pending_barriers(id(2)), Ok(Some(0)));
        assert_eq!(
            permit(&h.catalog, other, Lookup).err(),
            Some(Reject::Denied)
        );
        idle(&h.catalog);
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn activating_a_target_does_not_publish_it_or_reuse_old_permits() {
    timeout(LIMIT, async {
        let budget = || limits([1, 1, 1], [8, 5, 3]);
        let mut h = History::new(budget());
        let a = route(1, 1, 1);
        let old = permit(&h.catalog, a, Write).unwrap();
        let reader = enter(&h.catalog, a, Lookup, 1).await.unwrap();
        let movement = Movement {
            serial: id(15),
            destination: Group {
                id: id(97),
                incarnation: id(98),
            },
            owner: id(96),
            owner_epoch: 13,
            placement_epoch: 12,
        };
        let seal = Transfer {
            movement,
            cut: 123,
            root: [6; 32],
            manifest: [8; 32],
        };
        let target = Authority {
            group: id(97),
            group_incarnation: id(98),
            owner: id(96),
            owner_epoch: 13,
            placement_epoch: 12,
            ..a
        };
        for transition in [
            Transition::Prepared(movement),
            Transition::Frozen(seal),
            Transition::Imported(seal),
            Transition::TargetActivated(seal),
        ] {
            h.push(change(a, transition));
            assert_eq!(reader.current(), Err(Reject::Stale));
            assert_eq!(permit(&h.catalog, target, Write).err(), Some(Reject::Stale));
        }
        h.push(change(target, Transition::Published(seal)));
        assert_eq!(reader.current(), Err(Reject::Stale));
        drop(reader);
        assert_eq!(
            old.admit(a.scope, request(1), Write, units(1)).await.err(),
            Some(Reject::Stale)
        );
        let fresh = enter(&h.catalog, a, Write, 1).await.unwrap();
        assert_eq!(fresh.current(), Ok(target));
        h.catalog.invalidate();
        assert_eq!(fresh.current(), Err(Reject::History));
        drop(fresh);
        idle(&h.catalog);
        // Rebuild independently from a complete ordered input. An otherwise
        // healthy sibling remains closed until the externally required prefix.
        let tail = h.facts.len() as u64;
        let new = Catalog::new(id(99), tail, budget()).unwrap();
        let last = *h.facts.last().unwrap();
        assert_eq!(new.observe(seq(tail), last), Err(Reject::History));
        for (n, fact) in (1..).zip(h.facts) {
            for scope in [a, route(2, 1, 1)] {
                assert_eq!(permit(&new, scope, Lookup).err(), Some(Reject::History));
            }
            new.observe(seq(n), fact).unwrap();
        }
        new.observe(seq(tail), last).unwrap();
        let read = enter(&new, a, Lookup, 1).await.unwrap();
        assert_eq!(read.current(), Ok(target));
        assert_eq!(
            new.observe(seq(tail), change(target, Transition::Retired)),
            Err(Reject::History)
        );
        assert_eq!(read.current(), Err(Reject::History));
        drop(read);
        idle(&new);
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gateway_grant_and_command_preserve_the_same_subject_scope_and_deadline() {
    timeout(LIMIT, async {
        let cat = History::new(limits([1, 1, 1], [8, 5, 3])).catalog;
        let a = route(1, 1, 1);
        let credential = verified(a);
        let target = Target {
            database: a.scope.database,
            branch: a.scope.branch,
            generation: a.scope.generation,
            incarnation: a.scope.incarnation,
        };
        let scope = Scope {
            deployment: credential.scope.deployment,
            tenant: credential.scope.tenant,
            database: target.database,
            branch: target.branch,
            generation: target.generation,
            incarnation: target.incarnation,
        };
        assert_eq!(
            cat.authorize(
                credential,
                route(2, 1, 1).scope,
                Write,
                Instant::now() + LIMIT
            )
            .err(),
            Some(Reject::Denied)
        );
        for (action, access) in [
            (Action::Transaction, Write),
            (Action::Lookup, Lookup),
            (Action::Cancel, Cancel),
        ] {
            let deadline = Instant::now() + LIMIT;
            let grant = Grant {
                deployment: scope.deployment,
                tenant: scope.tenant,
                subject: credential.subject,
                proof: cat.authorize(credential, scope, access, deadline).unwrap(),
            };
            let command = Command {
                action,
                scope: Scope {
                    deployment: grant.deployment,
                    tenant: grant.tenant,
                    ..scope
                },
                request: request(101),
                deadline,
                body: if action == Action::Transaction {
                    Box::from(b"synthetic command".as_slice())
                } else {
                    Box::default()
                },
            };
            assert_eq!(command.request.key.subject, grant.subject);
            let wrong_tenant = cat.authorize(credential, scope, access, deadline).unwrap();
            assert_eq!(
                wrong_tenant
                    .admit(route(2, 1, 1).scope, command.request, access, units(1))
                    .await
                    .err(),
                Some(Reject::Denied)
            );
            let w = grant
                .proof
                .admit(command.scope, command.request, access, units(1))
                .await
                .unwrap();
            assert_eq!(w.action(), access);
            assert_eq!(w.request(), command.request);
            assert_eq!(w.deadline(), command.deadline);
            assert_eq!(w.current(), Ok(a));
        }
        idle(&cat);
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_producers_preserve_node_tenant_and_database_limits() {
    timeout(LIMIT, async {
        let cat = History::new(limits([3, 2, 1], [48, 32, 16])).catalog;
        let starting = Arc::new(Barrier::new(4));
        let release = Arc::new(Barrier::new(4));
        let ledger = Arc::new(Mutex::new(BTreeSet::new()));
        let mut workers = JoinSet::new();
        let mut completed = 0;
        // Hold three independent executions with explicit checkpoints.
        for (t, d) in [(1, 1), (1, 2), (2, 1)] {
            let (cat, start, release) = (cat.clone(), starting.clone(), release.clone());
            workers.spawn(async move {
                let w = enter(&cat, route(t, d, 1), Write, t * 10 + d)
                    .await
                    .unwrap();
                start.wait().await;
                release.wait().await;
                assert_eq!(w.current(), Ok(route(t, d, 1)));
                1
            });
        }
        starting.wait().await;
        assert_eq!(
            cat.usage(Write),
            Usage {
                running: 3,
                outstanding: 3
            }
        );
        for worker in 0..24 {
            let (cat, ledger) = (cat.clone(), ledger.clone());
            workers.spawn(async move {
                for step in 0..64 {
                    let t = 1 + worker % 3;
                    let d = 1 + (worker / 3 + step) % 3;
                    let b = if d == 1 { 1 + worker % 2 } else { 1 };
                    let a = route(t, d, b);
                    let n = 100 + worker * 64 + step;
                    let w = enter(&cat, a, Write, n).await.unwrap();
                    {
                        let mut concurrent = ledger.lock().unwrap();
                        assert!(concurrent.insert((t, d)));
                        assert!(concurrent.len() <= 3);
                        assert!(concurrent.iter().filter(|(other, _)| *other == t).count() <= 2);
                    }
                    yield_now().await;
                    assert_eq!(w.current(), Ok(a));
                    assert_eq!(w.request(), request(n));
                    assert!(ledger.lock().unwrap().remove(&(t, d)));
                    drop(w);
                }
                64
            });
        }
        registered(&cat, 27).await;
        assert_eq!(cat.usage(Write).running, 3);
        release.wait().await;
        while let Some(result) = workers.join_next().await {
            completed += result.unwrap();
        }
        assert_eq!(completed, 3 + 24 * 64);
        assert!(ledger.lock().unwrap().is_empty());
        idle(&cat);
    })
    .await
    .unwrap();
}
