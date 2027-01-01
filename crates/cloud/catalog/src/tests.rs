#![cfg(test)]

use super::*;
use Access::{Cancel, Lookup, Query, Write};
use Reject::{Denied, Expired, Full, History, Invalid, Stale};
use Transition::*;
use ahadb_decision::Key;
use std::time::Duration;
use tokio::time::advance;

fn id(n: u128) -> Id {
    Id::new(n).unwrap()
}
fn nz(n: u64) -> NonZeroU64 {
    NonZeroU64::new(n).unwrap()
}
fn units(n: u8) -> NonZeroU8 {
    NonZeroU8::new(n).unwrap()
}
fn cap(node: u16, tenant: u16, database: u16) -> Capacity {
    Capacity {
        node: node.try_into().unwrap(),
        tenant: tenant.try_into().unwrap(),
        database: database.try_into().unwrap(),
    }
}
fn limits() -> Limits {
    let lane = Budget {
        running: cap(1, 1, 1),
        outstanding: cap(8, 5, 3),
    };
    Limits {
        tenants: 4.try_into().unwrap(),
        write: lane,
        query: lane,
        resolution: lane,
    }
}

const RIGHTS: Rights = Rights {
    write: true,
    query: true,
    lookup: true,
    cancel: true,
};

fn tenant(number: u128, scopes: u16, subjects: u16) -> Fact {
    Fact::Tenant {
        tenant: id(number),
        policy: nz(1),
        plan: Plan {
            weight: units(1),
            scopes: scopes.try_into().unwrap(),
            subjects_per_scope: subjects.try_into().unwrap(),
        },
    }
}
fn authority(db: u128, branch: u128) -> Authority {
    Authority {
        scope: Scope {
            deployment: id(1),
            tenant: id(2),
            database: id(db),
            branch: id(branch),
            incarnation: id(5),
            generation: id(6),
        },
        group: id(7),
        group_incarnation: id(8),
        placement_epoch: 1,
        owner: id(9),
        owner_epoch: 1,
        policy_epoch: 1,
        acl_version: 0,
        schema_version: 1,
    }
}
fn reserve(a: Authority, operation: u128) -> Fact {
    Fact::Reserved {
        authority: a,
        operation: id(operation),
    }
}
fn change(expected: Authority, transition: Transition) -> Fact {
    Fact::Changed {
        expected,
        transition,
    }
}
fn grant(a: Authority, subject: u128, rights: Rights) -> Fact {
    change(
        a,
        Granted {
            subject: id(subject),
            window: nz(1),
            rights,
        },
    )
}
fn transfer(serial: u128) -> Transfer {
    Transfer {
        movement: Movement {
            serial: id(serial),
            destination: Group {
                id: id(70),
                incarnation: id(80),
            },
            owner: id(10),
            placement_epoch: 2,
            owner_epoch: 2,
        },
        cut: 19,
        root: [2; 32],
        manifest: [3; 32],
    }
}
fn credential(a: Authority, subject: u128) -> Credential {
    Credential {
        scope: a.scope,
        subject: id(subject),
        policy_epoch: a.policy_epoch,
        acl_version: a.acl_version,
        request_epoch: nz(1),
        expires_at: Instant::now() + Duration::from_secs(120),
    }
}
fn request(subject: u128) -> Request {
    Request {
        key: Key {
            subject: id(subject),
            epoch: 1,
            request: id(32),
        },
        fingerprint: [31; 32],
    }
}
fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(20)
}

struct Feed {
    cat: Arc<Catalog>,
    seq: u64,
}

impl Feed {
    fn new() -> Self {
        Self {
            cat: Catalog::new(id(1), 0, limits()).unwrap(),
            seq: 0,
        }
    }
    fn push(&mut self, fact: Fact) {
        self.seq += 1;
        self.cat.observe(nz(self.seq), fact).unwrap();
    }
    fn reject(&self, fact: Fact, reason: Reject) {
        assert_eq!(self.cat.observe(nz(self.seq + 1), fact), Err(reason));
    }
    fn create(&mut self, a: Authority, op: u128) {
        self.push(reserve(a, op));
        self.push(change(a, CreatedInactive(id(op))));
        self.push(change(a, Activated(id(op))));
    }
    fn active(&mut self, db: u128, branch: u128) -> Authority {
        let mut a = authority(db, branch);
        self.create(a, 100 * db + branch);
        self.push(grant(a, 10, RIGHTS));
        a.acl_version += 1;
        a
    }
    fn permit(&self, a: Authority, action: Access) -> Result<Permit, Reject> {
        self.cat
            .authorize(credential(a, 10), a.scope, action, deadline())
    }
    fn ready() -> (Self, Authority) {
        let mut f = Self::new();
        f.push(tenant(2, 4, 3));
        let a = f.active(3, 4);
        (f, a)
    }
}

#[test]
fn gaps_lag_duplicate_tail_and_conflicting_replay() {
    let cat = Catalog::new(id(1), 2, limits()).unwrap();
    let first = tenant(2, 1, 1);
    let second = tenant(3, 1, 1);
    assert_eq!(cat.pending_barriers(id(2)), Err(History));
    cat.observe(nz(1), first).unwrap();
    cat.observe(nz(1), first).unwrap();
    cat.require(0);
    assert_eq!(cat.pending_barriers(id(2)), Err(History));
    cat.observe(nz(2), second).unwrap();
    assert_eq!(cat.pending_barriers(id(2)), Ok(None));
    assert_eq!(cat.pending_barriers(id(99)), Err(Denied));
    let fourth = tenant(5, 1, 1);
    assert_eq!(cat.observe(nz(4), fourth), Err(History));
    assert_eq!(cat.pending_barriers(id(2)), Err(History));
    cat.observe(nz(3), tenant(4, 1, 1)).unwrap();
    assert_eq!(cat.pending_barriers(id(2)), Err(History));
    cat.observe(nz(4), fourth).unwrap();
    assert_eq!(cat.pending_barriers(id(2)), Ok(None));
    assert_eq!(cat.observe(nz(4), first), Err(History));
    assert_eq!(cat.observe(nz(5), tenant(6, 1, 1)), Err(History));
    assert_eq!(cat.pending_barriers(id(2)), Err(History));
}

#[test]
fn reservations_bind_scope_creation_operation_and_actual_group() {
    let mut f = Feed::new();
    let a = authority(3, 4);
    f.reject(reserve(a, 1), Denied);
    f.push(tenant(2, 2, 1));
    f.reject(tenant(2, 1, 1), Invalid);
    f.reject(
        reserve(
            Authority {
                scope: Scope {
                    deployment: id(42),
                    ..a.scope
                },
                ..a
            },
            1,
        ),
        Stale,
    );
    for wrong in [
        Authority {
            policy_epoch: 2,
            ..a
        },
        Authority {
            placement_epoch: 0,
            ..a
        },
        Authority {
            owner_epoch: 0,
            ..a
        },
    ] {
        f.reject(reserve(wrong, 1), Invalid);
    }
    f.push(reserve(a, 1));
    assert_eq!(f.permit(a, Write).err(), Some(Stale));
    f.reject(change(a, Activated(id(1))), Invalid);
    f.reject(change(a, CreatedInactive(id(2))), Invalid);
    f.push(change(a, CreatedInactive(id(1))));
    assert_eq!(f.permit(a, Write).err(), Some(Stale));
    f.reject(change(a, Activated(id(2))), Invalid);
    f.push(change(a, Activated(id(1))));
    assert_eq!(f.permit(a, Write).err(), Some(Denied));
    f.reject(reserve(a, 9), Invalid);
    let branch = authority(3, 5);
    f.reject(reserve(branch, 1), Invalid);
    f.create(branch, 2);
    f.reject(reserve(authority(4, 5), 3), Invalid);
    f.reject(
        change(
            Authority {
                owner_epoch: 2,
                ..a
            },
            Retired,
        ),
        Stale,
    );
    f.push(change(a, Retired));
    assert_eq!(f.permit(a, Lookup).err(), Some(Stale));
    f.reject(change(a, Recovered), Stale);
    f.reject(reserve(a, 3), Invalid);
    f.push(grant(branch, 10, RIGHTS));
    let branch = Authority {
        acl_version: 1,
        ..branch
    };
    assert!(f.permit(branch, Query).is_ok());
    f.reject(grant(branch, 11, RIGHTS), Invalid);
}

#[tokio::test(start_paused = true)]
async fn exact_scope_acl_window_rights_and_retired_subjects() {
    let (mut f, a) = Feed::ready();
    for bad in [
        Scope {
            tenant: id(11),
            ..a.scope
        },
        Scope {
            database: id(4),
            ..a.scope
        },
        Scope {
            branch: id(5),
            ..a.scope
        },
        Scope {
            generation: id(7),
            ..a.scope
        },
        Scope {
            deployment: id(8),
            ..a.scope
        },
        Scope {
            incarnation: id(13),
            ..a.scope
        },
    ] {
        assert_eq!(
            f.cat
                .authorize(credential(a, 10), bad, Write, deadline())
                .err(),
            Some(Denied)
        );
        assert!(f.permit(Authority { scope: bad, ..a }, Write).is_err());
    }
    let c = credential(a, 10);
    for wrong in [
        Credential {
            acl_version: 0,
            ..c
        },
        Credential {
            policy_epoch: 0,
            ..c
        },
        Credential {
            request_epoch: nz(2),
            ..c
        },
        Credential {
            expires_at: deadline(),
            ..c
        },
        Credential {
            subject: id(17),
            ..c
        },
    ] {
        assert_eq!(
            f.cat.authorize(wrong, a.scope, Query, deadline()).err(),
            Some(Denied)
        );
    }
    assert_eq!(
        f.cat.authorize(c, a.scope, Write, Instant::now()).err(),
        Some(Expired)
    );
    f.reject(grant(a, 10, RIGHTS), Invalid);
    f.push(grant(
        a,
        11,
        Rights {
            write: false,
            query: true,
            lookup: true,
            cancel: false,
        },
    ));
    let b = Authority {
        acl_version: 2,
        ..a
    };
    assert_eq!(f.permit(a, Write).err(), Some(Denied));
    for action in [Write, Query, Lookup, Cancel] {
        let result = f
            .cat
            .authorize(credential(b, 11), b.scope, action, deadline());
        assert_eq!(result.is_ok(), matches!(action, Query | Lookup));
    }
    let reader = f
        .cat
        .authorize(credential(b, 11), b.scope, Query, deadline())
        .unwrap()
        .admit(b.scope, request(11), Query, units(1))
        .await
        .unwrap();
    assert_eq!(reader.current_for(Lookup), Ok(b));
    assert_eq!(reader.current_for(Write), Err(Denied));
    assert_eq!(reader.current_for(Cancel), Err(Denied));
    let held = f
        .permit(b, Write)
        .unwrap()
        .admit(b.scope, request(10), Write, units(1))
        .await
        .unwrap();
    f.push(change(b, Revoked(id(10))));
    assert_eq!(held.current(), Err(Denied));
    assert_eq!(reader.current_for(Lookup), Err(Denied));
    let revoked = Authority {
        acl_version: 3,
        ..b
    };
    assert_eq!(f.permit(revoked, Lookup).err(), Some(Denied));
    f.reject(grant(revoked, 10, RIGHTS), Invalid);
    f.reject(change(revoked, Revoked(id(10))), Stale);
}

#[tokio::test(start_paused = true)]
async fn proposal_and_disclosure_recheck_ownership_even_without_a_data_change() {
    let (mut f, a) = Feed::ready();
    let permit = f.permit(a, Write).unwrap();
    let work = f
        .permit(a, Lookup)
        .unwrap()
        .admit(a.scope, request(10), Lookup, units(1))
        .await
        .unwrap();
    assert_eq!(work.current(), Ok(a));
    assert_eq!(work.action(), Lookup);
    assert_eq!(work.request(), request(10));
    assert_eq!(work.deadline(), deadline());
    f.reject(change(a, Fenced(a.owner)), Invalid);
    f.push(change(a, Fenced(id(10))));
    assert_eq!(work.current(), Err(Stale));
    assert_eq!(work.current_for(Cancel), Err(Stale));
    let b = Authority {
        owner: id(10),
        owner_epoch: 2,
        ..a
    };
    f.reject(change(a, Recovered), Stale);
    f.push(change(b, Recovered));
    assert_eq!(work.current(), Err(Stale));
    assert_eq!(
        permit
            .admit(a.scope, request(10), Write, units(1))
            .await
            .err(),
        Some(Stale)
    );
    let new = f
        .permit(b, Write)
        .unwrap()
        .admit(a.scope, request(10), Write, units(1))
        .await
        .unwrap();
    assert_eq!(new.current(), Ok(b));
    advance(Duration::from_secs(21)).await;
    assert_eq!(new.current(), Err(Expired));
    assert_eq!(new.current_for(Lookup), Err(Expired));
}

#[test]
fn invalid_or_exhausted_epochs_never_wrap() {
    let mut f = Feed::new();
    f.push(tenant(2, 3, 2));
    let a = authority(3, 4);
    let b = Authority {
        acl_version: u64::MAX,
        owner_epoch: u64::MAX,
        placement_epoch: u64::MAX,
        ..a
    };
    f.create(b, 1);
    f.reject(grant(b, 10, RIGHTS), Invalid);
    f.reject(change(b, Fenced(id(10))), Invalid);
    f.reject(change(b, Prepared(transfer(1).movement)), Invalid);
    let c = Authority {
        owner_epoch: u64::MAX,
        ..authority(3, 5)
    };
    f.create(c, 2);
    f.reject(change(c, Prepared(transfer(1).movement)), Invalid);
    let d = Authority {
        acl_version: u64::MAX - 1,
        ..authority(3, 6)
    };
    f.create(d, 3);
    f.push(grant(d, 10, RIGHTS));
    f.reject(
        change(
            Authority {
                acl_version: u64::MAX,
                ..d
            },
            Revoked(id(10)),
        ),
        Invalid,
    );
}

#[tokio::test(start_paused = true)]
async fn move_requires_matching_source_import_activation_and_current_acl() {
    let (mut f, initial) = Feed::ready();
    f.push(grant(initial, 11, RIGHTS));
    let a = Authority {
        acl_version: 2,
        ..initial
    };
    let previous = f.permit(a, Write).unwrap();
    let abandoned = transfer(1);
    let seal = transfer(2);
    let plan = seal.movement;
    for invalid in [
        Movement {
            placement_epoch: 3,
            ..plan
        },
        Movement {
            owner_epoch: 1,
            ..plan
        },
        Movement {
            destination: Group {
                id: a.group,
                incarnation: id(11),
            },
            ..plan
        },
    ] {
        f.reject(change(a, Prepared(invalid)), Invalid);
    }
    f.push(change(a, Prepared(abandoned.movement)));
    assert_eq!(f.permit(a, Write).err(), Some(Stale));
    f.reject(change(a, Abandoned(plan)), Invalid);
    f.push(change(a, Abandoned(abandoned.movement)));
    assert!(f.permit(a, Write).is_ok());
    f.reject(change(a, Prepared(abandoned.movement)), Invalid);
    f.push(change(a, Prepared(plan)));
    f.reject(change(a, Frozen(abandoned)), Invalid);
    f.push(change(a, Frozen(seal)));
    assert_eq!(f.permit(a, Cancel).err(), Some(Stale));
    f.reject(change(a, Abandoned(plan)), Invalid);
    f.reject(change(a, Published(seal)), Invalid);
    let wrong = Transfer {
        root: [9; 32],
        ..seal
    };
    f.reject(change(a, Imported(wrong)), Invalid);
    f.push(change(a, Imported(seal)));
    assert_eq!(f.permit(a, Query).err(), Some(Stale));
    f.reject(change(a, Published(wrong)), Invalid);
    f.push(change(a, Revoked(id(11))));
    let b = Authority {
        acl_version: 3,
        ..a
    };
    f.reject(change(a, Published(seal)), Stale);
    f.reject(change(b, Published(seal)), Invalid);
    f.push(change(b, Imported(seal)));
    f.reject(change(b, Published(seal)), Invalid);
    f.reject(change(b, TargetActivated(wrong)), Invalid);
    f.push(change(b, TargetActivated(seal)));
    let target = Authority {
        group: id(70),
        group_incarnation: id(80),
        owner: id(10),
        owner_epoch: 2,
        placement_epoch: 2,
        ..b
    };
    assert_eq!(f.permit(target, Lookup).err(), Some(Stale));
    f.reject(change(b, Published(seal)), Stale);
    f.reject(change(target, Published(wrong)), Invalid);
    f.push(change(target, Published(seal)));
    assert_eq!(
        previous
            .admit(a.scope, request(10), Write, units(1))
            .await
            .err(),
        Some(Denied)
    );
    let current = f
        .permit(b, Write)
        .unwrap()
        .admit(b.scope, request(10), Write, units(1))
        .await
        .unwrap()
        .current()
        .unwrap();
    assert_eq!(current, target);
    assert_eq!(
        f.cat
            .authorize(credential(current, 11), a.scope, Cancel, deadline())
            .err(),
        Some(Denied)
    );
}

#[test]
fn global_disable_tracks_reserved_and_both_migration_groups_until_all_barriers() {
    for transition_count in 1..=4 {
        let (mut f, a) = Feed::ready();
        let pending = Authority {
            group: id(90),
            ..authority(3, 5)
        };
        f.push(reserve(pending, 77));
        let transfer = transfer(1);
        for event in [
            Prepared(transfer.movement),
            Frozen(transfer),
            Imported(transfer),
            TargetActivated(transfer),
        ]
        .into_iter()
        .take(transition_count)
        {
            f.push(change(a, event));
        }
        let stop = Fact::Disabling {
            tenant: id(2),
            policy: nz(2),
        };
        let ack = |group| Fact::PolicyApplied {
            tenant: id(2),
            policy: nz(2),
            group,
        };
        f.reject(
            Fact::Disabling {
                tenant: id(3),
                policy: nz(2),
            },
            Stale,
        );
        f.reject(
            Fact::Disabling {
                tenant: id(2),
                policy: nz(4),
            },
            Stale,
        );
        f.reject(ack(transfer.movement.destination), Stale);
        f.push(stop);
        assert_eq!(f.cat.pending_barriers(id(2)), Ok(Some(3)));
        assert_eq!(f.permit(a, Write).err(), Some(Denied));
        f.reject(stop, Stale);
        f.reject(change(a, Published(transfer)), Denied);
        f.reject(reserve(authority(4, 4), 2), Denied);
        f.reject(
            ack(Group {
                id: id(7),
                incarnation: id(99),
            }),
            Stale,
        );
        f.push(ack(transfer.movement.destination));
        assert_eq!(f.cat.pending_barriers(id(2)), Ok(Some(2)));
        f.reject(ack(transfer.movement.destination), Stale);
        f.push(ack(Group {
            id: id(90),
            incarnation: id(8),
        }));
        f.push(ack(Group {
            id: a.group,
            incarnation: a.group_incarnation,
        }));
        assert_eq!(f.cat.pending_barriers(id(2)), Ok(Some(0)));
        assert_eq!(f.permit(a, Lookup).err(), Some(Denied));
    }
}

#[test]
fn disabled_policy_counter_must_not_wrap_and_lag_hides_routes() {
    let (mut f, a) = Feed::ready();
    f.cat.require(f.seq + 1);
    assert_eq!(f.permit(a, Write).err(), Some(History));
    f.push(Fact::Tenant {
        tenant: id(5),
        policy: nz(u64::MAX),
        plan: Plan {
            weight: units(1),
            scopes: 1.try_into().unwrap(),
            subjects_per_scope: 1.try_into().unwrap(),
        },
    });
    f.reject(
        Fact::Disabling {
            tenant: id(5),
            policy: nz(1),
        },
        Invalid,
    );
}

#[tokio::test(start_paused = true)]
async fn permit_rejects_operation_scope_subject_and_window_substitution() {
    let (f, a) = Feed::ready();
    let mut wrong = request(10);
    wrong.key.epoch = 2;
    for (scope, request, access) in [
        (a.scope, request(10), Cancel),
        (authority(3, 5).scope, request(10), Lookup),
        (a.scope, request(11), Lookup),
        (a.scope, wrong, Lookup),
    ] {
        assert_eq!(
            f.permit(a, Lookup)
                .unwrap()
                .admit(scope, request, access, units(1))
                .await
                .err(),
            Some(Denied)
        );
    }
    assert_eq!(f.cat.usage(Lookup), Usage::default());
}

fn poll_once<F: Future>(f: std::pin::Pin<&mut F>) -> std::task::Poll<F::Output> {
    f.poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
}

#[tokio::test(start_paused = true)]
async fn three_classes_branch_quota_wait_timeout_drop_and_revalidation() {
    let (mut f, a) = Feed::ready();
    let branch = f.active(3, 5);
    let enter = |a: Authority, kind| {
        f.permit(a, kind)
            .unwrap()
            .admit(a.scope, request(10), kind, units(1))
    };
    let writer = enter(a, Write).await.unwrap();
    let reader = enter(a, Query).await.unwrap();
    let check = enter(a, Lookup).await.unwrap();
    let mut waiting = Box::pin(enter(branch, Write));
    let mut cancelled = Box::pin(enter(a, Write));
    assert!(poll_once(waiting.as_mut()).is_pending());
    assert!(poll_once(cancelled.as_mut()).is_pending());
    assert_eq!(enter(a, Write).await.err(), Some(Full));
    assert_eq!(
        f.cat.usage(Write),
        Usage {
            outstanding: 3,
            running: 1
        }
    );
    assert_eq!(
        f.cat.usage(Query),
        Usage {
            outstanding: 1,
            running: 1
        }
    );
    assert_eq!(
        f.cat.usage(Cancel),
        Usage {
            outstanding: 1,
            running: 1
        }
    );
    drop(cancelled);
    assert_eq!(f.cat.usage(Write).outstanding, 2);
    let mut cancel = Box::pin(enter(a, Cancel));
    assert!(poll_once(cancel.as_mut()).is_pending());
    drop(check);
    let cancel = cancel.await.unwrap();
    assert_eq!(cancel.action(), Cancel);
    drop((cancel, reader));
    assert_eq!(f.cat.usage(Query), Usage::default());
    assert_eq!(f.cat.usage(Lookup), Usage::default());
    let mut expires = Box::pin(
        f.cat
            .authorize(
                credential(a, 10),
                a.scope,
                Write,
                Instant::now() + Duration::from_millis(5),
            )
            .unwrap()
            .admit(a.scope, request(10), Write, units(1)),
    );
    assert!(poll_once(expires.as_mut()).is_pending());
    advance(Duration::from_millis(6)).await;
    assert_eq!(expires.await.err(), Some(Expired));
    assert_eq!(
        f.cat.usage(Write),
        Usage {
            outstanding: 2,
            running: 1
        }
    );
    f.push(change(branch, Revoked(id(10))));
    drop(writer);
    assert_eq!(waiting.await.err(), Some(Denied));
    assert_eq!(f.cat.usage(Write), Usage::default());
}

#[test]
fn inconsistent_limits_cannot_create_pools() {
    for running in [cap(2, 1, 1), cap(1, 2, 1), cap(1, 1, 2)] {
        let bad = Budget {
            running,
            outstanding: cap(1, 1, 1),
        };
        let mut l = limits();
        l.write = bad;
        assert_eq!(Catalog::new(id(1), 0, l).err(), Some(Invalid));
        let mut l = limits();
        l.query = bad;
        assert_eq!(Catalog::new(id(1), 0, l).err(), Some(Invalid));
        let mut l = limits();
        l.resolution = bad;
        assert_eq!(Catalog::new(id(1), 0, l).err(), Some(Invalid));
    }
}

fn granted(ticket: &Ticket) -> bool {
    let future = ticket.wake.notified();
    poll_once(std::pin::pin!(future)).is_ready()
}

#[test]
fn saturated_database_and_tenant_do_not_block_other_eligible_queues() {
    let pool = Pool::new(Budget {
        running: cap(3, 2, 1),
        outstanding: cap(8, 5, 3),
    })
    .unwrap();
    let enter = |t, d| pool.enqueue(id(t), id(d), units(1), units(1));
    let first = enter(1, 1).unwrap();
    assert!(granted(&first));
    let waiting = enter(1, 1).unwrap();
    let cancelled = enter(1, 1).unwrap();
    assert_eq!(enter(1, 1).err(), Some(Full));
    let second = enter(1, 2).unwrap();
    assert!(granted(&second));
    let sibling = enter(1, 3).unwrap();
    assert_eq!(enter(1, 4).err(), Some(Full));
    let other = enter(2, 1).unwrap();
    assert!(granted(&other));
    let blocked = enter(3, 1).unwrap();
    let extra = enter(3, 1).unwrap();
    assert_eq!(enter(4, 1).err(), Some(Full));
    assert_eq!(
        pool.usage(),
        Usage {
            running: 3,
            outstanding: 8
        }
    );
    assert!(!granted(&waiting));
    assert!(!granted(&sibling));
    drop(cancelled);
    drop(waiting);
    drop(extra);
    drop(blocked);
    drop(second);
    assert!(granted(&sibling));
    drop((first, sibling, other));
    assert_eq!(pool.usage(), Usage::default());
}

#[test]
fn deficit_rotation_charges_cost_rotates_databases_and_clears_idle_credit() {
    let pool = Pool::new(Budget {
        running: cap(1, 1, 1),
        outstanding: cap(20, 20, 20),
    })
    .unwrap();
    let enter = |t, d, weight, cost| {
        pool.enqueue(id(t), id(d), units(weight), units(cost))
            .unwrap()
    };
    let guard = enter(9, 9, 1, 255);
    assert!(granted(&guard));
    let mut tasks = Vec::new();
    for _ in 0..3 {
        tasks.push((1, 3, enter(1, 3, 3, 1)));
        tasks.push((1, 4, enter(1, 4, 3, 1)));
    }
    for _ in 0..2 {
        tasks.push((2, 5, enter(2, 5, 1, 1)));
    }
    drop(guard);
    for expected in [
        (1, 3),
        (1, 4),
        (1, 3),
        (2, 5),
        (1, 4),
        (1, 3),
        (1, 4),
        (2, 5),
    ] {
        let at = tasks
            .iter()
            .position(|(_, _, ticket)| granted(ticket))
            .unwrap();
        let (tenant, database, ticket) = tasks.remove(at);
        assert_eq!((tenant, database), expected);
        assert_eq!(pool.usage().running, 1);
        drop(ticket);
    }
    assert_eq!(pool.usage(), Usage::default());
    drop(enter(1, 3, 3, 1));
    let hold = enter(9, 9, 1, 1);
    let expensive = enter(1, 3, 3, 5);
    let inexpensive = enter(2, 5, 1, 1);
    drop(hold);
    assert!(granted(&inexpensive));
    assert!(!granted(&expensive));
    drop(inexpensive);
    assert!(granted(&expensive));
}

#[tokio::test(start_paused = true)]
async fn closing_a_view_also_fences_outstanding_users() {
    let (f, a) = Feed::ready();
    let work = f
        .permit(a, Write)
        .unwrap()
        .admit(a.scope, request(10), Write, units(1))
        .await
        .unwrap();
    assert_eq!(work.current(), Ok(a));
    f.cat.invalidate();
    f.cat.invalidate();
    assert_eq!(work.current(), Err(History));
    assert_eq!(f.permit(a, Lookup).err(), Some(History));
    f.reject(change(a, Retired), History);
    drop(work);
    assert_eq!(f.cat.usage(Write), Usage::default());
}

#[tokio::test(start_paused = true)]
async fn cancelled_or_expired_after_grant_but_before_poll_passes_on_the_slot() {
    for expire in [false, true] {
        let (f, a) = Feed::ready();
        let wait = || {
            f.permit(a, Write)
                .unwrap()
                .admit(a.scope, request(10), Write, units(1))
        };
        let holder = wait().await.unwrap();
        let mut first = Box::pin(
            f.cat
                .authorize(
                    credential(a, 10),
                    a.scope,
                    Write,
                    Instant::now() + Duration::from_millis(2),
                )
                .unwrap()
                .admit(a.scope, request(10), Write, units(1)),
        );
        let mut next = Box::pin(wait());
        assert!(poll_once(first.as_mut()).is_pending());
        assert!(poll_once(next.as_mut()).is_pending());
        drop(holder);
        assert_eq!(
            f.cat.usage(Write),
            Usage {
                outstanding: 2,
                running: 1
            }
        );
        assert!(poll_once(next.as_mut()).is_pending());
        if expire {
            advance(Duration::from_millis(3)).await;
            assert_eq!(first.await.err(), Some(Expired));
        } else {
            drop(first);
        }
        let winner = next.await.unwrap();
        assert_eq!(winner.current(), Ok(a));
        assert_eq!(
            f.cat.usage(Write),
            Usage {
                outstanding: 1,
                running: 1
            }
        );
        drop(winner);
        assert_eq!(f.cat.usage(Write), Usage::default());
    }
}

#[test]
fn target_cannot_publish_a_revoked_acl_or_another_manifest() {
    let (mut f, a) = Feed::ready();
    let seal = transfer(1);
    for transition in [
        Prepared(seal.movement),
        Frozen(seal),
        Imported(seal),
        TargetActivated(seal),
    ] {
        f.push(change(a, transition));
    }
    let target = Authority {
        group: id(70),
        group_incarnation: id(80),
        owner: id(10),
        owner_epoch: 2,
        placement_epoch: 2,
        ..a
    };
    f.reject(change(a, Revoked(id(10))), Stale);
    f.push(change(target, Revoked(id(10))));
    f.reject(change(target, Published(seal)), Stale);
    let current = Authority {
        acl_version: 2,
        ..target
    };
    for wrong in [
        Transfer { cut: 20, ..seal },
        Transfer {
            manifest: [21; 32],
            ..seal
        },
    ] {
        f.reject(change(current, Published(wrong)), Invalid);
    }
    f.push(change(current, Published(seal)));
    assert_eq!(f.permit(current, Write).err(), Some(Denied));
    assert_eq!(f.permit(a, Lookup).err(), Some(Denied));
}

#[test]
fn disabled_tenants_retain_their_slot_and_overflow_closes_service() {
    let mut config = limits();
    config.tenants = 1.try_into().unwrap();
    let cat = Catalog::new(id(1), 0, config).unwrap();
    cat.observe(nz(1), tenant(2, 1, 1)).unwrap();
    cat.observe(
        nz(2),
        Fact::Disabling {
            tenant: id(2),
            policy: nz(2),
        },
    )
    .unwrap();
    assert_eq!(cat.pending_barriers(id(2)), Ok(Some(0)));
    assert_eq!(cat.observe(nz(3), tenant(3, 1, 1)), Err(Full));
    assert_eq!(cat.pending_barriers(id(2)), Err(History));
    assert_eq!(cat.pending_barriers(id(3)), Err(History));
}
fn start_mount(people: &std::collections::BTreeMap<Id, (NonZeroU64, Rights)>) -> Mount<'_> {
    Mount {
        plan: Plan {
            weight: units(1),
            scopes: 2.try_into().unwrap(),
            subjects_per_scope: 2.try_into().unwrap(),
        },
        creation: id(19),
        authority: Authority {
            owner: id(1),
            acl_version: 1,
            ..authority(3, 4)
        },
        subjects: people,
    }
}

#[test]
fn invalid_fixed_deployments_cannot_publish_a_partial_view() {
    let people = std::collections::BTreeMap::from([(id(10), (nz(1), RIGHTS))]);
    let empty = std::collections::BTreeMap::new();
    let many = std::collections::BTreeMap::from([
        (id(10), (nz(1), RIGHTS)),
        (id(11), (nz(1), RIGHTS)),
        (id(12), (nz(1), RIGHTS)),
    ]);
    let m = start_mount(&people);
    let a = m.authority;
    let mut second = m;
    second.creation = id(21);
    second.authority.group = id(8);
    let mut mismatch = second;
    mismatch.plan.weight = units(2);
    let check = |mounts: &[Mount<'_>]| Catalog::fixed(id(1), id(1), limits(), mounts);
    assert!(check(&[]).is_err());
    assert!(Catalog::fixed(id(1), id(4), limits(), &[m]).is_err());
    assert!(Catalog::fixed(id(2), id(1), limits(), &[m]).is_err());
    assert!(check(&[m, m]).is_err());
    assert!(check(&[m, second]).is_err());
    second.authority.scope.branch = id(9);
    // Distinct creation, database key and operation. The physical group
    // alone would be reused by two independently admissible database routes.
    let mut alias = second;
    alias.authority.group = a.group;
    assert!(matches!(check(&[m, alias]), Err(Invalid)));
    mismatch.authority.scope.branch = id(10);
    assert!(check(&[m, mismatch]).is_err());
    check(&[m, second]).unwrap();
    for bad in [
        Mount {
            subjects: &empty,
            ..m
        },
        Mount {
            subjects: &many,
            authority: Authority {
                acl_version: 3,
                ..a
            },
            ..m
        },
        Mount {
            authority: Authority {
                acl_version: 2,
                ..a
            },
            ..m
        },
        Mount {
            authority: Authority {
                policy_epoch: 0,
                ..a
            },
            ..m
        },
        Mount {
            authority: Authority { owner: id(9), ..a },
            ..m
        },
        Mount {
            authority: Authority {
                owner_epoch: 0,
                ..a
            },
            ..m
        },
    ] {
        assert!(check(&[bad]).is_err());
    }
    let mut broken = limits();
    broken.tenants = 1.try_into().unwrap();
    second.authority.scope.tenant = id(10);
    assert!(matches!(
        Catalog::fixed(id(1), id(1), broken, &[m, second]),
        Err(Full)
    ));
    let mut broken = limits();
    broken.query.running = cap(2, 1, 1);
    broken.query.outstanding = cap(1, 1, 1);
    assert!(matches!(
        Catalog::fixed(id(1), id(1), broken, &[m]),
        Err(Invalid)
    ));
}

#[tokio::test]
async fn only_local_active_views_admit_and_each_handoff_invalidates_prior_work() {
    let people = std::collections::BTreeMap::from([(id(10), (nz(1), RIGHTS))]);
    let m = start_mount(&people);
    let a = m.authority;
    let cat = Catalog::fixed(id(1), id(2), limits(), &[m]).unwrap();
    let permit = || cat.authorize(credential(a, 10), a.scope, Write, deadline());
    assert!(matches!(permit(), Err(Stale)));
    assert_eq!(cat.confirm_local(a), Err(Denied));
    let b = Authority { owner: id(2), ..a };
    assert_eq!(cat.confirm_local(b), Err(Stale));
    let mut unknown = b;
    unknown.scope.database = id(7);
    assert_eq!(cat.confirm_local(unknown), Err(Stale));
    unknown.scope.tenant = id(5);
    assert_eq!(cat.confirm_local(unknown), Err(Denied));
    let current = Authority {
        owner_epoch: 2,
        ..b
    };
    for bad in [
        Authority {
            acl_version: 2,
            ..current
        },
        Authority {
            policy_epoch: 2,
            ..current
        },
        Authority {
            placement_epoch: 2,
            ..current
        },
        Authority {
            group_incarnation: id(4),
            ..current
        },
        Authority {
            schema_version: 2,
            ..current
        },
        Authority {
            scope: Scope {
                incarnation: id(9),
                ..b.scope
            },
            ..current
        },
    ] {
        assert_eq!(cat.confirm_local(bad), Err(Stale));
    }
    assert!(matches!(permit(), Err(Stale)));
    cat.confirm_local(current).unwrap();
    cat.confirm_local(current).unwrap();
    assert_eq!(cat.observe(nz(1), tenant(5, 1, 1)), Err(History));
    let previous = permit().unwrap();
    let work = permit()
        .unwrap()
        .admit(a.scope, request(10), Write, units(1))
        .await
        .unwrap();
    assert_eq!(work.current(), Ok(current));
    assert_eq!(
        cat.confirm_local(Authority {
            owner_epoch: 3,
            ..current
        }),
        Err(Stale)
    );
    let latest = Authority {
        owner_epoch: 4,
        ..current
    };
    cat.confirm_local(latest).unwrap();
    assert_eq!(work.current(), Err(Stale));
    assert_eq!(previous.current(), Err(Stale));
    assert_eq!(cat.confirm_local(current), Err(Stale));
    assert_eq!(permit().unwrap().current(), Ok(latest));
    cat.invalidate();
    assert_eq!(cat.confirm_local(latest), Err(History));
    assert_eq!(
        Catalog::new(id(1), 0, limits())
            .unwrap()
            .confirm_local(current),
        Err(Denied)
    );
    let local = Catalog::fixed(id(1), id(1), limits(), &[m]).unwrap();
    local.confirm_local(a).unwrap();
    local.require(1);
    assert_eq!(local.confirm_local(a), Err(History));
}
