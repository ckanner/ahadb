#![cfg(test)]
use super::*;
use ahadb_catalog::{Budget, Capacity, Fact, Limits, Plan, Rights, Transition, Usage};
use ahadb_transaction::{Id, Key, Receipt, Request};
use std::num::NonZeroU64;
use std::time::Duration;
use tokio::task::JoinHandle;
use tokio::time::timeout;

fn id(x: u128) -> Id {
    x.try_into().unwrap()
}
fn n(x: u16) -> NonZeroU16 {
    x.try_into().unwrap()
}
fn unit(x: u8) -> NonZeroU8 {
    x.try_into().unwrap()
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
        acl_version: 1,
        schema_version: 1,
        placement_epoch: 1,
        policy_epoch: 1,
    }
}
fn group() -> Group {
    Group {
        group: id(7),
        group_incarnation: id(8),
    }
}
fn target() -> Target {
    Target {
        database: id(3),
        branch: id(4),
        incarnation: id(5),
        generation: id(6),
    }
}
fn verify(token: &str) -> Option<Credential> {
    (token == "ok").then(|| Credential {
        scope: authority().scope,
        subject: id(9),
        policy_epoch: 1,
        acl_version: 1,
        request_epoch: NonZeroU64::MIN,
        expires_at: Instant::now() + Duration::from_secs(200),
    })
}
type Service = Router<fn(&str) -> Option<Credential>>;
fn router() -> Service {
    with_lookup(true)
}

fn with_lookup(lookup: bool) -> Service {
    let cap = Capacity {
        node: n(64),
        tenant: n(64),
        database: n(64),
    };
    let budget = Budget {
        running: cap,
        outstanding: cap,
    };
    let catalog = Catalog::new(
        id(1),
        0,
        Limits {
            tenants: n(1),
            write: budget,
            query: budget,
            resolution: budget,
        },
    )
    .unwrap();
    let a = Authority {
        acl_version: 0,
        ..authority()
    };
    let fact = |transition| Fact::Changed {
        expected: a,
        transition,
    };
    let operation = id(11);
    for (i, event) in [
        Fact::Tenant {
            tenant: id(2),
            policy: NonZeroU64::MIN,
            plan: Plan {
                weight: unit(1),
                scopes: n(1),
                subjects_per_scope: n(1),
            },
        },
        Fact::Reserved {
            authority: a,
            operation,
        },
        fact(Transition::CreatedInactive(operation)),
        fact(Transition::Activated(operation)),
        fact(Transition::Granted {
            subject: id(9),
            window: NonZeroU64::MIN,
            rights: Rights {
                write: true,
                query: true,
                lookup,
                cancel: true,
            },
        }),
    ]
    .into_iter()
    .enumerate()
    {
        catalog
            .observe(((i + 1) as u64).try_into().unwrap(), event)
            .unwrap();
    }
    Router::new(catalog, verify)
}
fn setup(size: u16) -> (Arc<Service>, Inbox) {
    let mut service = router();
    let inbox = service
        .register(group(), authority().scope, n(128), n(size), n(1))
        .unwrap();
    (Arc::new(service), inbox)
}
fn command(action: Action, task: u16, op: u128, number: u128) -> Command {
    let claim = Claim {
        task,
        expected: 0,
        operation: id(op),
    };
    Command {
        action,
        request: Request {
            key: Key {
                subject: id(9),
                epoch: 1,
                request: id(number),
            },
            fingerprint: claim.fingerprint(),
        },
        deadline: Instant::now() + Duration::from_secs(5),
        scope: authority().scope,
        body: if action == Action::Transaction {
            claim.bytes().into()
        } else {
            Box::new([])
        },
    }
}
async fn grant(service: &Service, cmd: &Command) -> Permit {
    let g = service
        .authorize("ok", target(), cmd.action, cmd.deadline)
        .await
        .unwrap();
    assert_eq!((g.deployment, g.tenant, g.subject), (id(1), id(2), id(9)));
    g.proof
}
async fn send(service: &Arc<Service>, cmd: Command) -> JoinHandle<Reply> {
    let service = service.clone();
    let permission = grant(&service, &cmd).await;
    let ready = service.ports[&group()].ready.clone();
    let task = tokio::spawn(async move { service.dispatch(cmd, permission).await });
    timeout(Duration::from_secs(1), ready.notified())
        .await
        .expect("missing queue signal");
    task
}
async fn refused(service: &Service, cmd: Command, why: Outcome) {
    let permit = grant(service, &cmd).await;
    assert_eq!(
        timeout(Duration::from_secs(1), service.dispatch(cmd, permit))
            .await
            .expect("unexpected admission")
            .unwrap_err(),
        why
    );
}
fn query(item: &Item) -> Request {
    let Query::Lookup {
        scope,
        subject,
        request,
    } = item.lookup()
    else {
        panic!()
    };
    assert_eq!((scope, subject), (authority().scope, id(9)));
    request
}
fn complete(item: Item, authority: Authority, result: Result<Answer, Reason>) {
    let decision = Decision {
        lookup: item.receipt(),
        requires_original: false,
        result,
    };
    item.complete(authority, decision);
}

fn receipt() -> Receipt {
    Receipt {
        cut: 17,
        ordinal: 2,
        result: Box::new([0, 0, 0, 0, 0, 0, 0, 0, 1]),
    }
}

#[tokio::test]
async fn admission_requires_bearer_scoped_target_route_and_canonical_claim() {
    let mut service = router();
    let tx = Action::Transaction;
    let cmd = || command(tx, 1, 1, 1);
    let deadline = cmd().deadline;
    assert!(
        service
            .authorize("bad", target(), tx, deadline)
            .await
            .is_none()
    );
    assert!(
        service
            .authorize(
                "ok",
                Target {
                    generation: id(10),
                    ..target()
                },
                tx,
                deadline
            )
            .await
            .is_none()
    );
    let mut call = cmd();
    call.body = Box::new([]);
    refused(&service, call, Outcome::NotAdmitted).await;
    let mut call = cmd();
    call.request.fingerprint[7] ^= 1;
    refused(&service, call, Outcome::IdentityMismatch).await;
    let mut call = cmd();
    call.action = Action::Cancel;
    refused(&service, call, Outcome::NotAdmitted).await;
    let mut call = cmd();
    call.request.key.epoch = 2;
    refused(&service, call, Outcome::Denied).await;
    refused(&service, cmd(), Outcome::NotAdmitted).await;
    assert!(
        service
            .register(group(), authority().scope, n(257), n(1), n(1))
            .is_none()
    );
    let _inbox = service
        .register(
            group(),
            Scope {
                tenant: id(12),
                ..authority().scope
            },
            n(1),
            n(1),
            n(1),
        )
        .unwrap();
    assert!(
        service
            .register(group(), authority().scope, n(1), n(1), n(1))
            .is_none()
    );
    refused(&service, cmd(), Outcome::NotAdmitted).await;
    let (service, _inbox) = setup(1);
    let mut call = cmd();
    let proof = grant(&service, &call).await;
    call.deadline += Duration::from_millis(1);
    assert_eq!(
        service.dispatch(call, proof).await.unwrap_err(),
        Outcome::NotAdmitted
    );
    refused(&service, command(tx, 129, 1, 1), Outcome::NotAdmitted).await;
    let call = cmd();
    let make_work = || async {
        grant(&service, &call)
            .await
            .admit(call.scope, call.request, Access::Write, unit(1))
            .await
            .unwrap()
    };
    let work = make_work().await;
    assert_eq!(
        service
            .route(
                work,
                None,
                Scope {
                    branch: id(9),
                    ..call.scope
                },
                call.deadline
            )
            .await,
        Err(Outcome::NotAdmitted)
    );
    let work = make_work().await;
    service.catalog.invalidate();
    assert_eq!(
        service.route(work, None, call.scope, call.deadline).await,
        Err(Outcome::NotAdmitted)
    );
}

#[tokio::test]
async fn saturated_writes_leave_a_bounded_control_lane() {
    let (service, mut inbox) = setup(1);
    let tx = Action::Transaction;
    let ready = inbox.notifier();
    assert!(inbox.take(unit(1)).is_empty());
    let write = send(&service, command(tx, 1, 7, 9)).await;
    assert!(Arc::ptr_eq(&ready, &service.ports[&group()].ready));
    refused(&service, command(tx, 2, 8, 10), Outcome::NotAdmitted).await;
    let cancel = send(&service, command(Action::Cancel, 2, 3, 4)).await;
    refused(
        &service,
        command(Action::Lookup, 1, 1, 1),
        Outcome::NotAdmitted,
    )
    .await;
    let c = inbox.take(unit(3)).pop().unwrap();
    assert!(c.is_cancel() && c.write().is_none());
    assert_eq!(query(&c).key.request, id(4));
    complete(c, authority(), Ok(Answer::Cancelled));
    let lookup = send(&service, command(Action::Lookup, 1, 7, 9)).await;
    let w = inbox.take(unit(3)).pop().unwrap();
    assert_eq!(w.write().unwrap().request, query(&w));
    complete(w, authority(), Ok(Answer::Committed(receipt())));
    let r = inbox.take(unit(3)).pop().unwrap();
    assert!(!r.is_cancel());
    complete(r, authority(), Err(Reason::IdentityMismatch));
    assert_eq!(write.await.unwrap().unwrap().as_ref(), receipt().json());
    assert_eq!(cancel.await.unwrap(), Err(Outcome::Cancelled));
    assert_eq!(lookup.await.unwrap(), Err(Outcome::IdentityMismatch));
    assert_eq!(service.catalog.usage(Access::Write), Usage::default());
    assert_eq!(service.catalog.usage(Access::Cancel), Usage::default());
}

#[tokio::test]
async fn no_duplicate_task_request_or_operation_inside_one_sql_batch() {
    let (service, mut inbox) = setup(32);
    let mut replies = Vec::new();
    for (task, op, key) in [
        (1, 1, 1),
        (2, 2, 2),
        (2, 3, 3),
        (3, 3, 4),
        (4, 4, 4),
        (5, 5, 5),
    ] {
        replies.push(send(&service, command(Action::Transaction, task, op, key)).await);
    }
    for ids in [vec![1, 2], vec![3], vec![4], vec![4, 5]] {
        let batch = inbox.take(unit(16));
        assert_eq!(
            batch
                .iter()
                .map(|x| query(x).key.request.get())
                .collect::<Vec<_>>(),
            ids
        );
        for item in batch {
            item.refuse();
        }
    }
    for task in replies {
        assert_eq!(task.await.unwrap(), Err(Outcome::NotAdmitted));
    }
    let mut tail = Vec::new();
    for i in 1..=19 {
        tail.push(
            send(
                &service,
                command(Action::Transaction, i, i.into(), i.into()),
            )
            .await,
        );
    }
    assert_eq!(inbox.take(unit(30)).len(), 16);
    assert_eq!(inbox.take(unit(2)).len(), 2);
    drop(inbox);
    for task in tail {
        assert_eq!(task.await.unwrap(), Err(Outcome::Unknown));
    }
    refused(
        &service,
        command(Action::Lookup, 1, 1, 1),
        Outcome::NotAdmitted,
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn disconnected_waiter_keeps_resource_charge_until_real_completion() {
    let (service, mut inbox) = setup(1);
    let tx = send(&service, command(Action::Transaction, 1, 1, 1)).await;
    let item = inbox.take(unit(1)).pop().unwrap();
    tx.abort();
    assert!(tx.await.unwrap_err().is_cancelled());
    assert_eq!(service.catalog.usage(Access::Write).running, 1);
    assert_eq!(item.current().unwrap(), authority());
    complete(item, authority(), Ok(Answer::Committed(receipt())));
    assert_eq!(service.catalog.usage(Access::Write).running, 0);
    let mut pairs = Vec::new();
    for i in 1..=6 {
        let result = send(&service, command(Action::Lookup, 1, 1, i)).await;
        pairs.push((result, inbox.take(unit(1)).pop().unwrap()));
    }
    for (answer, expected) in [
        (Ok(Answer::Unknown), Outcome::Unknown),
        (Err(Reason::Denied), Outcome::Denied),
        (Err(Reason::WrongWindow), Outcome::Unknown),
    ] {
        let (result, item) = pairs.remove(0);
        complete(item, authority(), answer);
        assert_eq!(result.await.unwrap(), Err(expected));
    }
    let (result, item) = pairs.remove(0);
    complete(
        item,
        Authority {
            owner_epoch: 3,
            ..authority()
        },
        Ok(Answer::Committed(receipt())),
    );
    assert_eq!(result.await.unwrap(), Err(Outcome::Unknown));
    let (result, item) = pairs.remove(0);
    tokio::time::advance(item.deadline() - Instant::now()).await;
    complete(item, authority(), Ok(Answer::Committed(receipt())));
    assert_eq!(result.await.unwrap(), Err(Outcome::Unknown));
    service
        .catalog
        .observe(
            6.try_into().unwrap(),
            Fact::Changed {
                expected: authority(),
                transition: Transition::Revoked(id(9)),
            },
        )
        .unwrap();
    let (result, item) = pairs.remove(0);
    complete(item, authority(), Ok(Answer::Committed(receipt())));
    assert_eq!(result.await.unwrap(), Err(Outcome::Denied));
}

fn event_call(action: Action, task: u16, project: u128) -> Command {
    use ahadb_transaction::Change;
    let key = u128::from(task);
    let mut cmd = command(action, task, key + 100, key);
    let original = EventWrite::new(
        cmd.request.key,
        Claim {
            task,
            expected: 0,
            operation: id(key + 100),
        },
        Change::Put {
            project: id(project),
            model: id(201),
            tag: id(202),
            content: vec![b'c'; 768].into(),
            embedding: 1.0f32.to_le_bytes().repeat(1536).into(),
            payload: vec![b'm'; 768].into(),
        },
    )
    .unwrap();
    let hex: String = original
        .bytes()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    cmd.body = format!(r#"{{"event_claim":"{hex}"}}"#).into_bytes().into();
    cmd.request = original.request();
    cmd
}

fn projects(
    check: impl Fn(Authority, Id, Id, Access) -> bool + Send + Sync + 'static,
) -> (Arc<Service>, Inbox) {
    let mut service = router().with_projects(check);
    let inbox = service
        .register(group(), authority().scope, n(64), n(32), n(4))
        .unwrap();
    (Arc::new(service), inbox)
}

#[tokio::test]
async fn each_event_requires_a_canonical_body_same_fingerprint_and_project_grant() {
    let (service, _owner) = setup(1);
    for action in [Action::Transaction, Action::Lookup, Action::Cancel] {
        let make = || event_call(action, 1, 11);
        refused(&service, make(), Outcome::Denied).await;
        let mut bad = make();
        bad.request.fingerprint[31] ^= 1;
        refused(&service, bad, Outcome::IdentityMismatch).await;
        for hex in [
            "",
            "a",
            "AF",
            "0F",
            "00",
            "gg",
            "aa",
            &"00".repeat(EventWrite::MAX_BYTES + 1),
        ] {
            let mut bad = make();
            bad.body = format!(r#"{{"event_claim":"{hex}"}}"#).into_bytes().into();
            refused(&service, bad, Outcome::NotAdmitted).await;
        }
        let mut extra = make();
        extra.body = [extra.body.as_ref(), b" "].concat().into();
        refused(&service, extra, Outcome::NotAdmitted).await;
    }
    assert_eq!(service.catalog.usage(Access::Write), Usage::default());
    assert_eq!(service.catalog.usage(Access::Lookup), Usage::default());
}

#[tokio::test]
async fn event_batches_split_before_overflow_and_never_mix_projects_or_protocols() {
    let (service, mut owner) = projects(|a, subject, project, right| {
        a == authority()
            && subject == id(9)
            && [id(11), id(12)].contains(&project)
            && right == Access::Write
    });
    let mut pending = Vec::new();
    for i in 1..=9 {
        pending.push(send(&service, event_call(Action::Transaction, i, 11)).await);
    }
    pending.push(send(&service, event_call(Action::Transaction, 10, 12)).await);
    pending.push(send(&service, command(Action::Transaction, 11, 111, 11)).await);
    pending.push(send(&service, event_call(Action::Transaction, 12, 12)).await);
    for (begin, count, project) in [(1, 8, 11), (9, 1, 11), (10, 1, 12), (11, 1, 0), (12, 1, 12)] {
        let batch = owner.take(unit(16));
        assert_eq!(batch.len(), count);
        let bytes: usize = batch
            .iter()
            .filter_map(Item::event_write)
            .map(EventWrite::batch_bytes)
            .sum();
        assert!(bytes <= EventWrite::BATCH_BYTES);
        if begin == 1 {
            assert!(
                bytes + batch[0].event_write().unwrap().batch_bytes() > EventWrite::BATCH_BYTES
            );
        }
        for (offset, item) in batch.into_iter().enumerate() {
            assert_eq!(
                item.receipt().request.key.request.get(),
                begin + offset as u128
            );
            assert_eq!(
                item.event_write().map(EventWrite::project),
                Id::new(project)
            );
            assert_eq!(item.write().is_some(), project == 0);
            item.refuse();
        }
    }
    for reply in pending {
        assert_eq!(reply.await.unwrap(), Err(Outcome::NotAdmitted));
    }
    assert!(owner.take(unit(16)).is_empty());
}

#[tokio::test]
async fn receipt_requires_fresh_project_access_and_evidence_even_when_lookup_is_empty() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let allowed = Arc::new(AtomicBool::new(true));
    let grant = allowed.clone();
    let (service, mut owner) =
        projects(move |_, _, _, right| right == Access::Cancel || grant.load(Ordering::Acquire));
    for action in [Action::Lookup, Action::Cancel] {
        for proof in [false, true] {
            allowed.store(true, Ordering::Release);
            let mut cmd = event_call(action, 1, 11);
            if !proof {
                cmd.body = Box::new([]);
            }
            let reply = send(&service, cmd).await;
            let item = owner.take(unit(16)).pop().unwrap();
            assert!(item.write().is_none() && item.event_write().is_none());
            let answer = Decision {
                lookup: item.receipt(),
                result: Ok(Answer::Committed(receipt())),
                requires_original: true,
            };
            item.complete(authority(), answer);
            let result = reply.await.unwrap();
            if proof {
                assert_eq!(result.unwrap().as_ref(), receipt().json());
            } else {
                assert_eq!(result, Err(Outcome::Denied));
            }
        }
        let reply = send(&service, event_call(action, 1, 11)).await;
        let item = owner.take(unit(16)).pop().unwrap();
        allowed.store(false, Ordering::Release);
        let answer = Decision {
            lookup: item.receipt(),
            result: Ok(Answer::Committed(receipt())),
            requires_original: true,
        };
        item.complete(authority(), answer);
        assert_eq!(reply.await.unwrap(), Err(Outcome::Denied));
    }
    let mut plain = command(Action::Transaction, 1, 1, 1);
    plain.action = Action::Lookup;
    let reply = send(&service, plain).await;
    let item = owner.take(unit(16)).pop().unwrap();
    let mut lookup = item.receipt();
    lookup.request.key.request = id(99);
    item.complete(
        authority(),
        Decision {
            lookup,
            requires_original: false,
            result: Ok(Answer::Committed(receipt())),
        },
    );
    assert_eq!(reply.await.unwrap(), Err(Outcome::Unknown));
}

#[tokio::test]
async fn authority_to_cancel_alone_never_releases_a_previously_committed_result() {
    let mut endpoint = with_lookup(false).with_projects(|_, _, _, _| true);
    let mut inbox = endpoint
        .register(group(), authority().scope, n(16), n(2), n(2))
        .unwrap();
    let service = Arc::new(endpoint);
    for action in [
        command(Action::Cancel, 1, 1, 1),
        event_call(Action::Cancel, 2, 11),
    ] {
        let outcome = send(&service, action).await;
        let item = inbox.take(unit(1)).pop().unwrap();
        complete(item, authority(), Ok(Answer::Committed(receipt())));
        assert_eq!(outcome.await.unwrap(), Err(Outcome::Denied));
    }
    let outcome = send(&service, event_call(Action::Cancel, 3, 11)).await;
    complete(
        inbox.take(unit(1)).pop().unwrap(),
        authority(),
        Ok(Answer::Cancelled),
    );
    assert_eq!(outcome.await.unwrap(), Err(Outcome::Cancelled));
}

#[tokio::test]
async fn canonical_plain_evidence_recovers_a_legacy_receipt_but_a_new_fingerprint_does_not() {
    let (service, mut owner) = setup(2);
    let mut cmd = command(Action::Transaction, 1, 4, 12);
    cmd.action = Action::Lookup;
    let pending = send(&service, cmd).await;
    let item = owner.take(unit(1)).pop().unwrap();
    let decision = Decision {
        lookup: item.receipt(),
        requires_original: true,
        result: Ok(Answer::Committed(receipt())),
    };
    item.complete(authority(), decision);
    assert_eq!(pending.await.unwrap().unwrap().as_ref(), receipt().json());
    let mut wrong = command(Action::Transaction, 1, 4, 12);
    wrong.action = Action::Lookup;
    wrong.request.fingerprint[0] ^= 1;
    refused(&service, wrong, Outcome::IdentityMismatch).await;
}
