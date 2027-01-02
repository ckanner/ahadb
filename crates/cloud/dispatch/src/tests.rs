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
    attachment(
        action,
        task,
        ahadb_transaction::Change::Put {
            project: id(project),
            model: id(201),
            tag: id(202),
            content: vec![b'c'; 768].into(),
            embedding: 1.0f32.to_le_bytes().repeat(1536).into(),
            payload: vec![b'm'; 768].into(),
        },
    )
}

fn attachment(action: Action, task: u16, change: ahadb_transaction::Change) -> Command {
    let key = u128::from(task);
    let mut cmd = command(action, task, key + 100, key);
    let original = EventWrite::new(
        cmd.request.key,
        Claim {
            task,
            expected: 0,
            operation: id(key + 100),
        },
        change,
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

mod public_reads {
    use super::*;
    use ahadb_transaction::{
        Change, EventAnswer, EventError, EventHit, EventQuery, Head, Operation, Position, Record,
    };
    use sha2::{Digest as _, Sha256};
    use std::sync::atomic::{AtomicBool, Ordering};

    fn head() -> Head {
        Head {
            authority: authority(),
            cut: 9,
            root: [17; 32],
        }
    }
    fn api(bytes: &[u8]) -> Command {
        let mut cmd = command(Action::Query, 1, 1, 1);
        let data: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
        cmd.body = format!(r#"{{"event_query":"{data}"}}"#).into_bytes().into();
        cmd.request.fingerprint = Sha256::new()
            .chain_update(b"ahadb/query/1\0")
            .chain_update(bytes)
            .finalize()
            .into();
        cmd
    }
    fn payload(op: u8, project: u128, params: &[u8]) -> Vec<u8> {
        let mut data = vec![op];
        data.extend(project.to_be_bytes());
        data.extend(params);
        data
    }
    fn row(task: u16) -> Vec<u8> {
        payload(1, 11, &task.to_be_bytes())
    }
    fn watch(bytes: &[u8]) -> Vec<u8> {
        payload(3, 11, bytes)
    }
    fn search(model: u128, tag: u128, k: u16, n: usize) -> Vec<u8> {
        let mut data = payload(2, 11, &model.to_be_bytes());
        data.extend(tag.to_be_bytes());
        data.extend(k.to_be_bytes());
        data.extend(1f32.to_le_bytes().repeat(n));
        data
    }
    fn key() -> Arc<hmac::Key> {
        Arc::new(hmac::Key::new(hmac::HMAC_SHA256, &[9; 32]))
    }
    fn parsed(data: &[u8]) -> (Read, Request) {
        let cmd = api(data);
        (
            Read::parse(cmd.request, &cmd.body, Some(&key())).unwrap(),
            cmd.request,
        )
    }
    fn result(bytes: &[u8]) -> Vec<u8> {
        let payload = bytes
            .strip_prefix(br#"{"cut":"9","event_result":""#)
            .unwrap()
            .strip_suffix(br#""}"#)
            .unwrap();
        binary(payload).unwrap()
    }
    fn record() -> Record {
        let request = command(Action::Transaction, 1, 2, 3).request;
        Record {
            position: Position {
                cut: 8,
                member: 3,
                event: 0,
            },
            request,
            operation: Operation {
                id: id(2),
                semantics: request.fingerprint,
            },
            task: 1,
            revision: 12,
            stamp: -77,
            change: Change::Put {
                project: id(11),
                model: id(21),
                tag: id(31),
                content: vec![5; 768].into(),
                embedding: 1f32.to_le_bytes().repeat(1536).into(),
                payload: vec![7; 768].into(),
            },
        }
    }
    fn boundary(cut: u64) -> Position {
        Position {
            cut,
            member: u32::MAX,
            event: u32::MAX,
        }
    }
    fn page(snapshot_cut: u64, covered_through: Position, events: Vec<Record>) -> EventAnswer {
        let mut resume = [12; 56];
        resume[..8].copy_from_slice(&snapshot_cut.to_be_bytes());
        resume[8..16].copy_from_slice(&covered_through.cut.to_be_bytes());
        resume[16..20].copy_from_slice(&covered_through.member.to_be_bytes());
        resume[20..24].copy_from_slice(&covered_through.event.to_be_bytes());
        EventAnswer::Page {
            snapshot_cut,
            covered_through,
            resume,
            events: events.into(),
        }
    }

    #[tokio::test]
    async fn malformed_inputs_and_internal_capabilities_cannot_enter_the_query_queue() {
        let (service, _owner) = projects(|_, _, _, _| true);
        let bad = Outcome::QueryInvalid;
        for data in [
            vec![],
            row(0),
            row(257),
            payload(1, 0, &[0, 1]),
            payload(1, 11, &[1]),
            payload(1, 11, &[0, 1, 0]),
            payload(2, 11, &[1]),
            search(0, 2, 2, 512),
            search(3, 2, 0, 512),
            search(3, 2, 257, 512),
            search(3, 2, 1, 511),
            payload(0, 11, &[]),
            payload(4, 11, b"/private/inbox"),
            payload(5, 11, &[0; 32]),
        ] {
            refused(&service, api(&data), bad).await;
        }
        let mut mismatch = api(&row(1));
        mismatch.request.fingerprint[3] ^= 1;
        refused(&service, mismatch, Outcome::IdentityMismatch).await;
        for body in [
            "",
            "{}",
            r#"{"event_query":"AA"}"#,
            r#"{"event_query":"123"}"#,
            r#"{"event_query":""} "#,
        ] {
            let mut cmd = api(&row(1));
            cmd.body = body.as_bytes().into();
            refused(&service, cmd, bad).await;
        }
        refused(&service, api(&row(65)), Outcome::QueryInvalid).await;
        refused(&service, api(&watch(&[])), Outcome::Denied).await;
        assert_eq!(service.catalog.usage(Access::Query), Usage::default());
        let (service, _owner) = setup(1);
        refused(&service, api(&row(1)), Outcome::Denied).await;
        refused(&service, api(&row(255)), Outcome::Denied).await;
        assert!(router().with_cursor_key([0; 32]).is_none());
    }

    #[tokio::test]
    async fn a_query_does_not_consume_or_substitute_a_transaction_or_receipt() {
        let mut endpoint = router().with_projects(|_, subject, project, right| {
            subject == id(9) && project == id(11) && right == Access::Query
        });
        let mut inbox = endpoint
            .register(group(), authority().scope, n(8), n(1), n(1))
            .unwrap();
        let service = Arc::new(endpoint);
        let pending = send(&service, api(&row(1))).await;
        refused(&service, api(&row(2)), Outcome::NotAdmitted).await;
        let write = send(&service, command(Action::Transaction, 1, 1, 1)).await;
        let lookup = send(&service, command(Action::Lookup, 1, 1, 1)).await;
        let take = |q: &mut Inbox| q.take(unit(16)).pop().unwrap();
        let receipt_item = take(&mut inbox);
        assert!(receipt_item.event_query(head()).is_none());
        receipt_item.complete_query(head(), Ok(EventAnswer::Row(None)));
        assert_eq!(lookup.await.unwrap(), Err(Outcome::Unknown));
        let ordinary = take(&mut inbox);
        assert!(ordinary.write().is_some());
        ordinary.refuse();
        assert_eq!(write.await.unwrap(), Err(Outcome::NotAdmitted));
        let read = take(&mut inbox);
        assert!(read.payload.as_ref().unwrap().claim().is_none());
        assert!(read.write().is_none() && read.event_write().is_none() && !read.is_cancel());
        assert!(
            matches!(read.event_query(head()),Some(EventQuery::Row{access,task:1}) if !access.dispatch && access.head==head() && access.subject==id(9)&&access.project==id(11))
        );
        let mut stale = head();
        stale.authority.owner_epoch += 1;
        assert!(read.event_query(stale).is_none());
        complete(read, authority(), Ok(Answer::Committed(receipt())));
        assert_eq!(pending.await.unwrap(), Err(Outcome::Unknown));
        let denied = send(&service, api(&row(1))).await;
        take(&mut inbox).complete_query(stale, Ok(EventAnswer::Row(None)));
        assert_eq!(denied.await.unwrap(), Err(Outcome::Unknown));
        assert!(inbox.take(unit(3)).is_empty());
    }

    #[tokio::test]
    async fn project_revocation_is_rechecked_before_returning_the_read_buffer() {
        let active = Arc::new(AtomicBool::new(true));
        let flag = active.clone();
        let (service, mut inbox) = projects(move |_, _, _, _| flag.load(Ordering::Acquire));
        for enabled in [true, false] {
            let pending = send(&service, api(&row(1))).await;
            let item = inbox.take(unit(1)).pop().unwrap();
            active.store(enabled, Ordering::Release);
            item.complete_query(head(), Ok(EventAnswer::Row(None)));
            let out = pending.await.unwrap();
            if enabled {
                assert_eq!(result(&out.unwrap()), [1]);
            } else {
                assert_eq!(out, Err(Outcome::Denied));
            }
        }
    }

    #[test]
    fn row_includes_only_business_fields_and_preserves_the_exact_opaque_change() {
        let (q, request) = parsed(&row(1));
        assert_eq!(q.task(), Some(1));
        let r = record();
        let mut expected = vec![1];
        expected.extend(8u64.to_be_bytes());
        expected.extend(3u32.to_be_bytes());
        expected.extend(0u32.to_be_bytes());
        expected.extend(1u16.to_be_bytes());
        expected.extend(12u32.to_be_bytes());
        expected.extend((-77i64).to_be_bytes());
        expected.extend(2u128.to_be_bytes());
        expected.extend(r.change.encode().unwrap());
        let encode = |r| q.encode(head(), request, Ok(EventAnswer::Row(Some(Box::new(r)))));
        assert_eq!(result(&encode(r.clone()).unwrap()), expected);
        let bad = Outcome::Unknown;
        let mut cross = r.clone();
        cross.request.key.subject = id(8);
        assert_eq!(encode(cross), Err(bad));
        let mut wrong = r.clone();
        if let Change::Put { project, .. } = &mut wrong.change {
            *project = id(12);
        }
        assert_eq!(encode(wrong), Err(bad));
        let mut empty = r.clone();
        if let Change::Put { content, .. } = &mut empty.change {
            *content = Box::default();
        }
        assert_eq!(encode(empty), Err(bad));
        assert_eq!(
            encode(Record {
                task: 4,
                ..r.clone()
            }),
            Err(bad)
        );
        assert_eq!(
            encode(Record {
                position: boundary(12),
                ..r.clone()
            }),
            Err(bad)
        );
        assert_eq!(
            encode(Record {
                change: Change::Delete {
                    project: id(11),
                    payload: vec![1].into()
                },
                ..r
            }),
            Err(bad)
        );
        assert_eq!(
            q.encode(head(), request, Ok(EventAnswer::Installed([0; 32]))),
            Err(bad)
        );
        for (error, expected) in [
            (EventError::Cursor, Outcome::CursorInvalid),
            (EventError::Invalid, Outcome::QueryInvalid),
            (EventError::Denied, Outcome::Denied),
            (EventError::Decision(Reason::Denied), Outcome::Denied),
            (EventError::Decision(Reason::StaleBase), Outcome::Unknown),
            (EventError::Inconsistent, Outcome::Unknown),
        ] {
            assert_eq!(q.encode(head(), request, Err(error)), Err(expected));
        }
    }

    #[test]
    fn search_uses_exact_finite_big_endian_scores_and_preserves_the_optional_filter() {
        for (tag, n) in [(0, 512), (31, 1536)] {
            let input = search(21, tag, 1, n);
            if n == 1536 {
                assert_eq!(api(&input).body.len(), ahadb_gateway::QUERY_BODY_BYTES);
            }
            let (q, request) = parsed(&input);
            assert_eq!(q.task(), None);
            assert!(
                matches!(q.bind(head(),id(9)), EventQuery::Search{model,tag:t,embedding,k:1,access} if model==id(21) && t==Id::new(tag)&&embedding.len()==4*n && !access.dispatch)
            );
            let hit = |score| EventHit {
                task: 3,
                revision: 4,
                stamp: -5,
                score,
            };
            let encode =
                |hits: Vec<_>| q.encode(head(), request, Ok(EventAnswer::Hits(hits.into())));
            assert_eq!(result(&encode(vec![]).unwrap()), [2]);
            let mut expected = vec![2];
            expected.extend(3u16.to_be_bytes());
            expected.extend(4u32.to_be_bytes());
            expected.extend((-5i64).to_be_bytes());
            expected.extend((-0.625f64).to_be_bytes());
            assert_eq!(result(&encode(vec![hit(-0.625)]).unwrap()), expected);
            assert_eq!(encode(vec![hit(0.), hit(1.)]), Err(Outcome::Unknown));
            assert_eq!(encode(vec![hit(f64::INFINITY)]), Err(Outcome::Unknown));
        }
    }

    #[test]
    fn signed_cursors_bind_the_entire_stream_and_authority_but_not_election_or_attempt_number() {
        let (first, request) = parsed(&watch(&[]));
        first.verify(authority(), request).unwrap();
        assert!(
            matches!(first.bind(head(),id(9)),EventQuery::Watch{access,previous:None,limit:1} if !access.dispatch)
        );
        let initial = result(
            &first
                .encode(head(), request, Ok(page(8, boundary(8), vec![])))
                .unwrap(),
        );
        assert_eq!((initial[0], initial.len()), (3, 113));
        let token = &initial[25..];
        // Independent fixture from Python hmac.digest with the same canonical fields.
        assert_eq!(
            &token[56..],
            binary(b"09f1f4c89072b5229ed68d4863f67501fcdcdcac00f9851ece4d5ccce7de7cf8").unwrap()
        );
        let (next, mut current) = parsed(&watch(token));
        current.key.request = id(900);
        assert!(
            matches!(next.bind(head(),id(9)),EventQuery::Watch{access,previous:Some(t),limit:1} if !access.dispatch && t==token[..56])
        );
        next.verify(authority(), current).unwrap();
        next.verify(
            Authority {
                owner: id(3),
                owner_epoch: 2,
                ..authority()
            },
            current,
        )
        .unwrap();
        for i in 0..12 {
            let mut a = authority();
            match i {
                0 => a.scope.deployment = id(77),
                1 => a.scope.tenant = id(77),
                2 => a.scope.database = id(77),
                3 => a.scope.branch = id(77),
                4 => a.scope.incarnation = id(77),
                5 => a.scope.generation = id(77),
                6 => a.group = id(77),
                7 => a.group_incarnation = id(77),
                8 => a.policy_epoch += 1,
                9 => a.acl_version += 1,
                10 => a.schema_version += 1,
                _ => a.placement_epoch += 1,
            }
            assert_eq!(next.verify(a, current), Err(Outcome::CursorInvalid));
        }
        for key in [
            Key {
                subject: id(14),
                ..current.key
            },
            Key {
                epoch: 4,
                ..current.key
            },
        ] {
            assert_eq!(
                next.verify(authority(), Request { key, ..current }),
                Err(Outcome::CursorInvalid)
            );
        }
        let (other, req) = parsed(&payload(3, 12, token));
        assert_eq!(other.verify(authority(), req), Err(Outcome::CursorInvalid));
        for byte in [0, 8, 16, 20, 25, 55, 56, 87] {
            let mut bad = token.to_vec();
            bad[byte] ^= 1;
            let (q, r) = parsed(&watch(&bad));
            assert_eq!(q.verify(authority(), r), Err(Outcome::CursorInvalid));
        }
    }

    #[tokio::test]
    async fn token_errors_are_rejected_after_current_project_checks_and_before_any_read() {
        let mut router = router()
            .with_projects(|_, _, p, _| p == id(11))
            .with_cursor_key([19; 32])
            .unwrap();
        let _inbox = router
            .register(group(), authority().scope, n(16), n(1), n(1))
            .unwrap();
        let service = Arc::new(router);
        for width in [1, 56, 87, 88, 89] {
            refused(
                &service,
                api(&watch(&vec![0; width])),
                Outcome::CursorInvalid,
            )
            .await;
        }
        refused(&service, api(&payload(3, 12, &[0; 88])), Outcome::Denied).await;
        let (q, r) = parsed(&watch(&[]));
        let data = result(
            &q.encode(head(), r, Ok(page(8, boundary(8), vec![])))
                .unwrap(),
        );
        // This credential names the same subject, but the issuer changed keys.
        refused(&service, api(&watch(&data[25..])), Outcome::CursorInvalid).await;
    }

    #[test]
    fn a_cursor_is_never_minted_for_a_partial_inconsistent_or_foreign_page() {
        let (q, r) = parsed(&watch(&[]));
        let answer = |value| q.encode(head(), r, Ok(value));
        let event = record();
        let response = answer(page(8, event.position, vec![event.clone()])).unwrap();
        assert!(response.len() <= ahadb_gateway::QUERY_RESULT_BYTES);
        let data = result(&response);
        assert_eq!(data.len(), 113 + 46 + event.change.encode().unwrap().len());
        assert_eq!(&data[1..25], &data[25..49]);
        assert_eq!(&data[9..25], &data[113..129]);
        let mut foreign = event.clone();
        foreign.request.key.subject = id(31);
        let mut invalid = page(8, boundary(8), vec![]);
        if let EventAnswer::Page { resume, .. } = &mut invalid {
            resume[23] ^= 1;
        }
        for bad in [
            invalid,
            page(10, boundary(10), vec![]),
            page(8, boundary(7), vec![]),
            page(8, event.position, vec![]),
            page(8, event.position, vec![event.clone(), event.clone()]),
            page(8, event.position, vec![foreign]),
            page(7, boundary(7), vec![event]),
        ] {
            assert_eq!(answer(bad), Err(Outcome::Unknown));
        }
    }

    #[tokio::test]
    async fn content_requires_the_exact_enabled_group_on_ingress_and_disclosure() {
        let note = |project| Change::Content {
            project: id(project),
            content: vec![0, 255].into(),
            payload: vec![3].into(),
        };
        for mode in 0..3 {
            let mut router = router()
                .with_projects(|_, _, p, _| p == id(11))
                .with_cursor_key([9; 32])
                .unwrap();
            if mode == 1 {
                router = router.with_content([Group {
                    group_incarnation: id(99),
                    ..group()
                }]);
            } else if mode == 2 {
                router = router.with_content([group()]);
            }
            let mut inbox = router
                .register(group(), authority().scope, n(8), n(1), n(1))
                .unwrap();
            let service = Arc::new(router);
            for action in [Action::Transaction, Action::Lookup, Action::Cancel] {
                refused(&service, attachment(action, 1, note(12)), Outcome::Denied).await;
                let command = attachment(action, 1, note(11));
                if mode != 2 {
                    refused(&service, command, Outcome::NotAdmitted).await;
                    assert!(inbox.take(unit(1)).is_empty());
                } else {
                    let pending = send(&service, command).await;
                    let item = inbox.take(unit(1)).pop().unwrap();
                    if action == Action::Transaction {
                        assert!(item.event_write().unwrap().is_content());
                    }
                    item.refuse();
                    assert_eq!(pending.await.unwrap(), Err(Outcome::NotAdmitted));
                }
            }
            for project in [11, 12] {
                let event = Record {
                    change: note(project),
                    ..record()
                };
                let encoded = event.change.encode().unwrap();
                for (bytes, answer) in [
                    (row(1), EventAnswer::Row(Some(Box::new(event.clone())))),
                    (watch(&[]), page(8, event.position, vec![event.clone()])),
                ] {
                    let pending = send(&service, api(&bytes)).await;
                    inbox
                        .take(unit(1))
                        .pop()
                        .unwrap()
                        .complete_query(head(), Ok(answer));
                    let reply = pending.await.unwrap();
                    if mode == 2 && project == 11 {
                        assert!(result(&reply.unwrap()).ends_with(&encoded));
                    } else {
                        assert_eq!(reply, Err(Outcome::Unknown));
                    }
                }
            }
        }
    }
}

#[tokio::test]
async fn freeze_maps_proven_absence_only_to_the_attempted_write_or_cancellation() {
    let (service, mut inbox) = setup(1);
    for (action, answer, expected) in [
        (
            Action::Transaction,
            Answer::FrozenAbsent,
            Outcome::NotAdmitted,
        ),
        (Action::Cancel, Answer::FrozenAbsent, Outcome::NotAdmitted),
        (Action::Lookup, Answer::FrozenAbsent, Outcome::Unknown),
        (Action::Transaction, Answer::Unknown, Outcome::Unknown),
        (Action::Cancel, Answer::Unknown, Outcome::Unknown),
        (Action::Cancel, Answer::Cancelled, Outcome::Cancelled),
    ] {
        let task = send(&service, command(action, 1, 1, 1)).await;
        let item = inbox.take(unit(1)).pop().unwrap();
        complete(item, authority(), Ok(answer));
        assert_eq!(task.await.unwrap(), Err(expected));
    }
}
