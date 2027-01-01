//! Independent native Turso and process tests. Only production crates project
//! rows, authorize access, compute cursors, rank records or persist effects.
use ahadb_decision::{
    Authority, Batch, Digest, Id, Key, Ledger, Limits as LedgerLimits, Member, Operation, Reject,
    Request, Scope, Status,
};
use ahadb_events::{Access, Change, Delivery, Error, Inbox, Limits, Projection, Search};
use ahadb_owner::{Candidate, Claim, Owner, Reply};
use std::{
    collections::BTreeMap,
    env, fs,
    io::{self, Read},
    path::Path,
    process::{Command, Stdio},
    thread,
    time::{Duration, Instant},
};

fn id(n: u128) -> Id {
    n.try_into().unwrap()
}

fn bootstrap(genesis: Digest) -> (Ledger, Projection) {
    let ledger = Ledger::bootstrap(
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
            owner: id(9),
            placement_epoch: 1,
            owner_epoch: 1,
            policy_epoch: 1,
            acl_version: 1,
            schema_version: 1,
        },
        genesis,
        BTreeMap::from([(id(10), 1), (id(20), 1)]),
        LedgerLimits {
            max_members: 16.try_into().unwrap(),
            max_entries: 512.try_into().unwrap(),
            max_cancellations: 8.try_into().unwrap(),
            max_batch_bytes: 256 * 1024,
            max_retained_bytes: 4 * 1024 * 1024,
        },
    );
    let events = Projection::new(
        ledger.head(),
        Limits {
            max_cuts: 64.try_into().unwrap(),
            max_events: 256.try_into().unwrap(),
            max_bytes: (2 * 1024 * 1024_u64).try_into().unwrap(),
        },
    )
    .unwrap();
    (ledger, events)
}

fn grant(ledger: &Ledger) -> Access {
    Access {
        head: ledger.head(),
        subject: id(10),
        project: id(11),
        dispatch: true,
    }
}

// Query is the first unit axis. The final component must not be truncated.
// x/sqrt(x*x+121) increases strictly with the integral first component x.
fn vector(x: f32, y: f32) -> Box<[u8]> {
    let mut bytes = vec![0; 1536 * 4];
    bytes[..4].copy_from_slice(&x.to_le_bytes());
    bytes[1535 * 4..].copy_from_slice(&y.to_le_bytes());
    bytes.into()
}

struct CommandInput {
    claim: Claim,
    subject: Id,
    change: Change,
}

fn track(task: u16) -> CommandInput {
    CommandInput {
        claim: Claim {
            task,
            token: id(task.into()),
            expected: 0,
        },
        subject: if task == 207 { id(20) } else { id(10) },
        change: Change::Put {
            project: if task == 208 { id(21) } else { id(11) },
            model: id(12),
            tag: if matches!(task, 1 | 6 | 71 | 206 | 207 | 208) {
                id(14)
            } else {
                id(13)
            },
            content: format!("曲目 {task}\0").into_bytes().into(),
            embedding: vector(f32::from(task) - 100.0, 11.0),
            payload: format!("track/{task}/created").into_bytes().into(),
        },
    }
}

fn key(worker: Id, token: Id) -> Key {
    Key {
        subject: worker,
        epoch: 1,
        request: id(token.get() + 10_000),
    }
}

// Combine the owner's exact private proposal with caller-provided per-command
// attachments. No SQL result or delta bytes are manufactured in this fixture.
fn members(candidate: &Candidate, inputs: &[CommandInput]) -> Vec<Member> {
    assert_eq!(inputs.len(), candidate.members.len());
    let root = candidate.commitment().unwrap().root;
    inputs
        .iter()
        .zip(&candidate.members)
        .map(|(input, m)| {
            let c = m.claim;
            assert_eq!(c, input.claim);
            let fp = input
                .change
                .fingerprint(c.task, c.expected, c.token)
                .unwrap();
            let events = match m.reply {
                Reply::Updated(_) => input.change.seal(root, m.offset).unwrap(),
                Reply::Miss(_) => {
                    assert!(m.delta.is_empty());
                    [root.as_slice(), &m.offset.to_be_bytes()].concat().into()
                }
            };
            Member {
                request: Request {
                    key: key(input.subject, c.token),
                    fingerprint: fp,
                },
                operation: Some(Operation {
                    id: c.token,
                    semantics: fp,
                }),
                guard: None,
                events,
                result: m.reply.bytes().into(),
                delta: m.delta.clone(),
            }
        })
        .collect()
}

struct Fixture {
    owner: Owner,
    ledger: Ledger,
    events: Projection,
    sql: Vec<Candidate>,
    decided: Vec<Batch>,
}

impl Fixture {
    fn new(tasks: u16) -> Self {
        let owner = Owner::bootstrap([33; 32], tasks).unwrap();
        let (ledger, events) = bootstrap(owner.head().unwrap().root);
        Self {
            owner,
            ledger,
            events,
            sql: Vec::new(),
            decided: Vec::new(),
        }
    }

    fn prepare(&mut self, inputs: &[CommandInput]) -> Candidate {
        let before = self.owner.rows().unwrap().to_vec();
        let claims: Vec<_> = inputs.iter().map(|input| input.claim).collect();
        let pending = self.owner.prepare(&claims).unwrap();
        assert_eq!(before, self.owner.rows().unwrap());
        assert_eq!(pending.base, self.owner.head().unwrap());
        pending
    }

    fn adopt(&mut self, inputs: &[CommandInput]) {
        let candidate = self.prepare(inputs);
        let approved = candidate.commitment().unwrap();
        let batch = Batch::new(self.ledger.head(), members(&candidate, inputs));
        let decided = self.events.apply(&mut self.ledger, &batch).unwrap();
        assert_eq!(decided.root, batch.commitment());
        assert_eq!(decided.cut, approved.cut);
        self.owner.apply(&candidate, approved).unwrap();
        self.sql.push(candidate);
        self.decided.push(batch);
    }

    fn check_receipts(&self, ledger: &Ledger) {
        let h = ledger.head();
        for (n, (proposal, batch)) in self.sql.iter().zip(&self.decided).enumerate() {
            for (i, (sql, member)) in proposal.members.iter().zip(batch.members()).enumerate() {
                let state = ledger.lookup(
                    h.authority,
                    member.request.key.subject,
                    member.request,
                    Some(h),
                );
                let Ok(Status::Committed {
                    cut,
                    ordinal,
                    result,
                }) = state
                else {
                    panic!("missing original result")
                };
                assert_eq!((cut, ordinal), ((n + 1) as u64, i as u32));
                assert_eq!(result, sql.reply.bytes());
                assert_eq!(sql.delta, member.delta);
            }
        }
    }
}

fn ranking(ledger: &Ledger, events: &Projection, rare: bool, deleted: bool) {
    let axis = vector(1., 0.);
    let query = Search {
        model: id(12),
        embedding: &axis,
        k: 200,
        tag: rare.then_some(id(14)),
    };
    let hits = events.search(ledger, grant(ledger), query).unwrap();
    let top = if deleted { 205_u16 } else { 206 };
    let expected: Vec<_> = (1..=top)
        .rev()
        .filter(|t| !rare || matches!(t, 1 | 6 | 71 | 206))
        .take(200)
        .collect();
    assert_eq!(hits.len(), expected.len());
    for (h, task) in hits.iter().zip(expected) {
        assert_eq!(h.row.task, task);
        let x = f64::from(task) - 100.;
        assert!((h.score - x / x.hypot(11.)).abs() < 1e-14);
        assert_eq!(h.row.change, track(task).change);
    }
}

#[test]
fn physical_cuts_keep_vectors_events_and_original_results_together() {
    let mut db = Fixture::new(208);
    for first in (1..=208).step_by(16) {
        // Publication order within each group intentionally differs from task order.
        db.adopt(&(first..first + 16).rev().map(track).collect::<Vec<_>>());
    }
    for rare in [false, true] {
        ranking(&db.ledger, &db.events, rare, false);
    }
    let initial = grant(&db.ledger);
    let prefix = db.events.page(&db.ledger, initial, None, 15).unwrap();
    assert_eq!(prefix.snapshot_cut(), 13);
    assert_eq!(prefix.events(&db.ledger).unwrap().len(), 15);
    assert_eq!(prefix.covered_through().member, 14);
    let token = prefix.resume().to_vec();

    let mut stale = track(4);
    stale.claim.token = id(600);
    let remove = CommandInput {
        claim: Claim {
            token: id(601),
            task: 206,
            expected: 1,
        },
        subject: id(10),
        change: Change::Delete {
            project: id(11),
            payload: b"track/206/deleted".to_vec().into(),
        },
    };
    db.adopt(&[remove, stale]);
    assert!(matches!(db.sql[13].members[1].reply, Reply::Miss(_)));
    assert_eq!(db.decided[13].members()[1].events.len(), 40);
    let a = grant(&db.ledger);
    assert_eq!(
        db.events.row(&db.ledger, initial, 206),
        Err(Error::Decision(Reject::StaleBase))
    );
    assert_eq!(db.events.row(&db.ledger, a, 206), Ok(None));
    assert_eq!(db.events.row(&db.ledger, a, 207), Ok(None));
    assert_eq!(db.events.row(&db.ledger, a, 208), Ok(None));
    assert_eq!(db.owner.rows().unwrap()[205].version, 2);
    assert_eq!(db.owner.rows().unwrap()[3].version, 1);
    for rare in [false, true] {
        ranking(&db.ledger, &db.events, rare, true);
    }
    db.check_receipts(&db.ledger);

    let cold = Owner::recover(
        db.owner.baseline().clone(),
        &db.sql,
        db.owner.head().unwrap(),
    )
    .unwrap();
    assert_eq!(cold.rows().unwrap(), db.owner.rows().unwrap());
    let (mut ledger, events) = bootstrap(cold.baseline().head().unwrap().root);
    let mut restored = events;
    for batch in &db.decided {
        restored.apply(&mut ledger, batch).unwrap();
    }
    assert_eq!(ledger.head(), db.ledger.head());
    db.check_receipts(&ledger);
    for rare in [false, true] {
        ranking(&ledger, &restored, rare, true);
    }
    let all = restored.page(&ledger, a, None, 256).unwrap();
    let original = db.events.page(&db.ledger, a, None, 256).unwrap();
    assert_eq!(all.resume(), original.resume());
    assert_eq!(
        all.events(&ledger).unwrap(),
        original.events(&db.ledger).unwrap()
    );
    let items = all.events(&ledger).unwrap();
    assert_eq!(items.len(), 207);
    assert!(items.windows(2).all(|w| w[0].position < w[1].position));
    for event in &items[..206] {
        let m = &db.sql[event.position.cut as usize - 1].members[event.position.member as usize];
        let Reply::Updated(row) = m.reply else {
            panic!("effect without SQL update")
        };
        assert_eq!(
            (event.task, event.revision, event.stamp),
            (row.task, row.version, row.stamp)
        );
        assert_eq!(event.change, track(event.task).change);
    }
    let end = restored.page(&ledger, a, Some(&token), 256).unwrap();
    assert_eq!(end.snapshot_cut(), 13);
    assert!(end.covered_through().is_end());
    assert_eq!(end.events(&ledger).unwrap(), &items[15..206]);
    let tail = restored.page(&ledger, a, Some(end.resume()), 1).unwrap();
    assert_eq!(tail.snapshot_cut(), 14);
    assert_eq!(tail.events(&ledger).unwrap(), &items[206..]);
    assert!(tail.covered_through().is_end());
    assert_eq!(items[206].task, 206);
    assert!(matches!(items[206].change, Change::Delete { .. }));
    let mut forged = tail.resume().to_vec();
    forged[8] ^= 1;
    assert_eq!(
        restored.page(&ledger, a, Some(&forged), 1).err(),
        Some(Error::Cursor)
    );
    ledger.revoke(a.head.authority, a.subject).unwrap();
    assert_eq!(tail.events(&ledger), Err(Error::Decision(Reject::Fenced)));
    assert_eq!(
        restored.row(&ledger, grant(&ledger), 1),
        Err(Error::Decision(Reject::Denied))
    );
    println!(
        "Turso 208 rows, 14 cuts, 210 receipts, 207 visible events, 1536 dimensions, k=200 and rare tag, cold replay verified"
    );
}

#[test]
fn rejected_groups_never_publish_their_real_sql_rows_or_events() {
    let mut db = Fixture::new(3);
    db.adopt(&[track(1)]);
    let access = grant(&db.ledger);
    let mut duplicate = track(3);
    duplicate.claim.token = id(1);
    let inputs = [track(2), duplicate];
    let candidate = db.prepare(&inputs);
    let physical = candidate.commitment().unwrap();
    let mut corrupt = members(&candidate, &inputs);
    let last = corrupt[1].events.last_mut().unwrap();
    *last ^= 1;
    let altered = Batch::new(access.head, corrupt);
    let intact = Batch::new(access.head, members(&candidate, &inputs));
    assert_ne!(altered.commitment(), intact.commitment());
    assert_eq!(
        db.events.apply(&mut db.ledger, &altered),
        Err(Error::Inconsistent)
    );
    let mut collision = members(&candidate, &inputs);
    collision[1].request.key.request = id(30_001);
    assert_eq!(
        db.events
            .apply(&mut db.ledger, &Batch::new(access.head, collision)),
        Err(Error::Decision(Reject::OperationConflict))
    );
    db.owner.discard_rejected(physical).unwrap();

    let inputs = [track(2), track(3)];
    let candidate = db.prepare(&inputs);
    let rejected = Batch::new(access.head, members(&candidate, &inputs));
    db.ledger
        .cancel(
            access.head.authority,
            access.subject,
            rejected.members()[1].request,
        )
        .unwrap();
    assert_eq!(
        db.events.apply(&mut db.ledger, &rejected),
        Err(Error::Decision(Reject::Cancelled))
    );
    db.owner
        .discard_rejected(candidate.commitment().unwrap())
        .unwrap();
    assert_eq!(db.owner.head().unwrap().cut, 1);
    assert_eq!(db.ledger.head(), access.head);
    let rows = db.owner.rows().unwrap();
    for task in [2, 3] {
        assert_eq!(rows[usize::from(task) - 1].version, 0);
        assert_eq!(db.events.row(&db.ledger, access, task), Ok(None));
    }
    let page = db.events.page(&db.ledger, access, None, 5).unwrap();
    assert_eq!(page.events(&db.ledger).unwrap().len(), 1);
    assert_eq!(page.events(&db.ledger).unwrap()[0].task, 1);
    let mut damaged = db.sql.clone();
    damaged[0].members[0].delta[0] ^= 1;
    assert!(
        Owner::recover(
            db.owner.baseline().clone(),
            &damaged,
            db.owner.head().unwrap()
        )
        .is_err()
    );
}

// A private fixture transports the exact approved two-member batch to a
// different process. The consumer does not execute the task SQL a second time.
fn save_fixture(dir: &Path, db: &Fixture, minimum: Digest) {
    fs::write(
        dir.join("genesis"),
        db.owner.baseline().head().unwrap().root,
    )
    .unwrap();
    fs::write(dir.join("approved"), db.ledger.head().root).unwrap();
    fs::write(dir.join("minimum"), minimum).unwrap();
    for (i, m) in db.decided[0].members().iter().enumerate() {
        fs::write(dir.join(format!("fingerprint-{i}")), m.request.fingerprint).unwrap();
        fs::write(dir.join(format!("delta-{i}")), &m.delta).unwrap();
        fs::write(dir.join(format!("result-{i}")), &m.result).unwrap();
        fs::write(dir.join(format!("events-{i}")), &m.events).unwrap();
    }
}

fn recipient() -> ! {
    let dir = env::current_dir().unwrap();
    let read_digest =
        |file: &str| -> Digest { fs::read(dir.join(file)).unwrap().try_into().unwrap() };
    let (mut ledger, mut events) = bootstrap(read_digest("genesis"));
    let members = (0..2)
        .map(|i| {
            let token = id(i + 1);
            let fp = read_digest(&format!("fingerprint-{i}"));
            Member {
                request: Request {
                    key: key(id(10), token),
                    fingerprint: fp,
                },
                operation: Some(Operation {
                    id: token,
                    semantics: fp,
                }),
                guard: None,
                delta: fs::read(dir.join(format!("delta-{i}"))).unwrap().into(),
                result: fs::read(dir.join(format!("result-{i}"))).unwrap().into(),
                events: fs::read(dir.join(format!("events-{i}"))).unwrap().into(),
            }
        })
        .collect();
    let batch = Batch::new(ledger.head(), members);
    assert_eq!(batch.commitment(), read_digest("approved"));
    events.apply(&mut ledger, &batch).unwrap();
    let a = grant(&ledger);
    let mut inbox = Inbox::recover(&dir.join("inbox"), &ledger, a, read_digest("minimum")).unwrap();
    let page = events.page(&ledger, a, None, 1).unwrap();
    assert!(matches!(
        page.deliver(&ledger, a, &mut inbox),
        Ok(Delivery::Applied(_))
    ));
    assert_eq!(inbox.count(), Ok(1));
    // Only a test barrier. Never send any receipt or new cursor to the driver.
    fs::File::create_new(dir.join("synced")).unwrap();
    let _ = io::stdin().read_exact(&mut [0]);
    std::hint::black_box(inbox);
    panic!("consumer was not killed at the ACK boundary")
}

#[test]
fn inbox_lost_ack() {
    use std::os::unix::process::ExitStatusExt;
    if env::var_os("AHADB_EVENT_OUTBOX_CHILD").as_deref()
        == Some(env::current_dir().unwrap().as_os_str())
    {
        recipient();
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("inbox");
    let mut db = Fixture::new(3);
    db.adopt(&[track(1), track(2)]);
    let a = grant(&db.ledger);
    let minimum = Inbox::create(&path, &db.ledger, a)
        .unwrap()
        .checkpoint()
        .unwrap();
    save_fixture(dir.path(), &db, minimum);
    let mut child = Command::new(env::current_exe().unwrap())
        .args(["--exact", "inbox_lost_ack", "--test-threads=1"])
        .env(
            "AHADB_EVENT_OUTBOX_CHILD",
            dir.path().canonicalize().unwrap(),
        )
        .current_dir(dir.path())
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    while !dir.path().join("synced").exists() {
        if let Some(status) = child.try_wait().unwrap() {
            panic!("early consumer exit {status}")
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("consumer never reached sync boundary")
        }
        thread::sleep(Duration::from_millis(10));
    }
    let rival = Inbox::recover(&path, &db.ledger, a, minimum);
    child.kill().unwrap();
    assert_eq!(child.wait().unwrap().signal(), Some(9));
    assert!(matches!(rival, Err(Error::Storage(_))));

    let once = fs::read(&path).unwrap();
    let mut inbox = Inbox::recover(&path, &db.ledger, a, minimum).unwrap();
    let first = db.events.page(&db.ledger, a, None, 1).unwrap();
    let first_receipt = inbox.checkpoint().unwrap();
    assert_ne!(first_receipt, minimum);
    assert_eq!(inbox.resume(), Ok(Some(first.resume())));
    assert_eq!(
        first.deliver(&db.ledger, a, &mut inbox),
        Ok(Delivery::Duplicate(first_receipt))
    );
    assert_eq!(inbox.count(), Ok(1));
    assert_eq!(fs::read(&path).unwrap(), once);
    db.adopt(&[track(3)]);
    let a = grant(&db.ledger);
    // A fresh poll from zero now describes a different snapshot. It cannot
    // bypass the recipient's durable position after an ambiguous first ACK.
    let unrelated = db.events.page(&db.ledger, a, None, 1).unwrap();
    assert_eq!(
        unrelated.deliver(&db.ledger, a, &mut inbox),
        Err(Error::Cursor)
    );
    let next = db
        .events
        .page(&db.ledger, a, inbox.resume().unwrap(), 1)
        .unwrap();
    let Delivery::Applied(second) = next.deliver(&db.ledger, a, &mut inbox).unwrap() else {
        panic!("second page was not applied")
    };
    assert_eq!(inbox.count(), Ok(2));
    assert_eq!(next.snapshot_cut(), 1);
    let last = db
        .events
        .page(&db.ledger, a, inbox.resume().unwrap(), 1)
        .unwrap();
    assert_eq!(last.snapshot_cut(), 2);
    assert_eq!(last.events(&db.ledger).unwrap()[0].task, 3);
    let Delivery::Applied(third) = last.deliver(&db.ledger, a, &mut inbox).unwrap() else {
        panic!("third page was not applied")
    };
    assert_ne!(third, second);
    assert_eq!(inbox.count(), Ok(3));
    drop(inbox);
    let complete = fs::read(&path).unwrap();
    fs::write(&path, &once).unwrap();
    assert_eq!(
        Inbox::recover(&path, &db.ledger, a, third).err(),
        Some(Error::Inconsistent)
    );
    fs::write(&path, complete).unwrap();
    let restored = Inbox::recover(&path, &db.ledger, a, third).unwrap();
    assert_eq!(restored.resume(), Ok(Some(last.resume())));
    assert_eq!(
        restored.effect(&db.ledger, a, db.decided[1].members()[0].operation.unwrap()),
        Ok(Some(track(3).change.payload()))
    );
    for i in 0..2 {
        let op = db.decided[0].members()[i].operation.unwrap();
        assert_eq!(
            restored.effect(&db.ledger, a, op),
            Ok(Some(track(i as u16 + 1).change.payload()))
        );
    }
    db.ledger.revoke(a.head.authority, a.subject).unwrap();
    let fresh = grant(&db.ledger);
    assert_eq!(
        restored.effect(
            &db.ledger,
            fresh,
            db.decided[0].members()[0].operation.unwrap()
        ),
        Err(Error::Decision(Reject::Denied))
    );
    drop(restored);
    println!(
        "consumer SIGKILL after sync, first ACK lost, duplicate produced zero writes, continued through next cut, 3 unique effects, rollback detected"
    );
}
