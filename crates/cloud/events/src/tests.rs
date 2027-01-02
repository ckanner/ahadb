#![cfg(test)]

use super::*;
use Error::*;
use ahadb_decision::{Authority, Key, Limits as LedgerLimits, Member, Status};
use std::{fs, io, path::Path};
use tempfile::tempdir;

fn id(n: u128) -> Id {
    Id::new(n).unwrap()
}
fn limits() -> Limits {
    Limits {
        max_cuts: 64.try_into().unwrap(),
        max_events: 256.try_into().unwrap(),
        max_bytes: 2_000_000.try_into().unwrap(),
    }
}
fn ledger() -> Ledger {
    Ledger::bootstrap(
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
        [7; 32],
        BTreeMap::from([(id(10), 1), (id(20), 1)]),
        LedgerLimits {
            max_members: 16.try_into().unwrap(),
            max_entries: 1024.try_into().unwrap(),
            max_cancellations: 4.try_into().unwrap(),
            max_batch_bytes: 131072,
            max_retained_bytes: 4_000_000,
        },
    )
}
fn grant(l: &Ledger) -> Access {
    Access {
        head: l.head(),
        subject: id(10),
        project: id(11),
        dispatch: true,
    }
}
fn vector(x: f32, y: f32, dims: usize) -> Box<[u8]> {
    let mut raw = vec![0; dims * 4];
    raw[..4].copy_from_slice(&x.to_le_bytes());
    raw[4..8].copy_from_slice(&y.to_le_bytes());
    raw.into()
}
fn put() -> Change {
    Change::Put {
        project: id(11),
        model: id(12),
        tag: id(13),
        content: b"hello\0".to_vec().into(),
        embedding: vector(3.0, 4.0, 512),
        payload: b"deliver".to_vec().into(),
    }
}
fn embed(x: f32, y: f32, n: usize) -> Change {
    let mut item = put();
    let Change::Put { embedding, .. } = &mut item else {
        unreachable!()
    };
    *embedding = vector(x, y, n);
    item
}
fn delete() -> Change {
    Change::Delete {
        project: id(11),
        payload: b"remove".to_vec().into(),
    }
}
fn prefix(offset: u64) -> Box<[u8]> {
    let mut v = vec![8; 32];
    v.extend(offset.to_be_bytes());
    v.into()
}
fn update(
    task: u16,
    revision: u32,
    operation: u128,
    offset: u64,
    attachment: Option<Change>,
) -> Member {
    let op = id(operation);
    let (fp, events) = match attachment {
        Some(a) => (
            a.fingerprint(task, revision - 1, op).unwrap(),
            a.seal([8; 32], offset).unwrap(),
        ),
        None => ([3; 32], prefix(offset)),
    };
    let mut result = vec![1];
    result.extend(task.to_be_bytes());
    result.extend(revision.to_be_bytes());
    result.extend(i64::MIN.to_be_bytes());
    Member {
        request: Request {
            key: Key {
                subject: id(10),
                epoch: 1,
                request: id(operation + 2000),
            },
            fingerprint: fp,
        },
        operation: Some(Operation {
            id: op,
            semantics: fp,
        }),
        guard: None,
        result: result.into(),
        events,
        delta: vec![9].into(),
    }
}
fn added(task: u16, offset: u64) -> Member {
    update(task, 1, offset as u128 + 21, offset, Some(put()))
}
fn miss(op: u128, offset: u64) -> Member {
    let mut m = update(1, 1, op, offset, None);
    m.result = vec![0; 9].into();
    m.delta = Box::default();
    m
}
struct Data {
    l: Ledger,
    p: Projection,
}
impl Data {
    fn new() -> Self {
        let l = ledger();
        let p = Projection::new(l.head(), limits()).unwrap();
        Self { l, p }
    }
    fn grant(&self) -> Access {
        grant(&self.l)
    }
    fn apply(&mut self, members: Vec<Member>) -> Result<Head> {
        let b = Batch::new(self.l.head(), members);
        self.p.apply(&mut self.l, &b)
    }
    fn reject(&mut self, members: Vec<Member>, error: Error) {
        let state = |d: &Data| {
            (
                d.l.head(),
                d.p.roots.clone(),
                d.p.latest.clone(),
                d.p.versions.clone(),
                d.p.models.clone(),
                d.p.next_offset,
                d.p.used,
                d.p.events.len(),
            )
        };
        let before = state(self);
        assert_eq!(self.apply(members), Err(error));
        assert_eq!(state(self), before);
    }
    fn page<'a>(&'a self, previous: Option<&[u8]>, limit: u16) -> Page<'a> {
        self.p.page(&self.l, self.grant(), previous, limit).unwrap()
    }
}

#[test]
fn codec_and_claim_fingerprint_are_stable_and_domain_separated() {
    let c = put();
    let exact = c.encode().unwrap();
    assert_eq!(exact.len(), 2131);
    let fp = c.fingerprint(1, 0, id(21)).unwrap();
    let hex: String = fp.iter().map(|b| format!("{b:02x}")).collect();
    assert_eq!(
        hex,
        "d9b46d692414601a1a4107bc63a7f6688498fb3cae508b8777d44d659b4d0938"
    );
    assert_ne!(fp, c.fingerprint(1, 0, id(22)).unwrap());
    assert_ne!(fp, c.fingerprint(2, 0, id(21)).unwrap());
    assert_ne!(fp, c.fingerprint(1, 2, id(21)).unwrap());
    assert_eq!(c.fingerprint(0, 0, id(21)), Err(Invalid));
    for item in [
        c,
        delete(),
        embed(1.0, -0.0, 1536),
        embed(f32::from_bits(1), 0.0, 512),
    ] {
        let raw = item.encode().unwrap();
        assert_eq!(Change::decode(&raw), Ok(item.clone()));
        let events = item.seal([3; 32], 99).unwrap();
        assert_eq!(events[..32], [3; 32]);
        assert_eq!(events[32..40], 99u64.to_be_bytes());
        assert_eq!(events[40..], *raw);
    }
    for n in 0..exact.len() {
        assert!(Change::decode(&exact[..n]).is_err());
    }
    let mut trailing = exact.into_vec();
    trailing.push(0);
    assert_eq!(Change::decode(&trailing), Err(Invalid));
    assert_eq!(
        Change::decode(&vec![0; MAX_CHANGE_BYTES + 1]),
        Err(Capacity)
    );
}

#[test]
fn malformed_scalars_lengths_tags_and_nonfinite_or_zero_vectors_are_denied() {
    let prefix = b"ahadb/change/1\0".len();
    for bad in [
        embed(1.0, 2.0, 513),
        embed(f32::INFINITY, 1.0, 512),
        embed(f32::NAN, 0.0, 1536),
        embed(0.0, -0.0, 512),
        Change::Delete {
            project: id(11),
            payload: Box::default(),
        },
        Change::Delete {
            project: id(11),
            payload: vec![1; 769].into(),
        },
    ] {
        assert_eq!(bad.encode(), Err(Invalid));
    }
    let mut bad = delete().encode().unwrap();
    bad[prefix] = 3;
    assert_eq!(Change::decode(&bad), Err(Invalid));
    bad[prefix] = 2;
    bad[prefix + 16] = 0;
    assert_eq!(Change::decode(&bad), Err(Invalid));
    let mut bad = put().encode().unwrap();
    let content = prefix + 1 + 48;
    bad[content..content + 2].fill(0);
    assert_eq!(Change::decode(&bad), Err(Invalid));
    let mut bad = put().encode().unwrap();
    let first = content + 2 + 6 + 2;
    bad[first..first + 4].copy_from_slice(&f32::NAN.to_le_bytes());
    assert_eq!(Change::decode(&bad), Err(Invalid));
}

#[test]
fn bootstrap_and_exact_ledger_root_are_required_on_every_operation() {
    let mut d = Data::new();
    let mut bad = d.l.head();
    assert!(d.p.at_head(bad));
    bad.cut = 1;
    assert!(!d.p.at_head(bad));
    assert_eq!(Projection::new(bad, limits()).err(), Some(Inconsistent));
    bad = d.l.head();
    bad.authority.scope.generation = id(66);
    assert_eq!(d.p.check(bad), Err(Inconsistent));
    bad = d.l.head();
    bad.root = [9; 32];
    assert_eq!(d.p.check(bad), Err(Inconsistent));
    let direct = Batch::new(d.l.head(), vec![added(1, 0)]);
    d.l.apply(&direct).unwrap();
    assert_eq!(d.p.row(&d.l, d.grant(), 1), Err(Inconsistent));
    d.reject(vec![added(2, 1)], Inconsistent);
}

#[test]
fn multiple_members_atomic_duplicate_operation_wrong_window_and_cancelled_all_roll_back() {
    let mut d = Data::new();
    d.reject(vec![], Decision(Reject::Empty));
    let mut second = added(2, 1);
    second.request.key.epoch = 2;
    d.reject(vec![added(1, 0), second], Decision(Reject::WrongWindow));
    let mut second = update(2, 1, 21, 1, Some(put()));
    second.request.key.request = id(3022);
    d.reject(
        vec![added(1, 0), second],
        Decision(Reject::OperationConflict),
    );
    let mut second = added(2, 1);
    second.request.key.subject = id(22);
    d.reject(vec![added(1, 0), second], Decision(Reject::Denied));
    let mut blocked = added(2, 1);
    let a = d.l.head().authority;
    d.l.cancel(a, id(10), blocked.request).unwrap();
    blocked.request.fingerprint[0] ^= 1;
    d.reject(vec![added(1, 0), blocked], Inconsistent);
    d.reject(vec![added(1, 0), added(2, 1)], Decision(Reject::Cancelled));
    assert!(matches!(
        d.l.lookup(a, id(10), added(1, 0).request, None),
        Ok(Status::Unknown)
    ));
    let mut ok = added(2, 1);
    ok.request.key.request = id(2023);
    let head = d.apply(vec![added(1, 0), ok]).unwrap();
    assert_eq!(head.cut, 1);
    assert_eq!(
        d.p.row(&d.l, d.grant(), 1).unwrap().unwrap().stamp,
        i64::MIN
    );
    assert_eq!(
        d.p.row(&d.l, d.grant(), 2)
            .unwrap()
            .unwrap()
            .position
            .member,
        1
    );
    let mut again = update(3, 1, 21, 2, Some(put()));
    again.request.key.request = id(4000);
    d.reject(vec![again], Decision(Reject::OperationConflict));
}

#[test]
fn malformed_physical_envelope_or_reply_never_advances_either_view() {
    let mut d = Data::new();
    let mut second = added(2, 1);
    second.events[0] = 10;
    d.reject(vec![added(1, 0), second], Inconsistent);
    d.reject(vec![added(1, 1)], Inconsistent);
    d.reject(vec![added(1, 0), added(1, 1)], Inconsistent);
    d.reject(vec![update(0, 1, 21, 0, None)], Inconsistent);
    d.reject(vec![update(1, 2, 21, 0, None)], Inconsistent);
    let mut bad = added(1, 0);
    bad.result[0] = 3;
    d.reject(vec![bad], Invalid);
    let mut bad = added(1, 0);
    bad.delta = Box::default();
    d.reject(vec![bad], Inconsistent);
    let mut bad = added(1, 0);
    bad.operation = None;
    d.reject(vec![bad], Invalid);
    let mut bad = added(1, 0);
    bad.operation.as_mut().unwrap().semantics = [5; 32];
    d.reject(vec![bad], Inconsistent);
    let mut bad = miss(30, 0);
    bad.delta = vec![0].into();
    d.reject(vec![bad], Inconsistent);
    let mut bad = miss(30, 0);
    bad.events = put().seal([8; 32], 0).unwrap();
    d.reject(vec![bad], Invalid);
    let mut bad = added(1, 0);
    bad.result = vec![1; 16].into();
    d.reject(vec![bad], Invalid);
    d.apply(vec![miss(30, 0)]).unwrap();
    assert!(d.p.events.is_empty());
}

#[test]
fn capacity_limits_reject_entire_batch_before_sql_adoption() {
    let mut d = Data::new();
    d.reject((0..17).map(|n| added(n + 1, n.into())).collect(), Capacity);
    d.p.limits.max_bytes = 2130.try_into().unwrap();
    d.reject(vec![added(1, 0)], Capacity);
    d.p.limits = limits();
    d.p.limits.max_events = 1.try_into().unwrap();
    d.reject(vec![added(1, 0), added(2, 1)], Capacity);
    d.p.limits.max_cuts = 1.try_into().unwrap();
    d.apply(vec![added(1, 0)]).unwrap();
    d.reject(vec![miss(22, 1)], Capacity);
}

#[test]
fn legacy_upgrade_tombstone_and_private_subject_project_invariants() {
    let mut d = Data::new();
    d.reject(vec![update(1, 1, 21, 0, Some(delete()))], Conflict);
    d.apply(vec![update(1, 1, 21, 0, None)]).unwrap();
    assert_eq!(d.p.row(&d.l, d.grant(), 1).unwrap(), None);
    d.apply(vec![update(1, 2, 22, 1, Some(put()))]).unwrap();
    d.reject(vec![update(1, 3, 23, 2, None)], Conflict);
    let mut wrong = update(1, 3, 23, 2, Some(put()));
    wrong.request.key.subject = id(20);
    d.reject(vec![wrong], Denied);
    d.reject(
        vec![update(
            1,
            3,
            23,
            2,
            Some(Change::Delete {
                project: id(44),
                payload: vec![1].into(),
            }),
        )],
        Denied,
    );
    for other in [
        Access {
            subject: id(20),
            ..d.grant()
        },
        Access {
            project: id(21),
            ..d.grant()
        },
    ] {
        assert_eq!(d.p.row(&d.l, other, 1).unwrap(), None);
    }
    d.apply(vec![update(1, 3, 23, 2, Some(delete()))]).unwrap();
    assert!(d.p.allows_claim(2, id(10), None));
    assert!(d.p.allows_claim(1, id(10), Some(id(11))));
    assert!(!d.p.allows_claim(1, id(20), Some(id(11))));
    assert!(!d.p.allows_claim(1, id(10), None));
    assert!(!d.p.allows_claim(1, id(10), Some(id(12))));
    assert!(d.p.row(&d.l, d.grant(), 1).unwrap().is_none());
    d.reject(vec![update(1, 4, 24, 3, None)], Conflict);
    d.reject(vec![update(1, 4, 24, 3, Some(delete()))], Conflict);
    d.apply(vec![update(1, 4, 24, 3, Some(put()))]).unwrap();
    assert_eq!(d.p.row(&d.l, d.grant(), 1).unwrap().unwrap().revision, 4);
}

#[test]
fn cosine_scan_filters_before_scoring_and_orders_exact_ties_by_task() {
    let mut d = Data::new();
    let wide = embed(1.0, 0.0, 1536);
    d.reject(
        vec![added(1, 0), update(2, 1, 22, 1, Some(wide.clone()))],
        Conflict,
    );
    let mut private = update(3, 1, 23, 2, Some(wide.clone()));
    private.request.key.subject = id(20);
    let mut other = put();
    let Change::Put { model, .. } = &mut other else {
        unreachable!()
    };
    *model = id(19);
    let mut rare = embed(-1.0, 0.0, 512);
    let Change::Put { tag, .. } = &mut rare else {
        unreachable!()
    };
    *tag = id(14);
    d.apply(vec![
        added(2, 0),
        added(1, 1),
        private,
        update(4, 1, 24, 3, Some(other)),
        update(5, 1, 25, 4, Some(rare)),
        update(6, 1, 26, 5, Some(embed(1.0, 0.0, 512))),
    ])
    .unwrap();
    d.reject(vec![update(7, 1, 27, 6, Some(wide))], Conflict);
    let axis = vector(1.0, 0.0, 512);
    let query = Search {
        model: id(12),
        tag: None,
        embedding: &axis,
        k: 256,
    };
    let a = d.grant();
    for bad in [
        Search { k: 0, ..query },
        Search { k: 257, ..query },
        Search {
            model: id(345),
            ..query
        },
        Search {
            embedding: &vector(1.0, 0.0, 1536),
            ..query
        },
    ] {
        assert_eq!(d.p.search(&d.l, a, bad).err(), Some(Invalid));
    }
    let ranking = d.p.search(&d.l, a, query).unwrap();
    assert_eq!(
        ranking.iter().map(|hit| hit.row.task).collect::<Vec<_>>(),
        vec![6, 1, 2, 5]
    );
    assert_eq!(
        ranking.iter().map(|hit| hit.score).collect::<Vec<_>>(),
        vec![1.0, 0.6, 0.6, -1.0]
    );
    assert_eq!(
        d.p.search(&d.l, a, Search { k: 1, ..query }).unwrap().len(),
        1
    );
    let rare =
        d.p.search(
            &d.l,
            a,
            Search {
                tag: Some(id(14)),
                ..query
            },
        )
        .unwrap();
    assert_eq!(rare.len(), 1);
    assert_eq!(rare[0].row.task, 5);
    d.apply(vec![update(6, 2, 27, 6, Some(delete()))]).unwrap();
    assert_eq!(d.p.search(&d.l, d.grant(), query).unwrap().len(), 3);
    assert_eq!(
        d.p.search(&d.l, a, query).err(),
        Some(Decision(Reject::StaleBase))
    );
}

#[test]
fn cursor_stabilizes_upper_bound_and_explicitly_covers_empty_suffix() {
    let mut d = Data::new();
    let empty = d.page(None, 1);
    assert_eq!(empty.snapshot_cut(), 0);
    assert!(empty.covered_through().is_end());
    let start = empty.resume().to_vec();
    let mut hidden = added(2, 1);
    hidden.request.key.subject = id(20);
    d.apply(vec![added(1, 0), hidden, added(3, 2), miss(31, 3)])
        .unwrap();
    d.apply(vec![miss(32, 3)]).unwrap();
    let first = d.page(Some(&start), 1);
    assert_eq!(first.snapshot_cut(), 2);
    assert_eq!(
        first.covered_through(),
        Position {
            cut: 1,
            member: 0,
            event: 0
        }
    );
    assert!(!first.covered_through().is_end());
    assert_eq!(first.events(&d.l).unwrap()[0].task, 1);
    let token = first.resume().to_vec();
    d.apply(vec![added(4, 3)]).unwrap();
    let second = d.page(Some(&token), 16);
    assert_eq!(second.snapshot_cut(), 2);
    assert_eq!(second.events(&d.l).unwrap().len(), 1);
    assert_eq!(second.events(&d.l).unwrap()[0].task, 3);
    assert!(second.covered_through().is_end());
    assert_eq!(second.covered_through().cut, 2);
    let third = d.page(Some(second.resume()), 1);
    assert_eq!(third.events(&d.l).unwrap()[0].task, 4);
    assert_eq!(third.snapshot_cut(), 3);
    let poll = d.page(Some(third.resume()), 1);
    assert!(poll.events(&d.l).unwrap().is_empty());
    assert_eq!(poll.resume(), third.resume());
}

fn token(a: Access, after: Position) -> [u8; CURSOR_BYTES] {
    let mut bytes = [0; CURSOR_BYTES];
    bytes[..8].copy_from_slice(&a.head.cut.to_be_bytes());
    bytes[8..16].copy_from_slice(&after.cut.to_be_bytes());
    bytes[16..20].copy_from_slice(&after.member.to_be_bytes());
    bytes[20..24].copy_from_slice(&after.event.to_be_bytes());
    let hash = Sha256::new()
        .chain_update(b"ahadb/watch/1\0")
        .chain_update(watch::identity(a))
        .chain_update([0, 0, 0, 0, 0, 0, 0, 1].repeat(3))
        .chain_update(a.head.root)
        .chain_update(&bytes[..24])
        .finalize();
    bytes[24..].copy_from_slice(&hash);
    bytes
}

#[test]
fn cursor_rejects_future_gaps_corruption_cross_subject_and_invisible_positions() {
    let mut d = Data::new();
    let mut hidden = added(2, 1);
    hidden.request.key.subject = id(20);
    d.apply(vec![added(1, 0), hidden, added(3, 2)]).unwrap();
    let a = d.grant();
    let pos = Position {
        cut: 1,
        member: 0,
        event: 0,
    };
    let valid = token(a, pos);
    let mut future = valid;
    future[7] = 2;
    let mut bad = valid;
    bad[55] ^= 1;
    assert_eq!(&valid, d.page(None, 1).resume());
    assert_eq!(d.p.page(&d.l, a, None, 0).err(), Some(Invalid));
    for broken in [
        future,
        bad,
        token(a, Position { cut: 2, ..pos }),
        token(a, Position { member: 1, ..pos }),
        token(a, Position { event: 1, ..pos }),
        token(a, Position { member: 17, ..pos }),
        token(a, Position { member: 4, ..pos }),
        token(a, Position { cut: 0, ..pos }),
        token(
            a,
            Position {
                cut: 0,
                member: u32::MAX,
                event: u32::MAX,
            },
        ),
    ] {
        assert_eq!(d.p.page(&d.l, a, Some(&broken), 1).err(), Some(Cursor));
    }
    assert_eq!(d.p.page(&d.l, a, Some(&valid[..55]), 1).err(), Some(Cursor));
    for who in [
        Access {
            subject: id(20),
            ..a
        },
        Access {
            project: id(21),
            ..a
        },
    ] {
        assert_eq!(d.p.page(&d.l, who, Some(&valid), 1).err(), Some(Cursor));
    }
    d.l.revoke(a.head.authority, id(20)).unwrap();
    assert_eq!(
        d.p.page(&d.l, d.grant(), Some(&valid), 1).err(),
        Some(Cursor)
    );
}

#[test]
fn fences_block_new_reads_and_revocation_blocks_outstanding_pages_and_dispatch() {
    let dir = tempdir().unwrap();
    let mut d = Data::new();
    d.apply(vec![added(1, 0)]).unwrap();
    let a = d.grant();
    let mut store = Inbox::create(&dir.path().join("recipient"), &d.l, a).unwrap();
    let fenced = d.l.fence(a.head.authority, id(42)).unwrap();
    assert_eq!(d.p.row(&d.l, a, 1), Err(Decision(Reject::Fenced)));
    assert_eq!(d.p.row(&d.l, d.grant(), 1), Err(Decision(Reject::Inactive)));
    d.l.activate(fenced).unwrap();
    let fresh = d.grant();
    let page = d.p.page(&d.l, fresh, None, 2).unwrap();
    assert_eq!(page.events(&d.l).unwrap().len(), 1);
    assert_eq!(
        page.deliver(
            &d.l,
            Access {
                dispatch: false,
                ..fresh
            },
            &mut store
        ),
        Err(Denied)
    );
    assert_eq!(
        page.deliver(
            &d.l,
            Access {
                subject: id(20),
                ..fresh
            },
            &mut store
        ),
        Err(Denied)
    );
    d.l.revoke(fenced.authority, fresh.subject).unwrap();
    assert_eq!(page.events(&d.l), Err(Decision(Reject::Fenced)));
    assert_eq!(
        page.deliver(&d.l, fresh, &mut store),
        Err(Decision(Reject::Fenced))
    );
    assert_eq!(
        d.p.page(&d.l, d.grant(), None, 1).err(),
        Some(Decision(Reject::Denied))
    );
    assert_eq!(store.count(), Ok(0));
}

fn inbox_path() -> (tempfile::TempDir, std::path::PathBuf) {
    let dir = tempdir().unwrap();
    let file = dir.path().join("inbox");
    (dir, file)
}

#[test]
fn durable_effects_and_cursor_commit_together_and_ack_loss_is_idempotent() {
    let (_dir, path) = inbox_path();
    let mut d = Data::new();
    d.apply(vec![added(1, 0), added(2, 1)]).unwrap();
    let a = d.grant();
    let mut store = Inbox::create(&path, &d.l, a).unwrap();
    let genesis = store.checkpoint().unwrap();
    let first = d.page(None, 1);
    let item = first.events(&d.l).unwrap()[0];
    let second = d.page(Some(first.resume()), 1);
    assert_eq!(store.resume().unwrap(), None);
    assert_eq!(store.bytes_used().unwrap(), 32);
    assert_eq!(store.effect(&d.l, a, item.operation).unwrap(), None);
    assert_eq!(second.deliver(&d.l, a, &mut store), Err(Cursor));
    let Delivery::Applied(one) = first.deliver(&d.l, a, &mut store).unwrap() else {
        panic!()
    };
    assert_eq!(store.count(), Ok(1));
    assert_eq!(store.checkpoint(), Ok(one));
    let bytes = fs::read(&path).unwrap();
    assert_eq!(store.bytes_used().unwrap(), bytes.len());
    drop(store);
    let mut store = Inbox::recover(&path, &d.l, a, genesis).unwrap();
    assert_eq!(store.resume(), Ok(Some(first.resume())));
    assert_eq!(
        first.deliver(&d.l, a, &mut store),
        Ok(Delivery::Duplicate(one))
    );
    assert_eq!(
        store.effect(&d.l, a, item.operation),
        Ok(Some(b"deliver".as_slice()))
    );
    assert_eq!(
        store.effect(
            &d.l,
            a,
            Operation {
                id: item.operation.id,
                semantics: [99; 32]
            }
        ),
        Err(Conflict)
    );
    assert_eq!(
        store.effect(
            &d.l,
            Access {
                subject: id(20),
                ..a
            },
            item.operation
        ),
        Err(Denied)
    );
    assert_eq!(fs::read(&path).unwrap(), bytes);
    let Delivery::Applied(two) = second.deliver(&d.l, a, &mut store).unwrap() else {
        panic!()
    };
    assert_eq!(first.deliver(&d.l, a, &mut store), Err(Cursor));
    assert_ne!(one, two);
    let idle = d.page(store.resume().unwrap(), 1);
    assert_eq!(
        idle.deliver(&d.l, a, &mut store),
        Ok(Delivery::Duplicate(two))
    );
    drop(store);
    for minimum in [genesis, one, two] {
        let restored = Inbox::recover(&path, &d.l, a, minimum).unwrap();
        assert_eq!(restored.resume(), Ok(Some(second.resume())));
        assert_eq!(restored.count(), Ok(2));
        assert_eq!(restored.checkpoint(), Ok(two));
    }
    fs::write(&path, bytes).unwrap();
    assert_eq!(
        Inbox::recover(&path, &d.l, a, two).err(),
        Some(Inconsistent)
    );
}

#[test]
fn wrong_recipient_replayed_effects_and_out_of_order_pages_never_charge_twice() {
    let (_dir, path) = inbox_path();
    let mut d = Data::new();
    d.apply(vec![added(1, 0), added(2, 1)]).unwrap();
    let a = d.grant();
    let mut store = Inbox::create(&path, &d.l, a).unwrap();
    let peer = Access {
        project: id(42),
        ..a
    };
    let other = d.p.page(&d.l, peer, None, 1).unwrap();
    assert_eq!(other.deliver(&d.l, peer, &mut store), Err(Denied));
    // Break the page in memory to independently challenge the recipient.
    let mut first = d.page(None, 1);
    first.items.push(first.items[0]);
    assert_eq!(first.deliver(&d.l, a, &mut store), Err(Conflict));
    assert_eq!(store.count(), Ok(0));
    first.items.pop();
    let mut second = d.page(Some(first.resume()), 1);
    first.deliver(&d.l, a, &mut store).unwrap();
    second.items.push(first.items[0]);
    assert_eq!(second.deliver(&d.l, a, &mut store), Err(Conflict));
    first.items[0] = second.items[0];
    assert_eq!(first.deliver(&d.l, a, &mut store), Err(Conflict));
    assert_eq!(store.count(), Ok(1));
}

#[test]
fn unknown_sync_blocks_use_and_validates_the_tail_before_reopening() {
    let (_dir, path) = inbox_path();
    let mut d = Data::new();
    d.apply(vec![added(1, 0)]).unwrap();
    let a = d.grant();
    let mut store = Inbox::create(&path, &d.l, a).unwrap();
    let minimum = store.checkpoint().unwrap();
    let page = d.page(None, 2);
    assert_eq!(
        store.accept(&page, &mut |_| Err(io::Error::other("uncertain"))),
        Err(Storage(io::ErrorKind::Other))
    );
    assert_eq!(store.count(), Err(Quarantined));
    assert_eq!(store.checkpoint(), Err(Quarantined));
    assert_eq!(page.deliver(&d.l, a, &mut store), Err(Quarantined));
    drop(store);
    let valid = fs::read(&path).unwrap();
    let mut restored = Inbox::recover(&path, &d.l, a, minimum).unwrap();
    let final_hash = restored.checkpoint().unwrap();
    assert_eq!(
        page.deliver(&d.l, a, &mut restored),
        Ok(Delivery::Duplicate(final_hash))
    );
    drop(restored);
    let mut corrupted = valid.clone();
    corrupted[45] ^= 1;
    fs::write(&path, &corrupted).unwrap();
    assert_eq!(
        Inbox::recover(&path, &d.l, a, minimum).err(),
        Some(Inconsistent)
    );
    for n in [0, 31, 33, 37, valid.len() - 1] {
        fs::write(&path, &valid[..n]).unwrap();
        assert!(Inbox::recover(&path, &d.l, a, minimum).is_err());
    }
}

#[test]
fn installation_is_exclusive_checks_authority_and_rejects_oversized_or_linked_files() {
    let (dir, path) = inbox_path();
    let d = Data::new();
    let a = d.grant();
    assert_eq!(
        Inbox::create(
            &path,
            &d.l,
            Access {
                dispatch: false,
                ..a
            }
        )
        .err(),
        Some(Denied)
    );
    for invalid in [Path::new("relative"), Path::new("/")] {
        assert_eq!(Inbox::create(invalid, &d.l, a).err(), Some(Invalid));
    }
    assert_eq!(
        Inbox::recover(&path, &d.l, a, [0; 32]).err(),
        Some(Storage(io::ErrorKind::NotFound))
    );
    let store = Inbox::create(&path, &d.l, a).unwrap();
    let minimum = store.checkpoint().unwrap();
    assert_eq!(
        Inbox::create(&path, &d.l, a).err(),
        Some(Storage(io::ErrorKind::AlreadyExists))
    );
    assert!(matches!(
        Inbox::recover(&path, &d.l, a, minimum),
        Err(Storage(_))
    ));
    drop(store);
    let hard = dir.path().join("hard");
    fs::hard_link(&path, &hard).unwrap();
    assert_eq!(
        Inbox::recover(&path, &d.l, a, minimum).err(),
        Some(Inconsistent)
    );
    fs::remove_file(&hard).unwrap();
    let symlink = dir.path().join("symlink");
    std::os::unix::fs::symlink(&path, &symlink).unwrap();
    assert_eq!(
        Inbox::recover(&symlink, &d.l, a, minimum).err(),
        Some(Inconsistent)
    );
    assert_eq!(
        Inbox::recover(
            &path,
            &d.l,
            Access {
                project: id(99),
                ..a
            },
            minimum
        )
        .err(),
        Some(Inconsistent)
    );
    fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .set_len(MAX_INBOX_BYTES as u64 + 1)
        .unwrap();
    assert_eq!(
        Inbox::recover(&path, &d.l, a, minimum).err(),
        Some(Capacity)
    );
    assert_eq!(
        inbox::projected_size(MAX_INBOX_BYTES - 100, 64),
        Ok(MAX_INBOX_BYTES)
    );
    assert_eq!(
        inbox::projected_size(MAX_INBOX_BYTES - 100, 65),
        Err(Capacity)
    );
    assert_eq!(inbox::projected_size(usize::MAX, 1), Err(Capacity));
}

fn frame(out: &mut Vec<u8>, body: &[u8]) {
    let len = (body.len() as u32).to_be_bytes();
    let hash = Sha256::new()
        .chain_update(b"ahadb/inbox/1\0")
        .chain_update(&out[out.len() - 32..])
        .chain_update(len)
        .chain_update(body)
        .finalize();
    out.extend(len);
    out.extend(body);
    out.extend(hash);
}

#[test]
fn checksummed_but_invalid_recipient_history_is_rejected() {
    let (_dir, path) = inbox_path();
    let mut d = Data::new();
    d.apply(vec![added(1, 0)]).unwrap();
    let a = d.grant();
    let seed = Inbox::create(&path, &d.l, a).unwrap().checkpoint().unwrap();
    let invalid = |bytes: Vec<u8>, err| {
        fs::write(&path, bytes).unwrap();
        assert_eq!(Inbox::recover(&path, &d.l, a, seed).err(), Some(err));
    };
    let mut bytes = seed.to_vec();
    bytes.extend(u32::MAX.to_be_bytes());
    invalid(bytes, Capacity);
    let cursor = d.page(None, 1).resume().to_vec();
    let mut body = cursor.clone();
    body.extend(257u16.to_be_bytes());
    let mut bytes = seed.to_vec();
    frame(&mut bytes, &body);
    invalid(bytes, Inconsistent);
    let mut body = cursor.clone();
    body.extend(0u16.to_be_bytes());
    let mut bytes = seed.to_vec();
    frame(&mut bytes, &body);
    frame(&mut bytes, &body);
    invalid(bytes, Inconsistent);
    let mut body = cursor;
    body.extend(2u16.to_be_bytes());
    for _ in 0..2 {
        body.extend(21u128.to_be_bytes());
        body.extend([9; 32]);
        body.extend([0, 1, 42]);
    }
    let mut bytes = seed.to_vec();
    frame(&mut bytes, &body);
    invalid(bytes, Conflict);
}

#[test]
fn invalid_write_fields_never_receive_a_fingerprint_or_envelope() {
    let malformed = embed(1.0, 0.0, 1537);
    assert_eq!(malformed.fingerprint(1, 0, id(1)), Err(Invalid));
    assert_eq!(malformed.seal([0; 32], 0), Err(Invalid));
    for empty_content in [true, false] {
        let mut item = put();
        if let Change::Put {
            content, payload, ..
        } = &mut item
        {
            if empty_content {
                *content = Box::default();
            } else {
                *payload = Box::default();
            }
        }
        assert_eq!(item.encode(), Err(Invalid));
    }
    let encoded = delete().encode().unwrap();
    assert_eq!(Change::decode(&encoded[..encoded.len() - 1]), Err(Invalid));
}

#[test]
fn truncated_approved_members_and_counter_overflow_never_publish_partial_data() {
    let mut d = Data::new();
    for n in [0, 31, 32, 39, 41] {
        let mut m = added(1, 0);
        m.events = m.events[..n].into();
        d.reject(vec![m], Invalid);
    }
    for n in [0, 1, 3, 7, 14] {
        let mut m = added(1, 0);
        m.result = m.result[..n].into();
        d.reject(vec![m], Invalid);
    }
    for n in [8, 10] {
        let mut m = miss(21, 0);
        m.result = vec![0; n].into();
        d.reject(vec![m], Invalid);
    }
    d.p.used = u64::MAX;
    d.reject(vec![added(1, 0)], Capacity);
    d.p.used = 0;
    d.p.next_offset = u64::MAX;
    d.reject(vec![update(1, 1, 21, u64::MAX, Some(put()))], Capacity);
}

#[test]
fn malformed_query_or_corrupt_vector_fail_the_entire_search() {
    let mut d = Data::new();
    d.apply(vec![added(1, 0), added(2, 1)]).unwrap();
    let raw = vector(1.0, 0.0, 512);
    let q = Search {
        model: id(12),
        tag: None,
        embedding: &raw,
        k: 16,
    };
    assert_eq!(
        d.p.search(
            &d.l,
            d.grant(),
            Search {
                embedding: &[0; 2048],
                ..q
            }
        )
        .err(),
        Some(Invalid)
    );
    d.p.events[1].change = embed(f32::NAN, 1.0, 512);
    assert_eq!(d.p.search(&d.l, d.grant(), q).err(), Some(Invalid));
}

#[test]
fn recipient_validates_the_interior_of_checksum_valid_frames() {
    let (_dir, path) = inbox_path();
    let mut d = Data::new();
    d.apply(vec![added(1, 0)]).unwrap();
    let a = d.grant();
    let seed = Inbox::create(&path, &d.l, a).unwrap().checkpoint().unwrap();
    let mut valid = d.page(None, 1).resume().to_vec();
    valid.extend(1u16.to_be_bytes());
    valid.extend(21u128.to_be_bytes());
    valid.extend([8; 32]);
    valid.extend([0, 1, 42]);
    for n in [0, 56, 58, 74, 106, 108, 110] {
        let mut body = valid.clone();
        body.resize(n, 0);
        let mut out = seed.to_vec();
        frame(&mut out, &body);
        fs::write(&path, out).unwrap();
        assert_eq!(Inbox::recover(&path, &d.l, a, seed).err(), Some(Invalid));
    }
    let mut store = Inbox::recover(
        &path,
        &d.l,
        Access {
            subject: id(42),
            ..a
        },
        seed,
    );
    assert_eq!(store.as_ref().err(), Some(&Decision(Reject::Denied)));
    store = Inbox::recover(
        &path,
        &d.l,
        Access {
            dispatch: false,
            ..a
        },
        seed,
    );
    assert_eq!(store.err(), Some(Denied));
}

#[test]
fn read_write_and_sync_errors_never_ack_installation_or_serve_a_stale_receipt() {
    let (dir, path) = inbox_path();
    let mut d = Data::new();
    d.apply(vec![added(1, 0)]).unwrap();
    let a = d.grant();
    let seed = Inbox::create(&path, &d.l, a).unwrap().checkpoint().unwrap();
    let ro = || fs::File::open(&path).unwrap();
    let wo = || fs::OpenOptions::new().write(true).open(&path).unwrap();
    let mut ok = |_: &fs::File| Ok(());
    assert!(matches!(
        Inbox::install(&path, ro(), seed, None, &mut ok),
        Err(Storage(_))
    ));
    assert!(matches!(
        Inbox::install(&path, wo(), seed, Some(seed), &mut ok),
        Err(Storage(_))
    ));
    for at in [1, 2] {
        let mut n = 0;
        let mut sync = |_: &fs::File| {
            n += 1;
            if at == n {
                Err(io::Error::other("uncertain"))
            } else {
                Ok(())
            }
        };
        assert_eq!(
            Inbox::install(&path, ro(), seed, Some(seed), &mut sync).err(),
            Some(Storage(io::ErrorKind::Other))
        );
    }
    let missing = dir.path().join("missing/inbox");
    assert_eq!(
        Inbox::install(&missing, ro(), seed, Some(seed), &mut ok).err(),
        Some(Storage(io::ErrorKind::NotFound))
    );
    let mut store = Inbox::install(&path, ro(), seed, Some(seed), &mut ok).unwrap();
    let page = d.page(None, 1);
    let op = page.items[0].operation;
    assert_eq!(
        store.effect(
            &d.l,
            Access {
                dispatch: false,
                ..a
            },
            op
        ),
        Err(Denied)
    );
    assert!(matches!(page.deliver(&d.l, a, &mut store), Err(Storage(_))));
    assert_eq!(store.resume(), Err(Quarantined));
    assert_eq!(store.bytes_used(), Err(Quarantined));
    assert_eq!(store.effect(&d.l, a, op), Err(Quarantined));
    assert_eq!(fs::read(&path).unwrap(), seed);
}

#[test]
fn recipient_catches_altered_semantics_and_payload_even_under_the_same_cursor() {
    let (_dir, path) = inbox_path();
    let mut d = Data::new();
    d.apply(vec![added(1, 0)]).unwrap();
    let a = d.grant();
    let mut store = Inbox::create(&path, &d.l, a).unwrap();
    let changed = |change, semantics| {
        let event = &d.p.events[0];
        Event {
            operation: Operation {
                semantics,
                ..event.operation
            },
            change,
            ..*event
        }
    };
    let invalid = changed(
        Change::Delete {
            project: id(11),
            payload: Box::default(),
        },
        [3; 32],
    );
    let mut page = d.page(None, 1);
    page.items[0] = &invalid;
    assert_eq!(page.deliver(&d.l, a, &mut store), Err(Invalid));
    let page = d.page(None, 1);
    page.deliver(&d.l, a, &mut store).unwrap();
    for changed_item in [
        changed(put(), [3; 32]),
        changed(delete(), page.items[0].operation.semantics),
    ] {
        let mut duplicate = d.page(None, 1);
        duplicate.items[0] = &changed_item;
        assert_eq!(duplicate.deliver(&d.l, a, &mut store), Err(Conflict));
    }
    assert_eq!(store.count(), Ok(1));
}

#[test]
fn full_recipient_rejects_append_without_discarding_any_cursor_or_effect() {
    assert_eq!(inbox::projected_size(0, usize::MAX), Err(Capacity));
    let (_dir, path) = inbox_path();
    let mut d = Data::new();
    d.p.limits.max_cuts = 800.try_into().unwrap();
    for n in 0..768 {
        d.apply(vec![miss(2000 + n, 0)]).unwrap();
    }
    d.apply(vec![added(1, 0)]).unwrap();
    let a = d.grant();
    let seed = Inbox::create(&path, &d.l, a).unwrap().checkpoint().unwrap();
    let mut bytes = seed.to_vec();
    let mut token = [0; CURSOR_BYTES];
    let mut op = 500_u128;
    for ordinal in 1_u32.. {
        let cut = (u64::from(ordinal) * 16).to_be_bytes();
        token[..8].copy_from_slice(&cut);
        token[8..16].copy_from_slice(&cut);
        token[16..24].fill(u8::MAX);
        let mut body = token.to_vec();
        let remaining = MAX_INBOX_BYTES - bytes.len();
        if remaining < 94 {
            break;
        }
        let count = ((remaining - 94) / 818).min(256) as u16;
        body.extend(count.to_be_bytes());
        for _ in 0..count {
            body.extend(op.to_be_bytes());
            body.extend([42; 32]);
            body.extend(768u16.to_be_bytes());
            body.extend([10; 768]);
            op += 1;
        }
        frame(&mut bytes, &body);
    }
    fs::write(&path, &bytes).unwrap();
    let mut store = Inbox::recover(&path, &d.l, a, seed).unwrap();
    let before = store.checkpoint().unwrap();
    let mut page = d.page(None, 1);
    page.prior = Some(store.resume().unwrap().unwrap().try_into().unwrap());
    assert_eq!(page.deliver(&d.l, a, &mut store), Err(Capacity));
    assert_eq!(store.count(), Ok((op - 500) as usize));
    assert_eq!(store.checkpoint(), Ok(before));
    assert_eq!(fs::read(&path).unwrap(), bytes);
}

#[test]
fn recipient_rejects_future_effects_invalid_slots_and_snapshot_switches() {
    let (_dir, path) = inbox_path();
    let mut d = Data::new();
    d.apply(vec![added(1, 0), added(2, 1)]).unwrap();
    let a = d.grant();
    let mut store = Inbox::create(&path, &d.l, a).unwrap();
    let genesis = store.checkpoint().unwrap();
    let first = d.page(None, 1);
    first.deliver(&d.l, a, &mut store).unwrap();
    let stale = Data::new();
    assert_eq!(
        store.effect(&stale.l, stale.grant(), first.items[0].operation),
        Err(Inconsistent)
    );
    drop(store);
    assert_eq!(
        Inbox::recover(&path, &stale.l, stale.grant(), genesis).err(),
        Some(Inconsistent)
    );
    let first_frame = fs::read(&path).unwrap();
    let invalid = |mut bytes: Vec<u8>, cursor: &[u8], count: u16, err| {
        let mut body = cursor.to_vec();
        body.extend(count.to_be_bytes());
        frame(&mut bytes, &body);
        fs::write(&path, bytes).unwrap();
        assert_eq!(Inbox::recover(&path, &d.l, a, genesis).err(), Some(err));
    };
    invalid(genesis.to_vec(), &[0; 56], 0, Cursor);
    invalid(genesis.to_vec(), first.resume(), 0, Inconsistent);
    invalid(genesis.to_vec(), first.resume(), 2, Inconsistent);
    let mut switched = d.page(None, 2).resume().to_vec();
    switched[7] = 2;
    switched[15] = 2;
    invalid(first_frame, &switched, 0, Inconsistent);
}

fn history() -> Data {
    let mut d = Data::new();
    d.apply(vec![
        update(1, 1, 101, 0, None),
        update(2, 1, 102, 1, Some(embed(5.0, -3.0, 1536))),
        miss(103, 2),
    ])
    .unwrap();
    d.l.materialize(d.l.head(), 2).unwrap();
    d.apply(vec![update(1, 2, 104, 2, Some(embed(-1.0, 1.0, 1536)))])
        .unwrap();
    d.apply(vec![update(2, 2, 105, 3, Some(delete()))]).unwrap();
    d.apply(vec![update(3, 1, 106, 4, None), miss(107, 5)])
        .unwrap();
    d
}

fn restore_history(d: &Data, bytes: &[u8]) -> Result<Projection> {
    Projection::restore(
        ledger().head(),
        d.p.limits,
        &d.l,
        bytes,
        ahadb_snapshot::digest(bytes),
    )
}

#[test]
fn recovery_keeps_exact_vectors_attachment_bindings_tombstones_and_older_cursors() {
    let mut d = history();
    let resume = d.page(None, 1).resume().to_vec();
    let first = d.p.snapshot().unwrap();
    let restored = restore_history(&d, &first).unwrap();
    assert_eq!(restored.events, d.p.events);
    assert_eq!(restored.models, d.p.models);
    assert_eq!(restored.versions, d.p.versions);
    assert_eq!(restored.latest, d.p.latest);
    assert_eq!(restored.next_offset, 5);
    assert_eq!(restored.physical_root(), Some([8; 32]));
    assert!(restored.includes(ledger().head()));
    assert!(restored.includes(d.l.head()));
    let mut wrong = d.l.head();
    wrong.root[1] ^= 1;
    assert!(!restored.includes(wrong));
    wrong.authority.scope.branch = id(99);
    assert!(!restored.includes(wrong));
    assert_eq!(Data::new().p.physical_root(), None);
    assert_eq!(restored.roots, d.p.roots);
    assert_eq!(restored.snapshot().unwrap(), first);
    assert_eq!(restored.snapshot_size(), first.len() as u128);
    let rows = [
        (1, 2, i64::MIN),
        (2, 2, i64::MIN),
        (3, 1, i64::MIN),
        (4, 0, 0),
    ];
    assert!(restored.matches_rows(&rows));
    assert!(!restored.matches_rows(&[]));
    assert!(!restored.matches_rows(&rows[..2]));
    for replacement in [(2, 2, i64::MIN), (1, 3, i64::MIN), (1, 2, -3)] {
        let mut wrong = rows;
        wrong[0] = replacement;
        assert!(!restored.matches_rows(&wrong));
    }
    assert!(!restored.allows_claim(2, id(10), None));
    assert!(restored.allows_claim(3, id(20), None));
    assert_eq!(restored.row(&d.l, d.grant(), 2), Ok(None));
    assert_eq!(
        restored.row(&d.l, d.grant(), 1).unwrap(),
        Some(&d.p.events[1])
    );
    let hits = restored
        .search(
            &d.l,
            d.grant(),
            Search {
                model: id(12),
                tag: Some(id(13)),
                embedding: &vector(-1.0, 1.0, 1536),
                k: 8,
            },
        )
        .unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].row, &d.p.events[1]);
    let next = restored.page(&d.l, d.grant(), Some(&resume), 2).unwrap();
    assert_eq!(next.events(&d.l).unwrap(), [&d.p.events[1], &d.p.events[2]]);
    assert_eq!(next.resume(), d.page(Some(&resume), 2).resume());
    d.p = restored;
    d.apply(vec![
        update(3, 2, 108, 5, None),
        update(1, 3, 109, 6, Some(embed(1.0, 2.0, 1536))),
    ])
    .unwrap();
    let bytes = d.p.snapshot().unwrap();
    let original = d.l.head();
    d.l.revoke(original.authority, id(10)).unwrap();
    let revoked = restore_history(&d, &bytes).unwrap();
    assert_eq!(
        revoked.row(&d.l, d.grant(), 1),
        Err(Decision(Reject::Denied))
    );
    assert_eq!(
        revoked.page(&d.l, d.grant(), Some(&resume), 1).err(),
        Some(Decision(Reject::Denied))
    );
    assert_eq!(revoked.snapshot().unwrap(), bytes);
}

#[test]
fn authenticated_attachment_sections_reject_mixed_geneses_counts_and_noncanonical_maps() {
    let d = history();
    let bytes = d.p.snapshot().unwrap();
    let hash = ahadb_snapshot::digest(&bytes);
    let seed = ledger().head();
    let rejects = |input: &[u8]| assert!(restore_history(&d, input).is_err());
    assert_eq!(
        Projection::restore(seed, limits(), &d.l, &bytes, [0; 32]).err(),
        Some(Inconsistent)
    );
    assert_eq!(
        Projection::restore(d.l.head(), limits(), &d.l, &bytes, hash).err(),
        Some(Inconsistent)
    );
    assert_eq!(
        Projection::restore(
            seed,
            limits(),
            &d.l,
            &vec![0; ahadb_snapshot::MAX_BYTES + 1],
            hash
        )
        .err(),
        Some(Capacity)
    );
    let other = Limits {
        max_events: 10.try_into().unwrap(),
        ..limits()
    };
    assert_eq!(
        Projection::restore(seed, other, &d.l, &bytes, hash).err(),
        Some(Inconsistent)
    );
    let genesis = Data::new();
    assert!(restore_history(&genesis, &bytes).is_err());
    let empty = genesis.p.snapshot().unwrap();
    assert_eq!(
        restore_history(&genesis, &empty)
            .unwrap()
            .snapshot()
            .unwrap(),
        empty
    );
    for n in (0..350).chain((bytes.len() - 175)..bytes.len()) {
        rejects(&bytes[..n]);
    }
    let mut trailing = bytes.clone();
    trailing.push(9);
    rejects(&trailing);
    let mut invalid = bytes.clone();
    let first = d.p.events[0].change.encode().unwrap();
    let at = bytes
        .windows(first.len())
        .position(|s| s == first.as_ref())
        .unwrap();
    invalid[at] ^= 1;
    assert_eq!(restore_history(&d, &invalid).err(), Some(Invalid));
    let mut oversized = Data::new();
    oversized
        .p
        .roots
        .resize(ahadb_snapshot::MAX_BYTES / 32, [0; 32]);
    assert_eq!(oversized.p.snapshot(), Err(Capacity));
    let mut wrong = bytes;
    const VERSIONS: usize = 8 + 32 + 8 + 5 * 32 + 8 + 2;
    wrong[VERSIONS..VERSIONS + 12].rotate_left(6);
    rejects(&wrong);
}

#[test]
fn restore_revalidates_membership_order_and_all_event_receipt_bindings() {
    let changes: &[fn(&mut Projection)] = &[
        |p| p.limits.max_cuts = 1.try_into().unwrap(),
        |p| p.limits.max_events = 1.try_into().unwrap(),
        |p| p.roots.last_mut().unwrap()[1] ^= 1,
        |p| p.next_offset += 1,
        |p| {
            p.versions.insert(0, 1);
        },
        |p| {
            p.versions.insert(3, 0);
        },
        |p| {
            p.versions.insert(2, 1);
        },
        |p| {
            p.events.pop();
        },
        |p| p.events[0].position.cut = 0,
        |p| p.events[0].position.member = 16,
        |p| p.events[1].position = p.events[0].position,
        |p| p.events[0].task = 0,
        |p| p.events[1].revision = 3,
        |p| {
            p.events[1].position = Position {
                cut: 1,
                member: 2,
                event: 0,
            };
            p.events[1].task = 2;
            p.events[1].revision = 1;
        },
        |p| p.events[2].revision = 1,
        |p| p.events[2].stamp = 99,
        |p| p.events[0].request.key.subject = id(20),
        |p| p.events[1].operation.id = id(500),
        |p| p.events[0].change = embed(5.0, -4.0, 1536),
    ];
    for (i, change) in changes.iter().enumerate() {
        let mut d = history();
        change(&mut d.p);
        let bytes = d.p.snapshot().unwrap();
        assert!(restore_history(&d, &bytes).is_err(), "mutation {i}");
    }
    let mut d = history();
    d.p.events[0].change = embed(0.0, 0.0, 1536);
    assert_eq!(d.p.snapshot(), Err(Invalid));
}

#[test]
fn rebuild_stages_existing_replies_under_the_live_event_rules() {
    let mut cold = ledger();
    let base = cold.head();
    assert!(Restorer::new(Head { cut: 1, ..base }, limits()).is_err());
    let empty = Restorer::new(base, limits()).unwrap().finish([0; 32]);
    assert_eq!(empty.physical_root(), None);
    let mut builder = Restorer::new(base, limits()).unwrap();
    let mut wrong = ledger();
    wrong.revoke(wrong.head().authority, id(20)).unwrap();
    let mut different = Projection::new(
        Head {
            root: [0; 32],
            ..base
        },
        limits(),
    )
    .map(Restorer)
    .unwrap();
    assert_eq!(
        different.append(&mut wrong, [0; 32], &[]),
        Err(Inconsistent)
    );
    let mut live = Data::new();
    let batch = Batch::new(base, vec![added(1, 0), miss(18, 1)]);
    let expected = live.p.apply(&mut live.l, &batch).unwrap();
    let mut records = batch
        .members()
        .iter()
        .enumerate()
        .map(|(i, m)| Recorded {
            task: (i + 1) as u16,
            expected: i as u32,
            request: m.request,
            operation: m.operation.unwrap(),
            frame_bytes: m.delta.len() as u16,
            result: m.result.to_vec(),
            change: &m.events[40..],
        })
        .collect::<Vec<_>>();
    assert_eq!(
        builder.append(&mut cold, expected.root, &[]),
        Err(Decision(Reject::Empty))
    );
    records[1].expected = 0;
    assert_eq!(
        builder.append(&mut cold, expected.root, &records),
        Err(Inconsistent)
    );
    records[1].expected = 3;
    records[1].task = 1;
    assert_eq!(
        builder.append(&mut cold, expected.root, &records),
        Err(Inconsistent)
    );
    records[1].task = 2;
    records[0].task = 3;
    assert_eq!(
        builder.append(&mut cold, expected.root, &records),
        Err(Inconsistent)
    );
    records[0].task = 1;
    records[1].frame_bytes = 1;
    assert_eq!(
        builder.append(&mut cold, expected.root, &records),
        Err(Inconsistent)
    );
    records[1].frame_bytes = 0;
    assert_eq!(cold.head(), base);
    assert_eq!(
        builder.append(&mut cold, expected.root, &records),
        Ok(expected)
    );
    assert_eq!(
        builder.append(&mut cold, expected.root, &records),
        Err(Inconsistent)
    );
    let final_state = builder.finish([8; 32]);
    assert_eq!(final_state.snapshot().unwrap(), live.p.snapshot().unwrap());
    assert_eq!(cold.snapshot().unwrap(), live.l.snapshot().unwrap());
}

fn document(project: u128) -> Change {
    Change::Content {
        project: id(project),
        content: vec![65, 0, 255].into(),
        payload: vec![1, 112].into(),
    }
}

#[test]
fn opaque_documents_have_a_distinct_closed_wire_format_and_keep_legacy_bytes() {
    let c = document(200);
    let bytes = c.encode().unwrap();
    let hex = |input: &[u8]| input.iter().map(|b| format!("{b:02x}")).collect::<String>();
    assert_eq!(
        hex(&bytes),
        "61686164622f6368616e67652f310003000000000000000000000000000000c800034100ff00020170"
    );
    assert_eq!(Change::decode(&bytes), Ok(c.clone()));
    assert_eq!(
        hex(&c.fingerprint(3, 2, id(123)).unwrap()),
        "08b03311e2744eade3cf0ea63c820a0837a6ffa6ee0a60d6ed137557ec637351"
    );
    for n in 0..bytes.len() {
        assert_eq!(Change::decode(&bytes[..n]), Err(Invalid));
    }
    let mut wrong = bytes.into_vec();
    wrong[15] = 4;
    assert_eq!(Change::decode(&wrong), Err(Invalid));
    wrong[15] = 3;
    wrong.push(0);
    assert_eq!(Change::decode(&wrong), Err(Invalid));
    for (n, m) in [(0, 1), (1, 0), (769, 1), (1, 769), (768, 768)] {
        let change = Change::Content {
            project: id(1),
            content: vec![0; n].into(),
            payload: vec![0; m].into(),
        };
        if n == 768 {
            let max = change.encode().unwrap();
            assert_eq!(max.len(), 1572);
            assert_eq!(Change::decode(&max), Ok(change));
        } else {
            assert_eq!(change.encode(), Err(Invalid));
        }
    }
    // Independently generated using history() in the last pre-content codec.
    let previous = history();
    let image = previous.p.snapshot().unwrap();
    assert_eq!(image.len(), 13088);
    assert_eq!(
        hex(&Sha256::digest(&image)),
        "02693cedf2d336e88e5a9fab66da914327d93d6aeca71a15686761020655fa3b"
    );
    assert_eq!(
        hex(&Sha256::digest(delete().encode().unwrap())),
        "b8c018e4ffe8bfe27416de428bfeef9919b6234bb6157798b065b5854b23cd7d"
    );
    assert_eq!(
        restore_history(&previous, &image)
            .unwrap()
            .snapshot()
            .unwrap(),
        image
    );
}

#[test]
fn documents_replace_vectors_without_leaving_hits_or_dropping_history() {
    let mut d = Data::new();
    let axis = vector(1.0, 0.0, 512);
    let query = Search {
        model: id(12),
        tag: None,
        embedding: &axis,
        k: 8,
    };
    let hits = |d: &Data| {
        d.p.search(&d.l, d.grant(), query)
            .unwrap()
            .iter()
            .map(|hit| (hit.row.task, hit.row.revision))
            .collect::<Vec<_>>()
    };
    d.apply(vec![update(1, 1, 21, 0, Some(document(11)))])
        .unwrap();
    assert_eq!(d.p.search(&d.l, d.grant(), query).err(), Some(Invalid));
    d.reject(vec![update(1, 2, 22, 1, Some(document(12)))], Denied);
    d.reject(vec![update(1, 2, 22, 1, None)], Conflict);
    d.apply(vec![update(1, 2, 22, 1, Some(put()))]).unwrap();
    assert_eq!(hits(&d), [(1, 2)]);
    d.apply(vec![update(1, 3, 23, 2, Some(document(11))), added(2, 3)])
        .unwrap();
    assert_eq!(hits(&d), [(2, 1)]);
    let bytes = d.p.snapshot().unwrap();
    d.p = restore_history(&d, &bytes).unwrap();
    assert_eq!(d.p.snapshot().unwrap(), bytes);
    assert_eq!(d.p.snapshot_size(), bytes.len() as u128);
    assert_eq!(hits(&d), [(2, 1)]);
    let access = d.grant();
    let row = d.p.row(&d.l, access, 1).unwrap().unwrap();
    assert_eq!(row.revision, 3);
    assert_eq!(row.change, document(11));
    let other = Access {
        project: id(12),
        ..access
    };
    assert_eq!(d.p.row(&d.l, other, 1).unwrap(), None);
    assert!(
        d.p.page(&d.l, other, None, 16)
            .unwrap()
            .events(&d.l)
            .unwrap()
            .is_empty()
    );
    let (_folder, path) = inbox_path();
    let mut inbox = Inbox::create(&path, &d.l, access).unwrap();
    let before = inbox.checkpoint().unwrap();
    let page = d.page(None, 16);
    let changes: Vec<_> = page
        .events(&d.l)
        .unwrap()
        .iter()
        .map(|e| e.change.clone())
        .collect();
    assert_eq!(changes, [document(11), put(), document(11), put()]);
    let Delivery::Applied(receipt) = page.deliver(&d.l, access, &mut inbox).unwrap() else {
        panic!()
    };
    drop(inbox);
    let mut inbox = Inbox::recover(&path, &d.l, access, before).unwrap();
    assert_eq!(
        page.deliver(&d.l, access, &mut inbox),
        Ok(Delivery::Duplicate(receipt))
    );
    assert_eq!(
        inbox.effect(&d.l, access, row.operation).unwrap(),
        Some([1, 112].as_slice())
    );
    assert_eq!(inbox.effect(&d.l, other, row.operation), Err(Denied));
    d.apply(vec![update(1, 4, 25, 4, Some(delete()))]).unwrap();
    assert_eq!(d.p.row(&d.l, d.grant(), 1).unwrap(), None);
    assert_eq!(hits(&d), [(2, 1)]);
    d.reject(vec![update(1, 5, 26, 5, Some(document(12)))], Denied);
    d.apply(vec![update(1, 5, 26, 5, Some(document(11)))])
        .unwrap();
    assert_eq!(hits(&d), [(2, 1)]);
    d.reject(
        vec![update(1, 6, 27, 6, Some(embed(1.0, 0.0, 1536)))],
        Conflict,
    );
    d.apply(vec![update(1, 6, 27, 6, Some(put()))]).unwrap();
    assert_eq!(hits(&d), [(1, 6), (2, 1)]);
}
