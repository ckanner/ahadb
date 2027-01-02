#![cfg(test)]

use super::*;
use std::collections::BTreeSet;

fn id(n: u128) -> Id {
    Id::new(n).unwrap()
}

fn initial() -> Ledger {
    let scope = Scope {
        deployment: id(1),
        tenant: id(2),
        database: id(3),
        branch: id(4),
        incarnation: id(5),
        generation: id(6),
    };
    let a = Authority {
        scope,
        group: id(7),
        group_incarnation: id(8),
        owner: id(9),
        placement_epoch: 10,
        owner_epoch: 11,
        policy_epoch: 12,
        acl_version: 13,
        schema_version: 14,
    };
    Ledger::bootstrap(
        a,
        [b'x'; 32],
        BTreeMap::from([(id(21), 2), (id(22), 3)]),
        Limits {
            max_members: NonZeroU32::new(3).unwrap(),
            max_entries: NonZeroU32::new(10).unwrap(),
            max_cancellations: NonZeroU32::new(2).unwrap(),
            max_batch_bytes: 24,
            max_retained_bytes: 40,
        },
    )
}

fn item() -> Member {
    Member {
        request: Request {
            key: Key {
                subject: id(21),
                epoch: 2,
                request: id(31),
            },
            fingerprint: [b'a'; 32],
        },
        operation: Some(Operation {
            id: id(41),
            semantics: [b'z'; 32],
        }),
        guard: Some((id(51), 0)),
        delta: Box::from(*b"ab"),
        result: Box::from([0, 255]),
        events: Box::from(*b"hi"),
    }
}

fn empty() -> Member {
    Member {
        request: Request {
            key: Key {
                subject: id(22),
                epoch: 3,
                request: id(32),
            },
            fingerprint: [b'b'; 32],
        },
        operation: None,
        guard: None,
        delta: Box::default(),
        result: Box::from(*b"empty"),
        events: Box::default(),
    }
}

fn rejected(s: &mut Ledger, b: Batch, expected: Reject) {
    let before = s.clone();
    assert_eq!(s.apply(&b), Err(expected));
    assert_eq!(*s, before);
}

#[test]
fn approval_requires_full_adoption_and_preserves_zero_frame_reply() {
    let mut s = initial();
    let base = s.head();
    let a = base.authority;
    let req = item().request;
    let other = empty().request;
    assert_eq!(s.lookup(a, id(21), req, Some(base)), Ok(Status::Unknown));
    let batch = Batch::new(base, vec![item(), empty()]);
    assert_eq!(batch.members(), &[item(), empty()]);
    // Independent Python hashlib implementation, 528 byte canonical input.
    let expected = [
        60, 97, 161, 79, 22, 173, 89, 224, 161, 81, 244, 34, 95, 62, 164, 5, 178, 82, 51, 11, 143,
        135, 28, 150, 98, 154, 16, 75, 87, 203, 116, 104,
    ];
    assert_eq!(batch.commitment(), expected);
    let cut = s.apply(&batch).unwrap();
    assert_eq!(batch.members()[0].result.as_ref(), &[0, 255]);
    assert_eq!(batch.members()[1].delta.as_ref(), &[]);
    assert_eq!(batch.members()[1].request, other);
    assert_eq!(
        cut,
        Head {
            cut: 1,
            root: expected,
            ..base
        }
    );
    assert_eq!(s.head(), cut);
    assert_eq!(s.guards[&id(51)], 1);
    assert_eq!(
        s.operations,
        BTreeMap::from([(
            id(41),
            Completed {
                subject: id(21),
                semantics: [b'z'; 32],
                cut: 1,
                ordinal: 0,
            }
        )])
    );
    assert_eq!((s.used, s.committed, s.cancelled), (11, 2, 0));
    for view in [
        None,
        Some(base),
        Some(Head {
            root: [0; 32],
            ..cut
        }),
    ] {
        assert_eq!(s.lookup(a, id(21), req, view), Ok(Status::PendingApply));
    }
    assert_eq!(
        s.lookup(a, id(21), req, Some(cut)),
        Ok(Status::Committed {
            cut: 1,
            ordinal: 0,
            result: &[0, 255]
        })
    );
    assert_eq!(
        s.lookup(a, id(22), other, Some(cut)),
        Ok(Status::Committed {
            cut: 1,
            ordinal: 1,
            result: b"empty"
        })
    );
    assert_eq!(s.lookup(a, id(22), req, Some(cut)), Err(Reject::Denied));
    assert_eq!(s.cancel(a, id(21), req), Err(Reject::AlreadyCommitted));
    assert_eq!(s.apply(&batch), Err(Reject::StaleBase));
    let mut replay = initial();
    assert_eq!(replay.apply(&batch), Ok(cut));
    assert_eq!(s, replay);
}

#[test]
fn sealed_bytes_include_order_lengths_events_and_frontier() {
    let h = initial().head();
    let commitment = Batch::new(h, vec![item(), empty()]).commitment();
    let mut swap = item();
    swap.delta = Box::from(*b"a");
    swap.result = Box::from([b'b', 0, 255]);
    let mut event = item();
    event.events = Box::from(*b"HI");
    for other in [
        Batch::new(h, vec![empty(), item()]),
        Batch::new(h, vec![swap, empty()]),
        Batch::new(h, vec![event, empty()]),
        Batch::new(h, vec![item()]),
        Batch::new(Head { cut: 99, ..h }, vec![item(), empty()]),
        Batch::new(Head { root: [0; 32], ..h }, vec![item(), empty()]),
    ] {
        assert_ne!(other.commitment(), commitment);
    }
}

#[test]
fn cancel_wins_before_any_approval_and_never_releases_on_retry() {
    let mut s = initial();
    let h = s.head();
    let a = h.authority;
    let req = empty().request;
    let mut mismatch = req;
    mismatch.fingerprint[0] ^= 1;
    assert_eq!(s.cancel(a, id(21), req), Err(Reject::Denied));
    assert_eq!(s, initial());
    s.cancel(a, id(22), req).unwrap();
    s.cancel(a, id(22), req).unwrap();
    assert_eq!(s.cancelled, 1);
    assert_eq!(s.head(), h);
    assert_eq!(s.lookup(a, id(22), req, None), Ok(Status::Cancelled));
    assert_eq!(
        s.lookup(a, id(22), mismatch, None),
        Err(Reject::IdentityMismatch)
    );
    assert_eq!(s.cancel(a, id(22), mismatch), Err(Reject::IdentityMismatch));
    rejected(
        &mut s,
        Batch::new(h, vec![item(), empty()]),
        Reject::Cancelled,
    );
    assert_eq!(
        s.lookup(a, id(21), item().request, None),
        Ok(Status::Unknown)
    );
    let mut change = empty();
    change.request = mismatch;
    rejected(
        &mut s,
        Batch::new(h, vec![item(), change]),
        Reject::IdentityMismatch,
    );
}

#[test]
fn a_bad_last_member_cannot_publish_a_valid_prefix() {
    let mut s = initial();
    let h = s.head();
    rejected(&mut s, Batch::new(h, vec![]), Reject::Empty);
    rejected(
        &mut s,
        Batch::new(h, vec![item(), item()]),
        Reject::DuplicateRequest,
    );
    let mut op = empty();
    op.operation = item().operation;
    rejected(
        &mut s,
        Batch::new(h, vec![item(), op]),
        Reject::OperationConflict,
    );
    let mut guard = empty();
    guard.guard = item().guard;
    rejected(
        &mut s,
        Batch::new(h, vec![item(), guard]),
        Reject::GuardConflict,
    );
    let mut stale = empty();
    stale.request.key.epoch = 4;
    rejected(
        &mut s,
        Batch::new(h, vec![item(), stale]),
        Reject::WrongWindow,
    );
    let mut wrong = empty();
    wrong.request.key.subject = id(23);
    rejected(&mut s, Batch::new(h, vec![item(), wrong]), Reject::Denied);
    let mut changed = h;
    changed.root[0] ^= 1;
    rejected(&mut s, Batch::new(changed, vec![item()]), Reject::StaleBase);
    assert_eq!(s, initial());
}

#[test]
fn guarded_changes_require_the_last_committed_version() {
    let mut s = initial();
    let h = s.apply(&Batch::new(s.head(), vec![item()])).unwrap();
    let a = h.authority;
    rejected(
        &mut s,
        Batch::new(h, vec![empty(), item()]),
        Reject::AlreadyCommitted,
    );
    let mut duplicate = empty();
    duplicate.operation = Some(Operation {
        id: id(41),
        semantics: [0; 32],
    });
    rejected(
        &mut s,
        Batch::new(h, vec![duplicate]),
        Reject::OperationConflict,
    );
    let mut second = empty();
    second.guard = Some((id(51), 0));
    rejected(&mut s, Batch::new(h, vec![second]), Reject::GuardConflict);
    let mut second = empty();
    second.guard = Some((id(51), 1));
    let cut = s.apply(&Batch::new(h, vec![second])).unwrap();
    assert_eq!(s.guards[&id(51)], 2);
    assert_eq!(cut.cut, 2);
    assert_eq!(
        s.lookup(a, id(21), item().request, Some(cut)),
        Ok(Status::Committed {
            cut: 1,
            ordinal: 0,
            result: &[0, 255]
        })
    );
    assert_eq!(
        s.lookup(a, id(22), empty().request, Some(cut)),
        Ok(Status::Committed {
            cut: 2,
            ordinal: 0,
            result: b"empty"
        })
    );
}

#[test]
fn transfer_and_revocation_invalidate_old_writers_and_readers() {
    let mut s = initial();
    let old = s.apply(&Batch::new(s.head(), vec![item()])).unwrap();
    let request = item().request;
    let next = s.fence(old.authority, id(10)).unwrap();
    assert_eq!(next.authority.owner, id(10));
    assert_eq!(next.authority.owner_epoch, 12);
    assert_eq!(s.activate(old), Err(Reject::Fenced));
    assert_eq!(
        s.lookup(old.authority, id(21), request, Some(next)),
        Err(Reject::Fenced)
    );
    assert_eq!(
        s.lookup(next.authority, id(21), request, Some(next)),
        Ok(Status::PendingApply)
    );
    rejected(&mut s, Batch::new(old, vec![empty()]), Reject::Fenced);
    rejected(&mut s, Batch::new(next, vec![empty()]), Reject::Inactive);
    assert_eq!(
        s.cancel(old.authority, id(22), empty().request),
        Err(Reject::Fenced)
    );
    s.revoke(next.authority, id(21)).unwrap();
    let after = s.head();
    assert_eq!(after.authority.acl_version, 14);
    assert_eq!(s.activate(next), Err(Reject::Fenced));
    assert_eq!(s.activate(Head { cut: 0, ..after }), Err(Reject::StaleBase));
    assert_eq!(s.revoke(after.authority, id(21)), Err(Reject::Denied));
    assert_eq!(s.revoke(old.authority, id(22)), Err(Reject::Fenced));
    assert_eq!(s.fence(old.authority, id(20)), Err(Reject::Fenced));
    s.activate(after).unwrap();
    assert_eq!(
        s.lookup(after.authority, id(21), request, Some(after)),
        Err(Reject::Denied)
    );
    rejected(&mut s, Batch::new(after, vec![item()]), Reject::Denied);
    s.apply(&Batch::new(after, vec![empty()])).unwrap();
}

#[test]
fn every_scope_and_placement_component_is_part_of_the_fence() {
    let mut s = initial();
    let a = s.head().authority;
    let x = id(98);
    let wrong = [
        Authority {
            scope: Scope {
                deployment: x,
                ..a.scope
            },
            ..a
        },
        Authority {
            scope: Scope {
                tenant: x,
                ..a.scope
            },
            ..a
        },
        Authority {
            scope: Scope {
                database: x,
                ..a.scope
            },
            ..a
        },
        Authority {
            scope: Scope {
                branch: x,
                ..a.scope
            },
            ..a
        },
        Authority {
            scope: Scope {
                incarnation: x,
                ..a.scope
            },
            ..a
        },
        Authority {
            scope: Scope {
                generation: x,
                ..a.scope
            },
            ..a
        },
        Authority { group: x, ..a },
        Authority {
            group_incarnation: x,
            ..a
        },
        Authority { owner: x, ..a },
        Authority {
            placement_epoch: 99,
            ..a
        },
        Authority {
            owner_epoch: 99,
            ..a
        },
        Authority {
            policy_epoch: 99,
            ..a
        },
        Authority {
            acl_version: 99,
            ..a
        },
        Authority {
            schema_version: 99,
            ..a
        },
    ];
    let mut hashes = BTreeSet::from([Batch::new(s.head(), vec![item()]).commitment()]);
    for authority in wrong {
        let b = Batch::new(
            Head {
                authority,
                ..s.head()
            },
            vec![item()],
        );
        assert!(hashes.insert(b.commitment()));
        rejected(&mut s, b, Reject::Fenced);
    }
}

#[test]
fn quotas_cover_each_field_and_leave_room_for_cancellation() {
    let mut s = initial();
    let h = s.head();
    rejected(
        &mut s,
        Batch::new(h, vec![item(), item(), item(), item()]),
        Reject::Capacity,
    );
    s.limits.max_batch_bytes = 5;
    rejected(&mut s, Batch::new(h, vec![item()]), Reject::Capacity);
    s.limits.max_batch_bytes = 6;
    s.limits.max_retained_bytes = 10;
    let h = s.apply(&Batch::new(h, vec![item()])).unwrap();
    rejected(&mut s, Batch::new(h, vec![empty()]), Reject::Capacity);
    s.limits.max_retained_bytes = 11;
    s.limits.max_entries = NonZeroU32::new(1).unwrap();
    rejected(&mut s, Batch::new(h, vec![empty()]), Reject::Capacity);
    let mut request = empty().request;
    for n in [40, 41] {
        request.key.request = id(n);
        s.cancel(h.authority, id(22), request).unwrap();
    }
    s.cancel(h.authority, id(22), request).unwrap();
    assert_eq!(
        s.cancel(h.authority, id(22), empty().request),
        Err(Reject::Capacity)
    );
    assert_eq!(
        s.lookup(h.authority, id(22), empty().request, None),
        Ok(Status::Unknown)
    );
    assert_eq!(s.cancelled, 2);
    assert_eq!(s.head(), h);
}

#[test]
fn exhausted_epochs_and_cut_are_never_recycled() {
    let mut s = initial();
    s.head.cut = u64::MAX;
    s.head.authority.acl_version = u64::MAX;
    s.head.authority.owner_epoch = u64::MAX;
    let h = s.head();
    assert_eq!(s.fence(h.authority, id(98)), Err(Reject::Exhausted));
    assert_eq!(s.revoke(h.authority, id(21)), Err(Reject::Exhausted));
    rejected(&mut s, Batch::new(h, vec![item()]), Reject::Exhausted);
    assert_eq!(s.head(), h);
    assert!(s.active);
    assert_eq!(
        s.lookup(h.authority, id(21), item().request, None),
        Ok(Status::Unknown)
    );
}

#[test]
fn ordered_cancel_publish_and_fence_have_one_recoverable_prefix() {
    // Independent expectation: of the three commands submitted with one
    // authority, the first to arrive determines both request outcomes.
    for schedule in [b"acf", b"afc", b"caf", b"cfa", b"fac", b"fca"] {
        let mut s = initial();
        let base = s.head();
        let request = empty().request;
        let candidates = Batch::new(base, vec![item(), empty()]);
        for action in schedule {
            let before = s.clone();
            let result = match action {
                b'a' => s.apply(&candidates).map(|_| ()),
                b'c' => s.cancel(base.authority, id(22), request),
                b'f' => s.fence(base.authority, id(70)).map(|_| ()),
                _ => unreachable!(),
            };
            if result.is_err() {
                assert_eq!(s, before);
            }
        }
        let next = s.head();
        assert_eq!(next.authority.owner, id(70));
        assert_eq!(next.authority.owner_epoch, 12);
        s.activate(next).unwrap();
        let second = s
            .lookup(next.authority, id(22), request, Some(next))
            .unwrap();
        let first = s
            .lookup(next.authority, id(21), item().request, Some(next))
            .unwrap();
        match schedule[0] {
            b'a' => {
                assert_eq!(next.cut, 1);
                assert_eq!(
                    first,
                    Status::Committed {
                        cut: 1,
                        ordinal: 0,
                        result: &[0, 255]
                    }
                );
                assert_eq!(
                    second,
                    Status::Committed {
                        cut: 1,
                        ordinal: 1,
                        result: b"empty"
                    }
                );
            }
            other => {
                assert_eq!((next.root, next.cut), (base.root, 0));
                assert_eq!(first, Status::Unknown);
                assert_eq!(
                    second,
                    if other == b'c' {
                        Status::Cancelled
                    } else {
                        Status::Unknown
                    }
                );
                assert_eq!((s.used, s.committed), (0, 0));
            }
        }
    }
}

#[test]
fn changed_fingerprint_cannot_retrieve_cancel_or_reapply_a_receipt() {
    let mut s = initial();
    let h = s.apply(&Batch::new(s.head(), vec![item()])).unwrap();
    let before = s.clone();
    let mut changed = item();
    changed.request.fingerprint[0] ^= 1;
    assert_eq!(
        s.lookup(h.authority, id(21), changed.request, Some(h)),
        Err(Reject::IdentityMismatch)
    );
    assert_eq!(
        s.cancel(h.authority, id(21), changed.request),
        Err(Reject::IdentityMismatch)
    );
    assert_eq!(s, before);
    rejected(
        &mut s,
        Batch::new(h, vec![changed]),
        Reject::IdentityMismatch,
    );
}

#[test]
fn same_owner_takeover_requires_a_new_epoch_and_exact_adoption() {
    let mut s = initial();
    let old = s.apply(&Batch::new(s.head(), vec![item()])).unwrap();
    let next = s.fence(old.authority, old.authority.owner).unwrap();
    assert_eq!(next.authority.owner_epoch, old.authority.owner_epoch + 1);
    let before = s.clone();
    let mut wrong = next;
    wrong.root[0] ^= 1;
    assert_eq!(s.activate(wrong), Err(Reject::StaleBase));
    assert_eq!(s, before);
    s.activate(next).unwrap();
    for stale in [old, Head { cut: 0, ..next }] {
        assert_eq!(
            s.lookup(next.authority, id(21), item().request, Some(stale)),
            Ok(Status::PendingApply)
        );
    }
}

#[test]
fn request_keys_distinguish_subjects_but_not_fingerprints() {
    let mut s = initial();
    let h = s.head();
    let mut other = empty();
    other.request.key = item().request.key;
    rejected(
        &mut s,
        Batch::new(h, vec![item(), other]),
        Reject::DuplicateRequest,
    );

    // Hold epoch and request number constant so only the subject distinguishes the keys.
    s.windows.insert(id(22), 2);
    let mut other = empty();
    other.request.key = Key {
        subject: id(22),
        ..item().request.key
    };
    let request = other.request;
    let cut = s.apply(&Batch::new(h, vec![item(), other])).unwrap();
    assert_eq!(
        s.lookup(h.authority, id(22), request, Some(cut)),
        Ok(Status::Committed {
            cut: 1,
            ordinal: 1,
            result: b"empty"
        })
    );
    assert_eq!(
        s.lookup(h.authority, id(21), item().request, Some(cut)),
        Ok(Status::Committed {
            cut: 1,
            ordinal: 0,
            result: &[0, 255]
        })
    );
}

#[test]
fn a_new_guard_requires_version_zero_even_after_other_writes() {
    let mut s = initial();
    let cut = s.apply(&Batch::new(s.head(), vec![item()])).unwrap();
    let mut stale = empty();
    stale.guard = Some((id(52), cut.cut));
    rejected(&mut s, Batch::new(cut, vec![stale]), Reject::GuardConflict);
}

#[test]
fn exact_batch_limits_preserve_empty_results_and_cumulative_cost() {
    let mut s = initial();
    s.limits.max_batch_bytes = 11;
    s.limits.max_retained_bytes = 16;
    let mut zero = empty();
    zero.request.key.request = id(33);
    zero.result = Box::default();
    let request = zero.request;
    let first = s
        .apply(&Batch::new(s.head(), vec![item(), empty(), zero]))
        .unwrap();
    let mut last = empty();
    last.request.key.request = id(34);
    let next = s.apply(&Batch::new(first, vec![last])).unwrap();
    assert_eq!((s.used, s.committed), (16, 4));
    assert_eq!(
        s.lookup(next.authority, id(22), request, Some(next)),
        Ok(Status::Committed {
            cut: 1,
            ordinal: 2,
            result: &[]
        })
    );
    let mut over = empty();
    over.request.key.request = id(35);
    rejected(&mut s, Batch::new(next, vec![over]), Reject::Capacity);
}

#[test]
fn business_reference_is_scoped_and_cannot_repeat_the_side_effect() {
    let mut s = initial();
    let before = s.head();
    let who = id(21);
    let a = before.authority;
    let op = item().operation.unwrap();
    assert_eq!(s.resolve(a, who, op, Some(before)), Ok(Resolution::Unknown));
    let first = s.apply(&Batch::new(before, vec![empty(), item()])).unwrap();
    let mut retry = item();
    retry.request.key.request = id(511);
    retry.request.fingerprint = [9; 32];
    retry.guard = None;
    rejected(
        &mut s,
        Batch::new(first, vec![retry]),
        Reject::OperationConflict,
    );
    let other = Operation {
        semantics: [1; 32],
        ..op
    };
    assert_eq!(
        s.resolve(a, who, other, Some(first)),
        Err(Reject::OperationConflict)
    );
    for hidden in [op, other] {
        assert_eq!(
            s.resolve(a, id(22), hidden, Some(first)),
            Ok(Resolution::Unknown)
        );
    }
    assert_eq!(
        s.resolve(a, who, op, Some(before)),
        Ok(Resolution::PendingApply)
    );
    let reference = Resolution::Existing { cut: 1, ordinal: 1 };
    assert_eq!(s.resolve(a, who, op, Some(first)), Ok(reference));
    let mut advance = empty();
    advance.request.key.request = id(33);
    let next = s.apply(&Batch::new(first, vec![advance])).unwrap();
    assert_eq!(
        s.resolve(a, who, op, Some(first)),
        Ok(Resolution::PendingApply)
    );
    assert_eq!(s.resolve(a, who, op, Some(next)), Ok(reference));
    let new = s.fence(a, id(99)).unwrap();
    assert_eq!(s.resolve(a, who, op, Some(new)), Err(Reject::Fenced));
    assert_eq!(
        s.resolve(new.authority, who, op, Some(new)),
        Ok(Resolution::PendingApply)
    );
    s.activate(new).unwrap();
    assert_eq!(s.resolve(new.authority, who, op, Some(new)), Ok(reference));
    s.revoke(new.authority, who).unwrap();
    let current = s.head();
    assert_eq!(
        s.resolve(current.authority, who, op, Some(current)),
        Err(Reject::Denied)
    );
}

#[test]
fn data_authorization_requires_an_active_exact_head_and_current_membership() {
    let mut ledger = initial();
    let h = ledger.head();
    assert_eq!(ledger.authorize(h, id(21)), Ok(()));
    assert_eq!(
        ledger.authorize(Head { cut: 7, ..h }, id(21)),
        Err(Reject::StaleBase)
    );
    assert_eq!(ledger.authorize(h, id(23)), Err(Reject::Denied));
    let next = ledger.fence(h.authority, id(99)).unwrap();
    assert_eq!(ledger.authorize(h, id(21)), Err(Reject::Fenced));
    assert_eq!(ledger.authorize(next, id(21)), Err(Reject::Inactive));
    ledger.activate(next).unwrap();
    assert_eq!(ledger.authorize(next, id(21)), Ok(()));
    ledger.revoke(next.authority, id(21)).unwrap();
    assert_eq!(ledger.authorize(ledger.head(), id(21)), Err(Reject::Denied));
}

fn inactive_image() -> Ledger {
    let mut s = initial();
    let mut second = empty();
    second.operation = Some(Operation {
        id: id(43),
        semantics: [33; 32],
    });
    let first = s
        .apply(&Batch::new(s.head(), vec![item(), second]))
        .unwrap();
    assert_eq!(s.used, 11);
    assert_eq!(s.materialize(first, 3), Err(Reject::StaleBase));
    s.materialize(first, 2).unwrap();
    s.materialize(first, 2).unwrap();
    assert_eq!(s.used, 9);
    let mut third = item();
    third.request.key.request = id(33);
    third.operation.as_mut().unwrap().id = id(42);
    third.guard = Some((id(51), 1));
    s.apply(&Batch::new(first, vec![third])).unwrap();
    assert_eq!(s.used, 15);
    assert_eq!(s.materialize(first, 2), Err(Reject::StaleBase));
    let mut cancellation = item().request;
    cancellation.key.request = id(34);
    s.cancel(s.head().authority, id(21), cancellation).unwrap();
    s.revoke(s.head().authority, id(22)).unwrap();
    s.fence(s.head().authority, id(29)).unwrap();
    s
}

#[test]
fn authenticated_recovery_keeps_exact_receipts_offsets_fences_and_denials() {
    let original = inactive_image();
    assert!(!original.active());
    let bytes = original.snapshot().unwrap();
    let hash = ahadb_snapshot::digest(&bytes);
    let seed = initial();
    let mut s = seed.restore(&bytes, hash).unwrap();
    assert_eq!(s, original);
    assert_eq!(s.snapshot().unwrap(), bytes);
    assert_eq!(s.snapshot_size(), bytes.len() as u128);
    assert_eq!(seed.snapshot_size(), seed.snapshot().unwrap().len() as u128);
    assert_eq!(
        s.retention(),
        Retention {
            materialized_cut: 1,
            materialized_offset: 2,
            offset: 4,
            event_bytes: 4,
            committed: 3
        }
    );
    assert_eq!(s.materialize(s.head(), 4), Err(Reject::Inactive));
    let h = s.head();
    let a = h.authority;
    let active = item().request;
    let op = item().operation.unwrap();
    let denied = empty().request;
    let hidden = Operation {
        id: id(43),
        semantics: [33; 32],
    };
    let mut cancellation = active;
    cancellation.key.request = id(34);
    assert_eq!(
        s.lookup(a, id(21), active, Some(h)),
        Ok(Status::PendingApply)
    );
    assert_eq!(s.lookup(a, id(22), denied, Some(h)), Err(Reject::Denied));
    assert_eq!(s.resolve(a, id(22), hidden, Some(h)), Err(Reject::Denied));
    assert!(s.attests(denied, hidden, 1, 1, b"empty", 0));
    assert!(!s.attests(cancellation, op, 1, 0, &[0, 255], 2));
    assert!(!s.attests(active, op, 1, 0, &[0, 254], 2));
    assert!(!s.attests(active, hidden, 1, 0, &[0, 255], 2));
    s.activate(h).unwrap();
    assert!(s.active());
    s.materialize(h, 4).unwrap();
    assert_eq!(s.used, 13);
    assert_eq!(
        s.lookup(a, id(21), active, Some(h)),
        Ok(Status::Committed {
            cut: 1,
            ordinal: 0,
            result: &[0, 255]
        })
    );
    assert_eq!(
        s.lookup(a, id(21), cancellation, Some(h)),
        Ok(Status::Cancelled)
    );
    assert_eq!(
        s.resolve(a, id(21), op, Some(h)),
        Ok(Resolution::Existing { cut: 1, ordinal: 0 })
    );
    let mut retry = item();
    retry.request.key.request = id(98);
    rejected(
        &mut s,
        Batch::new(h, vec![retry]),
        Reject::OperationConflict,
    );
    let mut stale_guard = item();
    stale_guard.request.key.request = id(99);
    stale_guard.operation = None;
    rejected(
        &mut s,
        Batch::new(h, vec![stale_guard]),
        Reject::GuardConflict,
    );
    let bytes = s.snapshot().unwrap();
    assert_eq!(
        seed.restore(&bytes, ahadb_snapshot::digest(&bytes))
            .unwrap(),
        s
    );
}

#[test]
fn images_require_the_independent_approved_digest_and_pristine_seed() {
    use ahadb_snapshot::{Error, digest};
    let seed = initial();
    let source = inactive_image();
    let bytes = source.snapshot().unwrap();
    for n in 0..bytes.len() {
        let prefix = &bytes[..n];
        assert!(
            seed.restore(prefix, digest(prefix)).is_err(),
            "accepted prefix {n}"
        );
    }
    assert_eq!(source.restore(&bytes, digest(&bytes)), Err(Error::Invalid));
    assert_eq!(seed.restore(&bytes, [0; 32]), Err(Error::Invalid));
    let limits = Limits {
        max_retained_bytes: 41,
        ..seed.limits
    };
    let other = Ledger::bootstrap(
        seed.head.authority,
        seed.head.root,
        seed.windows.clone(),
        limits,
    );
    assert_eq!(other.restore(&bytes, digest(&bytes)), Err(Error::Invalid));
    let mut wrong = bytes.clone();
    wrong.push(0);
    assert_eq!(seed.restore(&wrong, digest(&wrong)), Err(Error::Invalid));
    for at in [112, 217] {
        let mut wrong = bytes.clone();
        wrong[at] = 2;
        assert_eq!(seed.restore(&wrong, digest(&wrong)), Err(Error::Invalid));
    }
    let mut reordered = seed.snapshot().unwrap();
    assert_eq!(seed.restore(&reordered, digest(&reordered)).unwrap(), seed);
    reordered[125..157].rotate_left(16);
    assert_eq!(
        seed.restore(&reordered, digest(&reordered)),
        Err(Error::Invalid)
    );
}

#[test]
fn malformed_authority_or_retirement_state_is_never_installed() {
    use ahadb_snapshot::{Error, digest};
    let seed = initial();
    let reject = |mut s: Ledger, mutate: fn(&mut Ledger)| {
        mutate(&mut s);
        let bytes = s.snapshot().unwrap();
        assert_eq!(seed.restore(&bytes, digest(&bytes)), Err(Error::Invalid));
    };
    for change in [
        (|s: &mut Ledger| s.head.root[0] ^= 1) as fn(&mut Ledger),
        |s| s.head.authority.owner_epoch -= 1,
        |s| s.head.authority.owner = id(100),
        |s| s.active = false,
        |s| s.closed = 1,
        |s| {
            s.windows.remove(&id(21));
        },
        |s| {
            s.windows.insert(id(107), 1);
        },
    ] {
        reject(seed.clone(), change);
    }
    reject(inactive_image(), |s| s.head.cut = 3);
    reject(inactive_image(), |s| s.head.authority.acl_version = 15);
    reject(inactive_image(), |s| {
        s.guards.get_mut(&id(51)).map(|n| *n = 3).unwrap()
    });
    reject(inactive_image(), |s| {
        s.guards.insert(id(52), 2);
    });
    reject(inactive_image(), |s| {
        let done = s.operations[&id(41)];
        s.operations.insert(id(42), done);
    });
    reject(inactive_image(), |s| {
        let mut key = item().request.key;
        key.epoch += 1;
        s.terminals.insert(key, ([0; 32], Terminal::Cancelled));
    });
}

#[test]
fn malformed_slot_sets_cannot_hide_missing_duplicate_or_over_budget_receipts() {
    use ahadb_snapshot::{Error, digest};
    let seed = initial();
    let malformed = |changes: &[(u128, u64, u32, u64, u64)], error| {
        let mut s = seed.clone();
        s.head.cut = 1;
        for &(request, cut, ordinal, frame_bytes, event_bytes) in changes {
            let key = Key {
                request: id(request),
                ..item().request.key
            };
            let terminal = Terminal::Receipt {
                cut,
                ordinal,
                frame_bytes,
                event_bytes,
                result: Box::default(),
            };
            s.terminals.insert(key, ([0; 32], terminal));
        }
        let bytes = s.snapshot().unwrap();
        assert_eq!(seed.restore(&bytes, digest(&bytes)), Err(error));
    };
    for (cut, ordinal) in [(0, 0), (2, 0), (1, 1)] {
        malformed(&[(1, cut, ordinal, 1, 1)], Error::Invalid);
    }
    malformed(&[(1, 1, 0, 2, 1), (2, 1, 0, 0, 1)], Error::Invalid);
    malformed(
        &[
            (1, 1, 0, 1, 1),
            (2, 1, 1, 0, 1),
            (3, 1, 2, 0, 1),
            (4, 1, 3, 0, 1),
        ],
        Error::Invalid,
    );
    malformed(&[(1, 1, 0, 1, u64::MAX)], Error::Capacity);
    malformed(&[(1, 1, 0, 1, 0), (2, 1, 1, u64::MAX, 0)], Error::Capacity);
    malformed(&[(1, 1, 0, 1, 0), (2, 1, 1, 0, u64::MAX)], Error::Capacity);
    let mut huge = inactive_image();
    let Terminal::Receipt { event_bytes, .. } =
        &mut huge.terminals.get_mut(&item().request.key).unwrap().1
    else {
        panic!()
    };
    *event_bytes = u64::MAX;
    let malformed_image = huge.snapshot().unwrap();
    assert_eq!(
        seed.restore(&malformed_image, digest(&malformed_image)),
        Err(Error::Capacity)
    );
    malformed(&[(1, 1, 0, 40, 1)], Error::Capacity);
    malformed(&[(1, 1, 0, 13, 0), (2, 1, 1, 12, 0)], Error::Capacity);
    let many: Vec<_> = (1..=11).map(|n| (n, n as u64, 0, 1, 0)).collect();
    malformed(&many, Error::Capacity);
    let mut cancelled = seed.clone();
    for request in 1..=3 {
        let key = Key {
            request: id(request),
            ..item().request.key
        };
        cancelled
            .terminals
            .insert(key, ([0; 32], Terminal::Cancelled));
    }
    let bytes = cancelled.snapshot().unwrap();
    assert_eq!(seed.restore(&bytes, digest(&bytes)), Err(Error::Capacity));
    let mut full = initial();
    full.offset = u64::MAX;
    full.origin = u64::MAX;
    rejected(
        &mut full,
        Batch::new(seed.head(), vec![item()]),
        Reject::Exhausted,
    );
}

#[test]
fn certified_metadata_reconstructs_the_live_ledger_without_replacing_any_frame() {
    let mut actual = initial();
    let mut cold = initial();
    let base = actual.head();
    let batch = Batch::new(base, vec![item(), empty()]);
    let approved = actual.apply(&batch).unwrap();
    let mut receipts = batch
        .members()
        .iter()
        .map(ReceiptMetadata::from)
        .collect::<Vec<_>>();
    let before = cold.clone();
    assert_eq!(
        cold.restore_members(base, approved.root, &[]),
        Err(Reject::Empty)
    );
    assert_eq!(
        cold.restore_members(approved, approved.root, &receipts),
        Err(Reject::StaleBase)
    );
    receipts[1].event_bytes = u64::MAX;
    assert_eq!(
        cold.restore_members(base, approved.root, &receipts),
        Err(Reject::Capacity)
    );
    assert_eq!(cold, before);
    receipts[1].event_bytes = 0;
    assert_eq!(
        cold.restore_members(base, approved.root, &receipts),
        Ok(approved)
    );
    assert_eq!(cold, actual);
    assert_eq!(cold.snapshot().unwrap(), actual.snapshot().unwrap());
    assert_eq!(
        cold.restore_members(approved, approved.root, &receipts),
        Err(Reject::AlreadyCommitted)
    );
    assert_eq!(cold, actual);
}
