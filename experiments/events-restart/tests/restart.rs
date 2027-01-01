//! Three independent voters, one real local consumer and no external service.
mod support;

use ahadb_transaction::{Control, Head};
use support::{ALICE, Action, BOB, Cluster, Input, Question, Seen, id};

fn alice(head: Head, q: Question) -> Action {
    Action::Events(head, ALICE, q)
}
fn bob(head: Head, q: Question) -> Action {
    Action::Events(head, BOB, q)
}
fn activate(c: &mut Cluster, node: u64, head: Head) -> Head {
    let owner = id(node.into());
    c.commit(node, Action::Control(head, Control::Fence(owner)));
    let fenced = c.view(node, false);
    let mut expected = head;
    expected.authority.owner = owner;
    expected.authority.owner_epoch += 1;
    assert_eq!(expected, fenced);
    c.commit(node, Action::Control(fenced, Control::Activate));
    assert_eq!(c.view(node, true), fenced);
    fenced
}

#[test]
fn events_survive_three_process_recovery() {
    if support::child() {
        return;
    }
    let mut c = Cluster::new();
    c.elect(1);
    let genesis = c.view(1, true);
    c.commit(1, Action::Legacy(genesis));
    c.converge(1);
    let legacy = c.view(1, true);
    assert_eq!(legacy.cut, 1);
    let behind = c.crash(3);
    let first = Input::track(ALICE, 1, 1, 1);
    let private = Input::track(BOB, 2, 4, 0);
    let second = Input::track(ALICE, 3, 2, 0);
    let miss = Input::track(ALICE, 4, 3, 11);
    let group = vec![first.clone(), private.clone(), second.clone(), miss.clone()];
    c.commit(1, Action::Write(legacy, group.clone()));
    c.converge(1);
    let h = c.view(1, true);
    assert_eq!(h.cut, 2);
    assert_ne!(h.root, legacy.root);
    c.reject(1, Action::Write(h, group.clone()), Seen::LookupRequired);
    c.reject(1, Action::Legacy(h), Seen::Denied);
    assert_eq!(c.read(1, Action::Bare(1)), Seen::Denied);
    let receipts: Vec<_> = group
        .iter()
        .map(|item| c.read(1, Action::Lookup(item.clone())))
        .collect();
    for (i, r) in receipts.iter().enumerate() {
        let Seen::Original(2, ordinal, bytes) = r else {
            panic!("missing original")
        };
        assert_eq!(*ordinal, i as u32);
        assert_eq!(
            (bytes[0], bytes.len()),
            if i == 3 { (0, 9) } else { (1, 15) }
        );
    }
    let original = c.read(1, alice(h, Question::Row(1)));
    let Seen::Row(Some(row)) = &original else {
        panic!()
    };
    assert_eq!(
        (row.task, row.revision, row.operation, row.position),
        (1, 2, id(1001), (2, 0, 0))
    );
    assert_eq!(row.change, &first.body[22..]);
    let Seen::Original(_, _, bytes) = &receipts[0] else {
        panic!()
    };
    assert_eq!(row.stamp.to_be_bytes(), bytes[7..]);
    assert_eq!(c.read(1, bob(h, Question::Row(1))), Seen::Row(None));
    assert_eq!(c.read(1, alice(h, Question::Row(4))), Seen::Row(None));
    assert_eq!(c.read(1, alice(h, Question::Row(3))), Seen::Row(None));
    let ranking = c.read(1, alice(h, Question::Search));
    let Seen::Hits(hits) = &ranking else { panic!() };
    assert_eq!(hits.len(), 2);
    for ((task, revision, bits), expected) in hits.iter().zip([2, 1]) {
        assert_eq!(
            (*task, *revision),
            (expected, if expected == 2 { 1 } else { 2 })
        );
        let x = f64::from(*task);
        assert!((f64::from_bits(*bits) - x / x.hypot(1.)).abs() < 1e-14);
    }
    let Seen::Page(2, false, token, items) = c.read(1, alice(h, Question::Watch(None, 1))) else {
        panic!()
    };
    assert_eq!(items, std::slice::from_ref(row));
    let Seen::Initial(minimum) = c.read(1, alice(h, Question::Install)) else {
        panic!()
    };
    let Seen::Delivered(true, _, checkpoint, 1) = c.read(1, alice(h, Question::Deliver(minimum)))
    else {
        panic!()
    };
    assert_eq!(checkpoint, token);
    // Keep the independent witness, but let the next owner know only genesis.
    let p2 = c.crash(2);
    assert!(behind.commit < p2.commit);
    c.isolated(1, alice(h, Question::Deliver(minimum)));
    let p1 = c.crash(1);
    assert_eq!(p1.digest, p2.digest);
    println!("EVENTS,minority_silent");

    c.reopen(2, p2);
    c.reopen(3, behind);
    c.elect(2);
    assert_eq!(c.view(2, true), h);
    assert_eq!(c.read(2, alice(h, Question::Row(1))), original);
    assert_eq!(c.read(2, alice(h, Question::Search)), ranking);
    c.reject(2, alice(h, Question::Deliver(minimum)), Seen::OwnerRequired);
    let active = activate(&mut c, 2, h);
    for (i, item) in group.iter().enumerate() {
        assert_eq!(c.read(2, Action::Lookup(item.clone())), receipts[i]);
        assert_eq!(
            c.read(
                2,
                Action::Events(
                    active,
                    if i == 1 { BOB } else { ALICE },
                    Question::Resolve(item.clone())
                )
            ),
            Seen::Existing(2, i as u32)
        );
    }
    println!("EVENTS,exact_replay");
    let later = Input::track(ALICE, 5, 5, 0);
    c.commit(2, Action::Write(active, vec![later.clone()]));
    let grown = c.view(2, true);
    assert_eq!(grown.cut, 3);
    let Seen::Page(2, true, prior, items) =
        c.read(2, alice(grown, Question::Watch(Some(token), 3)))
    else {
        panic!()
    };
    assert_eq!(items.len(), 1);
    assert_eq!((items[0].task, items[0].position), (2, (2, 2, 0)));
    assert_eq!(items[0].change, &second.body[22..]);
    let Seen::Delivered(true, two, completed, 2) =
        c.read(2, alice(grown, Question::Deliver(minimum)))
    else {
        panic!()
    };
    assert_eq!(completed, prior);
    let Seen::Page(3, true, last, items) = c.read(2, alice(grown, Question::Watch(Some(prior), 3)))
    else {
        panic!()
    };
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].change, &later.body[22..]);
    let Seen::Delivered(true, three, latest, 3) = c.read(2, alice(grown, Question::Deliver(two)))
    else {
        panic!()
    };
    assert_eq!(latest, last);
    c.reopen(1, p1);
    c.converge(2);
    let saved = [1, 2, 3].map(|n| c.crash(n));
    assert!(saved.iter().all(|p| p.digest == saved[0].digest));
    println!("EVENTS,resume_after_handoff");

    for (n, p) in [1, 2, 3].into_iter().zip(saved) {
        c.reopen(n, p)
    }
    c.elect(3);
    assert_eq!(c.view(3, true), grown);
    let final_head = activate(&mut c, 3, grown);
    assert_eq!(
        c.read(3, alice(final_head, Question::Deliver(three))),
        Seen::Delivered(false, three, last, 3)
    );
    assert_eq!(c.read(3, alice(final_head, Question::Row(1))), original);
    let Seen::Page(3, true, bob_token, bob_rows) =
        c.read(3, bob(final_head, Question::Watch(None, 2)))
    else {
        panic!()
    };
    assert_eq!(bob_rows.len(), 1);
    assert_eq!(bob_rows[0].change, &private.body[22..]);
    c.commit(3, Action::Control(final_head, Control::Revoke(ALICE)));
    let revoked = c.view(3, true);
    assert_eq!(
        revoked.authority.acl_version,
        final_head.authority.acl_version + 1
    );
    assert_eq!(revoked.cut, final_head.cut);
    assert_eq!(c.read(3, alice(revoked, Question::Row(1))), Seen::Denied);
    assert_eq!(
        c.read(3, alice(revoked, Question::Deliver(three))),
        Seen::Denied
    );
    assert_eq!(c.read(3, Action::Lookup(miss)), Seen::Denied);
    assert_eq!(
        c.read(3, bob(revoked, Question::Watch(Some(bob_token), 2))),
        Seen::InvalidCursor
    );
    assert_eq!(
        c.read(3, bob(revoked, Question::Row(4))),
        Seen::Row(bob_rows.into_iter().next())
    );
    c.converge(3);
    println!("EVENTS,all_restart_and_revoke");
}
