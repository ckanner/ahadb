//! Kill and restart real transaction nodes. Only the production Node chooses
//! a term, executes SQL, persists entries, recovers or issues a read answer.
mod support;

use ahadb_transaction::{Control, Head, Id, Receipt, Reject};
use sha2::{Digest as _, Sha256};
use support::{ALICE, ALL, Action, Ask, Attempt, BOB, Cluster, Fault, Seen, id};

fn attempt(n: u128, subject: Id, task: u16, expected: u32) -> Attempt {
    Attempt {
        subject,
        key: id((1 << 120) + n),
        operation: id((1 << 119) + n),
        task,
        expected,
    }
}

fn receipt(c: &mut Cluster, node: u64, a: Attempt, cut: u64) -> Receipt {
    let Seen::Committed(r) = c.read(node, Ask::Lookup(a)) else {
        panic!("missing receipt")
    };
    assert_eq!(r.cut, cut);
    assert_eq!(
        c.read(node, Ask::Resolve(a)),
        Seen::Existing(cut, r.ordinal)
    );
    r
}

fn updated(c: &mut Cluster, node: u64, a: Attempt, cut: u64) -> Receipt {
    let r = receipt(c, node, a, cut);
    assert_eq!(r.result.len(), 15);
    assert_eq!(r.result[0], 1);
    assert_eq!(r.result[1..3], a.task.to_be_bytes());
    assert_eq!(r.result[3..7], (a.expected + 1).to_be_bytes());
    r
}

fn row(c: &mut Cluster, node: u64, a: Attempt, current_cut: u64, r: &Receipt) {
    let stamp = i64::from_be_bytes(r.result[7..].try_into().unwrap());
    assert_eq!(
        c.read(node, Ask::Task(a.subject, a.task)),
        Seen::Row(current_cut, a.task, a.expected + 1, stamp)
    );
}

fn transfer(c: &mut Cluster, node: u64, base: Head, committed: Attempt, new: Attempt) -> Head {
    // The new leader may do a quorum read, but election alone grants no right to run SQL.
    assert_ne!(base.authority.owner.get(), u128::from(node));
    c.reject(node, Action::Write(base, vec![new]), Fault::Unavailable);
    let fenced = c.apply(node, Action::Control(base, Control::Fence(id(node.into()))));
    let mut expected = base;
    expected.authority.owner = id(node.into());
    expected.authority.owner_epoch += 1;
    assert_eq!(fenced, expected);
    assert_eq!(c.view(node, false), fenced);
    assert_eq!(c.read(node, Ask::Lookup(committed)), Seen::Pending);
    assert_eq!(
        c.read(node, Ask::Task(committed.subject, committed.task)),
        Seen::Denied(Reject::Inactive)
    );
    c.reject(node, Action::Write(fenced, vec![new]), Fault::Unavailable);
    assert_eq!(
        c.apply(node, Action::Control(fenced, Control::Activate)),
        fenced
    );
    assert_eq!(c.view(node, true), fenced);
    c.reject(node, Action::Write(base, vec![new]), Fault::Unavailable);
    fenced
}

#[test]
fn transaction_history_survives_process_loss() {
    if support::run_child() {
        return;
    }
    let mut c = Cluster::new();
    c.elect(1);
    let base = c.view(1, true);
    assert_eq!(base.cut, 0);
    let a = attempt(1, ALICE, 1, 0);
    let miss = attempt(2, ALICE, 2, 9);
    let bob = attempt(3, BOB, 3, 0);
    let cancelled = attempt(4, ALICE, 4, 0);
    let ghost = attempt(5, ALICE, 5, 0);
    let replacement = attempt(6, ALICE, 5, 0);
    let next = attempt(7, ALICE, 1, 1);
    c.reject(2, Action::Write(base, vec![a]), Fault::Unavailable);
    assert_eq!(c.read(1, Ask::Lookup(a)), Seen::Unknown);

    // Exactly one majority gets the entry. Suppress a response after a real
    // barrier, keeping only its digest at the independent fault controller.
    c.connect(&[1, 2]);
    let stale = c.status(2).progress;
    let lagging = c.status(3);
    let (ticket, applied) = c.commit(1, Action::Write(base, vec![a, miss, bob]));
    let committed = c.view(1, true);
    assert_eq!(applied, Seen::Applied(committed));
    assert_eq!(committed.cut, 1);
    assert_ne!(base.root, committed.root);
    let original = updated(&mut c, 1, a, 1);
    let bob_original = updated(&mut c, 1, bob, 1);
    row(&mut c, 1, a, 1, &original);
    row(&mut c, 1, bob, 1, &bob_original);
    c.converge(1);
    assert_eq!(c.status(2).applied, ticket.index);
    assert_eq!(c.status(3), lagging);
    let Seen::Hidden(witness) = c.read(1, Ask::LoseReply(miss)) else {
        panic!("response escaped")
    };
    let [p1, p2, p3] = ALL.map(|n| c.crash(n));
    assert_eq!(p1.digest, p2.digest);
    assert_eq!(p3, lagging.progress);
    assert!(p3.last_index < ticket.index);
    println!("T22,majority_loss");

    // Only one member of the old majority is available. Node 3 has the old
    // prefix, so it must catch up through the real protocol before it can help.
    c.reject_invalid_recovery(2, stale, p2);
    c.restart(2, p2);
    c.restart(3, p3);
    c.connect(&[2, 3]);
    c.elect(2);
    assert_eq!(c.view(2, true), committed);
    assert_eq!(c.read(2, Ask::Outcome(ticket)), applied);
    assert_eq!(updated(&mut c, 2, a, 1), original);
    assert_eq!(updated(&mut c, 2, bob, 1), bob_original);
    row(&mut c, 2, a, 1, &original);
    row(&mut c, 2, bob, 1, &bob_original);
    assert_eq!(
        c.read(2, Ask::Task(ALICE, miss.task)),
        Seen::Row(1, miss.task, 0, 0)
    );
    let recovered = receipt(&mut c, 2, miss, 1);
    assert_eq!((recovered.result.len(), recovered.result[0]), (9, 0));
    assert_eq!(<[u8; 32]>::from(Sha256::digest(recovered.json())), witness);
    let mut ordinals = [original.ordinal, recovered.ordinal, bob_original.ordinal];
    ordinals.sort_unstable();
    assert_eq!(ordinals, [0, 1, 2]);
    let mut other = ticket;
    other.digest[0] ^= 1;
    assert_eq!(c.read(2, Ask::Outcome(other)), Seen::Superseded);
    println!("T22,receipt_recovery");

    let (stale_ticket, rejection) = c.commit(2, Action::Control(base, Control::Fence(id(2))));
    assert_eq!(rejection, Seen::Refused(Reject::Fenced));
    assert_eq!(c.view(2, true), committed);
    let owned = transfer(&mut c, 2, committed, a, ghost);
    c.restart(1, p1);
    c.connect(&ALL);
    c.converge(2);
    c.reject(
        1,
        Action::Control(owned, Control::Activate),
        Fault::Unavailable,
    );
    c.reject(1, Action::Write(committed, vec![ghost]), Fault::Unavailable);

    // A different subject cannot look up Alice's operation. Both private
    // statements may now reach the log, but the conflict must reject both.
    let sibling = attempt(9, ALICE, 7, 0);
    let conflict = Attempt {
        operation: a.operation,
        ..attempt(10, BOB, 8, 0)
    };
    assert_eq!(c.read(2, Ask::Resolve(conflict)), Seen::NoOperation);
    let (denied_batch, denied) = c.commit(2, Action::Write(owned, vec![sibling, conflict]));
    assert_eq!(denied, Seen::Refused(Reject::OperationConflict));
    assert_eq!(c.view(2, true), owned);
    for member in [sibling, conflict] {
        assert_eq!(c.read(2, Ask::Lookup(member)), Seen::Unknown);
        assert_eq!(c.read(2, Ask::Resolve(member)), Seen::NoOperation);
        assert_eq!(
            c.read(2, Ask::Task(ALICE, member.task)),
            Seen::Row(1, member.task, 0, 0)
        );
    }
    c.reject(2, Action::Write(owned, vec![miss]), Fault::LookupRequired);
    let retry = Attempt {
        key: id(99),
        ..miss
    };
    c.reject(2, Action::Write(owned, vec![retry]), Fault::LookupRequired);
    let changed = Attempt {
        expected: 0,
        ..miss
    };
    assert_eq!(
        c.read(2, Ask::Lookup(changed)),
        Seen::Denied(Reject::IdentityMismatch)
    );
    assert_eq!(
        c.read(2, Ask::Resolve(changed)),
        Seen::Denied(Reject::OperationConflict)
    );
    assert_eq!(
        c.commit(2, Action::Cancel(owned, a)).1,
        Seen::Refused(Reject::AlreadyCommitted)
    );
    assert_eq!(c.apply(2, Action::Cancel(owned, cancelled)), owned);
    assert_eq!(c.read(2, Ask::Lookup(cancelled)), Seen::Cancelled);
    c.reject(
        2,
        Action::Write(owned, vec![cancelled]),
        Fault::LookupRequired,
    );
    let revoked = c.apply(2, Action::Control(owned, Control::Revoke(BOB)));
    assert_eq!(
        revoked.authority.acl_version,
        owned.authority.acl_version + 1
    );
    assert_eq!(revoked.cut, owned.cut);
    assert_eq!(c.read(2, Ask::Lookup(bob)), Seen::Denied(Reject::Denied));
    assert_eq!(c.read(2, Ask::Resolve(bob)), Seen::Denied(Reject::Denied));
    assert_eq!(
        c.read(2, Ask::Task(BOB, bob.task)),
        Seen::Denied(Reject::Denied)
    );
    c.reject(
        2,
        Action::Write(revoked, vec![bob]),
        Fault::Rejected(Reject::Denied),
    );
    c.converge(2);
    println!("T22,fence_revoke_cancel");

    // Keep the isolated old owner alive with a private SQL change, a durable
    // uncommitted tail and a pending read. Only its two peers are restarted.
    let doomed = c.isolate(2, revoked, ghost);
    let old = c.status(2);
    assert!(old.leader && old.ready);
    for n in [1, 3] {
        let position = c.crash(n);
        assert_eq!(position.last_index + 1, doomed.index);
        c.restart(n, position);
    }
    c.connect(&[1, 3]);
    c.elect(1);
    let elected = c.status(1);
    assert!(elected.progress.term > old.progress.term);
    assert_eq!(elected.applied, doomed.index);
    assert_eq!(c.read(1, Ask::Outcome(doomed)), Seen::Superseded);
    assert_eq!(c.read(1, Ask::Lookup(ghost)), Seen::Unknown);
    assert_eq!(
        c.read(1, Ask::Task(ALICE, ghost.task)),
        Seen::Row(1, ghost.task, 0, 0)
    );
    assert_eq!(c.view(1, true), revoked);
    let active = transfer(&mut c, 1, revoked, a, replacement);
    let replaced = c.apply(1, Action::Write(active, vec![replacement]));
    assert_eq!(replaced.cut, 2);
    let winner = updated(&mut c, 1, replacement, 2);
    row(&mut c, 1, replacement, 2, &winner);
    assert_eq!(c.status(2), old);

    // Reconnect the very same process. It must shed its stale pending read
    // without a response and discard its private attempt in the reused slot.
    c.connect(&ALL);
    c.converge(1);
    c.reject(2, Action::Read(Ask::Lookup(ghost)), Fault::NotReady);
    c.reject(2, Action::Write(revoked, vec![ghost]), Fault::Unavailable);
    println!("T22,overwrite");
    let positions = ALL.map(|n| c.crash(n));
    for (n, p) in ALL.into_iter().zip(positions) {
        c.restart(n, p);
    }
    // Elect the formerly divergent replica, to inspect what it reconstructed.
    c.elect(2);
    assert_eq!(c.view(2, true), replaced);
    assert_eq!(c.read(2, Ask::Outcome(stale_ticket)), rejection);
    assert_eq!(c.read(2, Ask::Outcome(denied_batch)), denied);
    assert_eq!(c.read(2, Ask::Lookup(sibling)), Seen::Unknown);
    for member in [sibling, conflict] {
        assert_eq!(
            c.read(2, Ask::Task(ALICE, member.task)),
            Seen::Row(2, member.task, 0, 0)
        );
    }
    assert_eq!(updated(&mut c, 2, replacement, 2), winner);
    row(&mut c, 2, replacement, 2, &winner);
    row(&mut c, 2, a, 2, &original);
    assert_eq!(updated(&mut c, 2, a, 1), original);
    assert_eq!(receipt(&mut c, 2, miss, 1), recovered);
    assert_eq!(c.read(2, Ask::Outcome(doomed)), Seen::Superseded);
    assert_eq!(c.read(2, Ask::Lookup(ghost)), Seen::Unknown);
    assert_eq!(c.read(2, Ask::Lookup(cancelled)), Seen::Cancelled);
    assert_eq!(c.read(2, Ask::Lookup(bob)), Seen::Denied(Reject::Denied));
    assert_eq!(
        c.read(2, Ask::Task(BOB, bob.task)),
        Seen::Denied(Reject::Denied)
    );
    assert_eq!(
        c.read(2, Ask::Task(ALICE, cancelled.task)),
        Seen::Row(2, cancelled.task, 0, 0)
    );
    let final_head = transfer(&mut c, 2, replaced, a, next);
    let advanced = c.apply(2, Action::Write(final_head, vec![next]));
    assert_eq!(advanced.cut, 3);
    let latest = updated(&mut c, 2, next, 3);
    row(&mut c, 2, next, 3, &latest);
    row(&mut c, 2, replacement, 3, &winner);
    assert_eq!(receipt(&mut c, 2, a, 1), original);
    c.converge(2);
    println!("T22,all_restart");

    // An isolated ticket need not be lost. Kill every process before the
    // isolated node talks to a peer. Recovery must leave its tail unapplied.
    // This time elect the replica with the longer prefix, then observe that
    // *the same ticket* can become durable after a new majority forms.
    let pending = attempt(8, ALICE, 6, 0);
    let retained = c.isolate(2, advanced, pending);
    let positions = ALL.map(|n| c.crash(n));
    for (n, p) in ALL.into_iter().zip(positions) {
        assert_eq!(p.commit + 1, retained.index);
        assert_eq!(p.last_index, p.commit + u64::from(n == 2));
        c.restart(n, p);
        assert_eq!(c.status(n).applied, p.commit);
    }
    c.connect(&ALL);
    c.elect(2);
    assert!(c.status(2).progress.term > positions[1].term);
    let resumed = c.view(2, true);
    assert_eq!(resumed.cut, 4);
    assert_eq!(c.read(2, Ask::Outcome(retained)), Seen::Applied(resumed));
    let durable = updated(&mut c, 2, pending, 4);
    row(&mut c, 2, pending, 4, &durable);
    c.reject(
        2,
        Action::Write(resumed, vec![pending]),
        Fault::LookupRequired,
    );
    println!("T22,retained_tail");
    assert_eq!(
        c.read(2, Ask::Boundary),
        Seen::Boundary(None, 4, resumed.root)
    );
    let stop = id(909);
    let (ticket, applied) = c.commit(2, Action::Control(resumed, Control::Freeze(stop)));
    assert_eq!(applied, Seen::Applied(resumed));
    c.converge(2);
    let positions = ALL.map(|n| c.crash(n));
    for (n, p) in ALL.into_iter().zip(positions) {
        c.restart(n, p);
    }
    c.elect(3);
    let fenced = c.apply(3, Action::Control(resumed, Control::Fence(id(3))));
    let activated = c.apply(3, Action::Control(fenced, Control::Activate));
    assert_eq!(activated.authority.owner, id(3));
    assert_eq!(
        c.read(3, Ask::Boundary),
        Seen::Boundary(Some((stop, ticket.index)), 4, resumed.root)
    );
    assert_eq!(c.read(3, Ask::Outcome(ticket)), Seen::Applied(resumed));
    assert_eq!(updated(&mut c, 3, pending, 4), durable);
    assert_eq!(c.read(3, Ask::Lookup(cancelled)), Seen::Cancelled);
    for stale in [
        Action::Write(activated, vec![ghost]),
        Action::Cancel(activated, ghost),
        Action::Control(activated, Control::Freeze(id(910))),
    ] {
        c.reject(3, stale, Fault::Rejected(Reject::Fenced));
    }
    assert_eq!(c.read(3, Ask::Lookup(ghost)), Seen::Unknown);
    for n in ALL {
        c.crash(n);
    }
    println!("T22,frozen_restart");
}
