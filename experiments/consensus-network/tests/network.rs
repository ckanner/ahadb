//! Fixed three-voter, two-group integration. No mock log or in-process peer.
mod support;

use ahadb_consensus::{ELECTION_TICKS, Entry, HEARTBEAT_TICKS};
use protobuf::Message as _;
use support::{ALL, Action, Cluster, Fault, Tag, Transit, View, X, Y};

const FIRST: &[u8] = b"x01\0request-A\xffdelta\x00original-A";
const SECOND: &[u8] = b"x02\0request-B\xfedelta\x00original-B";
const THIRD: &[u8] = b"x03\0request-C\xfddelta\x00original-C";
const FOURTH: &[u8] = b"x04\0request-D\xfcdelta\x00original-D";
const FIFTH: &[u8] = b"x05\0request-E\xfbdelta\x00original-E";
const SIXTH: &[u8] = b"x06\0request-F\xfadelta\x00original-F";
const ORPHAN: &[u8] = b"x02\0uncommitted minority tail";
const OTHER: &[u8] = b"y01\0request-A\xffdifferent-result";
const UPDATE: &[u8] = b"y02\0request-B\xffdifferent-result";
const FINISH: &[u8] = b"y03\0request-C\xffdifferent-result";

fn converge(c: &mut Cluster, leader: u64, slot: usize) {
    for _ in 0..3 * HEARTBEAT_TICKS {
        c.drive(leader, slot, Action::Tick);
        c.quiet(&ALL);
    }
}

fn exact(c: &mut Cluster, slot: usize, peers: &[u64], expected: &[&[u8]]) {
    let reference = c.view(peers[0], slot);
    for &id in peers {
        let v = c.view(id, slot);
        assert_eq!(v.last_index, v.commit, "node {id} still has a tail");
        assert_eq!(v.entries, reference.entries);
        assert_eq!(v.digest, reference.digest);
        let mut actual = Vec::new();
        let mut term = 0;
        for (i, bytes) in v.entries.iter().enumerate() {
            let entry = Entry::parse_from_bytes(bytes).unwrap();
            assert_eq!(entry.index, i as u64 + 1);
            assert!(entry.term > 0 && entry.term >= term);
            term = entry.term;
            if !entry.data.is_empty() {
                actual.push(entry.data.to_vec());
            }
        }
        assert_eq!(term, v.last_term);
        assert_eq!(actual, expected, "node {id}, group {slot}");
    }
}

fn apply(c: &mut Cluster, node: u64, slot: usize, data: &[u8], peers: &[u64]) {
    let proposed = c.propose(node, slot, data);
    c.quiet(peers);
    assert_eq!(c.view(node, slot).applied, proposed);
}

// Hold a real response, without synthesizing a message or editing the body.
fn delayed_read(c: &mut Cluster, node: u64, slot: usize, peer: u64) -> (Tag, Transit) {
    let tag = c.begin_read(node, slot);
    let request = c.take(slot, node, peer);
    assert_eq!(c.deliver(&request), None);
    let response = c.take(slot, peer, node);
    c.quiet(&[]);
    c.reject(node, slot, Action::Read, Fault::Busy);
    (tag, response)
}

fn bootstrap(c: &mut Cluster) -> Transit {
    for node in ALL {
        for slot in [X, Y] {
            c.reject(node, slot, Action::Read, Fault::Unavailable);
        }
    }
    c.elect(X, 1, &ALL);
    c.elect(Y, 2, &ALL);
    let pos = c.propose(1, X, FIRST);
    let first = c.take(X, 1, 2);
    c.wrong_route(&first, Y, 1);
    c.wrong_route(&first, X, 3);
    assert_eq!(c.deliver(&first), None);
    assert_eq!(c.deliver(&first), None);
    c.quiet(&ALL);
    assert_eq!(c.view(1, X).applied, pos);
    apply(c, 2, Y, OTHER, &ALL);
    exact(c, X, &ALL, &[FIRST]);
    exact(c, Y, &ALL, &[OTHER]);

    let (first_tag, old) = delayed_read(c, 1, X, 2);
    assert_eq!(c.deliver(&old), Some((first_tag, pos)));
    assert_eq!(c.deliver(&old), None);
    c.quiet(&ALL);
    let fresh = c.begin_read(1, X);
    assert_ne!(fresh, first_tag);
    assert_eq!(c.deliver(&old), None);
    c.reject(1, X, Action::Read, Fault::Busy);
    assert_eq!(c.drain(&ALL), [(1, X, fresh, pos)]);
    println!(
        "bootstrap: two groups, wrong route, duplicate append and stale read response checked"
    );
    old
}

fn tick_alone(c: &mut Cluster, node: u64, slot: usize) {
    // Let the previous leader lease expire. No traffic from this node can
    // gather votes, even when the randomized timeout starts a pre-vote.
    for _ in 0..2 * ELECTION_TICKS + 1 {
        c.drive(node, slot, Action::Tick);
        c.quiet(&[]);
    }
    assert!(!c.view(node, slot).ready);
}

fn partition(c: &mut Cluster, stale: Transit) {
    let majority = [2, 3];
    let before = c.view(1, X);
    let admitted = c.propose(1, X, ORPHAN);
    let orphan_append = c.take(X, 1, 2);
    c.quiet(&[]);
    let pending = c.begin_read(1, X);
    c.quiet(&[]);
    assert_eq!(c.deliver(&stale), None);
    c.quiet(&[]);
    c.reject(1, X, Action::Read, Fault::Busy);
    assert_eq!(c.view(1, X).entries, before.entries);

    // A different group can still make progress on the connected pair.
    apply(c, 2, Y, UPDATE, &majority);
    c.confirmed_read(2, Y, &majority);
    exact(c, Y, &majority, &[OTHER, UPDATE]);
    exact(c, Y, &[1], &[OTHER]);

    // Do not advance the isolated leader's local clock yet. It can still
    // look ready after the connected majority has changed term and written.
    tick_alone(c, 3, X);
    c.elect(X, 2, &majority);
    assert!(c.view(2, X).term > pending.term);
    apply(c, 2, X, SECOND, &majority);
    c.confirmed_read(2, X, &majority);
    exact(c, X, &majority, &[FIRST, SECOND]);
    assert_eq!(c.view(1, X).entries, before.entries);

    let stale_ready = c.view(1, X);
    assert!(stale_ready.ready && stale_ready.leader);
    assert_eq!(stale_ready.last_index, admitted);
    assert_eq!(c.deliver(&stale), None);
    c.quiet(&[]);
    c.reject(1, X, Action::Read, Fault::Busy);
    let second_admission = c.propose(1, X, b"old ready after new term");
    c.quiet(&[]);
    tick_alone(c, 1, X);
    let minority = c.view(1, X);
    assert!(!minority.leader);
    assert_eq!(minority.last_index, second_admission);
    assert_eq!(minority.commit, before.commit);
    assert_eq!(minority.entries, before.entries);
    c.reject(1, X, Action::Read, Fault::Unavailable);
    c.reject(1, X, Action::Propose(ORPHAN.to_vec()), Fault::Unavailable);

    // Heal with delayed traffic from the old term. Its abandoned proposal
    // must not be applied, even after all three volumes are restarted.
    assert_eq!(c.deliver(&orphan_append), None);
    c.quiet(&ALL);
    converge(c, 2, X);
    converge(c, 2, Y);
    exact(c, X, &ALL, &[FIRST, SECOND]);
    exact(c, Y, &ALL, &[OTHER, UPDATE]);
    assert!(!c.view(1, X).ready);
    println!("partition: old leader admitted but never decided, quorum replaced its tail");
}

fn pause_and_reorder(c: &mut Cluster) {
    let before = c.view(3, X);
    c.pause(3);
    c.propose(2, X, THIRD);
    let a = c.take(X, 2, 3);
    c.quiet(&[1, 2]);
    c.propose(2, X, FOURTH);
    let b = c.take(X, 2, 3);
    c.quiet(&[1, 2]);
    exact(c, X, &[1, 2], &[FIRST, SECOND, THIRD, FOURTH]);
    c.resume(3);
    assert_eq!(c.view(3, X), before);
    for packet in [&b, &a, &b] {
        assert_eq!(c.deliver(packet), None);
    }
    c.quiet(&ALL);
    converge(c, 2, X);
    exact(c, X, &ALL, &[FIRST, SECOND, THIRD, FOURTH]);
    println!("pause: SIGSTOP and SIGCONT, out-of-order and replayed traffic converged");
}

fn recovered(c: &mut Cluster, node: u64, slot: usize, mut prior: View) {
    prior.leader = false;
    prior.ready = false;
    assert_eq!(c.view(node, slot), prior);
    c.reject(node, slot, Action::Read, Fault::Unavailable);
}

fn crash_leader(c: &mut Cluster) {
    let pair = [1, 3];
    let (_, old_reply) = delayed_read(c, 2, X, 1);
    let old_x = c.view(2, X);
    let old_y = c.view(2, Y);
    c.crash(2);
    tick_alone(c, 1, X);
    c.elect(X, 3, &pair);
    tick_alone(c, 3, Y);
    c.elect(Y, 1, &pair);
    apply(c, 3, X, FIFTH, &pair);
    apply(c, 1, Y, FINISH, &pair);
    exact(c, X, &pair, &[FIRST, SECOND, THIRD, FOURTH, FIFTH]);
    exact(c, Y, &pair, &[OTHER, UPDATE, FINISH]);

    c.missing_disk(2);
    c.reopen(2);
    recovered(c, 2, X, old_x);
    recovered(c, 2, Y, old_y);
    assert_eq!(c.deliver(&old_reply), None);
    c.quiet(&ALL);
    converge(c, 3, X);
    converge(c, 1, Y);
    exact(c, X, &ALL, &[FIRST, SECOND, THIRD, FOURTH, FIFTH]);
    exact(c, Y, &ALL, &[OTHER, UPDATE, FINISH]);
    println!(
        "leader crash: SIGKILL, two new leaders, missing disk rejected, original volume caught up"
    );
}

fn durable_follower_response(c: &mut Cluster) {
    let index = c.propose(3, X, SIXTH);
    let append = c.take(X, 3, 1);
    assert_eq!(c.deliver(&append), None);
    let response = c.take(X, 1, 3);
    let tail = c.view(1, X);
    assert_eq!(tail.last_index, index);
    assert!(tail.commit < index);
    assert!(c.view(3, X).applied < index);

    // Kill the follower after its response left the process, before the
    // leader sees it. Its new machine must not apply the uncommitted tail.
    c.crash(1);
    c.reopen(1);
    recovered(c, 1, X, tail);
    assert_eq!(c.deliver(&response), None);
    assert_eq!(c.view(3, X).applied, index);
    assert_eq!(c.deliver(&response), None);
    c.quiet(&ALL);
    println!("durable follower: reply survived SIGKILL, tail applied only after commit");
}

fn cold_restart(c: &mut Cluster) {
    let (old, stale_reply) = delayed_read(c, 3, X, 1);
    let before = ALL.map(|node| [c.view(node, X), c.view(node, Y)]);
    for node in ALL {
        c.crash(node);
    }
    for (node, [x, y]) in ALL.into_iter().zip(before) {
        c.reopen(node);
        recovered(c, node, X, x);
        recovered(c, node, Y, y);
    }
    c.elect(X, 3, &ALL);
    c.elect(Y, 2, &ALL);
    let fresh = c.begin_read(3, X);
    assert_ne!(fresh.boot, old.boot);
    assert_eq!(fresh.sequence, old.sequence);
    assert!(fresh.term > old.term);
    assert_eq!(c.deliver(&stale_reply), None);
    c.reject(3, X, Action::Read, Fault::Busy);
    let index = c.view(3, X).applied;
    assert_eq!(c.drain(&ALL), [(3, X, fresh, index)]);
    durable_follower_response(c);
    c.confirmed_read(3, X, &ALL);
    c.confirmed_read(2, Y, &ALL);
    exact(c, X, &ALL, &[FIRST, SECOND, THIRD, FOURTH, FIFTH, SIXTH]);
    exact(c, Y, &ALL, &[OTHER, UPDATE, FINISH]);
    println!(
        "cold restart: three SIGKILLs, exact replay, stale barrier rejected, fresh write and reads"
    );
}

#[test]
fn three_process_partition_and_recovery() {
    if support::run_if_child() {
        return;
    }
    let mut c = Cluster::start();
    let old = bootstrap(&mut c);
    partition(&mut c, old);
    pause_and_reorder(&mut c);
    crash_leader(&mut c);
    cold_restart(&mut c);
}
