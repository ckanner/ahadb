//! A single 96-member window. Times are observations, never an admission rule.
#![forbid(unsafe_code)]
#[path = "../../archive-catchup/tests/support/mod.rs"]
pub mod support;

use ahadb_archiver::{Budget, Plan, Source};
use ahadb_consensus::Certificate;
use ahadb_transaction::{Answer, Claim, Key, Limits, Lookup, Seed, Write};
use std::{collections::BTreeMap, time::Instant};
use support::{
    authority,
    cluster::{GroupTest, voters},
    id, sandbox, stream,
};
use tempfile::tempdir;

fn claim(i: u16) -> Write {
    Claim {
        task: i,
        expected: 0,
        operation: id(5000 + u128::from(i)),
    }
    .bind(Key {
        subject: id(90),
        epoch: 1,
        request: id(7000 + u128::from(i)),
    })
}

fn measure(batch: usize) {
    let dir = tempdir().unwrap();
    let limits = Limits {
        max_members: 16.try_into().unwrap(),
        max_entries: 512.try_into().unwrap(),
        max_cancellations: 4.try_into().unwrap(),
        max_batch_bytes: 128 * 1024,
        max_retained_bytes: 4 * 1024 * 1024,
    };
    let s = Seed::new(authority(), BTreeMap::from([(id(90), 1)]), limits, 128).unwrap();
    let expected = s.digest();
    let mut live = GroupTest::fresh(dir.path(), &s);
    let base = live.certify();
    let a = Certificate::new(voters(), &base[..2]).unwrap();
    live.compact(&base);
    let mut previous = live.head();
    let inputs: Vec<_> = (1..=96).map(claim).collect();
    for group in inputs.chunks_exact(batch) {
        let result = live.leader().write(previous, group).unwrap();
        live.decide(result);
        let current = live.head();
        assert_eq!(current.cut, previous.cut + 1);
        previous = current;
    }
    let k = claim(96).request;
    let q = Lookup {
        scope: authority().scope,
        subject: k.key.subject,
        request: k,
    };
    let Ok(Answer::Committed(receipt)) = live.lookup(q) else {
        panic!("missing terminal receipt")
    };
    let tip = live.certify();
    let b = Certificate::new(voters(), &tip[..2]).unwrap();
    let plan = Plan::new(stream(&s), voters(), &a, &b).unwrap();
    let capture = Instant::now();
    let (image, entries) = live.export(&a, &b);
    let export = capture.elapsed();
    assert_eq!(entries.len(), 96 / batch);
    let mut holder = Source::create(
        &dir.path().join("holder"),
        voters()[0],
        Budget {
            files: 64,
            bytes: 48 * 1024 * 1024,
        },
    )
    .unwrap();
    let start = Instant::now();
    let retained = holder
        .retain(plan, &image, &entries, sandbox(&s, expected, plan.window()))
        .unwrap();
    let stage = start.elapsed();
    let files = holder.occupancy();
    let fresh = Instant::now();
    let path = dir.path().join("holder");
    let mut pages = support::Files::new(&path);
    let verified = plan
        .window()
        .recover(
            &retained.verified().encode(),
            retained.verified().commitment(),
            &mut pages,
            sandbox(&s, expected, plan.window()),
        )
        .unwrap();
    let restore = fresh.elapsed();
    assert!(verified.machine.matches_receipt(q, &receipt));
    assert_eq!(files.bytes, retained.cost().created);
    println!(
        "SPOOL_WINDOW profile={} members=96 batch={batch} entries={} baseline={} submitted={} created={} files={} three_voter_capture_ms={} stage_single_voter_ms={} isolated_replay_ms={}",
        if cfg!(debug_assertions) {
            "debug"
        } else {
            "optimized"
        },
        entries.len(),
        image.len(),
        retained.cost().submitted,
        files.bytes,
        files.files,
        export.as_millis(),
        stage.as_millis(),
        restore.as_millis()
    );
}

#[test]
fn window_cost() {
    measure(8);
    measure(1);
}
