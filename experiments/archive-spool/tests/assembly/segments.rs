//! Compare full-image costs with real linked segments at signed checkpoints.
//! One foreground database. Only this fixture owns the synthetic controller.
use super::*;
use crate::support::{Files, authority, id};
use ahadb_archive::MAX_PAYLOAD;
use ahadb_archiver::{Agent, MAX_WINDOWS, Start, recover_chain};
use ahadb_transaction::{Claim, Key, Limits, Lookup, Write};
use std::{collections::BTreeMap, time::Duration};
use storage::{Service, wait};
use tempfile::tempdir;

fn update(i: usize) -> Write {
    Claim {
        task: (i % 128 + 1) as u16,
        expected: (i / 128) as u32,
        operation: id(70_000 + i as u128),
    }
    .bind(Key {
        subject: id(90),
        epoch: 1,
        request: id(20_000 + i as u128),
    })
}

fn installation() -> Seed {
    Seed::new(
        authority(),
        BTreeMap::from([(id(90), 1)]),
        Limits {
            max_members: 16.try_into().unwrap(),
            max_entries: 70_000.try_into().unwrap(),
            max_cancellations: 1024.try_into().unwrap(),
            max_batch_bytes: 128 * 1024,
            max_retained_bytes: 5 * 1024 * 1024,
        },
        128,
    )
    .unwrap()
}

#[test]
fn linked_windows() {
    let (slots, number) = match std::env::var("AHADB_SYNTHETIC_SEGMENT").as_deref() {
        Err(std::env::VarError::NotPresent) => (4, 3),
        Ok("112x16") => (112, MAX_WINDOWS),
        _ => panic!("unknown segment profile"),
    };
    let start = Instant::now();
    let front = tempdir().unwrap();
    let dir = tempdir().unwrap();
    let bucket = dir.path().join("objects");
    fs::create_dir(&bucket).unwrap();
    let seed = installation();
    let expected = seed.digest();
    let fresh = |plan: Plan| sandbox(&seed, expected, plan.window());
    let mut live = Live::create(front.path(), &seed);
    let mut base = live.certify();
    let mut head = live.head();
    live.compact(&base);
    let left = Source::create(&front.path().join("first"), voters()[0], BUDGET).unwrap();
    let right = Source::create(&dir.path().join("other"), voters()[1], BUDGET).unwrap();
    let mut sources = [left, right];
    let mut replies = vec![];
    let mut retained = vec![];
    let mut full = 0_u64;
    let mut sent = 0_u64;
    let mut local_gets = 0_u64;
    let mut local_bytes = 0_u64;
    let mut max_stage = Duration::ZERO;
    for slot in 0..number {
        assert!(
            start.elapsed() < Duration::from_secs(1800),
            "foreground timeout"
        );
        let foreground = Instant::now();
        for _ in 0..slots {
            let input = update(replies.len());
            let (next, r) = live.cas(head, input);
            let lookup = Lookup {
                scope: head.authority.scope,
                subject: input.request.key.subject,
                request: input.request,
            };
            replies.push((lookup, r));
            head = next;
        }
        let sql = foreground.elapsed();
        let capture = Instant::now();
        let tip = live.certify();
        let a = Certificate::new(voters(), &base[..2]).unwrap();
        let b = Certificate::new(voters(), &tip[..2]).unwrap();
        assert_eq!(a.index(), (1 + slots * slot) as u64);
        assert_eq!(b.index(), a.index() + slots as u64);
        let standalone = Plan::new(stream(&seed), voters(), &a, &b).unwrap();
        let plan = match retained.last().copied() {
            None => standalone,
            Some(previous) => standalone.after(previous).unwrap(),
        };
        assert_eq!(usize::from(plan.depth()), slot);
        let (image, tail) = live.copy(0, &a, &b);
        let (other, copy) = live.copy(1, &a, &b);
        assert_eq!(&image[..8], b"AHATXS02");
        assert!(image == other && tail == copy);
        let captured = capture.elapsed();
        let begin = Instant::now();
        let [l, r] = &mut sources;
        let (x, y) = thread::scope(|pool| {
            let x = pool.spawn(|| l.retain(plan, &image, &tail, fresh(plan)).unwrap());
            let y = pool.spawn(|| r.retain(plan, &other, &copy, fresh(plan)).unwrap());
            (x.join().unwrap(), y.join().unwrap())
        });
        let staged = begin.elapsed();
        max_stage = max_stage.max(staged);
        assert_eq!(x.cost(), y.cost());
        assert_eq!(l.occupancy(), r.occupancy());
        let pair = Pair::from_holders(
            Holder::authenticated(voters()[0], plan, &x.attest()).unwrap(),
            Holder::authenticated(voters()[1], plan, &y.attest()).unwrap(),
        )
        .unwrap();
        let path = dir.path().join(format!("segment-{slot}"));
        persist(&path, &pair.encode());
        retained.push(Pair::decode(plan, &fs::read(path).unwrap(), pair.digest()).unwrap());
        let compact = Instant::now();
        live.compact(&tip);
        let rolled = compact.elapsed();
        base = tip;
        let c = x.cost();
        sent += c.submitted;
        // v1 adds every physical page and its descriptor. A linked
        // manifest adds 32 bytes of predecessor identity and one depth byte.
        let saved = if slot == 0 {
            0
        } else {
            image.len() + 36 * image.len().div_ceil(MAX_PAYLOAD) - 33
        };
        full += c.submitted + saved as u64;
        local_gets += u64::from(c.gets);
        local_bytes += c.requested;
        println!(
            "SEGMENT_PIN slot={slot} slots={slots} image={} submitted={} created={} avoided={saved} put={} get={} requested={} used={} front_ms={} capture_ms={} dual_stage_ms={} compact_ms={}",
            image.len(),
            c.submitted,
            c.created,
            c.puts,
            c.gets,
            c.requested,
            l.occupancy().bytes,
            sql.as_millis(),
            captured.as_millis(),
            staged.as_millis(),
            rolled.as_millis()
        );
    }
    assert_eq!(replies.len(), slots * number);
    assert_eq!(head.cut, replies.len() as u64);
    assert!(full > sent);
    let used = sources[0].occupancy();
    assert!(used.bytes <= sent);
    drop(sources);
    drop(live);
    front.close().unwrap();
    let begin = Instant::now();
    let mut standby = Source::open(&dir.path().join("other"), voters()[1], BUDGET).unwrap();
    assert_eq!(standby.occupancy(), used);
    let verified = standby.resume(&retained, |plan| Ok(fresh(plan))).unwrap();
    assert_eq!(
        verified.verified().window(),
        retained.last().unwrap().plan().window()
    );
    let local_resume = begin.elapsed();
    let service = Service::new(seed.clone(), expected, bucket.clone(), true);
    let mut worker = Agent::start(Start::Bootstrap(&retained[0].plan()), service).unwrap();
    let catch = Instant::now();
    let mut remote_gets = 0_u64;
    let mut remote_bytes = 0_u64;
    let mut remote_puts = 0_u64;
    let mut sent_again = 0_u64;
    for (index, pair) in retained.iter().copied().enumerate() {
        let begin = Instant::now();
        let previous = worker.position();
        worker.try_offer(pair, &standby).unwrap();
        let done = wait(&mut worker).unwrap();
        assert_eq!(done.pair, pair);
        let next = revision(index, pair);
        let (record, bytes) = ordered(previous, next);
        assert_eq!(worker.position(), previous);
        assert_eq!(done.proposal, Some(record.decision));
        persist(&dir.path().join(format!("publish-{index}")), &bytes);
        assert_eq!(worker.acknowledge(record), Ok(next));
        let c = done.remote;
        assert_eq!(done.local.gets, c.gets);
        remote_gets += u64::from(c.gets);
        remote_puts += u64::from(c.puts);
        remote_bytes += c.requested;
        sent_again += c.submitted;
        println!(
            "SEGMENT_UPLOAD slot={index} bytes={} put={} get={} requested={} ms={}",
            c.submitted,
            c.puts,
            c.gets,
            c.requested,
            begin.elapsed().as_millis()
        );
    }
    assert_eq!(
        (remote_gets, remote_bytes, sent_again),
        (local_gets, local_bytes, sent)
    );
    let position = worker.position().unwrap();
    worker.retire().join().unwrap();
    let copied = catch.elapsed();
    drop(standby);
    fs::remove_dir_all(dir.path().join("other")).unwrap();
    let reopen = Instant::now();
    let mut read_only = Agent::start(
        Start::Chain(&position, &retained),
        Service::new(seed.clone(), expected, bucket.clone(), false),
    )
    .unwrap();
    let audited = wait(&mut read_only).unwrap();
    assert_eq!(read_only.position(), Some(position));
    assert_eq!(audited.remote.puts, 0);
    assert_eq!(audited.remote.requested, sent);
    assert_eq!(audited.proposal, None);
    read_only.retire().join().unwrap();
    let resumed = reopen.elapsed();
    let cold = Instant::now();
    let mut objects = Files::new(&bucket);
    let result = recover_chain(&retained, &mut objects, |plan| Ok(fresh(plan))).unwrap();
    let elapsed = cold.elapsed();
    assert_eq!(result.proof, audited.proof);
    assert_eq!(result.state[..8], *b"AHATXS02");
    assert_eq!(
        image_digest(&result.state),
        position.pair.plan().window().tip().state
    );
    assert_eq!(objects.calls as u64, remote_puts);
    for (q, r) in &replies {
        assert!(result.machine.matches_receipt(*q, r));
    }
    println!(
        "SEGMENT_OK profile={} windows={number} slots={slots} receipts={} end={} stored={} whole={} submitted={sent} avoided={} put={remote_puts} get={remote_gets} requested={remote_bytes} cold_gets={} peak_dual_ms={} standby_ms={} catchup_ms={} reopen_ms={} cold_ms={} wall_ms={}",
        if cfg!(debug_assertions) {
            "debug"
        } else {
            "optimized"
        },
        replies.len(),
        position.pair.plan().window().tip().index,
        used.bytes,
        full,
        full - sent,
        objects.calls,
        max_stage.as_millis(),
        local_resume.as_millis(),
        copied.as_millis(),
        resumed.as_millis(),
        elapsed.as_millis(),
        start.elapsed().as_millis()
    );
}
