//! Single-machine T14 diagnostic. Timings include private file materialization
//! and real Turso execution. No Raft, transport, remote storage or client ACK.
use ahadb_owner::{Candidate, Claim, Error, Owner, Reply, Row};
use nix::sys::{
    resource::{UsageWho, getrusage},
    time::TimeValLike,
};
use std::{
    env,
    io::{Read, Write},
    process::{Command, Stdio},
    thread,
    time::{Duration, Instant},
};

const CUTS: usize = 32;
const TASKS: u16 = 16;
const PHASES: [&str; 3] = ["prepare", "apply", "recover"];

#[derive(Clone, Copy)]
struct Sample {
    elapsed_ns: u128,
    user_us: i64,
    system_us: i64,
    max_rss_bytes: u64,
    out_blocks: i64,
    copy_bytes: usize,
}

fn measure<T>(f: impl FnOnce() -> T) -> (T, Sample) {
    let before = getrusage(UsageWho::RUSAGE_SELF).unwrap();
    let start = Instant::now();
    let output = f();
    let elapsed_ns = start.elapsed().as_nanos();
    let after = getrusage(UsageWho::RUSAGE_SELF).unwrap();
    let rss_scale = if cfg!(target_vendor = "apple") {
        1
    } else {
        1024
    };
    let sample = Sample {
        elapsed_ns,
        user_us: (after.user_time() - before.user_time()).num_microseconds(),
        system_us: (after.system_time() - before.system_time()).num_microseconds(),
        max_rss_bytes: u64::try_from(after.max_rss()).unwrap() * rss_scale,
        out_blocks: after.block_writes() - before.block_writes(),
        copy_bytes: 0,
    };
    (output, sample)
}

fn percentiles(samples: &[Sample]) -> (u128, u128) {
    let mut ns: Vec<_> = samples.iter().map(|s| s.elapsed_ns).collect();
    ns.sort_unstable();
    let rank = |p: usize| ns[(ns.len() * p).div_ceil(100) - 1];
    (rank(50), rank(99))
}

fn claims(width: usize, changed: bool, cut: usize) -> Vec<Claim> {
    (1..=width)
        .rev()
        .map(|i| Claim {
            token: ((cut as u128) << 64 | i as u128).try_into().unwrap(),
            task: i as u16,
            expected: if changed { cut as u32 - 1 } else { u32::MAX },
        })
        .collect()
}

// Construct expected payloads independently of Reply::bytes. For a hit,
// check the SQL-generated stamp against both adopted and replayed task rows.
// A miss has no data row, so its original nonce must be bound by the head.
fn witness(group: &Candidate, requests: &[Claim], changed: bool, rows: &mut [Row]) -> Vec<Vec<u8>> {
    assert_eq!(group.members.len(), requests.len());
    group
        .members
        .iter()
        .zip(requests)
        .map(|(m, claim)| {
            assert_eq!(m.claim, *claim);
            assert_eq!(m.delta.is_empty(), !changed);
            let row = &mut rows[usize::from(claim.task - 1)];
            let mut bytes = vec![u8::from(changed)];
            match m.reply {
                Reply::Updated(returned) => {
                    assert!(changed);
                    assert_eq!(row.version, claim.expected);
                    row.version += 1;
                    row.stamp = returned.stamp;
                    assert_eq!(*row, returned);
                    bytes.extend(row.task.to_be_bytes());
                    bytes.extend(row.version.to_be_bytes());
                    bytes.extend(row.stamp.to_be_bytes());
                }
                Reply::Miss(nonce) => {
                    assert!(!changed);
                    assert_ne!(row.version, claim.expected);
                    bytes.extend(nonce.to_be_bytes());
                }
            }
            assert_eq!(bytes, m.reply.bytes());
            bytes
        })
        .collect()
}

fn run(width: usize, changed: bool) {
    let mode = if changed { "update" } else { "zero" };
    let mut owner = Owner::bootstrap([19; 32], TASKS).unwrap();
    let seed = owner.baseline().clone();
    let image = seed.image.len();
    let mut approved = seed.head().unwrap();
    let mut projection: Vec<Row> = (1..=TASKS)
        .map(|task| Row {
            task,
            version: 0,
            stamp: 0,
        })
        .collect();
    let mut groups = Vec::<Candidate>::new();
    let mut raw_replies = Vec::new();
    let mut samples: [Vec<Sample>; 3] = std::array::from_fn(|_| Vec::new());
    let mut tail = 0;
    let mut rebuild = image; // initial image validation on every full recovery
    println!();
    for cut in 1..=CUTS {
        let requests = claims(width, changed, cut);
        let (group, mut prepare) = measure(|| owner.prepare(&requests).unwrap());
        assert_eq!(group.base, approved);
        assert_eq!(owner.head().unwrap(), approved);
        assert_eq!(owner.rows().unwrap(), projection);
        let original = witness(&group, &requests, changed, &mut projection);
        let before = tail;
        let mut prefix_copies = 0;
        for m in &group.members {
            assert_eq!(m.offset, tail as u64);
            tail += m.delta.len();
            if !m.delta.is_empty() {
                prefix_copies += image + tail;
            }
        }
        // Explicit image and log copies made by Engine::restore. Excludes
        // internal database writes, fs metadata and any physical writeback.
        prepare.copy_bytes = image + before + image + tail;
        rebuild += prefix_copies;
        let expected = group.commitment().unwrap();
        assert_eq!(expected.cut, cut as u64);
        let ((), mut apply) = measure(|| owner.apply(&group, expected).unwrap());
        // An exact local pending candidate adopts the verified materialization.
        // External recovery still reopens each non-empty prefix.
        apply.copy_bytes = 0;
        assert_eq!(owner.head().unwrap(), expected);
        assert_eq!(owner.rows().unwrap(), projection);
        raw_replies.push(original);
        groups.push(group);
        let image_copy = seed.clone();
        let (fresh, mut recover) =
            measure(|| Owner::recover(image_copy, &groups, expected).unwrap());
        recover.copy_bytes = rebuild;
        assert_eq!(fresh.head().unwrap(), expected);
        assert_eq!(fresh.rows().unwrap(), projection);
        for (index, (prior, saved)) in groups.iter().zip(&raw_replies).enumerate() {
            let requests = claims(width, changed, index + 1);
            assert_eq!(prior.members.len(), width);
            assert_eq!(saved.len(), width);
            for ((member, bytes), request) in prior.members.iter().zip(saved).zip(requests) {
                assert_eq!(member.claim, request);
                assert_eq!(member.reply.bytes(), *bytes);
            }
        }
        approved = expected;
        for (i, s) in [prepare, apply, recover].into_iter().enumerate() {
            samples[i].push(s);
            println!(
                "SAMPLE,{width},{mode},{cut},{},{},{},{},{},{},{},{},{},{image}",
                PHASES[i],
                s.elapsed_ns,
                s.user_us,
                s.system_us,
                s.max_rss_bytes,
                s.out_blocks,
                s.copy_bytes,
                tail - before,
                tail
            );
        }
    }
    // Missing prefixes and tampered original replies must fail, even if every
    // submitted SQL statement produced zero frames. Never time these controls.
    assert!(matches!(
        Owner::recover(seed.clone(), &groups[..CUTS - 1], approved),
        Err(Error::Inconsistent)
    ));
    match &mut groups[0].members[0].reply {
        Reply::Updated(row) => row.stamp ^= 1,
        Reply::Miss(nonce) => *nonce ^= 1,
    }
    assert!(matches!(
        Owner::recover(seed, &groups, approved),
        Err(Error::Inconsistent)
    ));
    for (phase, s) in PHASES.into_iter().zip(samples) {
        assert_eq!(s.len(), CUTS);
        let (p50, p99) = percentiles(&s);
        let cpu: i64 = s.iter().map(|x| x.user_us + x.system_us).sum();
        let peak = s.iter().map(|x| x.max_rss_bytes).max().unwrap();
        let blocks: i64 = s.iter().map(|x| x.out_blocks).sum();
        let copies: usize = s.iter().map(|x| x.copy_bytes).sum();
        println!(
            "SUMMARY,{width},{mode},{phase},{CUTS},{p50},{p99},{cpu},{peak},{blocks},{copies},{tail}"
        );
    }
    println!("VERIFIED,{width},{mode},{CUTS},{}", width * CUTS);
}

fn separate_case(width: usize, changed: bool) {
    // Use a separate process per workload. RSS is its lifetime high water,
    // never a per-operation allocation delta. Drain stdout during execution.
    let mut child = Command::new(env::current_exe().unwrap())
        .args([
            "--exact",
            "measure_owner_cost",
            "--nocapture",
            "--test-threads=1",
        ])
        .env("AHADB_COST_CHILD", format!("{width}:{changed}"))
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut pipe = child.stdout.take().unwrap();
    let reader = thread::spawn(move || {
        let mut output = String::new();
        pipe.read_to_string(&mut output).unwrap();
        output
    });
    let deadline = Instant::now() + Duration::from_secs(1200);
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("case timeout width={width}, changed={changed}");
        }
        thread::sleep(Duration::from_millis(25));
    };
    let output = reader.join().unwrap();
    let mode = if changed { "update" } else { "zero" };
    assert!(
        status.success(),
        "child {width}/{mode} exited {status}\n{output}"
    );
    let lines: Vec<_> = output
        .lines()
        .filter(|l| {
            l.starts_with("SAMPLE,") || l.starts_with("SUMMARY,") || l.starts_with("VERIFIED,")
        })
        .collect();
    assert_eq!(lines.len(), CUTS * 3 + 4);
    assert_eq!(
        lines.last().unwrap().to_string(),
        format!("VERIFIED,{width},{mode},{CUTS},{}", width * CUTS)
    );
    println!("{}", lines.join("\n"));
    std::io::stdout().flush().unwrap();
}

#[test]
fn measure_owner_cost() {
    if let Ok(case) = env::var("AHADB_COST_CHILD") {
        let (width, changed) = case.split_once(':').unwrap();
        return run(width.parse().unwrap(), changed.parse().unwrap());
    }
    println!(
        "\nOWNER_COST,version=2,cuts={CUTS},tasks={TASKS},debug_assertions={}",
        cfg!(debug_assertions)
    );
    let widths = [1, 4, 16];
    for width in widths {
        for changed in [true, false] {
            separate_case(width, changed);
        }
    }
    let cases = widths.len() * 2;
    let members = widths.iter().sum::<usize>() * CUTS * 2;
    println!("COMPLETE,{cases},{},{members}", cases * CUTS);
}
