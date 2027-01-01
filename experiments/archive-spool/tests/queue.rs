//! Multi-window archival under a hung PUT. No external data or services.
#![forbid(unsafe_code)]
mod assembly;
#[path = "../../archive-catchup/tests/support/mod.rs"]
pub mod support;

use ahadb_archive::{Fault, Get, MAX_PAYLOAD};
use ahadb_archiver::{Agent, Error, Source, Start};
use ahadb_consensus::Machine;
use ahadb_transaction::Reject;
use assembly::{
    storage::{Service, wait},
    voters::Live,
    *,
};
use std::{
    fs::{self, File},
    path::Path,
    process::{Command, Stdio},
    thread,
    time::{Duration, Instant},
};
use support::{Files, cluster::voters as members, lookup, sandbox, seed};
use tempfile::tempdir;

const STEP: &str = "AHADB_SPOOL_TEST_STEP";
const AUTHORITY: &str = "AHADB_SPOOL_TEST_TRUST";
const LOST_ACK: i32 = 71;

fn invoke(dir: &Path, trust: &str, step: &str) {
    let output = dir.join(format!("child-{step}.log"));
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "stalled_then_catch_up",
            "--test-threads=1",
            "--nocapture",
        ])
        .env_clear()
        .env(STEP, step)
        .env(AUTHORITY, trust)
        .env("TMPDIR", dir)
        .current_dir(dir)
        .stdout(File::create(&output).unwrap())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap();
    let until = Instant::now() + Duration::from_secs(90);
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if Instant::now() > until {
            let _ = child.kill();
            let _ = child.wait();
            panic!("child deadline at {step}");
        }
        thread::sleep(Duration::from_millis(10));
    };
    let log = fs::read_to_string(output).unwrap();
    let summaries = log
        .lines()
        .filter(|line| line.starts_with("test result:"))
        .collect::<Vec<_>>();
    // This child selects only stalled_then_catch_up. The unfiltered
    // parent must separately run assembly::segments::linked_windows.
    if step == "lost" {
        assert!(summaries.is_empty(), "{log}");
        assert_eq!(status.code(), Some(LOST_ACK), "{log}");
        assert!(log.contains("BEFORE_INSTALL_ACK"), "{log}");
    } else {
        assert!(
            status.success()
                && summaries.len() == 1
                && summaries[0].starts_with(
                    "test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 1 filtered out;"
                )
                && log.contains("SPOOL_OK"),
            "{status} {log}"
        );
    }
    for line in log.lines() {
        let text = line
            .strip_prefix("test stalled_then_catch_up ... ")
            .unwrap_or(line);
        println!("SPOOL_CHILD {step} {text}");
    }
}

fn reopen_remote(dir: &Path, slots: &[Pinned; COUNT]) {
    let root = dir.join("objects");
    let mut bucket = Files::new(&root);
    let mut tail: Vec<u8> = vec![];
    let mut saved = 0;
    for (i, pin) in slots.iter().enumerate() {
        let w = &pin.witness;
        let window = pin.pair.plan().window();
        let result = window
            .recover(
                &w.marker,
                w.commitment,
                &mut bucket,
                sandbox(&w.seed, w.expected, window),
            )
            .unwrap();
        // Compare the previous fully materialized terminal projection to
        // the next independent image pages, byte for byte. Never skip a page.
        let refs = result.proof.references();
        for (page, expected) in tail.chunks(MAX_PAYLOAD).enumerate() {
            let item = &refs[1 + page];
            assert_eq!(item.bytes, expected.len());
            let actual = bucket.get_exact(&item.key, item.bytes).unwrap();
            assert!(actual == expected);
            saved += item.bytes;
        }
        let suffix = 3 + 2 * i as u16;
        for (n, r) in [1, 2, suffix, suffix + 1].into_iter().zip(&w.receipts) {
            let allowed = i + 1 != COUNT || n != 2;
            assert_eq!(result.machine.matches_receipt(lookup(n), r), allowed);
            let mut forged = r.clone();
            forged.result[0] ^= 1;
            assert!(!result.machine.matches_receipt(lookup(n), &forged));
        }
        tail = result
            .machine
            .snapshot(w.seed.group(), window.tip().index)
            .unwrap();
        println!(
            "SPOOL_COLD slot={i} endpoint_bytes={} previous_image_bytes_exact={saved}",
            tail.len()
        );
    }
    assert!(saved > 0);
}

fn cold(step: &str, trust: &str) {
    let dir = std::env::current_dir().unwrap();
    let slots: [Pinned; COUNT] = std::array::from_fn(|i| read_pin(&dir, i, trust));
    let first = slots[0].pair;
    let w = &slots[0].witness;
    let backend = Service::new(
        w.seed.clone(),
        w.expected,
        dir.join("objects"),
        step != "cold",
    );
    if step == "cold" {
        assert!(!dir.join("standby").exists());
        let position = check(&dir, &slots, COUNT - 1);
        let mut agent = Agent::start(Start::Resume(&position), backend).unwrap();
        let complete = wait(&mut agent).unwrap();
        assert_eq!(agent.position(), Some(position));
        assert_eq!(complete.remote.puts, 0);
        assert_eq!(complete.proposal, None);
        agent.retire().join().unwrap();
        reopen_remote(&dir, &slots);
        println!(
            "SPOOL_OK terminal={} sources=0",
            position.pair.plan().window().tip().index
        );
        return;
    }
    let standby = Source::open(&dir.join("standby"), members()[1], BUDGET).unwrap();
    for slot in &slots {
        let w = &slot.witness;
        let p = standby
            .confirm(
                slot.pair,
                sandbox(&w.seed, w.expected, slot.pair.plan().window()),
            )
            .unwrap();
        assert_eq!(p.verified().encode(), w.marker);
        assert_eq!(p.cost().puts, 0);
    }
    let prior = revision(0, first);
    let (mut agent, range) = match step {
        "lost" => (
            Agent::start(Start::Bootstrap(&first.plan()), backend).unwrap(),
            0..1,
        ),
        "resume" => {
            assert_eq!(check(&dir, &slots, 0), prior);
            let mut agent = Agent::start(Start::Resume(&prior), backend).unwrap();
            assert_eq!(agent.position(), None);
            let replayed = wait(&mut agent).unwrap();
            assert_eq!(replayed.remote.puts, 0);
            assert_eq!(replayed.proposal, None);
            assert_eq!(agent.position(), Some(prior));
            assert_eq!(agent.try_offer(slots[2].pair, &standby), Err(Error::Order));
            (agent, 1..COUNT)
        }
        _ => panic!("invalid step"),
    };
    for i in range {
        let before = agent.position();
        let next = slots[i].pair;
        let start = Instant::now();
        agent.try_offer(next, &standby).unwrap();
        let done = wait(&mut agent).unwrap();
        let cost = done.remote;
        assert_eq!(done.local.gets, cost.gets);
        assert_eq!(cost.gets, 2 * cost.puts);
        assert_eq!(cost.requested, 2 * cost.submitted);
        assert_eq!(cost.created + cost.uncertain + cost.reused, cost.submitted);
        assert!(cost.uncertain > 0);
        println!(
            "SPOOL_REMOTE slot={i} transmitted={} created={} uncertain={} reused={} puts={} gets={} requested={} wall_ms={}",
            cost.submitted,
            cost.created,
            cost.uncertain,
            cost.reused,
            cost.puts,
            cost.gets,
            cost.requested,
            start.elapsed().as_millis()
        );
        assert_eq!(agent.position(), before);
        let ordered = install(&dir, &slots, i, &done);
        if step == "lost" {
            assert_eq!(agent.position(), None);
            println!("BEFORE_INSTALL_ACK slot=0");
            std::process::exit(LOST_ACK);
        }
        let installed = agent.acknowledge(ordered).unwrap();
        assert_eq!(installed, revision(i, next));
        assert_eq!(agent.try_offer(next, &standby), Err(Error::Order));
    }
    assert_eq!(agent.position(), Some(check(&dir, &slots, COUNT - 1)));
    agent.retire().join().unwrap();
    println!("SPOOL_OK resumed_after_lost_ack");
}

#[test]
fn stalled_then_catch_up() {
    if let Ok(step) = std::env::var(STEP) {
        cold(&step, &std::env::var(AUTHORITY).unwrap());
        return;
    }
    let primary = tempdir().unwrap();
    let isolated = tempdir().unwrap();
    let dir = isolated.path();
    let bucket = dir.join("objects");
    fs::create_dir(&bucket).unwrap();
    let seed = seed(None);
    let mut live = Live::create(primary.path(), &seed);
    live.append(&[1, 2]);
    let base = live.certify();
    live.compact(&base);
    live.append(&[3, 4]);
    let receipts = std::array::from_fn(|i| live.receipt(1 + i as u16));
    assert_ne!(receipts[2].result, receipts[3].result);
    let mut ctl = Controller {
        dir,
        seed: &seed,
        receipts,
        through: base,
        trust: String::new(),
        sources: [
            Source::create(&primary.path().join("source"), members()[0], BUDGET).unwrap(),
            Source::create(&dir.join("standby"), members()[1], BUDGET).unwrap(),
        ],
    };
    let first = ctl.retain(&mut live);
    let mut service = Service::new(seed.clone(), seed.digest(), bucket.clone(), true);
    let hook = service.pause();
    let mut agent = Agent::start(Start::Bootstrap(&first.plan()), service).unwrap();
    agent.try_offer(first, &ctl.sources[0]).unwrap();
    hook.wait();
    // A real PUT is still blocked. Complete two new windows, compact twice,
    // restart a majority, and run fresh quorum reads before unblocking it.
    let begin = Instant::now();
    live.append(&[5, 6]);
    let second = ctl.retain(&mut live);
    assert_eq!(agent.try_offer(second, &ctl.sources[1]), Err(Error::Busy));
    live.append(&[7, 8]);
    let terminal = live.receipt(8);
    live.revoke();
    let third = ctl.retain(&mut live);
    assert_eq!(agent.try_offer(third, &ctl.sources[1]), Err(Error::Busy));
    let mut live = live.lose_third(primary.path(), &seed, &ctl.through);
    assert_eq!(live.receipt(8), terminal);
    assert_eq!(live.receipt(1), ctl.receipts[0]);
    assert_eq!(live.lookup(2), Err(Reject::Denied));
    assert_eq!(agent.position(), None);
    assert!(agent.try_poll().unwrap().is_none());
    println!(
        "SPOOL_FRONT voters=3 restart=2 additional_members=4 compacted_windows=3 blocked_ms={}",
        begin.elapsed().as_millis()
    );
    hook.release();
    assert_eq!(
        wait(&mut agent).unwrap_err(),
        Error::Object(ahadb_archive::Error::Storage(Fault::Unavailable))
    );
    assert_eq!(agent.position(), None);
    agent.retire().join().unwrap();
    let trust = ctl.trust.clone();
    drop(ctl);
    drop(live);
    primary.close().unwrap();
    invoke(dir, &trust, "lost");
    let slots = std::array::from_fn(|i| read_pin(dir, i, &trust));
    assert_eq!(check(dir, &slots, 0), revision(0, first));
    assert!(!dir.join("install-1").exists());
    invoke(dir, &trust, "resume");
    assert_eq!(check(dir, &slots, COUNT - 1), revision(COUNT - 1, third));
    fs::remove_dir_all(dir.join("standby")).unwrap();
    invoke(dir, &trust, "cold");
}
