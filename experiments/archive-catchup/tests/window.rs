//! Real Raft Engine, fixed-voter Raft, Turso and immutable local files.
//! Cold verification is executed in a second process after losing all voters.
#![forbid(unsafe_code)]

mod support;
use ahadb_archive::{Error as Storage, Fault};
use ahadb_catchup::{Error, Window};
use ahadb_checkpoint::image_digest;
use ahadb_consensus::{Certificate, Machine};
use ahadb_transaction::{Answer, Control, Query, Reject};
use std::{
    fs::{self, File},
    path::Path,
    process::{Command, Stdio},
    time::{Duration, Instant},
};
use support::{
    cluster::{GroupTest, voters},
    witness::Witness,
    *,
};
use tempfile::tempdir;

const TRUST: &str = "AHADB_SYNTHETIC_CAPTURE_SHA256";

fn cold(expected: &str) {
    let witness = Witness::from_supervisor(&fs::read("authority").unwrap(), expected);
    let first = Certificate::new(voters(), &witness.first[..2]).unwrap();
    let last = Certificate::new(voters(), &witness.last[1..]).unwrap();
    let window = Window::new(stream(&witness.seed), voters(), &first, &last).unwrap();
    let mut objects = Files::new(Path::new("objects"));
    let fresh = || sandbox(&witness.seed, witness.expected, window);
    let open = |r: &mut Files<'_>| window.recover(&witness.marker, witness.commitment, r, fresh());
    assert!(
        window
            .recover(&witness.marker, [0; 32], &mut objects, fresh())
            .is_err()
    );
    assert_eq!(objects.calls, 0);
    let recovered = open(&mut objects).unwrap();
    let full = recovered
        .machine
        .snapshot(witness.seed.group(), last.index())
        .unwrap();
    assert_eq!(image_digest(&full), last.anchor().state);
    assert_eq!(recovered.proof.commitment(), witness.commitment);
    for (i, reply) in (1..=4).zip(&witness.receipts) {
        let query = lookup(i);
        assert_eq!(recovered.machine.matches_receipt(query, reply), i != 2);
        let mut forged = reply.clone();
        forged.result[0] ^= 1;
        assert!(!recovered.machine.matches_receipt(query, &forged));
    }
    // A corrupt or missing page cannot be replaced by a cached sandbox.
    let key = &recovered.proof.references().last().unwrap().key;
    let page = objects.path(key);
    let original = fs::read(&page).unwrap();
    let mut bad = original.clone();
    bad[0] ^= 1;
    fs::write(&page, bad).unwrap();
    assert!(matches!(
        open(&mut objects),
        Err(Error::Archive(Storage::Corrupt))
    ));
    let lost = page.with_extension("absent");
    fs::rename(&page, &lost).unwrap();
    assert!(matches!(
        open(&mut objects),
        Err(Error::Archive(Storage::Storage(Fault::Missing)))
    ));
    fs::write(&page, &original).unwrap();
    assert_eq!(open(&mut objects).unwrap().proof, recovered.proof);
    println!(
        "ARCHIVE_CHILD first={} last={} matched=3 revoked=1 corrupt=closed missing=closed replay=verified",
        first.index(),
        last.index()
    );
}

fn restart(dir: &Path, expected: &str) {
    let log = dir.join("child.log");
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "certified_recovery",
            "--test-threads=1",
            "--show-output",
        ])
        .current_dir(dir)
        .env_clear()
        .env(TRUST, expected)
        .env("TMPDIR", dir)
        .stdout(File::create(&log).unwrap())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(90);
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if Instant::now() > deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("isolated replay timeout");
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    let log = fs::read_to_string(log).unwrap();
    let summaries = log
        .lines()
        .filter(|line| line.starts_with("test result:"))
        .collect::<Vec<_>>();
    let children = log
        .lines()
        .filter(|line| line.starts_with("ARCHIVE_CHILD "))
        .collect::<Vec<_>>();
    assert!(
        status.success()
            && summaries.len() == 1
            && summaries[0].starts_with(
                "test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out;"
            )
            && children.len() == 1
            && children[0].ends_with("replay=verified"),
        "child failed {status} {log}"
    );
    println!("{}", children[0]);
}

#[test]
fn certified_recovery() {
    if let Ok(expected) = std::env::var(TRUST) {
        cold(&expected);
        return;
    }
    let primary = tempdir().unwrap();
    let sandbox_dir = tempdir().unwrap();
    let bucket = sandbox_dir.path().join("objects");
    fs::create_dir(&bucket).unwrap();
    let mut reader = Files::new(&bucket);
    let mut writer = Files::new(&bucket);

    let s = seed(None);
    let expected = s.digest();
    let mut live = GroupTest::fresh(primary.path(), &s);
    let before = live.head();
    let first = live
        .leader()
        .write_events(before, &[event(1), event(2)])
        .unwrap();
    live.decide(first);
    let cut = live.head();
    assert_eq!(cut.cut, 1);
    let first_receipt = live.receipt(1);
    let to_revoke = live.receipt(2);
    let base = live.certify();
    let a = Certificate::new(voters(), &base[..2]).unwrap();
    live.compact(&base);
    let next = live
        .leader()
        .write_events(cut, &[event(3), event(4)])
        .unwrap();
    live.decide(next);
    let final_data = live.head();
    assert_eq!(final_data.cut, 2);
    let update = live.receipt(3);
    let miss = live.receipt(4);
    assert_ne!(update.result, miss.result);
    let cancelled = lookup(5);
    let cancel = live
        .leader()
        .cancel(final_data.authority, cancelled.subject, cancelled.request)
        .unwrap();
    live.decide(cancel);
    assert_eq!(live.lookup(cancelled), Ok(Answer::Cancelled));
    let stale = live.leader().control(cut, Control::Fence(id(2))).unwrap();
    let rejected = live.decide(stale);
    assert_eq!(
        live.query(Query::Outcome(rejected)),
        Ok(Answer::Applied(Err(Reject::Fenced)))
    );
    let revoke = live
        .leader()
        .control(final_data, Control::Revoke(id(91)))
        .unwrap();
    live.decide(revoke);
    assert_eq!(live.lookup(lookup(2)), Err(Reject::Denied));
    let end = live.certify();
    let b = Certificate::new(voters(), &end[1..]).unwrap();
    let (image, tail) = live.export(&a, &b);
    assert_eq!(tail.len(), 4);
    let window = Window::new(stream(&s), voters(), &a, &b).unwrap();
    let fresh = || sandbox(&s, expected, window);
    writer.offline = true;
    reader.offline = true;
    assert_eq!(
        window.archive(&image, &tail, &mut writer, &mut reader, fresh()),
        Err(Error::Archive(Storage::Storage(Fault::Unavailable)))
    );
    assert_eq!(reader.calls, 0);
    let mut live = live.reboot_majority(primary.path(), &s, &base);
    assert_eq!(live.receipt(1), first_receipt);
    assert_eq!(live.receipt(3), update);
    assert_eq!(live.receipt(4), miss);
    assert_eq!(live.lookup(lookup(2)), Err(Reject::Denied));
    assert_eq!(live.lookup(cancelled), Ok(Answer::Cancelled));
    assert_eq!(
        live.query(Query::Outcome(rejected)),
        Ok(Answer::Applied(Err(Reject::Fenced)))
    );
    assert_eq!(writer.calls, 1);
    assert_eq!(reader.calls, 0);

    writer.offline = false;
    reader.offline = false;
    let mut tampered = tail.clone();
    tampered[0].sync_log = !tampered[0].sync_log;
    assert_eq!(
        window.archive(&image, &tampered, &mut writer, &mut reader, fresh()),
        Err(Error::Source)
    );
    assert_eq!(writer.calls, 1);
    writer.lose_reply = true;
    let proof = window
        .archive(&image, &tail, &mut writer, &mut reader, fresh())
        .unwrap();
    assert_eq!(writer.calls, 1 + proof.references().len());
    assert_eq!(reader.calls, 2 * proof.references().len());
    let witness = Witness {
        seed: s,
        expected,
        first: base,
        last: end,
        marker: proof.encode(),
        commitment: proof.commitment(),
        receipts: [first_receipt, to_revoke, update, miss],
    };
    let bytes = witness.bytes();
    let digest = hex(image_digest(&bytes));
    fs::write(sandbox_dir.path().join("authority"), bytes).unwrap();
    drop(live);
    primary.close().unwrap();
    println!(
        "ARCHIVE_SOURCE voters=3 restarted=2 base={} suffix={} snapshot_bytes={} objects={} requests={} offline=closed lost_reply=verified",
        a.index(),
        tail.len(),
        image.len(),
        proof.references().len(),
        reader.calls + writer.calls
    );
    restart(sandbox_dir.path(), &digest);
}
