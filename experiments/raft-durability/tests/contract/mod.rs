//! Each integration binary links one immutable upstream revision and this suite.
mod observe;

use crate::STANDALONE_FLUSHES;
use crate::engine::{Config, Engine, Error, LogBatch, ReadableSize, RecoveryMode};
use observe::{Event, Observer};
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{self, Command};
use std::sync::Arc;
use tempfile::tempdir;

const KEY: &[u8] = b"durability-probe";
const VALUE: &[u8] = &[0x53; 8192];
const GROUP: u64 = 7;

fn batch() -> LogBatch {
    let mut b = LogBatch::default();
    b.put(GROUP, KEY.to_vec(), VALUE.to_vec()).unwrap();
    b.put(GROUP + 1, KEY.to_vec(), b"second group".to_vec())
        .unwrap();
    b
}

fn config(path: &Path) -> Config {
    Config {
        dir: path.to_str().unwrap().to_owned(),
        recovery_mode: RecoveryMode::AbsoluteConsistency,
        batch_compression_threshold: ReadableSize(0),
        ..Config::default()
    }
}

// This one small append cannot roll the file or cross the compression boundary.
// Verify the stream, offset, byte count and ordering, not just a global count.
fn check_write(events: &[Event], reported: usize) -> (PathBuf, u64) {
    let Some(Event::Wrote(file, offset, len)) = events.first() else {
        panic!("no leading physical write: {events:?}");
    };
    assert_eq!(file.extension().unwrap(), "raftlog");
    assert!(*offset > 0 && *len > VALUE.len());
    assert_eq!(*len, reported);
    (file.clone(), *offset + *len as u64)
}

fn check_standalone(explicit: bool) {
    let dir = tempdir().unwrap();
    let trace = Arc::new(Observer::default());
    let engine = Engine::open_with_file_system(config(dir.path()), trace.clone()).unwrap();
    trace.take(); // Exclude startup headers and never include Drop.
    let written = engine.write(&mut batch(), false).unwrap();
    let before = trace.take();
    let (log, _) = check_write(&before, written);
    assert_eq!(
        before.len(),
        1,
        "unsynced write touched another file or synced"
    );
    let api = if explicit {
        engine.sync().unwrap();
        "Engine::sync"
    } else {
        assert_eq!(engine.write(&mut LogBatch::default(), true).unwrap(), 0);
        "write(empty,true)"
    };
    let calls = trace.take();
    assert_eq!(calls.len(), STANDALONE_FLUSHES);
    for event in &calls {
        assert_eq!(*event, Event::Synced(log.clone()));
    }
    println!("{api}: successful native append syncs = {}", calls.len());
}

#[test]
fn standalone_sync() {
    check_standalone(true)
}

#[test]
fn empty_sync_batch() {
    check_standalone(false)
}

#[test]
fn synchronous_write_does_not_hide_failure() {
    let dir = tempdir().unwrap();
    let trace = Arc::new(Observer::default());
    let engine = Engine::open_with_file_system(config(dir.path()), trace.clone()).unwrap();
    trace.take();
    trace.fail_once();
    // Test containment only. Never resume service after a storage panic.
    let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        engine.write(&mut batch(), true)
    }))
    .expect_err("a sync fault must reach this revision's panic path");
    let events = trace.take();
    assert!(
        matches!(&events[..], [Event::Wrote(file, _, n), Event::Injected(failed)]
        if file == failed && *n > VALUE.len()),
        "{events:?}"
    );
    let msg = panic.downcast_ref::<String>().unwrap();
    assert!(msg.contains("ahadb injected append sync failure"), "{msg}");
}

#[test]
fn standalone_sync_fault_reaches_the_native_handle() {
    for explicit in [true, false] {
        let dir = tempdir().unwrap();
        let trace = Arc::new(Observer::default());
        let engine = Engine::open_with_file_system(config(dir.path()), trace.clone()).unwrap();
        trace.take();
        let bytes = engine.write(&mut batch(), false).unwrap();
        let before = trace.take();
        let (log, _) = check_write(&before, bytes);
        assert_eq!(before.len(), 1);
        trace.fail_once();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            if explicit {
                engine.sync()
            } else {
                engine.write(&mut LogBatch::default(), true).map(|_| ())
            }
        }));
        // A successful no-op on the original revision is the negative control.
        // Clear a pending test injection explicitly before Drop can touch it.
        let pending = trace.disarm();
        if STANDALONE_FLUSHES == 0 {
            assert!(pending && trace.take().is_empty());
            result.unwrap().unwrap();
        } else {
            assert!(!pending);
            assert_eq!(trace.take(), [Event::Injected(log)]);
            let fault = result.expect_err("upstream revision changed failure behavior");
            let message = fault.downcast_ref::<String>().unwrap();
            assert!(
                message.contains("ahadb injected append sync failure"),
                "{message}"
            );
        }
    }
}

const ROLE: &str = "AHADB_RAFT_DURABILITY_CHILD";
const COMPLETE: i32 = 83;

fn append_then_exit(full: bool) -> ! {
    // Fresh child-only directory. Never open or truncate an existing fixture.
    let path = Path::new("store");
    fs::create_dir(path).unwrap();
    let mut cfg = config(path);
    if full {
        // The first nonempty batch fills the allocation. No zero padding is
        // left past the data, even on Linux fallocate-backed files.
        cfg.target_file_size = ReadableSize(VALUE.len() as u64);
    }
    let trace = Arc::new(Observer::default());
    let engine = Engine::open_with_file_system(cfg, trace.clone()).unwrap();
    trace.take();
    let written = engine.write(&mut batch(), true).unwrap();
    let events = trace.take();
    let (log, end) = check_write(&events, written);
    assert_eq!(&events[1..], &[Event::Synced(log)]);
    // A dedicated exit code plus an exact end offset prevent a zero-test
    // harness invocation, abnormal exit or assertion failure from passing.
    println!("\nappend_end={end}");
    std::io::stdout().flush().unwrap();
    process::exit(COMPLETE); // No Engine::drop, no destructor sync or truncate.
}

fn verify_contents(path: &Path) {
    let recovered = Engine::open(config(path)).unwrap();
    assert_eq!(recovered.get(GROUP, KEY).as_deref(), Some(VALUE));
    assert_eq!(recovered.get(GROUP + 1, KEY).unwrap(), b"second group");
    assert_eq!(recovered.get(GROUP + 2, KEY), None);
}

fn restart(full: bool) {
    let name = if full {
        "nonempty_sync_and_restart"
    } else {
        "strict_zero_tail_control"
    };
    if std::env::var(ROLE).as_deref() == Ok(name) {
        append_then_exit(full);
    }

    let dir = tempdir().unwrap();
    let mut child = Command::new(std::env::current_exe().unwrap())
        .current_dir(dir.path())
        .env(ROLE, name)
        .args([
            "--exact",
            &format!("contract::{name}"),
            "--nocapture",
            "--test-threads=1",
        ])
        .stdout(process::Stdio::piped())
        .stderr(process::Stdio::piped())
        .spawn()
        .unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while child.try_wait().unwrap().is_none() {
        if std::time::Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("child {name} did not finish");
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    let output = child.wait_with_output().unwrap();
    assert_eq!(output.status.code(), Some(COMPLETE), "{output:?}");
    let stdout = String::from_utf8(output.stdout).unwrap();
    let ends: Vec<_> = stdout
        .lines()
        .filter_map(|s| s.strip_prefix("append_end="))
        .collect();
    assert_eq!(ends.len(), 1);
    let end: usize = ends[0].parse().unwrap();

    let path = dir.path().join("store");
    let logs: Vec<_> = fs::read_dir(&path)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|ext| ext == "raftlog"))
        .collect();
    assert_eq!(logs.len(), 1);
    let bytes = fs::read(&logs[0]).unwrap();
    assert!(end > VALUE.len() && end <= bytes.len());
    let tail = &bytes[end..];
    assert!(tail.iter().all(|b| *b == 0));
    println!(
        "write(nonempty,true): 1 native append sync, end={end}, native padding={}",
        tail.len()
    );
    if full {
        assert!(tail.is_empty());
        verify_contents(&path);
        return;
    }

    // The valid prefix of this *same* sample must recover. Only the child
    // knows its exact end offset. Never truncate the file under test.
    let prefix = dir.path().join("witness");
    fs::create_dir(&prefix).unwrap();
    fs::write(prefix.join(logs[0].file_name().unwrap()), &bytes[..end]).unwrap();
    for entry in fs::read_dir(&path).unwrap() {
        let file = entry.unwrap().path();
        if file.extension().is_some_and(|ext| ext == "rewrite") {
            fs::copy(&file, prefix.join(file.file_name().unwrap())).unwrap();
        }
    }
    verify_contents(&prefix);

    // Some file systems don't preallocate. Exercise the same invalid tail
    // deterministically there without modifying the positive control.
    if tail.is_empty() {
        let mut f = fs::OpenOptions::new().append(true).open(&logs[0]).unwrap();
        f.write_all(&[0; 4096]).unwrap();
        f.sync_all().unwrap();
        println!("injected padding=4096");
    }
    let result = Engine::open(config(&path));
    assert!(
        matches!(result, Err(Error::Corruption(_))),
        "strict mode must reject a padded tail"
    );
}

#[test]
fn nonempty_sync_and_restart() {
    restart(true)
}

#[test]
fn strict_zero_tail_control() {
    restart(false)
}
