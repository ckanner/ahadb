//! A separate writer, real SIGKILL and strict recovery in the parent.
//! Both runs use public APIs. No product code or test-only storage hooks.
use ahadb_checkpoint::{Entry, Error, Group, Id, Identity, Progress, Volume};
use std::fs;
use std::io::ErrorKind;
use std::os::unix::process::ExitStatusExt;
use std::path::Path;
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};
use tempfile::tempdir;

const CHILD: &str = "AHADB_CHECKPOINT_RESTART";
const ID: Identity = Identity {
    deployment: Id::new(1).unwrap(),
    node: Id::new(2).unwrap(),
    volume_incarnation: Id::new(3).unwrap(),
};
const A: Group = Group {
    group: Id::new(23).unwrap(),
    group_incarnation: Id::new(7).unwrap(),
};
const B: Group = Group {
    group_incarnation: Id::new((1 << 110) + 7).unwrap(),
    ..A
};

// Known answers for the two canonical v1 entry digests, computed outside
// the writer. Changes to the promised bytes or order must fail recovery.
const FIRST: Progress = Progress {
    term: 1,
    vote: 42,
    commit: 1,
    last_index: 1,
    last_term: 1,
    digest: [
        171, 232, 168, 238, 61, 243, 126, 94, 192, 53, 234, 161, 1, 77, 245, 191, 191, 218, 177,
        112, 133, 147, 6, 83, 42, 56, 93, 50, 101, 148, 215, 164,
    ],
};
const TAIL: Progress = Progress {
    term: 2,
    vote: 73,
    commit: 0,
    last_index: 1,
    last_term: 2,
    digest: [
        102, 101, 149, 20, 66, 2, 11, 4, 26, 154, 33, 75, 250, 200, 48, 227, 147, 244, 192, 155,
        164, 208, 21, 38, 90, 32, 128, 39, 160, 154, 160, 21,
    ],
};

fn entry(term: u8) -> Entry {
    let mut data = b"durable-result\0".to_vec();
    data.extend_from_slice(&[term, 255]);
    Entry {
        index: 1,
        term: term.into(),
        data: data.into(),
        context: vec![0, term].into(),
        ..Entry::default()
    }
}

fn writer(mode: &str) -> ! {
    let cwd = std::env::current_dir().unwrap();
    assert_eq!(
        cwd.as_os_str(),
        std::env::var_os("AHADB_CHECKPOINT_DIR").unwrap()
    );
    let dir = cwd.join("volume");
    let mut v = Volume::create(&dir, ID, &[B, A]).unwrap();
    assert_eq!(
        v.persist(A, &[entry(1)], Some(&FIRST.hard_state()))
            .unwrap(),
        FIRST
    );
    let log = dir.join("log/0000000000000001.raftlog");
    let head = dir.join("checkpoint");
    let old_log = log.metadata().unwrap().len();
    let old_head = fs::read(&head).unwrap();
    match mode {
        "published" => {
            assert_eq!(
                v.persist(B, &[entry(2)], Some(&TAIL.hard_state())).unwrap(),
                TAIL
            );
            assert_ne!(fs::read(&head).unwrap(), old_head);
        }
        "blocked" => {
            // A foreign candidate prevents publishing after the inner sync.
            fs::write(dir.join("pending"), b"foreign").unwrap();
            assert!(matches!(
                v.persist(B, &[entry(2)], Some(&TAIL.hard_state())),
                Err(Error::Mismatch)
            ));
            assert!(matches!(v.progress(A), Err(Error::Quarantined)));
            assert!(matches!(v.entry(B, 1), Err(Error::Quarantined)));
            assert_eq!(fs::read(&head).unwrap(), old_head);
        }
        _ => panic!("unexpected child case"),
    }
    assert!(log.metadata().unwrap().len() > old_log);
    fs::write(cwd.join("ready.tmp"), mode).unwrap();
    fs::rename(cwd.join("ready.tmp"), cwd.join("ready")).unwrap();
    // Keep both locks live across the parent's open attempt. Self-expire
    // if an external interruption killed the parent before cleanup.
    thread::sleep(Duration::from_secs(60));
    panic!("parent failed to terminate writer")
}

fn kill_exclusive_writer(root: &Path, mode: &str) {
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "handoff_after_sigkill",
            "--test-threads=1",
            "--nocapture",
        ])
        .current_dir(root)
        .env(CHILD, mode)
        .env("AHADB_CHECKPOINT_DIR", root.canonicalize().unwrap())
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    let ready = root.join("ready");
    while !ready.exists() {
        assert!(child.try_wait().unwrap().is_none(), "early writer exit");
        if Instant::now() >= deadline {
            child.kill().unwrap();
            child.wait().unwrap();
            panic!("writer timed out in {mode}");
        }
        thread::sleep(Duration::from_millis(5));
    }
    let dir = root.join("volume");
    let active = Volume::recover(&dir, ID, &[A, B]);
    let create = Volume::create(&dir, ID, &[A, B]);
    child.kill().unwrap();
    assert_eq!(child.wait().unwrap().signal(), Some(9));
    assert_eq!(fs::read_to_string(ready).unwrap(), mode);
    assert!(matches!(active, Err(Error::Io(e)) if e.kind() == ErrorKind::WouldBlock));
    assert!(matches!(create, Err(Error::Io(e)) if e.kind() == ErrorKind::AlreadyExists));
}

#[test]
fn handoff_after_sigkill() {
    if let Ok(mode) = std::env::var(CHILD) {
        writer(&mode);
    }
    let tmp = tempdir().unwrap();
    kill_exclusive_writer(tmp.path(), "published");
    let dir = tmp.path().join("volume");
    let wrong = Identity {
        node: Id::MAX,
        ..ID
    };
    assert!(matches!(
        Volume::recover(&dir, wrong, &[A, B]),
        Err(Error::Mismatch)
    ));
    let mut v = Volume::recover(&dir, ID, &[A, B]).unwrap();
    assert_eq!(v.progress(A).unwrap(), FIRST);
    assert_eq!(v.progress(B).unwrap(), TAIL);
    assert_eq!(v.entry(A, 1).unwrap(), Some(entry(1)));
    assert_eq!(v.entry(B, 1).unwrap(), Some(entry(2)));
    let updated = Progress { commit: 1, ..TAIL };
    assert_eq!(
        v.persist(B, &[], Some(&updated.hard_state())).unwrap(),
        updated
    );
    drop(v);
    Volume::recover_exact(&dir, ID, &[(A, FIRST), (B, updated)]).unwrap();
    println!("published: SIGKILL, lock handoff, full exact replay, explicit commit");

    let tmp = tempdir().unwrap();
    kill_exclusive_writer(tmp.path(), "blocked");
    let dir = tmp.path().join("volume");
    let pending = dir.join("pending");
    let head = dir.join("checkpoint");
    let witness = fs::read(&head).unwrap();
    assert!(matches!(
        Volume::recover(&dir, ID, &[A, B]),
        Err(Error::Mismatch)
    ));
    assert_eq!(fs::read(&pending).unwrap(), b"foreign");
    // Remove only our injected marker. The old witness and ahead log still
    // disagree, even when the caller independently knows the newer progress.
    fs::remove_file(pending).unwrap();
    let expected = [(B, TAIL), (A, FIRST)];
    assert!(matches!(
        Volume::recover(&dir, ID, &[A, B]),
        Err(Error::Mismatch)
    ));
    assert!(matches!(
        Volume::recover_exact(&dir, ID, &expected),
        Err(Error::Mismatch)
    ));
    assert!(Volume::create(&dir, ID, &[A, B]).is_err());
    assert_eq!(fs::read(&head).unwrap(), witness);
    // Inspect the inner log in isolation, after all checkpoint handles are
    // gone. This is a diagnostic, never a recovery path for clients.
    let mut raw = ahadb_raft_io::Volume::recover(&dir.join("log"), ID, &expected).unwrap();
    assert_eq!(raw.entry(B, 1).unwrap(), Some(entry(2)));
    println!("blocked: SIGKILL, durable log ahead, stale witness rejected");
}
