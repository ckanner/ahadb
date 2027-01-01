//! Test-only process acceptance for the public log volume interface.
use ahadb_raft_io::{Entry, Error, Group, HardState, Id, Identity, Progress, Volume};
use std::fs;
use std::os::unix::process::ExitStatusExt;
use std::path::Path;
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};
use tempfile::tempdir;

const CHILD: &str = "AHADB_RAFT_IO_RESTART_DIR";
const ID: Identity = Identity {
    deployment: Id::new(1).unwrap(),
    node: Id::new(2).unwrap(),
    volume_incarnation: Id::new(3).unwrap(),
};
const A: Group = Group {
    group: Id::new(44).unwrap(),
    group_incarnation: Id::new(1).unwrap(),
};
const B: Group = Group {
    group_incarnation: Id::new((1 << 100) + 1).unwrap(),
    ..A
};
const LOG: &str = "0000000000000001.raftlog";

// Independent known-answer digests of the canonical v1 records. Nothing
// under the volume's own directory is trusted to choose restart progress.
const APPROVED: Progress = Progress {
    term: 1,
    vote: 42,
    commit: 1,
    last_index: 1,
    last_term: 1,
    digest: [
        192, 151, 145, 64, 208, 57, 188, 70, 58, 249, 213, 212, 2, 105, 50, 203, 61, 5, 110, 5, 82,
        238, 211, 18, 98, 202, 144, 131, 10, 184, 91, 153,
    ],
};
const TAIL: Progress = Progress {
    term: 2,
    vote: 43,
    commit: 0,
    last_index: 1,
    last_term: 2,
    digest: [
        153, 8, 169, 44, 231, 150, 227, 102, 32, 53, 48, 12, 89, 0, 58, 0, 54, 245, 41, 138, 146,
        162, 165, 187, 30, 144, 29, 128, 105, 7, 174, 255,
    ],
};

fn entries() -> [Entry; 2] {
    [
        Entry {
            term: 1,
            index: 1,
            data: vec![0, 255, 0, 1].into(),
            context: vec![7, 0, 8].into(),
            ..Entry::default()
        },
        Entry {
            term: 2,
            index: 1,
            data: b"approved\0group-B".to_vec().into(),
            context: vec![255].into(),
            ..Entry::default()
        },
    ]
}

fn writer(root: &Path) -> ! {
    let dir = root.join("volume");
    let mut v = Volume::create(&dir, ID, &[B, A]).unwrap();
    let [a, b] = entries();
    assert_eq!(
        v.persist(A, &[a], Some(&APPROVED.hard_state())).unwrap(),
        APPROVED
    );
    let old_length = fs::metadata(dir.join(LOG)).unwrap().len();
    assert_eq!(v.persist(B, &[b], Some(&TAIL.hard_state())).unwrap(), TAIL);
    fs::write(root.join("pending"), old_length.to_be_bytes()).unwrap();
    fs::rename(root.join("pending"), root.join("observed")).unwrap();
    loop {
        thread::park();
    }
}

fn kill_after_sync(root: &Path) -> u64 {
    let mut child = Command::new(std::env::current_exe().unwrap())
        .current_dir(root)
        .stdout(Stdio::null())
        .env(CHILD, root.canonicalize().unwrap())
        .args([
            "--exact",
            "synced_entries_survive_process_kill",
            "--test-threads=1",
            "--nocapture",
        ])
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(15);
    let ready = root.join("observed");
    while !ready.exists() {
        assert!(
            child.try_wait().unwrap().is_none(),
            "writer exited before its second synchronous write"
        );
        if Instant::now() >= deadline {
            child.kill().unwrap();
            child.wait().unwrap();
            panic!("writer did not report persistence");
        }
        thread::sleep(Duration::from_millis(5));
    }
    child.kill().unwrap();
    assert_eq!(child.wait().unwrap().signal(), Some(9));
    u64::from_be_bytes(fs::read(ready).unwrap().try_into().unwrap())
}

#[test]
fn synced_entries_survive_process_kill() {
    if let Some(dir) = std::env::var_os(CHILD) {
        let root = std::env::current_dir().unwrap();
        assert_eq!(root.as_os_str(), dir);
        writer(&root);
    }
    let temp = tempdir().unwrap();
    let old_length = kill_after_sync(temp.path());
    let dir = temp.path().join("volume");
    let advanced = Progress { commit: 1, ..TAIL };
    assert!(matches!(
        Volume::recover(&dir, ID, &[(A, APPROVED), (B, advanced)]),
        Err(Error::Mismatch)
    ));
    let mut v = Volume::recover(&dir, ID, &[(A, APPROVED), (B, TAIL)]).unwrap();
    let [a, b] = entries();
    assert_eq!(v.entry(A, 1).unwrap(), Some(a));
    assert_eq!(v.entry(B, 1).unwrap(), Some(b));
    assert_eq!(v.progress(B).unwrap().commit, 0);
    let commit = HardState {
        term: 2,
        vote: 43,
        commit: 1,
        ..HardState::default()
    };
    assert_eq!(v.persist(B, &[], Some(&commit)).unwrap(), advanced);
    drop(v);
    let current = [(A, APPROVED), (B, advanced)];
    drop(Volume::recover(&dir, ID, &current).unwrap());

    // Simulate a rollback to a byte-exact, structurally valid older prefix.
    let log = fs::OpenOptions::new()
        .write(true)
        .open(dir.join(LOG))
        .unwrap();
    assert!(old_length < log.metadata().unwrap().len());
    log.set_len(old_length).unwrap();
    log.sync_all().unwrap();
    drop(log);
    assert!(matches!(
        Volume::recover(&dir, ID, &current),
        Err(Error::Mismatch)
    ));
}
