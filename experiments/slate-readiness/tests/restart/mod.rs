//! Exercise the native writer in a subprocess with no shared cache or orderly close.
use super::{
    CASE, KEY, STEP, STORED, blocked_manifest, builder, failed_open, refuse, warm, write_at,
};
use crate::gate::{Gate, Mode, READ_FAULT, WRITE_FAULT};
use slatedb::ErrorKind;
use std::io::Write;
use std::path::Path;
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;
use tempfile::tempdir;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;
use tokio::time::timeout;

const CHILD: &str = "AHADB_SLATE_CHILD";
const CHILD_DIR: &str = "AHADB_SLATE_CHILD_DIR";
const EXIT: i32 = 79;
const READY: &str = "ahadb:observed";
const HOLD: Duration = Duration::from_millis(40);

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum Fault {
    None,
    Get,
    Put,
    Offline,
    Stall,
}

const CASES: [Fault; 5] = [
    Fault::None,
    Fault::Get,
    Fault::Put,
    Fault::Offline,
    Fault::Stall,
];

fn inject(store: &Gate, fault: Fault) {
    store.phase(match fault {
        Fault::None | Fault::Stall => Mode::Open,
        Fault::Get => Mode::DenyGet,
        Fault::Put => Mode::DenyMutations,
        Fault::Offline => Mode::Offline,
    });
    if fault == Fault::Stall {
        store.pause_next_put();
    }
}

async fn writer(fault: Fault) {
    let dir = Path::new("store");
    std::fs::create_dir(dir).unwrap();
    let main = Gate::at(dir);
    let db = warm(builder(main.clone())).await;
    // In the GET case, even this confirmed WAL write happens under a read fault.
    main.phase(if fault == Fault::Get {
        Mode::DenyGet
    } else {
        Mode::Open
    });
    write_at(&db, STORED, 13).await;
    let events = main.take();
    assert!(events.reads.is_empty(), "{events:?}");
    assert_eq!(events.published.len(), 1, "{events:?}");
    let wal = &events.published[0];
    assert!(wal.starts_with("workspace-db/wal/") && wal.ends_with(".sst"));
    if matches!(fault, Fault::Put | Fault::Offline | Fault::Stall) {
        inject(&main, fault);
        let handle = db.put(KEY, b"poison").await.unwrap();
        assert_eq!(handle.seqnum(), 14);
        if fault == Fault::Stall {
            timeout(STEP, main.blocked_put.notified())
                .await
                .expect("no blocked WAL PUT");
            assert!(timeout(HOLD, handle.await_durable()).await.is_err());
        } else {
            let e = timeout(STEP, handle.await_durable())
                .await
                .expect("fault must return an error")
                .unwrap_err();
            assert_eq!(e.kind(), ErrorKind::Unavailable, "{e:?}");
            assert!(e.to_string().contains(WRITE_FAULT), "{e:?}");
        }
        let events = main.take();
        assert!(
            events.published.is_empty()
                && events
                    .mutations
                    .iter()
                    .any(|p| p.starts_with("PUT workspace-db/wal/")),
            "{events:?}"
        );
    }
    println!("{READY} {fault:?} {wal}");
    std::io::stdout().flush().unwrap();
    if fault == Fault::None {
        std::process::exit(EXIT);
    }
    std::future::pending::<()>().await;
}

async fn terminate(root: &Path, fault: Fault) -> String {
    let mut child = Command::new(std::env::current_exe().unwrap())
        .current_dir(root)
        .env(CHILD_DIR, root.canonicalize().unwrap())
        .env(CHILD, format!("{fault:?}"))
        .args([
            "--exact",
            "restart::process_reopen_after_faults",
            "--test-threads=1",
            "--nocapture",
        ])
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let marker = format!("{READY} {fault:?} ");
    let wal = loop {
        let line = lines
            .next_line()
            .await
            .unwrap()
            .expect("writer exited before reaching the fault");
        if let Some((_, wal)) = line.split_once(&marker) {
            break wal.to_owned();
        }
    };
    if fault == Fault::None {
        let status = child.wait().await.unwrap();
        assert_eq!(status.code(), Some(EXIT));
        return wal;
    }
    child.kill().await.unwrap();
    let status = child.wait().await.unwrap();
    assert!(!status.success());
    #[cfg(unix)]
    assert_eq!(
        std::os::unix::process::ExitStatusExt::signal(&status),
        Some(9)
    );
    wal
}

async fn blocked_reopen(main: Arc<Gate>, fault: Fault) {
    inject(&main, fault);
    match fault {
        Fault::None => return,
        Fault::Get | Fault::Offline => {
            failed_open(builder(main.clone()), READ_FAULT).await;
            blocked_manifest(&main, if fault == Fault::Get { "GET" } else { "LIST" });
            return;
        }
        Fault::Put => failed_open(builder(main.clone()), WRITE_FAULT).await,
        Fault::Stall => {
            let mut opening = std::pin::pin!(builder(main.clone()).build());
            tokio::select! {
                _ = opening.as_mut() => panic!("writer returned before manifest PUT"),
                _ = main.blocked_put.notified() => {}
            }
            assert!(timeout(HOLD, opening).await.is_err());
        }
    }
    let events = main.take();
    assert!(
        events.published.is_empty()
            && events
                .mutations
                .iter()
                .any(|p| p.starts_with("PUT workspace-db/manifest/")),
        "{events:?}"
    );
}

async fn run(fault: Fault) {
    let root = tempdir().unwrap();
    let wal = timeout(Duration::from_secs(8), terminate(root.path(), fault))
        .await
        .expect("child timed out");
    let store = root.path().join("store");
    timeout(STEP, blocked_reopen(Gate::at(&store), fault))
        .await
        .expect("cold restart timed out");
    let main = Gate::at(&store);
    let db = builder(main.clone()).build().await.unwrap();
    let events = main.take();
    assert!(events.reads.contains(&format!("GET {wal}")), "{events:?}");
    assert_eq!(db.get(KEY).await.unwrap().as_deref(), Some(STORED));
    refuse(&db, 13).await;
    write_at(&db, b"advanced", 14).await;
    db.close().await.unwrap();
    println!("after {fault:?}: replay of {wal} recovered 13 and accepted 14");
}

#[tokio::test]
async fn process_reopen_after_faults() {
    if let Ok(value) = std::env::var(CHILD) {
        assert_eq!(
            std::env::current_dir().unwrap().as_os_str(),
            std::env::var_os(CHILD_DIR).unwrap()
        );
        let fault = CASES
            .into_iter()
            .find(|f| format!("{f:?}") == value)
            .unwrap();
        timeout(CASE, writer(fault)).await.expect("child watchdog");
        panic!("writer returned normally");
    }
    for fault in CASES {
        println!("child scenario={fault:?}");
        timeout(CASE, run(fault))
            .await
            .expect("process restart timed out");
    }
}
