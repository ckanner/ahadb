//! Acceptance-only checks against an actual SlateDB writer and local objects.
mod gate;
mod restart;

use async_trait::async_trait;
use gate::{Gate, Mode, READ_FAULT};
use slatedb::config::{DurabilityLevel, PutOptions, ReadOptions, WriteOptions};
use slatedb::wal::{WalError, WriterInit, WriterInitResult, WriterManifest};
use slatedb::{CloseReason, Db, DbBuilder, ErrorKind, Settings};
use slatedb_common::metrics::{DefaultMetricsRecorder, MetricValue};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::tempdir;
use tokio::time::timeout;

const KEY: &[u8] = b"workspace";
const STORED: &[u8] = b"approved";
const CASE: Duration = Duration::from_secs(15);
const STEP: Duration = Duration::from_secs(4);

fn builder(store: Arc<Gate>) -> DbBuilder<&'static str> {
    let settings = Settings {
        object_store_max_retries: Some(0),
        compactor_options: None,
        garbage_collector_options: None,
        flush_interval: Some(Duration::from_millis(20)),
        // Isolate the selected operation from periodic manifest refreshes.
        manifest_poll_interval: Duration::from_secs(600),
        ..Settings::default()
    };
    Db::builder("workspace-db", store)
        .with_settings(settings)
        .with_db_cache_disabled()
}

async fn warm(candidate: DbBuilder<&'static str>) -> Db {
    // Like SlateDB's own fence test, wait for the replay check *and* first
    // poll. Returning from build() alone does not establish that boundary.
    const REFRESH: &str = "slatedb.memtable_flush.manifest_refresh_count";
    let recorder = Arc::new(DefaultMetricsRecorder::new());
    let db = candidate
        .with_metrics_recorder(recorder.clone())
        .build()
        .await
        .unwrap();
    timeout(STEP, async {
        loop {
            if recorder
                .snapshot()
                .by_name(REFRESH)
                .iter()
                .any(|m| matches!(m.value, MetricValue::Counter(n) if n >= 2))
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("missing both startup manifest refreshes");
    db
}

async fn write_at(db: &Db, value: &[u8], seqnum: u64) {
    let handle = db
        .put_with_options(KEY, value, &PutOptions::default(), &WriteOptions { seqnum })
        .await
        .unwrap();
    assert_eq!(handle.seqnum(), seqnum);
    timeout(STEP, handle.await_durable())
        .await
        .expect("WAL timeout")
        .unwrap();
}

async fn refuse(db: &Db, seqnum: u64) {
    let error = db
        .put_with_options(
            KEY,
            b"poison",
            &PutOptions::default(),
            &WriteOptions { seqnum },
        )
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Invalid);
    assert!(
        error.to_string().contains("invalid sequence number"),
        "{error}"
    );
    assert!(
        error
            .to_string()
            .contains(&format!("provided=`{seqnum}`, current=`13`")),
        "{error}"
    );
    assert_eq!(db.get(KEY).await.unwrap().as_deref(), Some(STORED));
}

#[tokio::test]
async fn external_sequence_survives_reopen() {
    timeout(CASE, async {
        let root = tempdir().unwrap();
        let db = builder(Gate::at(root.path())).build().await.unwrap();
        write_at(&db, b"first", 11).await;
        write_at(&db, STORED, 13).await;
        refuse(&db, 13).await;
        refuse(&db, 12).await;
        db.close().await.unwrap();
        drop(db);
        let db = builder(Gate::at(root.path())).build().await.unwrap();
        assert_eq!(db.get(KEY).await.unwrap().as_deref(), Some(STORED));
        refuse(&db, 13).await;
        refuse(&db, 12).await;
        write_at(&db, b"third", 14).await;
        let generated = db.put(b"generated", b"auto").await.unwrap();
        assert_eq!(generated.seqnum(), 15);
        generated.await_durable().await.unwrap();
        db.close().await.unwrap();
        drop(db);
        let reopened = builder(Gate::at(root.path())).build().await.unwrap();
        assert_eq!(
            reopened.get(KEY).await.unwrap().as_deref(),
            Some(b"third".as_slice())
        );
        assert_eq!(
            reopened.get(b"generated").await.unwrap().as_deref(),
            Some(b"auto".as_slice())
        );
        reopened.close().await.unwrap();
    })
    .await
    .expect("timed out in sequence and cold reopen");
}

async fn failed_open(candidate: DbBuilder<&'static str>, expected: &str) {
    let Err(e) = timeout(STEP, candidate.build())
        .await
        .expect("opening timed out instead of returning the injected error")
    else {
        panic!("writer unexpectedly opened");
    };
    assert_eq!(e.kind(), ErrorKind::Unavailable, "{e:?}");
    assert!(e.to_string().contains(expected), "{e:?}");
}

fn blocked_manifest(main: &Gate, op: &str) {
    let events = main.take();
    assert_eq!(events.denied.len(), 1, "{events:?}");
    let path = &events.denied[0];
    match op {
        "LIST" => assert_eq!(path, "LIST workspace-db/manifest"),
        "GET" => assert!(
            path.starts_with("GET workspace-db/manifest/") && path.ends_with(".manifest"),
            "{events:?}"
        ),
        _ => panic!("unknown manifest operation"),
    }
    assert!(events.mutations.is_empty(), "{events:?}");
    println!("blocked before manifest claim: {:?}", events.denied);
}

#[tokio::test]
async fn blocked_reads_prevent_cold_reopen_then_recover() {
    timeout(CASE, async {
        let root = tempdir().unwrap();
        let db = builder(Gate::at(root.path())).build().await.unwrap();
        write_at(&db, STORED, 13).await;
        db.close().await.unwrap();
        drop(db);

        let main = Gate::at(root.path());
        for (mode, op) in [(Mode::DenyReads, "LIST"), (Mode::DenyGet, "GET")] {
            main.phase(mode);
            failed_open(builder(main.clone()), READ_FAULT).await;
            blocked_manifest(&main, op);
        }
        main.phase(Mode::Open);
        let db = builder(main.clone()).build().await.unwrap();
        let events = main.take();
        assert!(
            events
                .reads
                .iter()
                .any(|s| s.starts_with("GET ") && s.ends_with(".manifest"))
        );
        assert_eq!(db.get(KEY).await.unwrap().as_deref(), Some(STORED));
        refuse(&db, 13).await;
        write_at(&db, b"resumed", 14).await;
        db.close().await.unwrap();
    })
    .await
    .expect("timed out in blocked manifest reads");
}

#[tokio::test]
async fn open_handle_is_distinct_from_wal_durability() {
    timeout(CASE, async {
        let root = tempdir().unwrap();
        let main = Gate::at(root.path());
        let db = warm(builder(main.clone())).await;
        main.phase(Mode::DenyReads);
        main.pause_next_put();
        let handle = timeout(STEP, db.put(KEY, STORED))
            .await
            .expect("enqueue blocked")
            .unwrap();
        timeout(STEP, main.blocked_put.notified())
            .await
            .expect("no WAL PUT observed");
        let mut durable = std::pin::pin!(handle.await_durable());
        assert!(futures_util::poll!(&mut durable).is_pending());
        let remote = ReadOptions::default().with_durability_filter(DurabilityLevel::Remote);
        assert_eq!(db.get(KEY).await.unwrap().as_deref(), Some(STORED));
        assert!(db.get_with_options(KEY, &remote).await.unwrap().is_none());
        let pending = main.take();
        assert!(
            pending.reads.is_empty() && pending.published.is_empty(),
            "{pending:?}"
        );
        assert_eq!(pending.mutations.len(), 1);
        assert!(
            pending.mutations[0].starts_with("PUT workspace-db/wal/"),
            "{pending:?}"
        );
        main.resume_put.notify_one();
        timeout(STEP, durable)
            .await
            .expect("WAL never reached durable")
            .unwrap();
        assert_eq!(
            db.get_with_options(KEY, &remote).await.unwrap().as_deref(),
            Some(STORED)
        );
        let released = main.take();
        assert!(released.reads.is_empty(), "{released:?}");
        assert!(
            released
                .published
                .iter()
                .any(|path| path.starts_with("workspace-db/wal/")),
            "{released:?}"
        );
        main.phase(Mode::Open);
        db.close().await.unwrap();
    })
    .await
    .expect("timed out in held WAL PUT");
}

#[tokio::test]
async fn separate_wal_is_live_but_cold_writer_needs_the_main_store() {
    timeout(CASE, async {
        let main_dir = tempdir().unwrap();
        let wal_dir = tempdir().unwrap();
        let main = Gate::at(main_dir.path());
        let wal = Gate::at(wal_dir.path());
        let split = || builder(main.clone()).with_wal_object_store(wal.clone());
        let db = warm(split()).await;
        main.phase(Mode::Offline);
        wal.take();
        write_at(&db, STORED, 13).await;
        assert_eq!(db.get(KEY).await.unwrap().as_deref(), Some(STORED));
        let m = main.take();
        assert!(m.reads.is_empty() && m.mutations.is_empty(), "{m:?}");
        let w = wal.take();
        assert!(
            w.published
                .iter()
                .any(|path| path.starts_with("workspace-db/wal/")),
            "{w:?}"
        );
        main.phase(Mode::Open);
        db.close().await.unwrap();
        drop(db);

        main.phase(Mode::DenyGet);
        wal.take();
        failed_open(split(), READ_FAULT).await;
        blocked_manifest(&main, "GET");
        let unused = wal.take();
        assert!(
            unused.reads.is_empty() && unused.mutations.is_empty(),
            "{unused:?}"
        );
        main.phase(Mode::Open);
        let db = split().build().await.unwrap();
        assert_eq!(db.get(KEY).await.unwrap().as_deref(), Some(STORED));
        refuse(&db, 13).await;
        db.close().await.unwrap();
    })
    .await
    .expect("timed out in split buckets");
}

#[tokio::test]
async fn explicit_manifest_refresh_on_live_writer_propagates_main_store_fault() {
    timeout(CASE, async {
        let main_dir = tempdir().unwrap();
        let wal_dir = tempdir().unwrap();
        let main = Gate::at(main_dir.path());
        let wal = Gate::at(wal_dir.path());
        let split = || builder(main.clone()).with_wal_object_store(wal.clone());
        let db = warm(split()).await;
        write_at(&db, STORED, 13).await;
        db.refresh_manifest().await.unwrap();

        let mut status = db.subscribe();
        main.phase(Mode::DenyGet);
        let e = timeout(STEP, db.refresh_manifest())
            .await
            .expect("refresh timed out")
            .unwrap_err();
        assert_eq!(e.kind(), ErrorKind::Unavailable);
        assert!(e.to_string().contains(READ_FAULT));
        let failed = main.take();
        assert!(
            failed
                .denied
                .iter()
                .any(|p| p.starts_with("GET workspace-db/manifest/") && p.ends_with(".manifest")),
            "{failed:?}"
        );
        let closed = timeout(STEP, status.wait_for(|s| s.close_reason.is_some()))
            .await
            .expect("live writer did not stop")
            .unwrap()
            .close_reason;
        assert_eq!(closed, Some(CloseReason::Panic));
        let rejected = db.put(KEY, b"poison").await.unwrap_err();
        assert_eq!(rejected.kind(), ErrorKind::Unavailable);
        assert!(rejected.to_string().contains(READ_FAULT));
        println!(
            "refresh rejected on {:?}, status={closed:?}, later PUT={:?}",
            failed.denied,
            rejected.kind()
        );
        drop(db);
        main.phase(Mode::Open);
        let db = split().build().await.unwrap();
        assert_eq!(db.get(KEY).await.unwrap().as_deref(), Some(STORED));
        write_at(&db, b"resumed", 14).await;
        db.close().await.unwrap();
    })
    .await
    .expect("timed out in hot manifest refresh");
}

// A sentinel at the public custom WAL boundary, not a replacement WAL.
const SENTINEL: &str = "ahadb WriterInit reached";
struct InitProbe(Arc<Mutex<Vec<u64>>>);

#[async_trait]
impl WriterInit for InitProbe {
    async fn fence_and_init(
        &self,
        manifest: &mut WriterManifest,
    ) -> Result<WriterInitResult, WalError> {
        self.0.lock().unwrap().push(manifest.epoch());
        Err(WalError::Unavailable(Arc::new(std::io::Error::other(
            SENTINEL,
        ))))
    }
}

#[tokio::test]
async fn custom_writer_init_runs_only_after_manifest_claim() {
    timeout(CASE, async {
        let root = tempdir().unwrap();
        let main = Gate::at(root.path());
        let db = builder(main.clone()).build().await.unwrap();
        let original_epoch = db.manifest().writer_epoch();
        write_at(&db, STORED, 13).await;
        db.close().await.unwrap();
        drop(db);
        let epochs = Arc::new(Mutex::new(Vec::new()));
        let custom = || builder(main.clone()).with_wal_writer(Box::new(InitProbe(epochs.clone())));
        main.phase(Mode::DenyGet);
        failed_open(custom(), READ_FAULT).await;
        blocked_manifest(&main, "GET");
        assert!(epochs.lock().unwrap().is_empty());

        main.phase(Mode::Open);
        failed_open(custom(), SENTINEL).await;
        let calls = epochs.lock().unwrap().clone();
        assert_eq!(calls, [original_epoch + 1]);
        let events = main.take();
        assert!(
            events.published.iter().any(|p| p.ends_with(".manifest")),
            "{events:?}"
        );
        println!(
            "custom WAL initialization after successful manifest claim, epoch={}",
            calls[0]
        );
        let db = builder(main).build().await.unwrap();
        assert_eq!(db.manifest().writer_epoch(), calls[0] + 1);
        assert_eq!(db.get(KEY).await.unwrap().as_deref(), Some(STORED));
        db.close().await.unwrap();
    })
    .await
    .expect("timed out in custom WAL init");
}
