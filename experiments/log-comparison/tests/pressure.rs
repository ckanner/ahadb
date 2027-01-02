//! The object-backed writer has a different durability contract. Observe
//! backpressure at its own accounting boundary without comparing its TPS.
mod usage;
use async_trait::async_trait;
use futures_util::stream::BoxStream;
use object_store::local::LocalFileSystem;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
};
use slatedb::{Db, Settings};
use slatedb_common::metrics::{DefaultMetricsRecorder, MetricValue};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;
use tempfile::tempdir;
use tokio::sync::{Notify, RwLock};
use tokio::time::timeout;

const ITEM: usize = 16 * 1024;
const STEP: Duration = Duration::from_secs(4);
const COUNT: &str = "slatedb.db.backpressure_count";
const SIZE: &str = "slatedb.db.total_mem_size_bytes";

#[derive(Debug)]
struct Wal {
    files: LocalFileSystem,
    gate: RwLock<()>,
    entered: Notify,
}

impl fmt::Display for Wal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("controlled WAL")
    }
}

#[async_trait]
impl ObjectStore for Wal {
    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        if self.gate.try_read().is_err() {
            assert!(path.as_ref().starts_with("db/wal/"), "{path}");
            self.entered.notify_one();
        }
        let _allow = self.gate.read().await;
        self.files.put_opts(path, payload, opts).await
    }
    async fn put_multipart_opts(
        &self,
        path: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.files.put_multipart_opts(path, opts).await
    }
    async fn get_opts(&self, path: &Path, opts: GetOptions) -> Result<GetResult> {
        self.files.get_opts(path, opts).await
    }
    fn delete_stream(
        &self,
        items: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.files.delete_stream(items)
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.files.list(prefix)
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.files.list_with_delimiter(prefix).await
    }
    async fn copy_opts(&self, from: &Path, to: &Path, opts: CopyOptions) -> Result<()> {
        self.files.copy_opts(from, to, opts).await
    }
}

fn metric(metrics: &DefaultMetricsRecorder, key: &str) -> u64 {
    let snap = metrics.snapshot();
    let series = snap.by_name(key);
    assert_eq!(series.len(), 1, "metric {key}");
    match series[0].value {
        MetricValue::Counter(n) => n,
        MetricValue::Gauge(n) => n.try_into().unwrap(),
        _ => panic!("expected a scalar metric"),
    }
}

async fn press(limit: usize) -> usize {
    let primary = tempdir().unwrap();
    let journal = tempdir().unwrap();
    let main = Arc::new(
        LocalFileSystem::new_with_prefix(primary.path())
            .unwrap()
            .with_fsync(true),
    );
    let wal = Arc::new(Wal {
        files: LocalFileSystem::new_with_prefix(journal.path())
            .unwrap()
            .with_fsync(true),
        gate: RwLock::new(()),
        entered: Notify::new(),
    });
    let build = || {
        Db::builder("db", main.clone())
            .with_wal_object_store(wal.clone())
            .with_settings(Settings {
                object_store_max_retries: Some(0),
                garbage_collector_options: None,
                compactor_options: None,
                manifest_poll_interval: Duration::from_secs(600),
                flush_interval: Some(Duration::from_millis(10)),
                l0_sst_size_bytes: limit * 3 / 4,
                max_unflushed_bytes: limit,
                ..Settings::default()
            })
            .with_db_cache_disabled()
    };
    let metrics = Arc::new(DefaultMetricsRecorder::new());
    let db = build()
        .with_metrics_recorder(metrics.clone())
        .build()
        .await
        .unwrap();
    assert_eq!(metric(&metrics, COUNT), 0);
    let before = usage::Usage::now();
    let hold = wal.gate.write().await;
    let first = db.put(0u64.to_be_bytes(), vec![0; ITEM]).await.unwrap();
    timeout(STEP, wal.entered.notified())
        .await
        .expect("no pending WAL PUT");
    let mut accepted = 1usize;
    let mut queued = loop {
        assert!(
            accepted <= limit / ITEM,
            "unbounded ingestion while WAL blocked"
        );
        let mut put = Box::pin(db.put((accepted as u64).to_be_bytes(), vec![accepted as u8; ITEM]));
        tokio::select! {
            handle=&mut put=>{
                accepted+=1;
                assert_eq!(handle.unwrap().seqnum(),accepted as u64);
            }
            ()=async{
                while metric(&metrics,COUNT)==0{
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            }=>break put,
        }
    };
    let estimated = metric(&metrics, SIZE);
    assert!(estimated >= limit as u64);
    assert!(futures_util::poll!(queued.as_mut()).is_pending());
    assert!(futures_util::poll!(std::pin::pin!(first.await_durable())).is_pending());
    let end = usage::Usage::now();
    println!(
        "PRESSURE limit={limit} accepted={accepted} data_bytes={} estimated={estimated} process_peak_rss={} cpu_us={} os_written={}",
        accepted * ITEM,
        end.peak,
        end.user - before.user + end.system - before.system,
        end.written - before.written
    );
    drop(hold);
    let resumed = timeout(STEP, queued.as_mut())
        .await
        .expect("backpressure never released")
        .unwrap();
    drop(queued);
    assert_eq!(resumed.seqnum(), accepted as u64 + 1);
    timeout(STEP, resumed.await_durable())
        .await
        .expect("no WAL confirmation")
        .unwrap();
    first.await_durable().await.unwrap();
    db.close().await.unwrap();
    drop(db);
    let opened = build().build().await.unwrap();
    for n in 0..=accepted {
        let observed = opened.get((n as u64).to_be_bytes()).await.unwrap().unwrap();
        assert!(observed.as_ref() == vec![n as u8; ITEM]);
    }
    opened.close().await.unwrap();
    accepted
}

#[tokio::test]
async fn slate_stops_and_resumes_when_the_wal_is_held() {
    let a = timeout(Duration::from_secs(15), press(128 * 1024))
        .await
        .expect("small budget");
    let b = timeout(Duration::from_secs(15), press(512 * 1024))
        .await
        .expect("larger budget");
    assert!(b > a);
}
