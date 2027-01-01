//! Compare native synchronous APIs under identical logical input. The
//! experiment is independent of any ahadb driver or product format.
mod usage;

use raft_engine::{Config, Engine, LogBatch, MessageExt, ReadableSize, RecoveryMode, ValueCodec};
use rocksdb::{
    DB, DBCompressionType, DBRecoveryMode, IteratorMode, Options, WriteBatch, WriteOptions,
    statistics::Ticker,
};
use std::fs;
use std::os::unix::fs::MetadataExt;
use std::os::unix::process::ExitStatusExt;
use std::path::Path;
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};
use tempfile::tempdir;

const CHILD: &str = "AHADB_LOG_COMPARISON";
const GROUPS: [u64; 2] = [7, 8];
const WARM: u64 = 16;
const SAMPLE: u64 = 256;
const ROUNDS: usize = 4;

#[derive(Clone, Copy, Debug)]
enum Backend {
    Raft,
    Rocks,
}
#[derive(Clone, Copy, Debug)]
enum Load {
    Small,
    Grouped,
}

impl Load {
    fn width(self) -> u64 {
        match self {
            Self::Small => 1,
            Self::Grouped => 4,
        }
    }
    fn lengths(self) -> (usize, usize) {
        match self {
            Self::Small => (512, 64),
            Self::Grouped => (4096, 256),
        }
    }
    fn record(self, group: u64, index: u64) -> Vec<u8> {
        let (delta, reply) = self.lengths();
        let mut bytes = Vec::with_capacity(24 + delta + reply);
        bytes.extend_from_slice(&key(group, index));
        bytes.extend_from_slice(&(delta as u32).to_be_bytes());
        bytes.extend_from_slice(&(reply as u32).to_be_bytes());
        bytes.resize(24 + delta, (group ^ index) as u8);
        bytes.extend_from_slice(&index.to_be_bytes());
        bytes.resize(24 + delta + reply, !(group ^ index) as u8);
        bytes
    }
    fn batch(self, number: u64) -> [Vec<Vec<u8>>; 2] {
        let start = number * self.width();
        GROUPS.map(|group| {
            (1..=self.width())
                .map(|step| self.record(group, start + step))
                .collect()
        })
    }
    fn logical_bytes(self) -> u64 {
        // Both group heads are part of each write. Charge a 16-byte logical
        // key for each entry even if the engine stores an implicit index.
        let (delta, reply) = self.lengths();
        SAMPLE * GROUPS.len() as u64 * (self.width() * (16 + 24 + delta + reply) as u64 + 16 + 8)
    }
}

fn key(group: u64, index: u64) -> [u8; 16] {
    let mut result = [0; 16];
    result[..8].copy_from_slice(&group.to_be_bytes());
    result[8..].copy_from_slice(&index.to_be_bytes());
    result
}

// The exact same byte vector is a native Raft entry and a RocksDB value.
struct Raw;
impl ValueCodec<Vec<u8>> for Raw {
    fn encode_to(bytes: &Vec<u8>, buf: &mut Vec<u8>) -> raft_engine::Result<()> {
        buf.extend_from_slice(bytes);
        Ok(())
    }
    fn decode(bytes: &[u8]) -> raft_engine::Result<Vec<u8>> {
        Ok(bytes.to_vec())
    }
}
impl MessageExt<Raw> for Raw {
    type Entry = Vec<u8>;
    fn index(bytes: &Vec<u8>) -> u64 {
        u64::from_be_bytes(bytes[8..16].try_into().unwrap())
    }
}

struct Rocks {
    db: DB,
    options: Options,
    write: WriteOptions,
}
enum Store {
    Raft(Box<Engine>),
    Rocks(Box<Rocks>),
}
type Pair = (Vec<u8>, Vec<u8>);

impl Store {
    fn open(backend: Backend, dir: &Path, fresh: bool) -> Self {
        assert_eq!(dir.exists(), !fresh);
        match backend {
            Backend::Raft => {
                let cfg = Config {
                    dir: dir.to_str().unwrap().to_owned(),
                    recovery_mode: RecoveryMode::AbsoluteConsistency,
                    enable_log_recycle: false,
                    batch_compression_threshold: ReadableSize(0),
                    ..Config::default()
                };
                Self::Raft(Box::new(Engine::open(cfg).unwrap()))
            }
            Backend::Rocks => {
                let mut options = Options::default();
                options.create_if_missing(fresh);
                options.set_error_if_exists(fresh);
                options.set_paranoid_checks(true);
                options.set_wal_recovery_mode(DBRecoveryMode::AbsoluteConsistency);
                options.set_track_and_verify_wals_in_manifest(true);
                options.set_use_fsync(true);
                options.set_manual_wal_flush(false);
                options.set_compression_type(DBCompressionType::None);
                options.set_wal_compression_type(DBCompressionType::None);
                options.set_max_background_jobs(2);
                options.set_max_open_files(64);
                options.set_write_buffer_size(32 * 1024 * 1024);
                options.enable_statistics();
                let mut write = WriteOptions::default();
                write.disable_wal(false);
                write.set_sync(true);
                let db = DB::open(&options, dir).unwrap();
                Self::Rocks(Box::new(Rocks { db, options, write }))
            }
        }
    }
    fn append(&self, load: Load, number: u64) -> u64 {
        let items = load.batch(number);
        let high = ((number + 1) * load.width()).to_be_bytes();
        match self {
            Self::Raft(engine) => {
                let mut batch = LogBatch::default();
                for (group, records) in GROUPS.into_iter().zip(&items) {
                    batch.add_entries_with::<Raw, Raw>(group, records).unwrap();
                    batch
                        .put(group, key(group, 0).to_vec(), high.to_vec())
                        .unwrap();
                }
                engine.write(&mut batch, true).unwrap() as u64
            }
            Self::Rocks(store) => {
                let mut batch = WriteBatch::default();
                for (group, records) in GROUPS.into_iter().zip(&items) {
                    for value in records {
                        batch.put(&value[..16], value);
                    }
                    batch.put(key(group, 0), high);
                }
                let encoded = batch.size_in_bytes() as u64;
                store.db.write_opt(batch, &store.write).unwrap();
                encoded
            }
        }
    }

    fn counters(&self) -> Option<(u64, u64)> {
        match self {
            Self::Raft(_) => None,
            Self::Rocks(store) => Some((
                store.options.get_ticker_count(Ticker::WalFileSynced),
                store.options.get_ticker_count(Ticker::WalFileBytes),
            )),
        }
    }

    fn rows(&self, load: Load, batches: u64) -> Box<dyn Iterator<Item = Pair> + '_> {
        let last = load.width() * batches;
        match self {
            Self::Raft(engine) => {
                let mut ids = engine.raft_groups();
                ids.sort_unstable();
                assert_eq!(ids, GROUPS);
                for group in GROUPS {
                    assert_eq!(engine.first_index(group), Some(1));
                    assert_eq!(engine.last_index(group), Some(last));
                    let mut keys = Vec::new();
                    engine
                        .scan_raw_messages(group, None, None, false, |k, _| {
                            keys.push(k.to_vec());
                            true
                        })
                        .unwrap();
                    assert_eq!(keys, [key(group, 0)]);
                }
                Box::new(GROUPS.into_iter().flat_map(move |group| {
                    (0..=last).map(move |index| {
                        let k = key(group, index);
                        let value = if index == 0 {
                            engine.get(group, &k).unwrap()
                        } else {
                            engine
                                .get_entry_with::<Raw, Raw>(group, index)
                                .unwrap()
                                .unwrap()
                        };
                        (k.to_vec(), value)
                    })
                }))
            }
            Self::Rocks(store) => {
                assert_eq!(
                    store.db.latest_sequence_number(),
                    (last + batches) * GROUPS.len() as u64
                );
                Box::new(store.db.iterator(IteratorMode::Start).map(|r| {
                    let (k, v) = r.unwrap();
                    (k.into_vec(), v.into_vec())
                }))
            }
        }
    }
}

#[derive(Debug, Eq, PartialEq)]
enum Fault {
    Missing,
    Order,
    Progress,
    Data,
    Extra,
}

fn verify(mut rows: impl Iterator<Item = Pair>, load: Load, batches: u64) -> Result<(), Fault> {
    let last = load.width() * batches;
    for group in GROUPS {
        for index in 0..=last {
            let (k, value) = rows.next().ok_or(Fault::Missing)?;
            if k != key(group, index) {
                return Err(Fault::Order);
            }
            if index == 0 {
                if value != last.to_be_bytes() {
                    return Err(Fault::Progress);
                }
            } else if value != load.record(group, index) {
                return Err(Fault::Data);
            }
        }
    }
    if rows.next().is_some() {
        return Err(Fault::Extra);
    }
    Ok(())
}

#[derive(Default)]
struct Files {
    count: u64,
    bytes: u64,
    allocated: u64,
    wal: u64,
}

fn files(root: &Path) -> Files {
    let mut total = Files::default();
    for file in fs::read_dir(root).unwrap() {
        let file = file.unwrap();
        let meta = file.metadata().unwrap();
        assert!(meta.is_file());
        let path = file.path();
        let ext = path.extension().and_then(|s| s.to_str()).unwrap_or("");
        assert_ne!(ext, "sst", "run unexpectedly flushed the memtable");
        if matches!(ext, "raftlog" | "log") {
            total.wal += meta.len();
        }
        total.count += 1;
        total.bytes += meta.len();
        total.allocated += meta.blocks() * 512;
    }
    total
}

fn percentile(sorted: &[u128], rank: usize) -> u128 {
    sorted[(sorted.len() * rank).div_ceil(100) - 1]
}

fn run_writer(root: &Path, backend: Backend, load: Load) -> ! {
    let dir = root.join("db");
    let store = Store::open(backend, &dir, true);
    for i in 0..WARM {
        assert!(store.append(load, i) > 0);
    }
    let before = files(&dir);
    let initial = store.counters();
    let mut elapsed = Vec::with_capacity(SAMPLE as usize);
    let mut encoded = 0;
    let start = usage::Usage::now();
    let whole = Instant::now();
    for i in WARM..WARM + SAMPLE {
        let t = Instant::now();
        let bytes = store.append(load, i);
        elapsed.push(t.elapsed().as_nanos());
        assert!(bytes > 0);
        encoded += bytes;
    }
    let wall = whole.elapsed().as_micros();
    let end = usage::Usage::now();
    let after = files(&dir);
    let wal = after.wal.checked_sub(before.wal).unwrap();
    assert!(wal > 0);
    if let Some((syncs, bytes)) = initial {
        let (s, b) = store.counters().unwrap();
        assert_eq!(s - syncs, SAMPLE);
        assert_eq!(b - bytes, encoded);
    } else {
        assert_eq!(wal, encoded);
    }
    elapsed.sort_unstable();
    let p50 = percentile(&elapsed, 50);
    let p99 = percentile(&elapsed, 99);
    assert!(wall > 0 && p50 > 0 && p50 <= p99);
    let entries = SAMPLE * load.width() * GROUPS.len() as u64;
    let row = format!(
        "{backend:?},{load:?},{SAMPLE},{entries},{},{p50},{p99},{wall},{},{},{},{encoded},{wal},{},{},{},{},{}",
        load.logical_bytes(),
        end.user - start.user,
        end.system - start.system,
        end.peak,
        after.bytes as i128 - before.bytes as i128,
        after.allocated as i128 - before.allocated as i128,
        end.written.checked_sub(start.written).unwrap(),
        after.count,
        after.bytes
    );
    fs::write(root.join("pending"), row).unwrap();
    fs::rename(root.join("pending"), root.join("observed")).unwrap();
    loop {
        thread::park();
    }
}

fn kill_writer(root: &Path, backend: Backend, load: Load) -> String {
    let mut child = Command::new(std::env::current_exe().unwrap())
        .current_dir(root)
        .env(CHILD, format!("{backend:?}-{load:?}"))
        .env("AHADB_LOG_DIR", root.canonicalize().unwrap())
        .args([
            "--exact",
            "paired_log_comparison",
            "--test-threads=1",
            "--nocapture",
        ])
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(60);
    let marker = root.join("observed");
    while !marker.exists() {
        assert!(
            child.try_wait().unwrap().is_none(),
            "writer exited before completing {backend:?}-{load:?}"
        );
        if Instant::now() >= deadline {
            child.kill().unwrap();
            child.wait().unwrap();
            panic!("writer timeout {backend:?}-{load:?}");
        }
        thread::sleep(Duration::from_millis(5));
    }
    child.kill().unwrap();
    assert_eq!(child.wait().unwrap().signal(), Some(9));
    let row = fs::read_to_string(marker).unwrap();
    assert!(row.starts_with(&format!("{backend:?},{load:?},{SAMPLE},")));
    row
}

#[test]
fn paired_log_comparison() {
    if let Ok(task) = std::env::var(CHILD) {
        let root = std::env::current_dir().unwrap();
        assert_eq!(root.as_os_str(), std::env::var_os("AHADB_LOG_DIR").unwrap());
        for backend in [Backend::Raft, Backend::Rocks] {
            for load in [Load::Small, Load::Grouped] {
                if task == format!("{backend:?}-{load:?}") {
                    run_writer(&root, backend, load);
                }
            }
        }
        panic!("unexpected writer case");
    }
    println!(
        "LOG_MODE,{},{}",
        std::env::consts::OS,
        if cfg!(any(feature = "std-fs", target_os = "linux")) {
            "raft-std-fs"
        } else {
            "raft-unix"
        }
    );
    println!(
        "LOG_HEADER,round,position,backend,load,batches,entries,logical_b,p50_ns,p99_ns,wall_us,user_us,sys_us,peak_rss_b,encoded_b,wal_growth_b,file_growth_b,allocated_growth_b,os_written_b,files,total_file_b,reopen_us,verify_us"
    );
    let mut cases = 0;
    for round in 0..ROUNDS {
        let mut loads = [Load::Small, Load::Grouped];
        if round >= ROUNDS / 2 {
            loads.reverse();
        }
        let mut engines = [Backend::Raft, Backend::Rocks];
        if round % 2 == 1 {
            engines.reverse();
        }
        for load in loads {
            for (position, backend) in engines.into_iter().enumerate() {
                let root = tempdir().unwrap();
                let row = kill_writer(root.path(), backend, load);
                let open = Instant::now();
                let reopened = Store::open(backend, &root.path().join("db"), false);
                let reopen_us = open.elapsed().as_micros();
                let check = Instant::now();
                verify(reopened.rows(load, WARM + SAMPLE), load, WARM + SAMPLE).unwrap();
                let verify_us = check.elapsed().as_micros();
                println!(
                    "LOG_RESULT,{},{},{row},{reopen_us},{verify_us}",
                    round + 1,
                    position + 1
                );
                cases += 1;
            }
        }
    }
    assert_eq!(cases, 4 * ROUNDS);
}

#[test]
fn checker_rejects_reordered_or_incomplete_results() {
    let load = Load::Grouped;
    for backend in [Backend::Raft, Backend::Rocks] {
        let root = tempdir().unwrap();
        let db = Store::open(backend, &root.path().join("db"), true);
        db.append(load, 0);
        let mut rows: Vec<_> = db.rows(load, 1).collect();
        let check = |input: &[Pair]| verify(input.iter().cloned(), load, 1);
        assert_eq!(check(&rows), Ok(()));
        rows[0].1[0] ^= 1;
        assert_eq!(check(&rows), Err(Fault::Progress));
        rows[0].1[0] ^= 1;
        rows.swap(1, 2);
        assert_eq!(check(&rows), Err(Fault::Order));
        rows.swap(1, 2);
        *rows[1].1.last_mut().unwrap() ^= 1;
        assert_eq!(check(&rows), Err(Fault::Data));
        *rows[1].1.last_mut().unwrap() ^= 1;
        rows.push(rows[0].clone());
        assert_eq!(check(&rows), Err(Fault::Extra));
        rows.truncate(rows.len() - 2);
        assert_eq!(check(&rows), Err(Fault::Missing));
    }
    assert_eq!(percentile(&[1, 2, 3, 9], 50), 2);
    assert_eq!(percentile(&[1, 2, 3, 9], 99), 9);
}
