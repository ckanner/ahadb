//! Upstream RocksDB only. No ahadb executable or durability decision is linked.
use rocksdb::{
    DB, DBCompressionType, DBRecoveryMode, ErrorKind, IteratorMode, Options, WriteBatch,
    WriteOptions, statistics::Ticker,
};
use std::fs::{self, File, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::process::{self, Command, Stdio};
use std::time::{Duration, Instant};
use tempfile::tempdir;

const GROUP: u64 = 7;
const KEY: &[u8] = b"durability-probe";
const VALUE: &[u8] = &[0x53; 8192];
const OTHER: &[u8] = b"second group";
const ROLE: &str = "AHADB_ROCKS_DURABILITY_CHILD";
const COMPLETE: i32 = 83;

fn key(group: u64) -> Vec<u8> {
    [&group.to_be_bytes()[..], KEY].concat()
}

fn batch() -> WriteBatch {
    let mut batch = WriteBatch::default();
    batch.put(key(GROUP), VALUE);
    batch.put(key(GROUP + 1), OTHER);
    assert_eq!(batch.len(), 2);
    batch
}

fn options(fresh: bool) -> Options {
    let mut opts = Options::default();
    opts.create_if_missing(fresh);
    opts.set_error_if_exists(fresh);
    opts.set_paranoid_checks(true);
    opts.set_wal_recovery_mode(DBRecoveryMode::AbsoluteConsistency);
    opts.set_track_and_verify_wals_in_manifest(true);
    assert!(opts.get_track_and_verify_wals_in_manifest());
    opts.set_manual_wal_flush(false);
    opts.set_compression_type(DBCompressionType::None);
    opts.set_max_background_jobs(2);
    opts.set_max_open_files(64);
    opts.set_write_buffer_size(2 * 1024 * 1024);
    opts.enable_statistics();
    opts
}

fn write_options(sync: bool) -> WriteOptions {
    let mut opts = WriteOptions::default();
    opts.disable_wal(false);
    opts.set_sync(sync);
    opts
}

fn verify_contents(db: &DB) {
    assert_eq!(db.latest_sequence_number(), 2);
    assert_eq!(db.get(key(GROUP)).unwrap().as_deref(), Some(VALUE));
    assert_eq!(db.get(key(GROUP + 1)).unwrap().as_deref(), Some(OTHER));
    assert_eq!(db.get(key(GROUP + 2)).unwrap(), None);
    let keys: Vec<_> = db
        .iterator(IteratorMode::Start)
        .map(|item| item.unwrap().0.to_vec())
        .collect();
    assert_eq!(keys, [key(GROUP), key(GROUP + 1)]);
}

// Library metrics, not a syscall tracer. Take both readings before dropping DB.
fn write_two(db: &DB, opts: &Options, sync: bool) {
    let b = batch();
    let before = opts.get_ticker_count(Ticker::WalFileSynced);
    let bytes = opts.get_ticker_count(Ticker::WalFileBytes);
    let writes = opts.get_ticker_count(Ticker::WriteWithWal);
    let size = b.size_in_bytes() as u64;
    db.write_opt(b, &write_options(sync)).unwrap();
    let delta = opts.get_ticker_count(Ticker::WalFileSynced) - before;
    assert_eq!(delta, u64::from(sync));
    assert_eq!(opts.get_ticker_count(Ticker::WriteWithWal) - writes, 1);
    assert_eq!(opts.get_ticker_count(Ticker::WalFileBytes) - bytes, size);
    verify_contents(db);
    println!("write(nonempty, sync={sync}) batches=1 batch_bytes={size} wal_sync_delta={delta}");
}

#[test]
fn standalone_sync() {
    let dir = tempdir().unwrap();
    let opts = options(true);
    let db = DB::open(&opts, dir.path()).unwrap();
    write_two(&db, &opts, false);
    let before = opts.get_ticker_count(Ticker::WalFileSynced);
    let bytes = opts.get_ticker_count(Ticker::WalFileBytes);
    db.flush_wal(true).unwrap();
    assert_eq!(opts.get_ticker_count(Ticker::WalFileSynced), before + 1);
    assert_eq!(opts.get_ticker_count(Ticker::WalFileBytes), bytes);
    verify_contents(&db);
}

#[test]
fn sync_with_disabled_wal_is_rejected_before_mutation() {
    let dir = tempdir().unwrap();
    let opts = options(true);
    let db = DB::open(&opts, dir.path()).unwrap();
    let mut invalid = write_options(true);
    invalid.disable_wal(true);
    let before = opts.get_ticker_count(Ticker::WalFileBytes);
    let error = db.write_opt(batch(), &invalid).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidArgument);
    assert!(
        error.to_string().contains("Sync writes has to enable WAL"),
        "{error}"
    );
    assert_eq!(opts.get_ticker_count(Ticker::WalFileBytes), before);
    assert_eq!(db.latest_sequence_number(), 0);
    assert!(db.iterator(IteratorMode::Start).next().is_none());
}

fn expect_missing(path: &Path) {
    let error = DB::open(&options(false), path).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidArgument);
    assert!(
        error.to_string().contains("create_if_missing is false"),
        "{error}"
    );
    // The wrapper itself may create a directory and RocksDB may write a LOG.
    assert!(!path.join("CURRENT").exists());
}

#[test]
fn missing_store_cannot_bootstrap_on_reopen() {
    let dir = tempdir().unwrap();
    expect_missing(&dir.path().join("absent"));
    let (path, log) = checked_sample(dir.path());
    let wal = fs::read(&log).unwrap();
    let error = DB::open(&options(true), &path).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidArgument);
    assert!(
        error.to_string().contains("error_if_exists is true"),
        "{error}"
    );
    fs::remove_file(path.join("CURRENT")).unwrap();
    expect_missing(&path);
    assert_eq!(fs::read(log).unwrap(), wal);
}

fn append_then_exit() -> ! {
    let path = Path::new("store");
    fs::create_dir(path).unwrap();
    let opts = options(true);
    let db = DB::open(&opts, path).unwrap();
    write_two(&db, &opts, true);
    println!("\nack_sequence={}", db.latest_sequence_number());
    std::io::stdout().flush().unwrap();
    process::exit(COMPLETE); // do not flush memtables or close the engine
}

fn run_child(dir: &Path) -> PathBuf {
    let stdout = dir.join("child.out");
    let mut child = Command::new(std::env::current_exe().unwrap())
        .current_dir(dir)
        .env(ROLE, dir.canonicalize().unwrap())
        .args([
            "--exact",
            "nonempty_sync_and_restart",
            "--nocapture",
            "--test-threads=1",
        ])
        .stdout(Stdio::from(File::create(&stdout).unwrap()))
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    let status = loop {
        if let Some(result) = child.try_wait().unwrap() {
            break result;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            child.wait().unwrap();
            panic!("RocksDB child exceeded 20 seconds");
        }
        std::thread::sleep(Duration::from_millis(10));
    };
    let trace = fs::read_to_string(stdout).unwrap();
    assert_eq!(status.code(), Some(COMPLETE), "{trace}");
    let seq: Vec<_> = trace
        .lines()
        .filter_map(|s| s.strip_prefix("ack_sequence="))
        .collect();
    assert_eq!(seq, ["2"]);
    print!("{trace}");
    dir.join("store")
}

fn active_log(path: &Path) -> PathBuf {
    let mut logs = Vec::new();
    for entry in fs::read_dir(path).unwrap() {
        let file = entry.unwrap().path();
        assert!(!file.extension().is_some_and(|ext| ext == "sst"));
        if file.extension().is_some_and(|ext| ext == "log") {
            logs.push(file);
        }
    }
    assert_eq!(logs.len(), 1);
    let size = fs::metadata(&logs[0]).unwrap().len();
    assert!(size > VALUE.len() as u64 && size < 1024 * 1024);
    logs.pop().unwrap()
}

#[test]
fn nonempty_sync_and_restart() {
    if std::env::var_os(ROLE).is_some() {
        assert_eq!(
            std::env::current_dir().unwrap(),
            PathBuf::from(std::env::var_os(ROLE).unwrap())
        );
        append_then_exit();
    }
    let dir = tempdir().unwrap();
    let path = run_child(dir.path());
    let log = active_log(&path);
    println!("WAL length={}", fs::metadata(log).unwrap().len());
    verify_contents(&DB::open(&options(false), path).unwrap());
}

// Validate the exact same original files in a sibling copy, keeping the
// candidate for fault injection untouched by any recovery-side mutations.
fn checked_sample(dir: &Path) -> (PathBuf, PathBuf) {
    let path = run_child(dir);
    let log = active_log(&path);
    let pristine = dir.join("witness");
    fs::create_dir(&pristine).unwrap();
    for entry in fs::read_dir(&path).unwrap() {
        let entry = entry.unwrap();
        assert!(entry.file_type().unwrap().is_file());
        fs::copy(entry.path(), pristine.join(entry.file_name())).unwrap();
    }
    verify_contents(&DB::open(&options(false), &pristine).unwrap());
    (path, log)
}

#[test]
fn strict_wal_checksum_control() {
    let dir = tempdir().unwrap();
    let (path, log) = checked_sample(dir.path());
    let mut bytes = fs::read(&log).unwrap();
    let hits: Vec<_> = bytes
        .windows(VALUE.len())
        .enumerate()
        .filter_map(|(index, b)| (b == VALUE).then_some(index))
        .collect();
    assert_eq!(hits.len(), 1);
    let offset = hits[0] + VALUE.len() / 2;
    let mut file = OpenOptions::new().write(true).open(&log).unwrap();
    file.seek(SeekFrom::Start(offset as u64)).unwrap();
    file.write_all(&[bytes[offset] ^ 1]).unwrap();
    file.sync_all().unwrap();
    drop(file);
    bytes[offset] ^= 1;
    assert_eq!(fs::read(log).unwrap(), bytes);
    let error = DB::open(&options(false), path).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Corruption);
    assert!(error.to_string().contains("checksum mismatch"), "{error}");
}

#[test]
fn strict_truncated_record_control() {
    let dir = tempdir().unwrap();
    let (path, log) = checked_sample(dir.path());
    let bytes = fs::read(&log).unwrap();
    let file = OpenOptions::new().write(true).open(&log).unwrap();
    file.set_len((VALUE.len() / 2) as u64).unwrap();
    file.sync_all().unwrap();
    drop(file);
    assert_eq!(fs::read(log).unwrap(), &bytes[..4096]);
    let error = DB::open(&options(false), path).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Corruption);
    assert!(
        error.to_string().contains("truncated record body"),
        "{error}"
    );
}

#[test]
fn missing_live_wal_is_not_a_complete_recovery() {
    let dir = tempdir().unwrap();
    let (path, log) = checked_sample(dir.path());
    fs::remove_file(log).unwrap();
    // An open DB is insufficient evidence of the last acknowledged sequence.
    let db = DB::open(&options(false), path).unwrap();
    assert_eq!(db.latest_sequence_number(), 0);
    assert!(db.iterator(IteratorMode::Start).next().is_none());
    println!("missing live WAL: open succeeded, sequence=0, expected=2");
}

#[test]
fn empty_sync_batch() {
    let dir = tempdir().unwrap();
    let opts = options(true);
    let db = DB::open(&opts, dir.path()).unwrap();
    write_two(&db, &opts, false);
    let before = opts.get_ticker_count(Ticker::WalFileSynced);
    let size = opts.get_ticker_count(Ticker::WalFileBytes);
    let empty = WriteBatch::default();
    assert!(empty.is_empty());
    let header = empty.size_in_bytes() as u64;
    db.write_opt(empty, &write_options(true)).unwrap();
    let delta = opts.get_ticker_count(Ticker::WalFileSynced) - before;
    let extra = opts.get_ticker_count(Ticker::WalFileBytes) - size;
    println!("write(empty,true) batch_bytes={extra} wal_sync_delta={delta}");
    assert_eq!(delta, 1);
    assert_eq!(extra, header);
    verify_contents(&db);
}

#[test]
fn strict_zero_tail_control() {
    let dir = tempdir().unwrap();
    let (path, log) = checked_sample(dir.path());
    let mut bytes = fs::read(&log).unwrap();
    let mut file = OpenOptions::new().append(true).open(&log).unwrap();
    file.write_all(&[0; 4096]).unwrap();
    file.sync_all().unwrap();
    drop(file);
    bytes.extend_from_slice(&[0; 4096]);
    assert_eq!(fs::read(log).unwrap(), bytes);
    verify_contents(&DB::open(&options(false), path).unwrap());
}
