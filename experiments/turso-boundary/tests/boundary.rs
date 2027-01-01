//! Real Turso MVCC integration checks. No application data or cloud endpoints.

mod observe;

use std::{
    collections::HashSet,
    fs,
    path::Path,
    sync::{
        Arc, Mutex,
        mpsc::{self, RecvTimeoutError},
    },
    thread,
    time::Duration,
};

use observe::Recorder;
use turso_core::{
    Connection, Database, LimboError, OpenOptions, PlatformIO, SqliteDialect,
    mvcc::persistent_storage::DurableStorage,
};

const STEP_TIMEOUT: Duration = Duration::from_secs(10);
type Conn = Arc<Connection>;
type Rows = Vec<Vec<i64>>;

// The engine itself can block before a worker reaches either barrier. Keep
// each test bounded independently of worker progress and of libtest ordering.
fn bounded(body: fn(&Path)) {
    let (done, finished) = mpsc::channel();
    let worker = thread::spawn(move || {
        let tmp = tempfile::tempdir().unwrap();
        body(tmp.path());
        tmp.close().unwrap();
        done.send(()).unwrap();
    });
    if finished.recv_timeout(Duration::from_secs(45)) == Err(RecvTimeoutError::Timeout) {
        panic!("Turso probe exceeded the 45 s deadline");
    }
    worker.join().unwrap();
}

fn rows(conn: &Conn, sql: &str) -> Rows {
    conn.prepare(sql)
        .unwrap()
        .run_collect_rows()
        .unwrap()
        .iter()
        .map(|row| row.iter().map(|v| v.as_int().unwrap()).collect())
        .collect()
}

fn full(db: &Arc<Database>) -> Conn {
    let conn = db.connect().unwrap();
    assert!(conn.mvcc_enabled());
    conn.execute("PRAGMA synchronous=FULL").unwrap();
    assert_eq!(rows(&conn, "PRAGMA synchronous"), [[2]]);
    conn.execute("PRAGMA mvcc_group_commit=ON").unwrap();
    assert_eq!(rows(&conn, "PRAGMA mvcc_group_commit"), [[1]]);
    conn
}

fn open(path: &Path) -> Arc<Database> {
    Database::open(
        Arc::new(PlatformIO::new().unwrap()),
        path.to_str().unwrap(),
        OpenOptions::new(Arc::new(SqliteDialect)),
    )
    .unwrap()
}

fn base_image(dir: &Path, n: usize) -> Vec<u8> {
    let path = dir.join("seed.db");
    let db = open(&path);
    let conn = db.connect().unwrap();
    conn.pragma_update("journal_mode", "'mvcc'").unwrap();
    conn.execute("PRAGMA synchronous=FULL").unwrap();
    conn.execute("CREATE TABLE anchor(id INTEGER PRIMARY KEY, revision INTEGER)")
        .unwrap();
    conn.execute("INSERT INTO anchor VALUES(1,7)").unwrap();
    conn.execute("CREATE TABLE tasks(id INTEGER PRIMARY KEY, n INTEGER, stamp INTEGER)")
        .unwrap();
    conn.execute(
        "CREATE TABLE journal(req INTEGER PRIMARY KEY, task INTEGER, stamp INTEGER, body BLOB)",
    )
    .unwrap();
    conn.execute("BEGIN CONCURRENT").unwrap();
    for id in 1..=n {
        conn.execute(format!("INSERT INTO tasks VALUES({id},0,0)"))
            .unwrap();
    }
    conn.execute("COMMIT").unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    conn.close().unwrap();
    drop(conn);
    drop(db);
    for suffix in ["seed.db-log", "seed.db-wal"] {
        let sidecar = dir.join(suffix);
        if sidecar.try_exists().unwrap() {
            assert_eq!(fs::metadata(sidecar).unwrap().len(), 0);
        }
    }
    fs::read(path).unwrap()
}

fn pin(conn: &Conn) {
    conn.execute("BEGIN CONCURRENT").unwrap();
    assert_eq!(rows(conn, "SELECT revision FROM anchor WHERE id=1"), [[7]]);
    assert!(!conn.get_auto_commit());
}

fn check_unmodified(conn: &Conn, n: usize) {
    let original: Rows = (1..=n as i64).map(|id| vec![id, 0, 0]).collect();
    assert_eq!(
        rows(conn, "SELECT id,n,stamp FROM tasks ORDER BY id"),
        original
    );
    assert_eq!(rows(conn, "SELECT count(*) FROM journal"), [[0]]);
}

fn claim(conn: &Conn, id: usize) -> Vec<i64> {
    pin(conn);
    let mut result = rows(
        conn,
        &format!(
            "UPDATE tasks SET n=n+1, stamp=random() WHERE id={id} AND n=0 RETURNING id,n,stamp"
        ),
    );
    assert_eq!(result.len(), 1);
    let claim = result.pop().unwrap();
    assert_eq!(&claim[..2], &[id as i64, 1]);
    conn.execute(format!(
        "INSERT INTO journal SELECT id+1000,id,stamp,zeroblob(1024) FROM tasks WHERE id={id}"
    ))
    .unwrap();
    // No second writer's task or journal entry is visible inside this transaction.
    assert_eq!(
        rows(conn, "SELECT id,n,stamp FROM tasks WHERE n=1"),
        std::slice::from_ref(&claim)
    );
    assert_eq!(
        rows(conn, "SELECT task,stamp FROM journal"),
        [[id as i64, claim[2]]]
    );
    assert!(!conn.get_auto_commit());
    claim
}

fn schedule(db: &Arc<Database>, count: usize, serial: bool) -> (Rows, HashSet<thread::ThreadId>) {
    let observer = full(db);
    let (ready, arrivals) = mpsc::channel();
    let (wrote, writes) = mpsc::channel();
    let single_writer = Arc::new(Mutex::new(()));
    let mut threads = Vec::new();
    for id in 1..=count {
        let conn = full(db);
        let single_writer = single_writer.clone();
        let (ready, wrote) = (ready.clone(), wrote.clone());
        threads.push(thread::spawn(move || {
            ready.send(thread::current().id()).unwrap();
            let _exclusive = serial.then(|| single_writer.lock().unwrap());
            let (release, proceed) = mpsc::channel();
            wrote.send((claim(&conn, id), release)).unwrap();
            let sql = proceed.recv_timeout(STEP_TIMEOUT).unwrap();
            conn.execute(sql).unwrap();
        }));
    }
    drop(ready);
    drop(wrote);
    let workers: HashSet<_> = (0..count)
        .map(|_| arrivals.recv_timeout(STEP_TIMEOUT).unwrap())
        .collect();
    assert_eq!(workers.len(), count);
    let mut pending = vec![writes.recv_timeout(STEP_TIMEOUT).unwrap()];
    if serial {
        // Start the negative deadline only after a real transaction has written.
        // The missing second writer must time out, not disconnect or fail SQL.
        assert_eq!(count, 2);
        assert!(matches!(
            writes.recv_timeout(Duration::from_millis(100)),
            Err(RecvTimeoutError::Timeout)
        ));
        check_unmodified(&observer, count);
        pending[0].1.send("ROLLBACK").unwrap();
        pending.push(writes.recv_timeout(STEP_TIMEOUT).unwrap());
        pending[1].1.send("ROLLBACK").unwrap();
    } else {
        while pending.len() < count {
            pending.push(writes.recv_timeout(STEP_TIMEOUT).unwrap());
        }
        check_unmodified(&observer, count);
        for (_, release) in &pending {
            release.send("COMMIT").unwrap();
        }
    }
    for t in threads {
        t.join().unwrap();
    }
    let mut claims: Rows = pending.into_iter().map(|(row, _)| row).collect();
    claims.sort_unstable();
    assert_eq!(
        claims.iter().map(|row| row[0]).collect::<Vec<_>>(),
        (1..=count as i64).collect::<Vec<_>>()
    );
    (claims, workers)
}

fn checked_log(recorder: &Recorder, path: &Path, count: usize) -> Vec<u8> {
    let end = recorder.logical_log_offset();
    let seen = recorder.seen.lock().unwrap();
    assert_eq!(seen.frames.len(), count);
    assert_eq!(seen.write_completions, count);
    assert_eq!(seen.advances, count);
    assert_eq!(seen.discards, 0);
    assert!((1..=count).contains(&seen.syncs));
    let mut log = Vec::new();
    let mut crc = None;
    for (info, bytes) in &seen.frames {
        assert!(!bytes.is_empty());
        assert_eq!(info.logical_start_offset, log.len() as u64);
        if let Some(previous) = crc {
            assert_eq!(info.start_crc32c, previous);
        }
        crc = Some(info.end_crc32c);
        log.extend_from_slice(bytes);
    }
    assert_eq!(log.len() as u64, end);
    assert_eq!(log, fs::read(path).unwrap());
    log
}

fn check_claims(conn: &Conn, expected: &[Vec<i64>]) {
    assert_eq!(
        rows(conn, "SELECT id,n,stamp FROM tasks ORDER BY id"),
        *expected
    );
    let events: Rows = expected
        .iter()
        .map(|r| vec![r[0] + 1000, r[0], r[2], 1024, 1])
        .collect();
    assert_eq!(
        rows(
            conn,
            "SELECT req,task,stamp,length(body),body=zeroblob(1024) FROM journal ORDER BY req"
        ),
        events
    );
}

#[test]
fn disjoint_writes_reach_both_barriers_and_replay_without_sql() {
    bounded(|dir| {
        const N: usize = 16;
        let seed = base_image(dir, N);
        let path = dir.join("private.db");
        fs::write(&path, &seed).unwrap();
        let (db, recorder) = Recorder::open(path.to_str().unwrap(), N);
        let reader = full(&db);
        let (expected, workers) = schedule(&db, N, false);
        assert_eq!(recorder.preparing(), workers);
        check_claims(&reader, &expected);
        let log = checked_log(&recorder, &dir.join("private.db-log"), N);
        // Private COMMIT does not change a separate public image.
        check_unmodified(&full(&open(&dir.join("seed.db"))), N);

        let replay = |name: &str, bytes: &[u8]| {
            let path = dir.join(name);
            fs::write(&path, &seed).unwrap();
            fs::write(path.with_extension("db-log"), bytes).unwrap();
            full(&open(&path))
        };
        let exact = replay("replay.db", &log);
        check_claims(&exact, &expected);

        // An extra valid commit does not damage any previous receipt. Inspect
        // a separate control row to distinguish it from the requested cut.
        let reference = replay("continued.db", &log);
        pin(&reference);
        reference
            .execute("UPDATE anchor SET revision=8 WHERE id=1")
            .unwrap();
        reference.execute("COMMIT").unwrap();
        let more = fs::read(dir.join("continued.db-log")).unwrap();
        assert!(more.len() > log.len() && more.starts_with(&log));
        let overshot = replay("overshot.db", &more);
        check_claims(&overshot, &expected);
        let anchor = "SELECT revision FROM anchor WHERE id=1";
        assert_eq!(rows(&exact, anchor), [[7]]);
        assert_eq!(rows(&overshot, anchor), [[8]]);

        // A registry that saves the bytes under a different name silently
        // reopens the base image. Turso locates the log via with_extension.
        fs::write(dir.join("misnamed"), &seed).unwrap();
        fs::write(dir.join("misnamed-log"), &log).unwrap();
        check_unmodified(&full(&open(&dir.join("misnamed"))), N);

        // Turso can open a valid prefix. An open alone cannot attest a sealed cut.
        let short = replay("short.db", &log[..log.len() - 1]);
        let remaining = rows(&short, "SELECT id,n,stamp FROM tasks WHERE n=1 ORDER BY id");
        assert_eq!(remaining.len(), N - 1);
        assert!(remaining.iter().all(|row| expected.contains(row)));
        assert_eq!(
            rows(&short, "SELECT count(*) FROM journal"),
            [[N as i64 - 1]]
        );
        assert_eq!(
            rows(
                &short,
                "SELECT count(*) FROM journal j JOIN tasks t ON j.task=t.id WHERE j.stamp=t.stamp AND t.n=1"
            ),
            [[N as i64 - 1]]
        );
    });
}

#[test]
fn single_writer_cannot_pass_the_first_barrier() {
    bounded(|dir| {
        base_image(dir, 2);
        let db = open(&dir.join("seed.db"));
        let observer = full(&db);
        schedule(&db, 2, true);
        check_unmodified(&observer, 2);
    });
}

#[test]
fn real_anchor_read_keeps_other_table_at_pre_commit_snapshot() {
    bounded(|dir| {
        base_image(dir, 1);
        let db = open(&dir.join("seed.db"));
        let pinned = full(&db);
        let deferred = full(&db);
        let other = full(&db);
        pin(&pinned);
        deferred.execute("BEGIN DEFERRED").unwrap();
        pin(&other);
        other.execute("UPDATE tasks SET n=1 WHERE id=1").unwrap();
        other.execute("COMMIT").unwrap();

        let read = "SELECT n FROM tasks WHERE id=1";
        assert_eq!(rows(&other, read), [[1]]);
        assert_eq!(rows(&deferred, read), [[1]]);
        assert_eq!(rows(&pinned, read), [[0]]);
        pinned.execute("ROLLBACK").unwrap();
        deferred.execute("ROLLBACK").unwrap();
        assert_eq!(rows(&pinned, read), [[1]]);
    });
}

fn assert_writer_conflict(conn: &Conn, sql: &str) {
    let result = conn.execute(sql).and_then(|_| conn.execute("COMMIT"));
    assert!(
        matches!(result, Err(LimboError::WriteWriteConflict)),
        "{result:?}"
    );
    if !conn.get_auto_commit() {
        conn.execute("ROLLBACK").unwrap();
    }
}

#[test]
fn two_claimants_on_the_same_task_only_one_can_commit() {
    bounded(|dir| {
        base_image(dir, 1);
        let db = open(&dir.join("seed.db"));
        let winner = full(&db);
        let loser = full(&db);
        pin(&loser);
        let expected = claim(&winner, 1);
        winner.execute("COMMIT").unwrap();
        assert_eq!(rows(&loser, "SELECT n FROM tasks WHERE id=1"), [[0]]);
        assert_writer_conflict(&loser, "UPDATE tasks SET n=2 WHERE id=1");
        check_claims(&loser, &[expected]);
    });
}

#[test]
fn result_without_a_frame_and_rolled_back_write_are_not_receipts() {
    bounded(|dir| {
        let seed = base_image(dir, 1);
        let path = dir.join("noop.db");
        fs::write(&path, seed).unwrap();
        let (db, recorder) = Recorder::open(path.to_str().unwrap(), 0);
        let conn = full(&db);
        let start = recorder.logical_log_offset();
        pin(&conn);
        assert!(rows(&conn, "UPDATE tasks SET n=1 WHERE id<0 RETURNING id").is_empty());
        assert_eq!(rows(&conn, "SELECT random()").len(), 1);
        conn.execute("COMMIT").unwrap();
        claim(&conn, 1);
        conn.execute("ROLLBACK").unwrap();
        check_unmodified(&conn, 1);
        assert_eq!(recorder.logical_log_offset(), start);
        {
            let seen = recorder.seen.lock().unwrap();
            assert!(seen.frames.is_empty());
            assert_eq!(seen.write_completions, 0);
            assert_eq!(seen.advances, 0);
            assert_eq!(seen.syncs, 0);
        }
        // The same observer must actually see a subsequent committing write.
        claim(&conn, 1);
        conn.execute("COMMIT").unwrap();
        checked_log(&recorder, &dir.join("noop.db-log"), 1);
    });
}

fn foreign_key_case(
    dir: &Path,
    seed: &[u8],
    guarded: bool,
    insert_first: bool,
    commit_insert_first: bool,
) {
    let path = dir.join(format!(
        "fk-{guarded}-{insert_first}-{commit_insert_first}.db"
    ));
    fs::write(&path, seed).unwrap();
    let db = open(&path);
    let insert = full(&db);
    let delete = full(&db);
    for conn in [&insert, &delete] {
        conn.execute("PRAGMA foreign_keys=ON").unwrap();
        assert_eq!(rows(conn, "PRAGMA foreign_keys"), [[1]]);
    }
    insert
        .execute("CREATE TABLE parent(id INTEGER PRIMARY KEY, guard INTEGER NOT NULL)")
        .unwrap();
    insert
        .execute(
            "CREATE TABLE child(id INTEGER PRIMARY KEY,p INTEGER NOT NULL REFERENCES parent(id))",
        )
        .unwrap();
    insert.execute("INSERT INTO parent VALUES(1,0)").unwrap();
    let add = "INSERT INTO child VALUES(11,1)";
    let remove = "DELETE FROM parent WHERE id=1";
    let plan = |inserter: bool| {
        let mut actions = [(&insert, add), (&delete, remove)];
        if !inserter {
            actions.reverse();
        }
        actions
    };
    for (conn, _) in plan(insert_first) {
        pin(conn);
        assert_eq!(rows(conn, "SELECT id FROM parent"), [[1]]);
        assert!(rows(conn, "SELECT id FROM child").is_empty());
    }

    let update_guard = "UPDATE parent SET guard=guard+1 WHERE id=1";
    if guarded {
        // Both request types must contend on the same parent row.
        if insert_first {
            insert.execute(update_guard).unwrap();
            insert.execute(add).unwrap();
            assert_writer_conflict(&delete, remove);
            insert.execute("COMMIT").unwrap();
        } else {
            delete.execute(remove).unwrap();
            assert_writer_conflict(&insert, update_guard);
            delete.execute("COMMIT").unwrap();
        }
    } else {
        for (conn, sql) in plan(insert_first) {
            conn.execute(sql).unwrap();
        }
        for (conn, _) in plan(commit_insert_first) {
            conn.execute("COMMIT").unwrap();
        }
    }

    let verify = |conn: &Conn| {
        let orphan_count =
            "SELECT count(*) FROM child c LEFT JOIN parent p ON p.id=c.p WHERE p.id IS NULL";
        assert_eq!(rows(conn, orphan_count), [[i64::from(!guarded)]]);
        assert_eq!(
            rows(conn, "SELECT count(*) FROM parent"),
            [[i64::from(guarded && insert_first)]]
        );
        assert_eq!(
            rows(conn, "SELECT count(*) FROM child WHERE id=11 AND p=1"),
            [[i64::from(!guarded || insert_first)]]
        );
    };
    verify(&delete);
    insert.close().unwrap();
    delete.close().unwrap();
    drop((insert, delete, db));
    verify(&full(&open(&path)));
}

#[test]
fn snapshot_foreign_key_write_skew_and_control_row_counterexample() {
    bounded(|dir| {
        let seed = base_image(dir, 1);
        for insert_first in [true, false] {
            for commit_insert_first in [true, false] {
                foreign_key_case(dir, &seed, false, insert_first, commit_insert_first);
            }
            // With the guard only one writer gets to commit.
            foreign_key_case(dir, &seed, true, insert_first, insert_first);
        }
    });
}
