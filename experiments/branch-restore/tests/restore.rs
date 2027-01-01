//! Real Turso MVCC files in temporary storage. This fixture has one indexed
//! business row and four classes of state that a sandbox must not inherit.
use ahadb_archive::{
    Archive, Audit, Base, Checkpoint, Create, Creation, Fault, Get, Head, Kind, Position, Prefix,
    Record, Recovery, Stream, Worker,
};
use ahadb_retention::{
    Access, Applied, Catalog, Command, Destination, Error, Id, Image, Inventory, Mode, Prepared,
    Profile, Request, Root, Source, Status, Target, Work, inspect, open_backup,
};
use sha2::{Digest as _, Sha256};
use std::{
    fs::{self, File},
    io::{ErrorKind, Read, Write},
    path::{Path, PathBuf},
    sync::{
        Arc, Barrier, Mutex,
        mpsc::{Receiver, Sender, channel},
    },
    thread,
    time::Duration,
};
use turso_core::{Connection, Database, OpenOptions, PlatformIO, SqliteDialect};

const PRIVATE: [&str; 4] = ["outbox", "receipts", "memberships", "cursors"];
const WAIT: Duration = Duration::from_secs(20);

fn id(n: u128) -> Id {
    n.try_into().unwrap()
}

fn stream(n: u8) -> Stream {
    Stream {
        scope: [n; 32],
        group: id(10),
        incarnation: id(11),
        physical_generation: id(n.into()),
        profile: [63; 32],
        key_version: u32::from(n).try_into().unwrap(),
    }
}

fn prefix(s: Stream, decided: Position) -> Prefix {
    Prefix {
        stream: s,
        committed: decided.head.index,
        decided,
    }
}

#[derive(Clone)]
struct Files {
    id: Id,
    path: PathBuf,
}

impl Files {
    fn new(vault: u128, dir: &tempfile::TempDir) -> Self {
        Self {
            id: id(vault),
            path: dir.path().into(),
        }
    }

    fn source(&mut self) -> Source<'_> {
        Source {
            vault: self.id,
            reader: self,
        }
    }
}

impl Create for Files {
    fn create_if_absent(&mut self, key: &str, bytes: &[u8]) -> Result<Creation, Fault> {
        let path = self.path.join(key);
        let parent = path.parent().unwrap();
        fs::create_dir_all(parent).unwrap();
        let mut file = tempfile::NamedTempFile::new_in(parent).unwrap();
        file.write_all(bytes).unwrap();
        file.as_file().sync_all().unwrap();
        match fs::hard_link(file.path(), &path) {
            Ok(()) => Ok(Creation::Created),
            Err(e) if e.kind() == ErrorKind::AlreadyExists => Ok(Creation::Exists),
            Err(e) => panic!("{e}"),
        }
    }
}

impl Get for Files {
    fn get_exact(&mut self, key: &str, length: usize) -> Result<Vec<u8>, Fault> {
        let file = File::open(self.path.join(key)).map_err(|e| match e.kind() {
            ErrorKind::NotFound => Fault::Missing,
            _ => Fault::Unavailable,
        })?;
        let mut bytes = Vec::new();
        file.take(length as u64 + 1)
            .read_to_end(&mut bytes)
            .unwrap();
        Ok(bytes)
    }
}

struct Slow<'a> {
    store: &'a mut Files,
    pause: Option<(Sender<()>, Receiver<()>)>,
}

impl Get for Slow<'_> {
    fn get_exact(&mut self, key: &str, length: usize) -> Result<Vec<u8>, Fault> {
        if let Some((ready, wait)) = self.pause.take() {
            ready.send(()).unwrap();
            wait.recv_timeout(WAIT).unwrap();
        }
        self.store.get_exact(key, length)
    }
}

fn open(path: &Path) -> Arc<Database> {
    Database::open(
        Arc::new(PlatformIO::new().unwrap()),
        path.to_str().unwrap(),
        OpenOptions::new(Arc::new(SqliteDialect)),
    )
    .unwrap()
}

fn row(c: &Arc<Connection>, sql: &str) -> Vec<i64> {
    let mut statement = c.prepare(sql).unwrap();
    let rows = statement.run_collect_rows().unwrap();
    assert_eq!(rows.len(), 1);
    rows[0].iter().map(|v| v.as_int().unwrap()).collect()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct View {
    task: [i64; 2],
    private: [i64; 4],
}

fn query(c: &Arc<Connection>) -> View {
    assert_eq!(
        row(
            c,
            "SELECT COUNT(*) FROM sqlite_master WHERE type='index' AND name='by_revision'"
        ),
        [1]
    );
    let task = row(c, "SELECT revision, stamp FROM tasks WHERE id=1")
        .try_into()
        .unwrap();
    let private = PRIVATE.map(|name| row(c, &format!("SELECT count(*) FROM {name}"))[0]);
    View { task, private }
}

fn seed(s: Stream, task: Option<[i64; 2]>) -> Base {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("seed.db");
    {
        let db = open(&path);
        let c = db.connect().unwrap();
        c.pragma_update("journal_mode", "'mvcc'").unwrap();
        c.execute("PRAGMA synchronous=FULL").unwrap();
        c.execute("CREATE TABLE tasks(id INTEGER PRIMARY KEY, revision INTEGER NOT NULL, stamp INTEGER NOT NULL)").unwrap();
        c.execute("CREATE INDEX by_revision ON tasks(revision)")
            .unwrap();
        for name in PRIVATE {
            c.execute(format!("CREATE TABLE {name}(id INTEGER PRIMARY KEY)"))
                .unwrap();
        }
        c.execute("BEGIN CONCURRENT").unwrap();
        match task {
            Some([revision, stamp]) => c
                .execute(format!("INSERT INTO tasks VALUES(1,{revision},{stamp})"))
                .unwrap(),
            None => {
                c.execute("INSERT INTO tasks VALUES(1,0,random())").unwrap();
                for name in PRIVATE {
                    c.execute(format!("INSERT INTO {name} VALUES(1)")).unwrap();
                }
            }
        }
        c.execute("COMMIT").unwrap();
        c.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
        c.close().unwrap();
    }
    let image = fs::read(path).unwrap();
    let root = Sha256::new()
        .chain_update(s.scope)
        .chain_update(&image)
        .finalize()
        .into();
    Base {
        head: Head {
            index: 10,
            term: 1,
            cut: 0,
            root,
        },
        image,
        state: vec![u8::from(task.is_none())],
    }
}

fn bytes(task: [i64; 2]) -> Vec<u8> {
    task.into_iter().flat_map(i64::to_be_bytes).collect()
}

fn with_sql(data: &Recovery, increment: Option<u64>) -> (View, Option<Record>) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("task.db");
    let tail = path.with_extension("db-log");
    let log: Vec<u8> = data
        .records
        .iter()
        .flat_map(|r| r.command.clone())
        .collect();
    fs::write(&path, &data.base.image).unwrap();
    fs::write(&tail, &log).unwrap();
    let db = open(&path);
    let c = db.connect().unwrap();
    let store = db.get_mv_store();
    let mvcc = store.as_ref().unwrap();
    mvcc.set_checkpoint_threshold(-1);
    let actual = query(&c);
    assert_eq!(mvcc.logical_log_offset(), log.len() as u64);
    if let Some(last) = data.records.last() {
        assert_eq!(last.outcome, bytes(actual.task));
    }
    let Some(step) = increment else {
        return (actual, None);
    };
    c.execute("PRAGMA synchronous=FULL").unwrap();
    c.execute("BEGIN CONCURRENT").unwrap();
    let changed = row(
        &c,
        &format!(
            "UPDATE tasks SET revision=revision+{step},stamp=random() WHERE id=1 RETURNING revision,stamp"
        ),
    );
    c.execute("COMMIT").unwrap();
    let after = query(&c);
    assert_eq!(changed, after.task);
    assert_eq!(after.private, actual.private);
    let raw = fs::read(tail).unwrap();
    assert_eq!(raw.len() as u64, mvcc.logical_log_offset());
    let command = raw.strip_prefix(log.as_slice()).unwrap().to_vec();
    assert!(!command.is_empty());
    let previous = data.position.head.root;
    let outcome = bytes(after.task);
    let root = Sha256::new()
        .chain_update(previous)
        .chain_update(&command)
        .chain_update(&outcome)
        .finalize()
        .into();
    let record = Record {
        index: data.position.head.index + 1,
        term: 2,
        kind: Kind::Approved { previous, root },
        command,
        outcome,
    };
    (after, Some(record))
}

#[derive(Default)]
struct Sql {
    last: Option<View>,
}

impl Audit for Sql {
    fn accepts(&mut self, data: &Recovery) -> bool {
        self.last = Some(with_sql(data, None).0);
        true
    }
}

impl Profile for Sql {
    fn inventory(&mut self, data: &Recovery) -> Inventory {
        let actual = self.last.unwrap();
        Inventory {
            business: Sha256::digest(bytes(actual.task)).into(),
            isolated: actual.private == [0; 4] && data.base.state == [0],
        }
    }

    fn isolate(&mut self, _: &Recovery, target: Stream) -> Option<Base> {
        Some(seed(target, Some(self.last.unwrap().task)))
    }
}

fn restore(files: &mut Files, cp: Checkpoint) -> (Recovery, View) {
    let mut sql = Sql::default();
    let data = Archive::resume(cp)
        .restore(files, &mut sql, prefix(cp.stream(), cp.position()), &[])
        .unwrap();
    (data, sql.last.unwrap())
}

fn origin(files: &mut Files) -> Checkpoint {
    let s = stream(1);
    let base = seed(s, None);
    let p = prefix(s, base.position(s).unwrap());
    let mut archive = Archive::new(s);
    let mut reader = files.clone();
    let mut sql = Sql::default();
    let seal = archive
        .archive_base(
            &mut Worker {
                writer: files,
                reader: &mut reader,
                audit: &mut sql,
            },
            p,
            &base,
        )
        .unwrap();
    archive.install(p, &seal).unwrap();
    archive.checkpoint().unwrap()
}

fn append(files: &mut Files, before: Checkpoint, step: u64) -> (Checkpoint, Image, View) {
    let (old, _) = restore(files, before);
    let (after, record) = with_sql(&old, Some(step));
    let batch = [record.unwrap()];
    let p = prefix(before.stream(), before.position().advance(&batch).unwrap());
    let mut archive = Archive::resume(before);
    let mut sql = Sql::default();
    let mut reader = files.clone();
    let seal = archive
        .archive_segment(
            &mut Worker {
                writer: files,
                reader: &mut reader,
                audit: &mut sql,
            },
            p,
            &batch,
        )
        .unwrap();
    archive.install(p, &seal).unwrap();
    let cp = archive.checkpoint().unwrap();
    let verified = inspect(cp, files.source(), &mut sql).unwrap();
    assert_eq!(sql.last, Some(after));
    (cp, verified, after)
}

fn execute(
    work: Work,
    mut source: Files,
    mut output: Files,
    pause: Option<(Sender<()>, Receiver<()>)>,
) -> Prepared {
    let vault = source.id;
    let mut reader = output.clone();
    let mut slow = Slow {
        store: &mut source,
        pause,
    };
    work.execute(
        Source {
            vault,
            reader: &mut slow,
        },
        Destination {
            vault: output.id,
            writer: &mut output,
            reader: &mut reader,
        },
        &mut Sql::default(),
    )
    .unwrap()
}

fn start(c: &mut Catalog, n: u128, source: Root, target: Target) -> Work {
    let req = Request {
        id: id(n),
        source,
        target,
        retain_until: 20,
    };
    assert_eq!(
        c.apply(Command::Start(&req)),
        Ok(Applied::Job(Status::Pending))
    );
    c.work(req.id).unwrap()
}

fn complete(c: &mut Catalog, ready: &Prepared) -> Root {
    let Applied::Job(Status::Complete(root)) = c.apply(Command::Complete(ready)).unwrap() else {
        panic!()
    };
    root
}

fn access(c: &mut Catalog, root: Root, n: u128) -> Access {
    let Applied::Lease(lease) = c
        .apply(Command::Acquire {
            id: id(n),
            root,
            until: 100,
        })
        .unwrap()
    else {
        panic!()
    };
    c.resolve(lease).unwrap()
}

fn advance(c: &mut Catalog, previous: Root, next: &Image) {
    c.apply(Command::Advance {
        previous,
        next,
        retain_until: 0,
    })
    .unwrap();
}

fn race(c: &mut Catalog, root: Root) {
    let old = c.plan(root).unwrap();
    let ordered = Mutex::new(&mut *c);
    let gate = Barrier::new(2);
    let (claim, reader) = thread::scope(|threads| {
        let collect = threads.spawn(|| {
            gate.wait();
            ordered.lock().unwrap().apply(Command::Claim(old))
        });
        let lease = threads.spawn(|| {
            gate.wait();
            ordered.lock().unwrap().apply(Command::Acquire {
                id: id(9),
                root,
                until: 10,
            })
        });
        (collect.join().unwrap(), lease.join().unwrap())
    });
    let claim = match (claim, reader) {
        (Ok(Applied::Claimed(c)), Err(Error::Stale)) => c,
        (Err(Error::Protected), Ok(Applied::Lease(lease))) => {
            c.apply(Command::Release(lease)).unwrap();
            assert_eq!(c.apply(Command::Claim(old)), Err(Error::Stale));
            let Applied::Claimed(claim) = c.apply(Command::Claim(c.plan(root).unwrap())).unwrap()
            else {
                panic!()
            };
            claim
        }
        _ => panic!("claim and new lease must exclude each other"),
    };
    assert!(
        claim.keys.is_empty(),
        "the descendant still owns every object"
    );
}

#[test]
fn frozen_branch_and_backup_survive_the_loss_of_the_primary() {
    let active = tempfile::tempdir().unwrap();
    let backup = tempfile::tempdir().unwrap();
    let mut files = Files::new(1, &active);
    let mut vault = Files::new(2, &backup);
    let base = origin(&mut files);
    let (frozen_checkpoint, initial, frozen) = append(&mut files, base, 1);
    assert_eq!(frozen.private, [1; 4]);
    let mut catalog = Catalog::new(id(1), id(2), &initial, 0).unwrap();
    let key = initial.root();
    let branch = start(&mut catalog, 1, key, Target::Branch(stream(2)));
    let copy = start(&mut catalog, 2, key, Target::Backup);
    let (built, saved, latest, live) = thread::scope(|threads| {
        let (enter_a, blocked_a) = channel();
        let (enter_b, blocked_b) = channel();
        let (resume_a, wait_a) = channel();
        let (resume_b, wait_b) = channel();
        let a = files.clone();
        let b = files.clone();
        let destination = vault.clone();
        let building =
            threads.spawn(move || execute(branch, a.clone(), a, Some((enter_a, wait_a))));
        let saving = threads.spawn(move || execute(copy, b, destination, Some((enter_b, wait_b))));
        blocked_a.recv_timeout(WAIT).unwrap();
        blocked_b.recv_timeout(WAIT).unwrap();
        // The previous approved group is replayed before writing the second.
        let (cp, next, live) = append(&mut files, frozen_checkpoint, 1);
        advance(&mut catalog, key, &next);
        assert_eq!(catalog.plan(key), Err(Error::Protected));
        assert_eq!(restore(&mut files, cp).1, live);
        resume_a.send(()).unwrap();
        resume_b.send(()).unwrap();
        (building.join().unwrap(), saving.join().unwrap(), next, live)
    });
    assert_eq!(live.task[0], 2);
    let branch_root = complete(&mut catalog, &built);
    let backup_root = complete(&mut catalog, &saved);
    race(&mut catalog, key);
    let branch = access(&mut catalog, branch_root, 6);
    assert_eq!(branch.mode, Mode::Sandbox);
    assert_eq!(branch.parent, Some(key));
    let (isolated, view) = restore(&mut files, branch.checkpoint);
    assert!(isolated.records.is_empty());
    assert_eq!(view.task, frozen.task);
    assert_eq!(view.private, [0; 4]);
    let (independent, updated, changed) = append(&mut files, branch.checkpoint, 10);
    assert_eq!(changed.task[0], 11);
    advance(&mut catalog, branch_root, &updated);
    let saved = access(&mut catalog, backup_root, 7);
    assert_eq!(saved.mode, Mode::Backup);
    let locator = saved.backup.unwrap();
    catalog
        .apply(Command::Fence {
            root: latest.root(),
            retire: true,
        })
        .unwrap();
    let Applied::Claimed(claim) = catalog
        .apply(Command::Claim(catalog.plan(latest.root()).unwrap()))
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(claim.keys.len(), 6);
    for key in claim.keys {
        let path = files.path.join(key);
        assert!(
            path.canonicalize()
                .unwrap()
                .starts_with(files.path.canonicalize().unwrap())
        );
        fs::remove_file(path).unwrap();
    }
    assert_eq!(restore(&mut files, independent).1, changed);
    drop(catalog);
    active.close().unwrap();
    let fresh = tempfile::tempdir().unwrap();
    let mut renewed = Files::new(3, &fresh);
    let mut profile = Sql::default();
    let verified = open_backup(locator, vault.source(), &mut profile).unwrap();
    assert_eq!(profile.last, Some(frozen));
    let mut restored = Catalog::new(id(3), id(2), &verified, 0).unwrap();
    let work = start(
        &mut restored,
        3,
        verified.root(),
        Target::Restore(stream(3)),
    );
    let proof = execute(work, vault.clone(), renewed.clone(), None);
    let reopened = complete(&mut restored, &proof);
    let target = access(&mut restored, reopened, 8);
    assert_eq!(target.mode, Mode::Sandbox);
    assert_eq!(target.checkpoint.position().head.cut, 0);
    backup.close().unwrap();
    assert_eq!(
        open_backup(locator, vault.source(), &mut profile),
        Err(Error::Storage(Fault::Missing))
    );
    assert_eq!(restore(&mut renewed, target.checkpoint).1, view);
    restored.apply(Command::Tick(999)).unwrap();
    assert_eq!(restored.plan(verified.root()), Err(Error::Protected));
    println!("BRANCH reclaimed=6 independent=1 restore=1 sandbox=1");
}
