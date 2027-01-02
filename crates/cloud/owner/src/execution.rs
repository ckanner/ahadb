//! Every private generation uses fresh, process-private paths. An error
//! drops its connections and files without modifying any published projection.
use super::{
    Baseline, Candidate, Claim, Error, Head, MAX_BATCH_BYTES, Member, Reply, Result, Row, Runtime,
};
use std::{fs, path::Path, sync::Arc, thread};
use tempfile::TempDir;
use turso_core::{Connection, Database, OpenOptions, PlatformIO, SqliteDialect};

type Conn = Arc<Connection>;

impl Runtime {
    pub(super) fn open(&self, path: &Path) -> Result<Arc<Database>> {
        let io = self.call(PlatformIO::new)?;
        let path = path.to_str().ok_or(Error::Inconsistent)?;
        self.call(|| {
            Database::open(
                Arc::new(io),
                path,
                OpenOptions::new(Arc::new(SqliteDialect)),
            )
        })
    }

    pub(super) fn seed(&self, tasks: u16) -> Result<Box<[u8]>> {
        let dir = self.call(tempfile::tempdir)?;
        let path = dir.path().join("seed.db");
        {
            let db = self.open(&path)?;
            let conn = self.call(|| db.connect())?;
            self.call(|| conn.pragma_update("journal_mode", "'mvcc'"))?;
            let setup = [
                "PRAGMA synchronous=FULL".to_owned(),
                "CREATE TABLE anchor(id INTEGER PRIMARY KEY, total INTEGER NOT NULL)".to_owned(),
                format!("INSERT INTO anchor VALUES(1,{tasks})"),
                "CREATE TABLE tasks(id INTEGER PRIMARY KEY, revision INTEGER NOT NULL, stamp INTEGER NOT NULL)".to_owned(),
                "BEGIN CONCURRENT".to_owned(),
            ];
            for sql in setup {
                self.call(|| conn.execute(sql))?;
            }
            for task in 1..=tasks {
                self.call(|| conn.execute(format!("INSERT INTO tasks VALUES({task},0,0)")))?;
            }
            self.call(|| conn.execute("COMMIT"))?;
            self.call(|| conn.execute("PRAGMA wal_checkpoint(TRUNCATE)"))?;
            self.call(|| conn.close())?;
        }
        self.call(|| fs::read(path)).map(Vec::into_boxed_slice)
    }

    pub(super) fn integers<const N: usize>(&self, conn: &Conn, sql: &str) -> Result<Vec<[i64; N]>> {
        let mut statement = self.call(|| conn.prepare(sql))?;
        self.call(|| statement.run_collect_rows())?
            .into_iter()
            .map(|values| {
                let mut row = [0; N];
                if values.len() != N {
                    return Err(Error::Inconsistent);
                }
                for (slot, value) in row.iter_mut().zip(values) {
                    *slot = value.as_int().ok_or(Error::Inconsistent)?;
                }
                Ok(row)
            })
            .collect()
    }

    pub(super) fn anchor(&self, conn: &Conn, tasks: u16) -> Result<()> {
        if self.integers::<1>(conn, "SELECT total FROM anchor WHERE id=1")? != [[i64::from(tasks)]]
        {
            return Err(Error::Inconsistent);
        }
        Ok(())
    }

    fn write(&self, db: &Arc<Database>, tasks: u16, claim: Claim) -> Result<Prepared> {
        let conn = self.call(|| db.connect())?;
        self.call(|| conn.execute("PRAGMA synchronous=FULL"))?;
        self.call(|| conn.execute("BEGIN CONCURRENT"))?;
        self.anchor(&conn, tasks)?;
        let sql = format!(
            "UPDATE tasks SET revision=revision+1, stamp=random() WHERE id={} AND revision={} RETURNING id,revision,stamp",
            claim.task, claim.expected,
        );
        let rows = self.integers::<3>(&conn, &sql)?;
        let nonce = if rows.is_empty() {
            self.integers::<1>(&conn, "SELECT random()")?
        } else {
            Vec::new()
        };
        parse(&rows, &nonce).map(|reply| Prepared { conn, claim, reply })
    }
}

fn row([task, version, stamp]: [i64; 3]) -> Result<Row> {
    Ok(Row {
        task: task.try_into().map_err(|_| Error::Inconsistent)?,
        version: version.try_into().map_err(|_| Error::Inconsistent)?,
        stamp,
    })
}

pub(super) fn parse(rows: &[[i64; 3]], nonce: &[[i64; 1]]) -> Result<Reply> {
    match (rows, nonce) {
        ([changed], []) => row(*changed).map(Reply::Updated),
        ([], [[value]]) => Ok(Reply::Miss(*value)),
        _ => Err(Error::Inconsistent),
    }
}

/// Private evidence, never reconstructed from a proposal. Keep the ranges
/// observed across each exclusive COMMIT separate from the exported slices.
pub(super) struct Capture {
    pub(super) members: Box<[Member]>,
    spans: Vec<(Claim, Reply, u64, u64)>,
    bytes: Vec<u8>,
}

impl Capture {
    pub(super) fn checked(self, base: Head) -> Result<(Candidate, Vec<u8>)> {
        if self.members.len() != self.spans.len() {
            return Err(Error::Inconsistent);
        }
        for (m, (claim, reply, start, end)) in self.members.iter().zip(self.spans) {
            if (m.claim, m.reply, m.offset) != (claim, reply, start)
                || self.bytes.get(start as usize..end as usize) != Some(m.delta.as_ref())
            {
                return Err(Error::Inconsistent);
            }
        }
        Ok((
            Candidate {
                base,
                members: self.members,
            },
            self.bytes,
        ))
    }
}

pub(super) struct Prepared {
    pub(super) conn: Conn,
    claim: Claim,
    reply: Reply,
}

pub(super) struct Engine {
    db: Arc<Database>,
    /// Exact rows read on opening this generation, before any further DML.
    pub(super) recovered: Vec<Row>,
    pub(super) reader: Conn,
    tasks: u16,
    dir: TempDir,
    runtime: Runtime,
}

impl Engine {
    pub(super) fn restore(
        runtime: &Runtime,
        base: &Baseline,
        log: &[u8],
        expected: &[Row],
    ) -> Result<Self> {
        let dir = runtime.call(tempfile::tempdir)?;
        let path = dir.path().join("private.db");
        runtime.call(|| fs::write(&path, &base.image))?;
        runtime.call(|| fs::write(path.with_extension("db-log"), log))?;
        let db = runtime.open(&path)?;
        let reader = runtime.call(|| db.connect())?;
        let mut engine = Self {
            db,
            recovered: Vec::new(),
            reader,
            tasks: base.tasks,
            dir,
            runtime: runtime.clone(),
        };
        engine
            .db
            .get_mv_store()
            .as_ref()
            .ok_or(Error::Inconsistent)?
            .set_checkpoint_threshold(-1);
        engine.recovered = engine.verify(expected, log.len())?;
        Ok(engine)
    }

    pub(super) fn log_path(&self) -> std::path::PathBuf {
        self.dir.path().join("private.db-log")
    }

    fn end(&self) -> Result<u64> {
        self.runtime.call(|| {
            self.db
                .get_mv_store()
                .as_ref()
                .map(|store| store.logical_log_offset())
                .ok_or(Error::Inconsistent)
        })
    }

    pub(super) fn verify(&self, rows: &[Row], end: usize) -> Result<Vec<Row>> {
        self.runtime.anchor(&self.reader, self.tasks)?;
        let current = self.runtime.integers::<3>(
            &self.reader,
            "SELECT id,revision,stamp FROM tasks ORDER BY id",
        )?;
        let actual: Vec<Row> = current.into_iter().map(row).collect::<Result<_>>()?;
        if actual != rows || self.end()? != end as u64 {
            return Err(Error::Inconsistent);
        }
        Ok(actual)
    }

    /// A worker returns its connection with the transaction still open.
    /// Joining every worker before the first COMMIT is the DML barrier.
    pub(super) fn stage(&self, claims: &[Claim]) -> Result<Vec<Prepared>> {
        thread::scope(|scope| {
            let mut handles = Vec::with_capacity(claims.len());
            for &claim in claims {
                handles.push(self.runtime.call(|| {
                    thread::Builder::new().spawn_scoped(scope, move || {
                        self.runtime.write(&self.db, self.tasks, claim)
                    })
                })?);
            }
            let results: Vec<_> = handles
                .into_iter()
                .map(|worker| worker.join().unwrap_or(Err(Error::Worker)))
                .collect();
            results.into_iter().collect()
        })
    }

    /// At most one connection enters local COMMIT at a time. These are
    /// already independent live writers. A group leader cannot commit another
    /// member in this interval, so offsets bind the exact request, even at zero.
    pub(super) fn seal(&self, previous: &[u8], prepared: Vec<Prepared>) -> Result<Capture> {
        let mut spans = Vec::with_capacity(prepared.len());
        let mut offset = previous.len() as u64;
        for p in prepared {
            if p.conn.get_auto_commit() {
                return Err(Error::Inconsistent);
            }
            self.runtime.call(|| p.conn.execute("COMMIT"))?;
            let next = self.end()?;
            spans.push((p.claim, p.reply, offset, next));
            offset = next;
        }
        self.runtime
            .read_members(&self.log_path(), previous, offset, spans)
    }
}

impl Runtime {
    pub(super) fn read_members(
        &self,
        path: &Path,
        previous: &[u8],
        offset: u64,
        spans: Vec<(Claim, Reply, u64, u64)>,
    ) -> Result<Capture> {
        if self.call(|| fs::metadata(path))?.len() > (previous.len() + MAX_BATCH_BYTES) as u64 {
            return Err(Error::Limit);
        }
        let bytes = self.call(|| fs::read(path))?;
        if !bytes.starts_with(previous) || bytes.len() as u64 != offset {
            return Err(Error::Inconsistent);
        }
        let mut members = Vec::with_capacity(spans.len());
        for &(claim, reply, offset, end) in &spans {
            let delta = bytes
                .get(offset as usize..end as usize)
                .ok_or(Error::Inconsistent)?;
            members.push(Member {
                claim,
                reply,
                offset,
                delta: delta.into(),
            });
        }
        Ok(Capture {
            members: members.into_boxed_slice(),
            spans,
            bytes,
        })
    }
}

impl Engine {
    /// Materialize only an independently reopened, committed generation.
    /// Never checkpoint the process-local writer with its pending connections.
    pub(super) fn checkpoint(self) -> Result<Box<[u8]>> {
        self.runtime
            .call(|| self.reader.execute("PRAGMA wal_checkpoint(TRUNCATE)"))?;
        self.verify(&self.recovered, 0)?;
        self.runtime.call(|| self.reader.close())?;
        let path = self.dir.path().join("private.db");
        self.runtime
            .call(|| fs::read(path))
            .map(Vec::into_boxed_slice)
    }
}
