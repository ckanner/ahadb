# 独立实验复现指南

[评审](README.md) · [数据和限制](evidence.md) · [技术调研](research.md)

这些是审阅用的独立程序，未接入 ahadb。源码均在本文内，方便核对实验条件。使用临时目录以免把构建产物写到项目。以下从本文件所在目录执行，要求 Python 3.13、uv、Rust 1.93.1、C 工具链与 libclang。首次 Cargo 构建需要网络和数 GB 临时空间。直接依赖按本次实验版本固定，传递依赖重新解析后可能有差异，复测时保存生成的 Cargo.lock。

## 1. 提取程序

```sh
out=$(mktemp -d)
python3 - "$out" <<'PY'
import pathlib, re, sys
md = pathlib.Path("probes.md").read_text()
out = pathlib.Path(sys.argv[1])
for name in ("Cargo.toml", "src/main.rs", "src/bin/recover.rs", "src/bin/measure.rs",
             "crash.py", "reference.py"):
    block = re.search(r"<!-- extract " + re.escape(name) + r" -->\n```\w+\n(.*?)\n```\n", md, re.S)
    assert block, name
    p = out / name
    p.parent.mkdir(parents=True, exist_ok=True)
    with p.open('x') as f:
        f.write(block.group(1) + '\n')
PY
cd "$out"
```

## 2. SlateDB 和解析器

```sh
cargo generate-lockfile
cargo run --locked --bin test_aha
cargo run --locked --bin test_aha -- immediate
cargo build --locked --bin recover
python3 crash.py
cargo run --locked --release --bin measure
cargo run --locked --release --features cached --bin measure
```

- `test_aha` 访问内存对象存储。默认在开第二个写者前等待 250 ms，`immediate` 省掉这段等待。旧句柄可能已经被关闭，也可能看到旧视图。验收关注旧写能否得到持久确认、新主是否看见该写，时序计数会变化。
- `crash.py` 每轮创建独立临时 LocalFS 目录，仅强制终止它自己创建并报告序号的 `recover` 子进程。重开后断言恢复的键数量。没有模拟硬件断电。
- `measure` 在进程内注入一次 WAL 写成功后丢响应，对比是否保留对象元数据。后面依次做空闲、克隆、约 300 MiB 向量扫描和稀疏点读。`cached` 打开 Moka 缓存对照，内存预算需包含原始向量、写缓冲、对象、缓存及其它进程。后台任务导致计数存在小幅波动。需要只跑丢响应时可在命令末尾附加 `-- ack-only`。

## 3. 客户端参考脚本

提供一个**隔离的空白测试库**。在 PostgreSQL 参照库预装 pgvector 1.0.0 并在该库执行 `CREATE EXTENSION vector`。在未来的 ahadb 上则由其提供内置类型。设置环境变量 `AHA_REVIEW_DSN` 指向该测试库，例如仅本机隔离环境可用 `dbname=demo_agent` 配合 `PGHOST`、`PGPORT`、`PGUSER`。脚本会创建并保留 `memories` 表，遇到同名表不覆盖。正常运行 Python，不开启关闭断言的优化选项。

```sh
uv venv --python 3.13 venv
uv pip install --python venv/bin/python 'psycopg[binary]==3.3.11' 'pgvector==0.5.1'
venv/bin/python reference.py write
# 仅重启隔离测试库。AhaDB 的恢复实验还应另测强杀及清除可丢缓存，保留持久存储。
venv/bin/python reference.py read
```

要验证原稿反例，在另一个无同名表的 PG 测试库执行 [RFC-0002 第 9 节](../rfc-0002-module-interfaces.md#9-phase-1-最小端到端验收脚本目标态)，只替换连接串，预期查询报 `42883`。然后仅为四个列表参数加 `Vector(...)` 并导入 `Vector`，预期查询成功。下方 `reference.py` 为加强测试，额外覆盖过滤、预编译复用、距离类型、二进制和回滚。

## 4. 源码

<details>
<summary>PG 读写与重启 · reference.py</summary>

<!-- extract reference.py -->
```python
"""Only run against an isolated, already provisioned test database."""
import math
import os
import sys

import psycopg
from pgvector import Vector
from pgvector.psycopg import register_vector

mode = sys.argv[1]
if mode not in ("write", "read"):
    raise SystemExit("expected write or read")

q = Vector([0.12, 0.21, 0.89])
a = Vector([0.1, 0.2, 0.9])
b = Vector([0.15, 0.22, 0.88])
sql = """SELECT id, embedding, embedding <=> %s AS dist
         FROM memories WHERE tag = %s
         ORDER BY dist, id LIMIT 2"""

with psycopg.connect(os.environ["AHA_REVIEW_DSN"]) as conn:
    register_vector(conn)
    if mode == "write":
        conn.execute("""CREATE TABLE memories (
             id BIGINT PRIMARY KEY, tag TEXT NOT NULL,
             content TEXT NOT NULL, embedding vector(3) NOT NULL)""")
        conn.execute("CREATE INDEX idx_memories_tag ON memories (tag)")
        for row in [(1, "fact", "a", a), (2, "fact", "b", b),
                    (3, "other", "closer", q)]:
            conn.execute("INSERT INTO memories (id,tag,content,embedding) "
                         "VALUES (%s,%s,%s,%s)", row)
    for binary in (False, True, True):
        cur = conn.execute(sql, (q, "fact"), prepare=True, binary=binary)
        rows = cur.fetchall()
        assert [r[0] for r in rows] == [1, 2]
        assert cur.description[0].type_code == 20
        assert cur.description[2].type_code == 701
        for (_, v, d), expected, ref in zip(
                rows, (a, b), (0.0003356492516605192, 0.0006437100904096438)):
            assert v.to_binary() == expected.to_binary()
            assert math.isclose(d, ref, abs_tol=1e-6), d
    conn.commit()
    if mode == "write":
        conn.execute("UPDATE memories SET tag = 'gone' WHERE id = 1")
        assert [r[0] for r in conn.execute(sql, (q, "fact"))] == [2]
        conn.rollback()
    all_rows = conn.execute("SELECT id, tag, content FROM memories ORDER BY id").fetchall()
    assert all_rows == [(1, "fact", "a"), (2, "fact", "b"), (3, "other", "closer")]
    print(mode, "OK", [r[0] for r in rows], [r[2] for r in rows])
```

</details>

<details>
<summary>依赖 · Cargo.toml</summary>

<!-- extract Cargo.toml -->
```toml
[package]
name="test_aha"
version="0.0.1"
edition="2024"
[dependencies]
async-trait="=0.1.95"
futures="=0.3.34"
simsimd="=6.5.16"
slatedb={version="=0.19.0",default-features=false}
tokio={version="=1.55.1",features=["full"]}
object_store="=0.14.2"
pg_query="=18.1.0"
[profile.dev]
debug=0
incremental=false

[features]
cached = ["slatedb/moka"]
```

</details>

<details>
<summary>快照、并发、接管和解析 · src/main.rs</summary>

<!-- extract src/main.rs -->
```rust
use object_store::memory::InMemory;
use slatedb::{
    Db,
    IsolationLevel::{SerializableSnapshot, Snapshot},
    admin::{AdminBuilder, CloneSourceSpec},
    config::{
        CheckpointOptions, CheckpointScope, DurabilityLevel, EpochClaim, ReadOptions, Settings,
    },
};
use std::{sync::Arc, time::Duration};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    for q in [
        "CREATE TABLE t (id bigint PRIMARY KEY, v vector(1536))",
        "SELECT v <=> $1 FROM t ORDER BY v <=> $1 LIMIT 10",
        "CREATE INDEX ON t USING ivfflat (v vector_cosine_ops) WITH (lists=256)",
        "CREATE DATABASE child TEMPLATE parent",
        "CREATE BRANCH child FROM parent",
        "SELECT v <=> 'wrong-dimension' FROM t",
    ] {
        println!(
            "parse={:?} {q}",
            pg_query::parse(q, pg_query::ParserOptions::default()).map(|r| r.protobuf.version)
        );
    }
    let store = Arc::new(InMemory::new());
    let db = Db::builder("base", store.clone())
        .with_settings(Settings {
            flush_interval: None,
            ..Default::default()
        })
        .build()
        .await?;
    let w = db.begin(Snapshot)?;
    w.put("k", "v")?;
    let h = w.commit().await?.unwrap();
    let r = db.begin(Snapshot)?;
    let filter = ReadOptions::new().with_durability_filter(DurabilityLevel::Remote);
    let before = r.get_with_options("k", &filter).await?;
    println!(
        "seq={} durable={} reader={} default={:?} remote={before:?}",
        h.seqnum(),
        db.status().durable_seq,
        r.seqnum(),
        r.get("k").await?
    );
    assert!(r.get("k").await?.is_some() && before.is_none());
    db.flush().await?;
    h.await_durable().await?;
    let after = r.get_with_options("k", &filter).await?;
    println!(
        "durable={} same reader remote={after:?}",
        db.status().durable_seq
    );
    assert!(after.is_some());
    r.rollback();

    let pending = db.put("p", "v1").await?;
    let gated = db.begin(Snapshot)?;
    let next = db.put("p", "v2").await?;
    let mut status = db.subscribe();
    let start_seq = gated.seqnum();
    let gate = |s: &slatedb::DbStatus| s.durable_seq >= start_seq || s.close_reason.is_some();
    assert!(
        tokio::time::timeout(Duration::from_millis(25), status.wait_for(gate))
            .await
            .is_err()
    );
    db.flush().await?;
    pending.await_durable().await?;
    next.await_durable().await?;
    assert!(status.wait_for(gate).await?.close_reason.is_none());
    assert_eq!(&gated.get("p").await?.unwrap()[..], b"v1");
    assert_eq!(&db.get("p").await?.unwrap()[..], b"v2");
    println!(
        "gate check: start={start_seq}, durable={}, txn=v1 latest=v2",
        db.status().durable_seq
    );
    gated.rollback();
    for (tag, iso, guard) in [
        ("plain", Snapshot, false),
        ("guard", Snapshot, true),
        ("ssi", SerializableSnapshot, false),
    ] {
        let a = db.begin(iso)?;
        let b = db.begin(iso)?;
        let prefix = format!("idx/{tag}/x/");
        for (t, id) in [(&a, "1"), (&b, "2")] {
            let mut it = t
                .scan(prefix.as_bytes()..format!("{prefix}~").as_bytes())
                .await?;
            assert!(it.next().await?.is_none());
            t.put(format!("{prefix}{id}"), "")?;
            if guard {
                t.put(format!("unique/{tag}/x"), id)?;
            }
        }
        a.commit().await?;
        let result = b.commit().await.map(|_| ()).map_err(|e| e.kind());
        println!("unique {tag} second={result:?}");
        assert_eq!(result.is_ok(), tag == "plain");
    }
    for (tag, mark) in [("ddl", false), ("marked", true)] {
        let old = db.begin(Snapshot)?;
        let schema = format!("{tag}/schema");
        let data = format!("{tag}/row/1");
        old.get(&schema).await?;
        if mark {
            old.mark_read([&schema])?;
        }
        let ddl = db.begin(Snapshot)?;
        assert!(ddl.get(&data).await?.is_none());
        ddl.put(&schema, "v2_index_ready")?;
        ddl.commit().await?;
        old.put(&data, "not indexed")?;
        let result = old.commit().await.map(|_| ()).map_err(|e| e.kind());
        println!("schema {tag} old commit={result:?}");
        assert_ne!(result.is_ok(), mark);
    }
    db.flush().await?;

    for (tag, iso) in [
        ("reverse_si", Snapshot),
        ("reverse_ssi", SerializableSnapshot),
    ] {
        let old = db.begin(Snapshot)?;
        let ddl = db.begin(iso)?;
        let schema = format!("{tag}/schema");
        let data = format!("{tag}/row/");
        old.mark_read([&schema])?;
        let mut it = ddl
            .scan(data.as_bytes()..format!("{data}~").as_bytes())
            .await?;
        assert!(it.next().await?.is_none());
        drop(it);
        old.put(format!("{data}1"), "not indexed")?;
        old.commit().await?;
        ddl.put(schema, "ready")?;
        let outcome = ddl.commit().await.map(|_| ()).map_err(|e| e.kind());
        println!("{tag} ddl={outcome:?}");
        assert_eq!(outcome.is_ok(), iso == Snapshot);
    }
    db.flush().await?;
    let cp = db
        .create_checkpoint(CheckpointScope::Durable, &CheckpointOptions::default())
        .await?;
    let admin = AdminBuilder::new("child", store.clone()).build();
    admin
        .create_clone_builder_from_source(CloneSourceSpec::with_checkpoint("base", cp.id))
        .build()
        .await?;
    let child = Db::open("child", store.clone()).await?;
    println!("child at Durable checkpoint k={:?}", child.get("k").await?);
    child.close().await?;
    db.close().await?;
    let a = Db::builder("lease", store.clone())
        .with_epoch_claim(EpochClaim::AssignIfGreater(10))
        .with_settings(Settings {
            manifest_poll_interval: Duration::from_secs(60),
            compactor_options: None,
            garbage_collector_options: None,
            ..Default::default()
        })
        .build()
        .await?;
    if !std::env::args().any(|s| s == "immediate") {
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    let b = Db::builder("lease", store.clone())
        .with_epoch_claim(EpochClaim::AssignIfGreater(11))
        .build()
        .await?;
    b.put("fresh", "yes").await?.await_durable().await?;
    println!(
        "new read={:?} old read={:?}",
        b.get("fresh").await,
        a.get("fresh").await
    );
    match a.put("stale", "old").await {
        Err(e) => println!("old put={:?}", e.kind()),
        Ok(h) => println!(
            "old await_durable={:?}",
            h.await_durable().await.map_err(|e| e.kind())
        ),
    }
    println!(
        "old closed={:?}, stale on new={:?}",
        a.status().close_reason,
        b.get("stale").await?
    );
    let _ = a.close().await;
    b.close().await?;
    Ok(())
}
```

</details>

<details>
<summary>进程恢复 · src/bin/recover.rs</summary>

<!-- extract src/bin/recover.rs -->
```rust
use object_store::local::LocalFileSystem;
use slatedb::{Db, IsolationLevel::Snapshot, config::Settings};
use std::{io::Write, sync::Arc};
#[tokio::main(worker_threads = 2)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let store = Arc::new(LocalFileSystem::new_with_prefix(
        std::env::args().nth(1).unwrap(),
    )?);
    let db = Db::builder("probe", store)
        .with_settings(Settings {
            flush_interval: None,
            compactor_options: None,
            garbage_collector_options: None,
            ..Default::default()
        })
        .build()
        .await?;
    if std::env::args().nth(2).as_deref() == Some("check") {
        let t = db.begin(Snapshot)?;
        let mut found = 0;
        for key in ["row/1", "idx/a/1", "vec/1"] {
            if t.get(key).await?.is_some() {
                found += 1;
            }
        }
        println!("recovered {found}/3 keys");
        assert_eq!(found, std::env::args().nth(3).unwrap().parse::<i32>()?);
        t.rollback();
        db.close().await?;
    } else {
        let w = db.begin(Snapshot)?;
        for key in ["row/1", "idx/a/1", "vec/1"] {
            w.put(key, "v")?;
        }
        let h = w.commit().await?.unwrap();
        if std::env::args().nth(2).as_deref() == Some("wait") {
            db.flush().await?;
            h.await_durable().await?;
        }
        println!("seq={} durable={}", h.seqnum(), db.status().durable_seq);
        std::io::stdout().flush()?;
        std::future::pending::<()>().await;
    }
    Ok(())
}
```

</details>

<details>
<summary>进程控制 · crash.py</summary>

<!-- extract crash.py -->
```python
import subprocess, tempfile
exe = "./target/debug/recover"
for mode, want in [("early","0"),("wait","3")]:
    for i in range(3):
        with tempfile.TemporaryDirectory(dir=".") as d:
            with subprocess.Popen([exe,d,mode],stdout=subprocess.PIPE,text=True) as p:
                line = p.stdout.readline().strip()
                assert line.startswith("seq="), line
                p.kill()
                assert p.wait(timeout=5) == -9
            print(mode, line, subprocess.check_output([exe,d,"check",want],text=True,timeout=20).strip())
```

</details>

<details>
<summary>故障与请求计数 · src/bin/measure.rs</summary>

<!-- extract src/bin/measure.rs -->
```rust
use futures::stream::BoxStream;
use object_store::{memory::InMemory, path::Path, *};
use simsimd::SpatialSimilarity;
use slatedb::{
    Db,
    IsolationLevel::Snapshot,
    admin::{AdminBuilder, CloneSourceSpec},
    config::{CheckpointOptions, CheckpointScope, FlushOptions, FlushType, ScanOptions, Settings},
};
use std::{
    fmt,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};

#[derive(Debug, Default)]
struct Monitor {
    inner: InMemory,
    put: AtomicU64,
    wal: AtomicU64,
    get: AtomicU64,
    head: AtomicU64,
    bytes: AtomicU64,
    ls: AtomicU64,
    cp: AtomicU64,
    fail: AtomicU64,
}
impl fmt::Display for Monitor {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "counter")
    }
}
impl Monitor {
    fn take(&self, tag: &str) {
        println!(
            "{tag}: put={} wal={} get={} head={} bytes={} list={} copy={}",
            self.put.swap(0, Relaxed),
            self.wal.swap(0, Relaxed),
            self.get.swap(0, Relaxed),
            self.head.swap(0, Relaxed),
            self.bytes.swap(0, Relaxed),
            self.ls.swap(0, Relaxed),
            self.cp.swap(0, Relaxed)
        );
    }
}
#[async_trait::async_trait]
impl ObjectStore for Monitor {
    async fn put_opts(&self, p: &Path, b: PutPayload, o: PutOptions) -> Result<PutResult> {
        self.put.fetch_add(1, Relaxed);
        if p.as_ref().contains("/wal/") {
            self.wal.fetch_add(1, Relaxed);
            let mode = self.fail.swap(0, Relaxed);
            if mode > 0 {
                let mut opt = o;
                if mode == 2 {
                    opt.attributes = Attributes::new();
                }
                println!("inject wal={},attrs={}", p, opt.attributes.iter().count());
                self.inner.put_opts(p, b, opt).await?;
                return Err(Error::Generic {
                    store: "lost-ack",
                    source: std::io::Error::from(std::io::ErrorKind::TimedOut).into(),
                });
            }
        }
        self.inner.put_opts(p, b, o).await
    }
    async fn put_multipart_opts(
        &self,
        p: &Path,
        o: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(p, o).await
    }
    async fn get_opts(&self, p: &Path, o: GetOptions) -> Result<GetResult> {
        if o.head {
            self.head.fetch_add(1, Relaxed);
        } else {
            self.get.fetch_add(1, Relaxed);
        }
        let head = o.head;
        let g = self.inner.get_opts(p, o).await?;
        if !head {
            self.bytes.fetch_add(g.range.end - g.range.start, Relaxed);
        }
        Ok(g)
    }
    fn delete_stream(
        &self,
        s: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.inner.delete_stream(s)
    }
    fn list(&self, p: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.ls.fetch_add(1, Relaxed);
        self.inner.list(p)
    }
    fn list_with_offset(
        &self,
        p: Option<&Path>,
        o: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        self.ls.fetch_add(1, Relaxed);
        self.inner.list_with_offset(p, o)
    }
    async fn list_with_delimiter(&self, p: Option<&Path>) -> Result<ListResult> {
        self.ls.fetch_add(1, Relaxed);
        self.inner.list_with_delimiter(p).await
    }
    async fn copy_opts(&self, a: &Path, b: &Path, o: CopyOptions) -> Result<()> {
        self.cp.fetch_add(1, Relaxed);
        self.inner.copy_opts(a, b, o).await
    }
}
type R = std::result::Result<(), Box<dyn std::error::Error>>;
#[tokio::main(worker_threads = 3)]
async fn main() -> R {
    for mode in 1..=2 {
        let m = Arc::new(Monitor::default());
        let db = Db::builder("ack", m.clone())
            .with_settings(Settings {
                flush_interval: Some(Duration::from_millis(10)),
                object_store_max_retries: Some(3),
                ..Default::default()
            })
            .build()
            .await?;
        m.take("before");
        m.fail.store(mode, Relaxed);
        let t = db.begin(Snapshot)?;
        t.put("receipt", "yes")?;
        let h = t.commit().await?.unwrap();
        let res = tokio::time::timeout(Duration::from_secs(6), h.await_durable()).await?;
        println!(
            "mode={mode} outcome {:?}",
            res.as_ref().map_err(|e| e.kind())
        );
        assert_eq!(res.is_ok(), mode == 1);
        m.take("after");
        let _ = db.close().await;
        let reopened = Db::open("ack", m.clone()).await?;
        let v = reopened.get("receipt").await?;
        println!("mode={mode} reopen={v:?}");
        assert!(v.is_some());
        reopened.close().await?;
    }
    if std::env::args().len() > 1 {
        return Ok(());
    }

    let s = Arc::new(Monitor::default());
    let db = Db::builder("t", s.clone())
        .with_settings(Settings {
            flush_interval: Some(Duration::from_millis(10)),
            ..Default::default()
        })
        .build()
        .await?;
    s.take("open");
    tokio::time::sleep(Duration::from_millis(3250)).await;
    s.take("idle 3250ms");
    for i in 0..10u32 {
        db.put(i.to_be_bytes(), b"x").await?.await_durable().await?;
    }
    s.take("10 serial durable puts");
    let cp = db
        .create_checkpoint(CheckpointScope::Durable, &CheckpointOptions::default())
        .await?;
    s.take("checkpoint durable");
    AdminBuilder::new("child", s.clone())
        .build()
        .create_clone_builder_from_source(CloneSourceSpec::with_checkpoint("t", cp.id))
        .build()
        .await?;
    s.take("clone durable");
    let cp = db
        .create_checkpoint(CheckpointScope::All, &CheckpointOptions::default())
        .await?;
    s.take("checkpoint all");
    AdminBuilder::new("child2", s.clone())
        .build()
        .create_clone_builder_from_source(CloneSourceSpec::with_checkpoint("t", cp.id))
        .build()
        .await?;
    s.take("clone all");
    db.close().await?;
    let vb = Db::builder("vec", s.clone());
    #[cfg(not(feature = "cached"))]
    let vb = vb.with_db_cache_disabled();
    let db = vb
        .with_settings(Settings {
            compactor_options: None,
            garbage_collector_options: None,
            flush_interval: None,
            ..Default::default()
        })
        .build()
        .await?;
    let mut seed = 400u32;
    let mut gen_elem = || {
        seed = seed.wrapping_mul(1664525).wrapping_add(1013904223);
        ((seed >> 8) as f32) * (1. / 8388608.) - 1.
    };
    let q: Vec<f32> = (0..1536).map(|_| gen_elem()).collect();
    println!(
        "cos(0,0)={:?} cos(0,1)={:?} L2={:?}",
        <f32 as SpatialSimilarity>::cos(&[0., 0.], &[0., 0.]),
        <f32 as SpatialSimilarity>::cos(&[0., 0.], &[0., 1.]),
        f32::l2(&[0., 0.], &[1., 1.])
    );
    let n = 50000u32;
    let mut buf = Vec::with_capacity((n as usize) * 1536);
    for start in (0..n).step_by(1000) {
        let w = db.begin(Snapshot)?;
        for i in start..start + 1000 {
            let mut vec = Vec::with_capacity(6146);
            vec.extend(1536u16.to_le_bytes());
            for _ in 0..1536 {
                let x = gen_elem();
                buf.push(x);
                vec.extend(x.to_le_bytes());
            }
            w.put(i.to_be_bytes(), vec)?;
        }
        w.commit().await?;
    }
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await?;
    s.take("load dataset");
    let mut a = vec![];
    for _ in 0..11 {
        let t = Instant::now();
        let sum: f64 = std::hint::black_box(&buf)
            .chunks_exact(1536)
            .map(|v| <f32 as SpatialSimilarity>::cos(v, &q).unwrap())
            .sum();
        std::hint::black_box(sum);
        a.push(t.elapsed().as_micros());
    }
    a.sort();
    println!("cos-only us {a:?}");
    drop(buf);
    let mut checksum = None;
    for round in 0..6 {
        for j in 0..3 {
            let size = [1, 1048576, 8388608][(j + round) % 3];
            let txn = db.begin(Snapshot)?;
            let t = Instant::now();
            let mut it = txn
                .scan_with_options(.., &ScanOptions::new().with_read_ahead_bytes(size))
                .await?;
            let mut v = [0f32; 1536];
            let mut count = 0;
            let mut sum = 0.;
            while let Some(r) = it.next().await? {
                for (p, b) in v.iter_mut().zip(r.value[2..].chunks_exact(4)) {
                    *p = f32::from_le_bytes(b.try_into().unwrap());
                }
                sum += <f32 as SpatialSimilarity>::cos(&v, &q).unwrap();
                count += 1;
            }
            println!("ahead={size} rows={count} sum={sum} time={:?}", t.elapsed());
            assert_eq!(count, n);
            assert_eq!(*checksum.get_or_insert(sum), sum);
            s.take("scan");
        }
    }
    for stride in [100, 10, 100, 10] {
        let txn = db.begin(Snapshot)?;
        let mut v = [0f32; 1536];
        let mut sum = 0.;
        let start = Instant::now();
        for i in (0..n).step_by(stride) {
            let val = txn.get(i.to_be_bytes()).await?.unwrap();
            for (p, b) in v.iter_mut().zip(val[2..].chunks_exact(4)) {
                *p = f32::from_le_bytes(b.try_into().unwrap());
            }
            sum += <f32 as SpatialSimilarity>::cos(&v, &q).unwrap();
        }
        println!("point stride={stride} sum={sum} time={:?}", start.elapsed());
        s.take("point");
    }
    db.close().await?;
    Ok(())
}
```

</details>
