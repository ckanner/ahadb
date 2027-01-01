# 实验复现手册

2026-12-31　[实验说明](evidence.md) · [数值与摘要](observations.json) · [性能解释](performance.md)

本页保存独立研究脚本，面向原 macOS arm64 环境。旧探针的程序名和测试桶名属于取样时的内容，保留 19 个提取块的原始 SHA-256。所有样本均为合成数据。数据库文件只写入新的临时目录，S3 请求固定到回环地址，终止的进程均由探针创建。下载公开工具和依赖需要网络。

推荐在同一个 shell 中分段执行。每一轮目录必须是新的，避免读到上轮残留。依赖 Rust 1.93.1 stable、Node 26.15.0、Python 3.13.7、uv、macOS 命令行工具、足够的临时空间。`cross-check.py` 的写时复制依赖 APFS。性能脚本里的主机标签固定为原机，异机重跑需改标签并报告差异。没有在其他平台验证这些脚本。

## 1. 提取独立探针

在 ahadb 根目录运行。每个实际脚本的原始 SHA-256 都从同目录的 JSON 读取。此页正文下半部分可独立提取。执行阶段使用系统已有的 rustup 和 Node，构建缓存另设临时目录。不要设置 `PYTHONOPTIMIZE`，脚本依赖断言。

```sh
set -eu
umask 077
export PROJECT="$PWD"
export D="$PROJECT/docs/review-2026-12-31"
export H="$PROJECT/docs/ahadb-v1"
export LAB="$(mktemp -d /tmp/hadb-repeat.XXXXXXXX)"
export MESH="$PROJECT/../mesh"
cd "$LAB"
mkdir tools tmp run canary
python3.13 - "$H" <<'PY'
from pathlib import Path
import hashlib,json,sys
h=Path(sys.argv[1])
lines=(h/'lab.md').read_text().splitlines()
hashes=json.loads((h/'observations.json').read_text())['sources_sha256']
assert len(hashes)==19
for k,sha in hashes.items():
    i=lines.index('<!-- extract '+k+' -->')
    assert lines[i+1].startswith('```')
    end=lines.index('```',i+2)
    code=('\n'.join(lines[i+2:end])+'\n').encode()
    assert hashlib.sha256(code).hexdigest()==sha,k
    p=Path(k)
    assert not p.is_absolute() and '..' not in p.parts
    p.parent.mkdir(parents=True,exist_ok=True)
    with p.open('xb') as f:f.write(code)
print('extracted',len(hashes))
PY
```

## 2. 依赖和二进制

下载与构建仅面向一次性目录。Rust 从上游锁文件起步，首次构建解析外部基准程序的依赖，随后再用 `--locked --offline` 核实。仓库的基准驱动源码保持原样。未要求系统级 cache 清理、磁盘 trim 或提权。每次复测保留自己的锁文件与二进制摘要，工具链、字节路径和依赖解析都可能影响二进制摘要。

```sh
cd "$LAB"
git clone -q --depth 1 --branch v0.8.4 https://github.com/tursodatabase/turso.git turso
test "$(git -C turso rev-parse HEAD)" = 72eafab83fee6ad5876657c5861b1fc9e5a39ec1
uv venv --python 3.13.7 env
uv pip install --python env/bin/python boto3==1.45.11 botocore==1.45.11
curl -fsSL https://github.com/seaweedfs/seaweedfs/releases/download/4.51/darwin_arm64.tar.gz -o weed.tgz
printf '%s  weed.tgz\n' 80000b9ee9129194740d5a766851a536ab8b14c46d18895399fc4bbef2d53c8d | shasum -a 256 -c -
tar -xzf weed.tgz weed
chmod 700 weed
for target in js canary; do
  version=0.8.4
  if test "$target" = canary; then version=0.9.0-pre.13; fi
  (cd "$target" && env -i PATH="$PATH" HOME="$LAB/tools" TMPDIR="$LAB/tmp" \
    npm_config_cache="$LAB/tools/npm" npm install --no-audit --no-fund \
    --ignore-scripts --save-exact "@tursodatabase/database@$version")
done
cp js/fk.mjs js/fk-cold.mjs canary/
export RC="$(rustup show home)"
run_local_probe() {
  env -i HOME="$LAB/tools" PATH="$PATH" TMPDIR="$LAB/tmp" RUSTUP_HOME="$RC" \
    RUSTUP_TOOLCHAIN=stable CARGO_HOME="$LAB/tools/cargo" CARGO_TARGET_DIR="$LAB/run/target" \
    CARGO_BUILD_JOBS=4 CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_HTTP_TIMEOUT=40 \
    CARGO_NET_RETRY=3 "$@"
}
run_local_probe rustc -V | grep -F '1.93.1'
cp turso/Cargo.lock tu/Cargo.lock
cp turso/Cargo.lock driver/Cargo.lock
(cd tu && run_local_probe cargo build && run_local_probe cargo build --locked --offline)
(cd driver && run_local_probe cargo build --profile bench && run_local_probe cargo build --profile bench --locked --offline)
mkdir -p open-driver cuts-driver/src
sed -e 's/throughput/latency/g' -e 's/check-reopen/check-latency/' driver/Cargo.toml > open-driver/Cargo.toml
sed 's/run{}_{}",args\[3\],id/data_{}",id/' driver/check.rs > open-driver/check.rs
cp driver/Cargo.lock open-driver/Cargo.lock
(cd open-driver && run_local_probe cargo build --profile bench --offline && run_local_probe cargo build --profile bench --locked --offline)
sed 's/name = "hadb-lab"/name = "hadb-cuts"/' tu/Cargo.toml > cuts-driver/Cargo.toml
sed 's/"arrivals":n,"returning":results/"positions":o.positions,"arrivals":n,"returning":results/' tu/src/main.rs > cuts-driver/src/main.rs
cp tu/Cargo.lock cuts-driver/Cargo.lock
(cd cuts-driver && run_local_probe cargo build --offline && run_local_probe cargo build --locked --offline)
env -i HOME="$LAB/tools" PATH="$PATH" TMPDIR="$LAB/tmp" "$LAB/env/bin/python" net-asm.py
(cd net-driver && run_local_probe cargo build --offline && run_local_probe cargo build --locked --offline)
local_lab() { env -i PATH="$PATH" HOME="$LAB/tools" TMPDIR="$LAB/tmp" AWS_EC2_METADATA_DISABLED=true PYTHONDONTWRITEBYTECODE=1 "$LAB/env/bin/python" "$@"; }
run_local_node() {
  env -i HOME="$LAB/tools" PATH="$PATH" TMPDIR="$LAB/tmp" node "$@"
}
```

## 3. 并行事务、对象条件发布和约束

```sh
cd "$LAB"
local_lab probe.py trial2 noop race bucket
local_lab scale.py trial3
local_lab cuts.py slices
local_lab network.py network 3
run_local_node js/constraint.mjs
run_local_node js/fk.mjs --sqlite
for target in js canary; do
  run_local_node "$target/fk.mjs" >"fk-$target.log"
  cat "fk-$target.log"
  run_local_node "$target/fk-cold.mjs" "$(tail -1 "fk-$target.log")"
done
```

预期产生 `trial2/observed.json`、`trial3/scale.json`、`slices/cuts.json`、`network/network.json` 与各目录下的 `result.json`。约束反例会记录不满足不变量的次数，不以子进程状态码代替语义判断。`fk-cold.mjs` 只对全新副本运行 checkpoint。不要把实验对象的破坏性对照改为真实桶端点。

## 4. 两个独立的性能驱动

```sh
cd "$LAB"
local_lab measure.py matched 6 2 100 3 1 2 4 8 16 32 64
local_lab measure.py single 6 2 1 3 1 2 4 8 16 32 64
local_lab openloop.py latency 8 2
```

保留 `matched/series.json`、`single/series.json`、`latency/series.json` 和本次每轮 CSV。正式测量不可并发运行不同档位。吞吐脚本在核对重开结果后删除**它自己新建的当轮数据库**。延迟脚本保留本轮数据供核对。主文档的观察值只汇总最初一轮完整系列。

### 可选的配置错配对照

另用单独目录运行一个全新样本。原样本的 checkpoint 分布受调度影响，默认重开失败并非每次必现。遇到原始错误以外的失败，脚本会停止。没有遗留 WAL 时，默认配置也可能通过。不能将重跑成功覆盖原始失败记录。

```sh
cd "$LAB"
mkdir control
run/target/release/txn-throughput --engine turso --connections 2 --mode concurrent \
  --io syscall --batch-size 100 --checkpointer 1000 --checkpoint-mode passive \
  --duration 6 --warmup 2 --run 1 --db-dir "$LAB/control" --out-dir "$LAB/control"
total=$(local_lab -c "import csv;print(100*sum(1 for r in csv.DictReader(open('control/turso-c2-r1.csv'))))")
local_lab cross-check.py "$LAB/control/turso-c2-r1.db" "$total" 1
```

## 5. Mesh 合成输入和业务语义

只在本地有对应 Mesh 代码和依赖时运行。复用[上轮捕获器](../review-2026-12-31/scap-lab.md#L104-L141)，读取空会话上的 SQL，不复制用户库。默认、实验开关和只去掉 WITHOUT ROWID 三组预期失败，另外两组应完成。对比实测报错文本，不把所有异常都计为同一种失败。

```sh
cd "$LAB"
set -eu
mesh=$(cd "$MESH" && pwd -P)
test "$(git -C "$mesh" rev-parse HEAD)" = 4336f2e989b30bd3e3e1d0b2685871b42ae273ce
out="$LAB/business"
mkdir -m700 "$out"; cd "$D";python3 - "$out" <<'PY'
from pathlib import Path
import sys
doc=Path('scap-lab.md').read_text().splitlines()
i=doc.index('<!-- extract capture.cjs -->')
(Path(sys.argv[1])/'capture.cjs').write_text('\n'.join(doc[i+2:doc.index('```',i+2)])+'\n')
PY
(
 cd "$mesh"
 printf '%s\n' "export { SessionSqliteFile } from './mesh-scale/session/session-store.ts'" |
    node_modules/.bin/esbuild --bundle --platform=node --format=cjs --packages=external --outfile="$out/mesh-api.cjs"
)
cd "$out"
env -i HOME="$out" PATH="$PATH" NODE_PATH="$mesh/node_modules" node capture.cjs >capture.log 2>&1
shasum -a 256 mesh-fixture.json
cd "$LAB"
for mode in default experimental adapted diagnostic guarded; do
  if run_local_node js/traces.mjs "$mode" >"$mode.log" 2>&1; then
    case "$mode" in diagnostic|guarded) cat "$mode.log" ;; *) echo "unexpected success $mode"; exit 1 ;; esac
  else
    case "$mode" in
      default) grep -F 'WITHOUT ROWID tables are an experimental feature' "$mode.log" ;;
      experimental) grep -F 'CREATE INDEX on WITHOUT ROWID tables is not supported' "$mode.log" ;;
      adapted) grep -F 'malformed JSON' "$mode.log" ;;
      *) cat "$mode.log"; exit 1 ;;
    esac
  fi
done
run_local_node js/check-inbox.mjs "$MESH"
```

## 6. 证据核对

每轮取对应目录的 JSON，对照 [observations.json](observations.json)。`callback_and_object` 为 16 个写者、向量与回调组，`extra_64_and_publication` 为 64 个写者与对象请求链，`prefix_cuts` 为逐帧检查与尾部破坏，`loopback` 为独立客户端进程到同库的完整实验，`repeat` 为独立目录复核，`benchmarks` 为两个闭环系列和一个开环系列，`reopen_control` 为配置交叉读取。`mesh` 记录纯合成用例，`constraints` 和 `foreign_keys` 按时序归并。重复次数和业务断言应可独立核实。调度顺序、延迟、随机数长度和机器相关摘要通常不同。

```sh
cd "$LAB"
local_lab - <<'PY'
import json
from pathlib import Path
def read(f):return json.loads(Path(f).read_text())
r=read('trial2/observed.json')
cases=r['cases']+read('trial3/scale.json')['cases']
assert len(cases)==12
assert all(c['stale']==c['immutable_create_control']==412 and c['missing']==404 for c in cases)
assert all(c['confirmed']==3*c['n'] and c['per_group_calls']==[5,5,5] for c in cases)
assert sum(c['confirmed'] for c in cases)==1008
assert sum(c['local_processes_killed'] for c in cases)==48
assert len(r['modes'])==25 and all(c['arrivals']==c['verified']==16 for c in r['modes'])
s=read('slices/cuts.json')['cases']
assert sum(c['points'] for c in s)==240
assert all(c['full']['visible']==c['n'] for c in s)
net=read('network/network.json')['rounds']
assert len(net)==9 and sum(r['lookups'] for r in net)==288
assert all(r['pids']==r['n']==r['frames']==r['receipts_checked']==2*r['reply_omitted'] for r in net)
assert all(r['all_request_bodies_checked'] and r['original_writer_killed'] and r['overlap'] for r in net)
print('tail damage',[(c['n'],c['drop_byte'],c['flip_byte']) for c in s])
for name,n in [('matched',21),('single',21),('latency',12)]:
    series=read(name+'/series.json')['measurements']
    assert len(series)==n
    print(name,n,'restarts',sum(int(t['restarts']) for t in series))
for source in Path.cwd().glob('fk-*/result.json'):
    v=read(source)
    print(v['version'], {k:sum(not r['allowed'] for r in v['results'] if r['mode']==k) for k in ('serial','parallel','guarded')})
PY
```

保留需要的结果后仅清理自己的实验目录。以下不是面向 SCAP 的生产模块或发布脚本，代码只用于研究性对照。

## 7. 探针源码

### tu/Cargo.toml

<!-- extract tu/Cargo.toml -->
```toml
[package]
name = "hadb-lab"
version = "0.1.0"
edition = "2021"
[dependencies]
turso_core = { path = "../turso/core", features = ["conn_raw_api"] }
serde_json = "1.0"
```

### tu/src/main.rs

<!-- extract tu/src/main.rs -->
```rust
use serde_json::json;
use std::{
    cell::Cell,
    env, fs,
    io::{self, Write},
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
        Arc, Barrier, Mutex,
    },
    thread,
    time::{Duration, Instant},
};
use turso_core::io::FileSyncType;
use turso_core::mvcc::database::{LogRecord, RowVersion};
use turso_core::mvcc::persistent_storage::{
    logical_log::{LogHeader, OnSerializationComplete},
    DurableStorage, LogicalLogTruncateOutcome as Trunc, Storage,
};
use turso_core::storage::sqlite3_ondisk::DatabaseHeader;
use turso_core::{
    CheckpointResult, Completion, Connection, Database, File, OpenFlags, OpenOptions, PlatformIO,
    Result, SqliteDialect, IO,
};
thread_local! {static ARRIVED:Cell<bool> = const {Cell::new(false)};}
#[derive(Default, Debug)]
struct Observed {
    rows: usize,
    writes: usize,
    hooks: usize,
    advances: usize,
    syncs: Vec<usize>,
    bytes: Vec<u8>,
    positions: Vec<(u64, usize, u32, u32)>,
    discards: usize,
}
#[derive(Debug)]
struct Tap {
    base: Arc<dyn DurableStorage>,
    on: AtomicBool,
    observed: Mutex<Observed>,
    serial: Barrier,
    arrivals: AtomicUsize,
    hook_wait: u64,
    sync_wait: u64,
}
impl DurableStorage for Tap {
    fn serialize_row_version(
        &self,
        r: &mut LogRecord,
        v: &RowVersion,
        e: Option<&[u8]>,
    ) -> Result<()> {
        if self.on.load(SeqCst) {
            self.observed.lock().unwrap().rows += 1;
            if !ARRIVED.with(|x| x.replace(true)) {
                self.arrivals.fetch_add(1, SeqCst);
                self.serial.wait();
            }
        }
        self.base.serialize_row_version(r, v, e)
    }
    fn serialize_database_header(&self, r: &mut LogRecord, h: &DatabaseHeader) -> Result<()> {
        self.base.serialize_database_header(r, h)
    }
    fn log_tx(&self, m: LogRecord, cb: OnSerializationComplete<'_>) -> Result<(Completion, u64)> {
        if !self.on.load(SeqCst) {
            return self.base.log_tx(m, cb);
        }
        self.base.log_tx(
            m,
            Some(&|bytes, meta| {
                let mut o = self.observed.lock().unwrap();
                o.writes += 1;
                o.positions.push((
                    meta.logical_start_offset,
                    bytes.len(),
                    meta.start_crc32c,
                    meta.end_crc32c,
                ));
                o.bytes.extend_from_slice(bytes.as_slice());
                drop(o);
                if let Some(f) = cb {
                    f(bytes, meta)?
                }
                Ok(())
            }),
        )
    }
    fn on_log_write_complete(&self) -> Result<Completion> {
        if self.on.load(SeqCst) {
            self.observed.lock().unwrap().hooks += 1;
            if self.hook_wait != 0 {
                thread::sleep(Duration::from_millis(self.hook_wait));
            }
        }
        self.base.on_log_write_complete()
    }
    fn sync(&self, t: FileSyncType) -> Result<Completion> {
        if self.on.load(SeqCst) {
            let mut o = self.observed.lock().unwrap();
            let n = o.advances;
            o.syncs.push(n);
            drop(o);
            if self.sync_wait != 0 {
                thread::sleep(Duration::from_millis(self.sync_wait))
            }
        }
        self.base.sync(t)
    }
    fn update_header(&self) -> Result<Completion> {
        self.base.update_header()
    }
    fn truncate(&self, x: u64) -> Result<(Completion, Trunc)> {
        self.base.truncate(x)
    }
    fn reset_to_fresh_header(&self) -> Result<Completion> {
        self.base.reset_to_fresh_header()
    }
    fn get_logical_log_file(&self) -> Arc<dyn File> {
        self.base.get_logical_log_file()
    }
    fn logical_log_offset(&self) -> u64 {
        self.base.logical_log_offset()
    }
    fn should_checkpoint(&self) -> bool {
        self.base.should_checkpoint()
    }
    fn set_checkpoint_threshold(&self, x: i64) {
        self.base.set_checkpoint_threshold(x)
    }
    fn checkpoint_threshold(&self) -> i64 {
        self.base.checkpoint_threshold()
    }
    fn upgrade_header_for_log_tx(&self, r: &LogRecord) -> Result<Option<Completion>> {
        self.base.upgrade_header_for_log_tx(r)
    }
    fn advance_logical_log_offset_after_success(&self, n: u64) -> Result<()> {
        if self.on.load(SeqCst) {
            self.observed.lock().unwrap().advances += 1
        }
        self.base.advance_logical_log_offset_after_success(n)
    }
    fn discard_pending_log_write(&self) -> Result<()> {
        if self.on.load(SeqCst) {
            self.observed.lock().unwrap().discards += 1
        }
        self.base.discard_pending_log_write()
    }
    fn restore_logical_log_state_after_recovery(&self, o: u64, c: u32) {
        self.base.restore_logical_log_state_after_recovery(o, c)
    }
    fn set_header(&self, h: LogHeader) {
        self.base.set_header(h)
    }
    fn on_checkpoint_start(&self) -> Result<()> {
        self.base.on_checkpoint_start()
    }
    fn on_checkpoint_end(&self, r: Result<&CheckpointResult>) -> Result<()> {
        self.base.on_checkpoint_end(r)
    }
}
fn rows(c: &Arc<Connection>, sql: &str) -> Vec<Vec<i64>> {
    c.prepare(sql)
        .unwrap()
        .run_collect_rows()
        .unwrap()
        .iter()
        .map(|r| r.iter().map(|v| v.as_int().unwrap()).collect())
        .collect()
}
fn dim() -> usize {
    std::env::var("LAB_DIM")
        .unwrap_or("0".into())
        .parse()
        .unwrap()
}
fn literal(i: usize) -> String {
    assert!([512, 1536].contains(&dim()));
    format!("vector32('[1,{i}{}]')", ",0".repeat(dim() - 2))
}
fn state(c: &Arc<Connection>) -> serde_json::Value {
    if dim() > 0 {
        let has = rows(c, "SELECT count(*) FROM tasks WHERE emb IS NOT NULL")[0][0];
        if has != 0 {
            assert_eq!(has, 16);
            let ranked=rows(c,&format!("SELECT id FROM tasks WHERE id%2=0 ORDER BY vector_distance_cos(emb,{}),id LIMIT 3",literal(0)));
            assert_eq!(ranked, vec![vec![2], vec![4], vec![6]]);
            let same = rows(
                c,
                &format!("SELECT count(*) FROM tasks WHERE length(emb)={}", dim() * 4),
            );
            assert_eq!(same, vec![vec![has]]);
        }
    }
    json!({"tasks":rows(c,"SELECT id,n,stamp FROM tasks ORDER BY id"),"journal":rows(c,"SELECT id,worker,length(payload) FROM journal ORDER BY id")})
}
fn open(path: &str, n: usize, hook: u64, sync: u64) -> (Arc<Database>, Arc<Tap>) {
    let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
    let log = io
        .open_file(&format!("{path}-log"), OpenFlags::default(), false)
        .unwrap();
    let inner = Arc::new(Storage::new(log, io.clone(), None));
    let tap = Arc::new(Tap {
        base: inner,
        on: AtomicBool::new(false),
        observed: Mutex::default(),
        serial: Barrier::new(n),
        arrivals: AtomicUsize::new(0),
        hook_wait: hook,
        sync_wait: sync,
    });
    let db = Database::open(
        io,
        path,
        OpenOptions::new(Arc::new(SqliteDialect))
            .durable_storage(tap.clone() as Arc<dyn DurableStorage>),
    )
    .unwrap();
    (db, tap)
}
fn main() {
    let a: Vec<_> = env::args().collect();
    let (action, path, n) = (a[1].as_str(), &a[2], a[3].parse::<usize>().unwrap());
    let num = |i: usize| {
        a.get(i)
            .map(|s| s.parse::<u64>().unwrap())
            .unwrap_or_default()
    };
    let (db, tap) = open(path, n, num(5), num(6));
    let c = db.connect().unwrap();
    if action == "seed" {
        c.pragma_update("journal_mode", "'mvcc'").unwrap();
        c.execute(if dim() > 0 {
            "CREATE TABLE tasks(id INTEGER PRIMARY KEY,n INTEGER,stamp INTEGER,emb BLOB)"
        } else {
            "CREATE TABLE tasks(id INTEGER PRIMARY KEY,n INTEGER,stamp INTEGER)"
        })
        .unwrap();
        c.execute("CREATE TABLE journal(id INTEGER PRIMARY KEY,worker INTEGER,payload BLOB)")
            .unwrap();
        c.execute("BEGIN CONCURRENT").unwrap();
        for id in 1..=n {
            c.execute(format!("INSERT INTO tasks(id,n,stamp) VALUES({id},0,0)"))
                .unwrap();
        }
        c.execute("COMMIT").unwrap();
        println!("{}", state(&c));
        c.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
        c.close().unwrap();
        return;
    }
    assert!(c.mvcc_enabled());
    if action == "read" {
        println!("{}", state(&c));
        c.close().unwrap();
        return;
    }
    if action == "noop" {
        assert_eq!(n, 1);
        c.execute("PRAGMA synchronous=FULL").unwrap();
        tap.on.store(true, SeqCst);
        c.execute("BEGIN CONCURRENT").unwrap();
        let ret = rows(&c, "UPDATE tasks SET n=n+1 WHERE id<0 RETURNING id");
        let rand = rows(&c, "SELECT random()");
        assert_eq!(ret.len(), 0);
        assert_eq!(rand.len(), 1);
        c.execute("COMMIT").unwrap();
        tap.on.store(false, SeqCst);
        let o = tap.observed.lock().unwrap();
        println!(
            "{}",
            json!({"log_tx":o.writes,"on_log_write_complete":o.hooks,"syncs":o.syncs.len(),"returned_rows":rand.len(),"changed_rows":ret.len()})
        );
        drop(o);
        c.close().unwrap();
        return;
    }
    assert_eq!(action, "stage");
    let run = num(4);
    let full = num(7) == 0;
    let group = num(8) == 0;
    let sql = if full {
        "PRAGMA synchronous=FULL"
    } else {
        "PRAGMA synchronous=NORMAL"
    };
    c.execute(sql).unwrap();
    c.execute(if group {
        "PRAGMA mvcc_group_commit=on"
    } else {
        "PRAGMA mvcc_group_commit=off"
    })
    .unwrap();
    tap.set_checkpoint_threshold(-1);
    let before = state(&c);
    if dim() > 0 {
        c.execute("BEGIN CONCURRENT").unwrap();
        c.execute(format!(
            "UPDATE tasks SET n=-5,emb={} WHERE id=16",
            literal(0)
        ))
        .unwrap();
        assert_eq!(rows(&c, "SELECT n FROM tasks WHERE id=16"), vec![vec![-5]]);
        c.execute("ROLLBACK").unwrap();
        assert_eq!(state(&c), before);
    }
    let start_off = tap.logical_log_offset();
    let log_before = fs::read(format!("{path}-log")).unwrap();
    let start = Arc::new(Barrier::new(n + 1));
    let wrote = Arc::new(Barrier::new(n + 1));
    let go = Arc::new(Barrier::new(n + 1));
    let mut handles = vec![];
    for id in 1..=n {
        let q = db.connect().unwrap();
        q.execute(sql).unwrap();
        let (start, wrote, go) = (start.clone(), wrote.clone(), go.clone());
        handles.push(thread::spawn(move||{
            start.wait();
            q.execute("BEGIN CONCURRENT").unwrap();
            let embedding=if dim()>0{format!(",emb={}",literal(id))}else{String::new()};
            let changes=rows(&q,&format!("UPDATE tasks SET n=n+1, stamp=random(){embedding} WHERE id={id} RETURNING id,n,stamp"));
            assert_eq!(changes.len(),1);
            assert_eq!(changes[0][0],id as i64);
            let rid=run*10000+id as u64;
            q.execute(format!("INSERT INTO journal VALUES({rid},{id},zeroblob(1024))")).unwrap();
            assert_eq!(rows(&q,"SELECT count(*) FROM journal"),vec![vec![before_len(&q,n)]]);
            wrote.wait();
            go.wait();
            q.execute("COMMIT").unwrap();
            (changes[0].clone(),q)
        }));
    }
    start.wait();
    wrote.wait();
    assert_eq!(state(&c), before);
    tap.on.store(true, SeqCst);
    let timer = Instant::now();
    go.wait();
    let done = handles
        .into_iter()
        .map(|h| h.join().unwrap())
        .collect::<Vec<_>>();
    let elapsed = timer.elapsed().as_micros();
    tap.on.store(false, SeqCst);
    let results = done.iter().map(|s| s.0.clone()).collect::<Vec<_>>();
    let after = state(&c);
    assert_eq!(after["tasks"], json!(results));
    let mut o = tap.observed.lock().unwrap();
    let log = fs::read(format!("{path}-log")).unwrap();
    let off = o.positions[0].0 as usize;
    let end = tap.logical_log_offset() as usize;
    assert_eq!(log[off..end], o.bytes[..]);
    for pair in o.positions.windows(2) {
        assert_eq!(pair[0].0 + pair[0].1 as u64, pair[1].0);
        assert_eq!(pair[0].3, pair[1].2);
    }
    assert_eq!(o.discards, 0);
    assert_eq!(tap.arrivals.load(SeqCst), n);
    assert_eq!((o.writes, o.hooks, o.advances), (n, n, n));
    fs::write("frames", &o.bytes).unwrap();
    fs::write("prefix", &log[..off]).unwrap();
    println!(
        "{}",
        json!({"arrivals":n,"returning":results,"rows":o.rows,"log_tx":o.writes,"on_log_write_complete":o.hooks,"sync_ends":o.syncs,
        "before_len":log_before.len(),"before_offset":start_off,"prefix":off,"prefix_same":log_before.get(..off)==Some(&log[..off]),"frames":o.bytes.len(),
        "end":end,"full":full,"group":group,"commit_us":elapsed,"hook_ms":num(5),"sync_ms":num(6)})
    );
    io::stdout().flush().unwrap();
    o.bytes.clear();
    drop(o);
    let mut line = String::new();
    io::stdin().read_line(&mut line).unwrap();
    std::process::exit(0);
}
fn before_len(q: &Arc<Connection>, n: usize) -> i64 {
    let own = rows(q, "SELECT sum(n) FROM tasks")[0][0];
    assert_eq!((own - 1) % n as i64, 0);
    own
}
```

### probe.py

<!-- extract probe.py -->
```python
"""Local research probe. The controller below is not the SCAP server."""
import os, sys, subprocess as sp, tempfile, signal, time, itertools, statistics, random
import shutil, hashlib, json, socket, secrets, base64, selectors
from pathlib import Path
from contextlib import contextmanager
import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
BASE=Path(__file__).resolve().parent
WEED=BASE/'weed'
EXE=BASE/'run/target/debug/hadb-lab'
assert __debug__ and hashlib.sha256((BASE/'weed.tgz').read_bytes()).hexdigest()=='80000b9ee9129194740d5a766851a536ab8b14c46d18895399fc4bbef2d53c8d'
assert b'4.51 153ab668c99731a6d29492bf6c61d0b4fa701101' in sp.check_output([WEED,'version'],stderr=sp.STDOUT)
os.umask(0o077)
ROOT=BASE/sys.argv[1]
assert ROOT.parent==BASE and not ROOT.exists()
ROOT.mkdir()
def enc(v):return json.dumps(v,sort_keys=True,separators=(',',':')).encode()
def digest(b):return hashlib.sha256(b).hexdigest()
def assert_status(e,expected):
    assert e.response['ResponseMetadata']['HTTPStatusCode']==expected,e
def expect_status(code,fn):
    try:fn()
    except ClientError as e:
        assert_status(e,code)
        return code
    raise AssertionError(f'expected HTTP {code}')
def log(s):print(s,flush=True)
@contextmanager
def store():
    used=set()
    def free():
        while True:
            with socket.socket() as s:
                s.bind(('127.0.0.1',0));p=s.getsockname()[1]
            if p not in used:used.add(p);return p
    work=ROOT/'local';work.mkdir()
    procs=[]
    access=secrets.token_hex(16);secret=secrets.token_hex(32)
    f=work/'test.json'
    f.write_bytes(enc(dict(identities=[dict(name='local',credentials=[dict(accessKey=access,secretKey=secret)],actions=['Admin','Read','Write','List'])])))
    roles=('master','volume','filer','s3')
    ports={r:(free(),free()) for r in roles}
    addr=lambda r:'127.0.0.1:%s.%s'%ports[r]
    extra={'master':['-mdir='+str(work/'master'),'-peers=none','-telemetry=false','-volumeSizeLimitMB=64','-volumePreallocate=false'],
           'volume':['-dir='+str(work/'volume'),'-master='+addr('master'),'-max=2'],
           'filer':['-defaultStoreDir='+str(work/'filer'),'-master='+addr('master')],
           's3':['-filer='+addr('filer'),'-config='+str(f),'-port.iceberg=0','-port.lance=0']}
    try:
        for r in roles:
            (work/r).mkdir()
            args=[WEED,r,'-ip=127.0.0.1','-ip.bind=127.0.0.1','-port='+str(ports[r][0]),'-port.grpc='+str(ports[r][1]),*extra[r]]
            with (work/(r+'.log')).open('wb') as dest:
                procs.append(sp.Popen(args,cwd=work,stdout=dest,stderr=sp.STDOUT))
        endpoint='http://127.0.0.1:'+str(ports['s3'][0])
        client=boto3.client('s3',endpoint_url=endpoint,region_name='us-east-1',aws_access_key_id=access,aws_secret_access_key=secret,config=Config(signature_version='s3v4',s3={'addressing_style':'path'},connect_timeout=1,read_timeout=3,retries={'total_max_attempts':1},request_checksum_calculation='when_required',response_checksum_validation='when_required'))
        start=time.monotonic()
        while True:
            assert all(p.poll() is None for p in procs)
            try:
                if not client.list_buckets()['Buckets']:client.create_bucket(Bucket='hadb-local')
                client.put_object(Bucket='hadb-local',Key='probe',Body=b'ok')
                break
            except Exception:
                if time.monotonic()-start>35:raise
                time.sleep(.2)
        yield client
        assert all(p.poll() is None for p in procs)
        client.close()
    finally:
        for child in reversed(procs):
            if child.poll() is None:child.kill()
            child.wait(10)
        f.unlink(missing_ok=True)

def workdir():return Path(tempfile.mkdtemp(dir=ROOT))
def cli(path,cmd,n):
    p=sp.run([EXE,cmd,'data',str(n)],capture_output=True,cwd=path,text=True,timeout=25)
    if p.returncode!=0:log(p.stderr[-900:]);p.check_returncode()
    return json.loads(p.stdout)
def seed(n):
    d=workdir()
    try:
        init=cli(d,'seed',n)
        assert init==dict(tasks=[[i,0,0] for i in range(1,n+1)],journal=[])
        assert all((not (d/a).exists()) or (d/a).stat().st_size==0 for a in ('data-wal','data-log'))
        return (d/'data').read_bytes()
    finally:shutil.rmtree(d)
def disk(base,tail):
    d=workdir()
    (d/'data').write_bytes(base)
    if tail:(d/'data-log').write_bytes(tail)
    return d
def read(base,tail,n):
    d=disk(base,tail)
    try:return cli(d,'read',n)
    finally:shutil.rmtree(d)
@contextmanager
def stage(base,tail,n,rid,hook=0,sync=0,normal=0,single=0):
    d=disk(base,tail)
    args=[EXE,'stage','data',*map(str,(n,rid,hook,sync,normal,single))]
    with (d/'stderr.log').open('wb') as stderr:
        p=sp.Popen(args,cwd=d,stdin=sp.PIPE,stdout=sp.PIPE,stderr=stderr)
    raw=None
    try:
        with selectors.DefaultSelector() as sel:
            sel.register(p.stdout,selectors.EVENT_READ)
            assert sel.select(18),'stage timeout'
        raw=p.stdout.readline()
        if not raw:
            log((d/'stderr.log').read_text()[-900:]);raise RuntimeError('stage failed')
        r=json.loads(raw)
        assert n==r['arrivals']==r['log_tx']==r['on_log_write_complete']
        assert len(r['returning'])==n and r['prefix_same'] and r['prefix']==len(tail)
        assert (d/'prefix').read_bytes()==tail
        assert (d/'data-wal').stat().st_size==0
        body=(d/'frames').read_bytes()
        assert (d/'data-log').read_bytes()==tail+body and len(body)==r['frames']
        assert p.poll() is None
        yield r,body
    finally:
        if p.poll() is None:p.kill()
        k=p.wait(10);p.stdin.close();p.stdout.close()
        shutil.rmtree(d)
        if raw:assert k==-signal.SIGKILL

class Bucket:
    def __init__(self,s,pre):
        self.s=s;self.pre=pre+'/'
        self.trace=[]
    def key(self,key):return dict(Bucket='hadb-local',Key=self.pre+key)
    def put(self,key,body,etag=None):
        self.trace.append('put')
        cond={'IfNoneMatch':'*'} if etag is None else {'IfMatch':etag}
        q=self.s.put_object(**self.key(key),Body=body,**cond)
        assert q['ResponseMetadata']['HTTPStatusCode']==200
        return q['ETag']
    def get(self,key):
        self.trace.append('get')
        q=self.s.get_object(**self.key(key))
        try:return q['Body'].read(),q['ETag']
        finally:q['Body'].close()
    def head(self):
        b,t=self.get('head')
        return json.loads(b),t
    def dep(self,data):
        k='obj/'+digest(data)
        self.put(k,data)
        assert self.load(k)==data
        return k
    def load(self,key):
        b,_=self.get(key)
        if key!='obj/'+digest(b):raise ValueError('checksum')
        return b
    def pack(self,head,run,raw,z):
        assert head['active'] and z['prefix']==head['offset']
        b=enc(dict(parent=head['ref'],run=run,scope=self.pre,seq=head['seq'],generation=head['generation'],
                   frames=base64.b64encode(raw).decode(),returns=z['returning']))
        name=self.dep(b)
        # Separate publication-time manifest check in this reduced model.
        assert self.load(name)==b
        return dict(head,ref=name,rev=head['rev']+1,seq=head['seq']+len(z['returning']),offset=z['end']),len(b)
    def restore(self,n):
        h,e=self.head()
        base=self.load(h['seed'])
        chain=[];seen=set()
        k=h['ref']
        while k:
            assert k not in seen and len(seen)<10
            seen.add(k);p=json.loads(self.load(k))
            assert p['scope']==self.pre
            chain.append(p);k=p['parent']
        logparts=[];journal=[];lookups={}
        for p in reversed(chain):
            assert p['seq']==len(journal)
            logparts.append(base64.b64decode(p['frames'],validate=True))
            for id,x in enumerate(p['returns'],1):
                assert id==x[0] and len(x)==3
                req=p['run']*10000+id
                assert req not in lookups
                lookups[req]=x
                journal.append([req,id,1024])
        tail=b''.join(logparts)
        assert len(journal)==h['seq'] and len(tail)==h['offset']
        now=read(base,tail,n)
        assert now['journal']==sorted(journal)
        assert now['tasks']==(chain[0]['returns'] if chain else [[i,0,0] for i in range(1,n+1)])
        check,t=self.head()
        assert t==e and check==h
        return h,e,base,tail,lookups

def experiment(s,k,n):
    b=Bucket(s,'trial'+str(k))
    base=seed(n)
    init=b.dep(base)
    assert expect_status(412,lambda:b.put(init,b'other'))==412
    h=dict(seed=init,ref=None,seq=0,rev=1,offset=0,owner='A',generation=1,active=True)
    b.put('head',enc(h))
    h,e,base,tail,lookup=b.restore(n)
    sizes=[];counts=[];deltas=[]
    async_results={}
    # Same parent, two candidate groups. The first holder loses ownership.
    with stage(base,tail,n,1) as (z0,raw0):
        stale,_=b.pack(h,1,raw0,z0)
        assert b.restore(n)[-1]=={}
        inactive=dict(h,owner='B',generation=2,active=False,rev=2)
        b.put('head',enc(inactive),e)
        assert b.restore(n)[0]==inactive
        p,t=b.head()
        b.put('head',enc(dict(p,active=True,rev=3)),t)
        h1,t1,base1,tail1,_=b.restore(n)
        assert h1['owner']=='B' and h1['active']
        with stage(base1,tail1,n,2) as (z,raw):
            b.trace.clear()
            parent,tag=b.head()
            assert parent==h1 and tag==t1
            fresh,size=b.pack(parent,2,raw,z)
            b.put('head',enc(fresh),tag)
            # Intentionally do not hand a success result to an application.
            assert b.trace==['get','put','get','get','put']
            counts.append(len(b.trace));sizes.append(size);deltas.append(len(raw))
            async_results.update({20000+x[0]:x for x in z['returning']})
        denied=expect_status(412,lambda:b.put('head',enc(stale),e))
    h2,e2,base2,tail2,original=b.restore(n)
    assert h2==fresh and original==async_results
    assert not any(i<20000 for i in original)
    for r in (3,4):
        b.trace.clear()
        p,t=b.head()
        assert p==h2 and t==e2
        with stage(base2,tail2,n,r) as (z,raw):
            h3,size=b.pack(p,r,raw,z)
            b.put('head',enc(h3),t)
            assert b.trace==['get','put','get','get','put']
            counts.append(len(b.trace));sizes.append(size);deltas.append(len(raw))
            async_results.update({r*10000+x[0]:x for x in z['returning']})
        h2,e2,base2,tail2,original=b.restore(n)
        assert h2==h3 and original==async_results
    assert len(original)==n*3 and all(x[1]==3 for x in z['returning'])
    # Verify explicit dependency rejection in our controller on damaged or missing bytes.
    final=h2['ref']
    obj,tag=b.get(final)
    try:
        b.put(final,obj[:-2]+b'xx',tag)
        try:b.restore(n)
        except ValueError as ex:assert str(ex)=='checksum'
        else:raise AssertionError('checksum not enforced')
    finally:b.s.delete_object(**b.key(final))
    missing=expect_status(404,lambda:b.restore(n))
    return dict(n=n,stale=denied,confirmed=len(original),unpublished_after_recovery=0,
                per_group_calls=counts,pack_bytes=sizes,frames_bytes=deltas,missing=missing,altered='checksum',
                local_processes_killed=4,controller_assumed_lost_ack=n,immutable_create_control=412)

def race_metrics():
    n=16;base=seed(n);results=[]
    modes=[('full',0,0,0,0),('hook3',3,0,0,0),('sync3',0,3,0,0),('normal',0,0,1,0),('ungrouped',0,0,0,1)]
    for i in range(5):
        for name,hook,sync,normal,single in modes[i:]+modes[:i]:
            with stage(base,b'',n,1,hook,sync,normal,single) as (z,raw):
                answers=z.pop('returning')
            cold=read(base,raw,n)
            assert cold['tasks']==answers and len(cold['journal'])==n
            z.update(mode=name,repetition=i,verified=n)
            results.append(z)
    return results
if __name__=='__main__':
    payload=dict(executable=digest(EXE.read_bytes()),source=digest((BASE/'tu/src/main.rs').read_bytes()),driver=digest(Path(__file__).read_bytes()))
    if 'noop' in sys.argv:
        d=disk(seed(1),b'')
        try:
            payload['noop']=cli(d,'noop',1)
            print('noop',payload['noop'],flush=True)
        finally:shutil.rmtree(d)
    if 'race' in sys.argv:
        payload['modes']=race_metrics()
        for name in sorted(set(r['mode'] for r in payload['modes'])):
            values=[r for r in payload['modes'] if r['mode']==name]
            log((name,[len(r['sync_ends']) for r in values],[r['commit_us'] for r in values]))
    if 'bucket' in sys.argv:
        with store() as s:
            payload['cases']=[]
            for dim in (0,512,1536):
                os.environ['LAB_DIM']=str(dim)
                for j in range(3):
                    x=experiment(s,str(dim)+'-'+str(j),16)
                    x['dim']=dim
                    payload['cases'].append(x);log(x)
    (ROOT/'observed.json').write_text(json.dumps(payload,indent=2)+'\n')
```

### scale.py

<!-- extract scale.py -->
```python
"""Extra scale and object-path diagnostic. Reuses only locally generated data."""
import probe as p
import time,sys,json,statistics
from pathlib import Path
t=time.perf_counter_ns
assert __debug__
def cycle(s,tag,w,pack,reps=40):
    # Synthetic bytes. No SQL, no native adoption or ACK in this measurement.
    b=p.Bucket(s,'cost'+tag)
    b.put('head',p.enc(dict(seq=0,ref=None)))
    out=[]
    for i in range(reps+4):
        b.trace.clear()
        a=t()
        parent,e=b.head()
        assert parent['seq']==i*w
        key='obj/'+p.digest(pack[i])
        h=p.enc(dict(ref=key,seq=(i+1)*w))
        d=t()
        b.put(key,pack[i])
        f=t()
        assert b.load(key)==pack[i]
        q=t()
        assert b.load(key)==pack[i]
        k=t()
        b.put('head',h,e)
        z=t()
        assert b.trace==['get','put','get','get','put']
        if i>=4:out.append([round((j-l)/1000) for l,j in [(a,d),(d,f),(f,q),(q,k),(k,z),(a,z)]])
    h,etag=b.head()
    assert h['seq']==(reps+4)*w and b.load(h['ref'])==pack[-1]
    mean=round(statistics.mean(r[-1] for r in out),2)
    return dict(members=w,bytes=len(pack[0]),mean_us=mean,warmup=4,per_cycle_us=out)
if __name__=='__main__':
    payload={'driver':p.digest(Path(__file__).read_bytes()),'cases':[],'cost':[]}
    with p.store() as s:
        for j in range(3):
            r=p.experiment(s,'n64-'+str(j),64)
            payload['cases'].append(r);p.log(('n64',r))
        # sizes chosen near a group with a 1 KiB witness per member; 40 iterations per series.
        for j in range(3):
            for n in ((1,16,64) if j%2==0 else (64,16,1)):
                size=1536*n
                pack=[p.secrets.token_bytes(size) for _ in range(44)]
                r=cycle(s,str(n)+'-'+str(j),n,pack)
                payload['cost'].append(r);p.log(('chain',j,n,r['mean_us']))
    (p.ROOT/'scale.json').write_text(json.dumps(payload,indent=2)+'\n')
```

### cuts.py

<!-- extract cuts.py -->
```python
"""Prefix oracle for test-only transactions, never a production commit algorithm."""
import probe as p
import json,subprocess as sp,shutil
p.EXE=p.BASE/'run/target/debug/hadb-cuts'
def try_read(base,raw,n):
    d=p.disk(base,raw)
    try:
        child=sp.run([p.EXE,'read','data',str(n)],capture_output=True,cwd=d,text=True,timeout=15)
        if child.returncode:return {'exit':child.returncode}
        return {'exit':0,'visible':len(json.loads(child.stdout)['journal'])}
    finally:shutil.rmtree(d)
def run(n,i):
    base=p.seed(n)
    with p.stage(base,b'',n,i) as (z,raw):pass
    assert len(z['positions'])==n
    seq=[];end=0
    for j,(offset,size,pre,post) in enumerate(z['positions']):
        assert offset==end
        end+=size
        got=p.read(base,raw[:end],n)
        journal=got['journal']
        assert len(journal)==j+1
        ids=[key-i*10000 for key,worker,blob in journal]
        assert set(seq)<set(ids)
        new,=set(ids)-set(seq)
        seq.append(new)
        assert journal==[[i*10000+k,k,1024] for k in sorted(seq)]
        assert got['tasks']==[row if k in seq else [k,0,0] for k,row in enumerate(z['returning'],1)]
    assert end==len(raw) and sorted(seq)==list(range(1,n+1))
    changed=bytearray(raw);changed[-10]^=1
    return dict(n=n,run=i,member_order=seq,points=len(seq),end=end,first=seq[0],
        drop_byte=try_read(base,raw[:-1],n),flip_byte=try_read(base,bytes(changed),n),
        full=try_read(base,raw,n),offsets=[[a,s] for a,s,_pre,_post in z['positions']])
data={'binary':p.digest(p.EXE.read_bytes()),'source':p.digest((p.BASE/'cuts-driver/src/main.rs').read_bytes()),'cases':[]}
for n in [16,64]:
    for i in range(1,4):
        case=run(n,i);print(n,i,case['member_order'][:6],case['full'],case['drop_byte'],case['flip_byte'],flush=True)
        data['cases'].append(case)
(p.ROOT/'cuts.json').write_text(json.dumps(data,indent=2)+'\n')
```

### driver/Cargo.toml

<!-- extract driver/Cargo.toml -->
```toml
[package]
name = "hadb-upstream-throughput"
version = "0.1.0"
edition = "2021"
[[bin]]
name = "txn-throughput"
path = "../turso/perf/throughput/main.rs"
[dependencies]
turso = { path = "../turso/bindings/rust" }
rusqlite = { version = "0.37.0", features = ["bundled"] }
clap = { version = "4.5.47", features = ["derive"] }
tokio = { version = "1.0", features = ["full"] }
libc = "0.2"
[profile.bench]
opt-level = 3
debug = false
codegen-units = 4

[[bin]]
name="check-reopen"
path="check.rs"
```

### driver/check.rs

<!-- extract driver/check.rs -->
```rust
use turso::{Builder,Value};
fn main(){
    let args:Vec<_>=std::env::args().collect();
    let rt=tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    rt.block_on(async{
        let db=Builder::new_local(&args[1]).with_io("syscall")
            .experimental_mvcc_passive_checkpoint(args[4]=="passive")
            .build().await.unwrap();
        let c=db.connect().unwrap();
        let mut q=c.query("SELECT count(*) FROM test_table",()).await.unwrap();
        let n=q.next().await.unwrap().unwrap().get_value(0).unwrap();
        assert_eq!(n,Value::Integer(args[2].parse().unwrap()));
        drop(q);
        let mut last=c.query("SELECT id,data FROM test_table ORDER BY id DESC LIMIT 1",()).await.unwrap();
        let r=last.next().await.unwrap().unwrap();
        let Value::Integer(id)=r.get_value(0).unwrap() else {panic!("id")};
        assert_eq!(r.get_value(1).unwrap(),Value::Text(format!("run{}_{}",args[3],id)));
        println!("{{\"count\":{},\"lastId\":{id}}}",args[2]);
    });
}
```

### measure.py

<!-- extract measure.py -->
```python
"""Execute Turso's fixed upstream throughput harness in a new directory and check results."""
from pathlib import Path
import subprocess as sp, json, os, sys, csv, math, hashlib, statistics, shutil, time
p=Path(__file__).resolve().parent
binary=p/'run/target/release/txn-throughput'
def sha(f):
    with open(f,'rb') as fd:return hashlib.file_digest(fd,'sha256').hexdigest()
def measure(out,c,run,seconds,warmup,bs):
    assert shutil.disk_usage(out).free>6*1024**3
    tag=f'turso-c{c}-r{run}'
    d=out/tag
    d.mkdir()
    cmd=[str(binary),'--engine','turso','--connections',str(c),'--mode','concurrent','--io','syscall',
         '--batch-size',str(bs),'--checkpointer','1000','--checkpoint-mode','passive','--duration',str(seconds),'--warmup',str(warmup),
         '--run',str(run),'--db-dir',str(d),'--out-dir',str(d)]
    with (d/'report.txt').open('wb') as log:
        proc=sp.run(cmd,cwd=d,stdout=log,stderr=sp.STDOUT,timeout=seconds*4+100)
    if proc.returncode:
        print((d/'report.txt').read_text()[-880:],flush=True)
        proc.check_returncode()
    raw=d/(tag+'.csv')
    summary=d/(tag+'-result.csv')
    with summary.open() as f:z=next(csv.DictReader(f))
    all_start=0;lat=[];workers=set();ns_in_window=0;restarts=0
    with raw.open() as f:
        for r in csv.DictReader(f):
            all_start+=1
            if int(r['warmup']):continue
            duration=int(r['total_ns'])
            start=int(r['started_ns'])
            workers.add(int(r['connection']))
            lat.append(duration)
            assert warmup*1e9<=start<(seconds+warmup)*1e9
            if start+duration <= (seconds+warmup)*1e9:ns_in_window+=1
            restarts+=int(r['restarts'])
    assert int(z['connections'])==len(workers)==c
    assert len(lat)==int(z['transactions']) and int(z['rows'])==len(lat)*bs
    assert restarts==int(z['restarts'])
    assert abs(len(lat)/seconds-float(z['transactions_per_s']))<0.0051
    lat.sort()
    for q,k in [(.5,'p50_ms'),(.99,'p99_ms'),(.999,'p999_ms')]:
        expected=lat[math.floor((len(lat)-1)*q+.5)]/1e6
        assert abs(float(z[k])-expected)<.00051,(expected,z[k])
    db=d/(tag+'.db')
    reopened=json.loads(sp.check_output([binary.parent/'check-reopen',db,str(all_start*bs),str(run),'passive'],cwd=d,text=True,timeout=75))
    result={k:v for k,v in z.items() if not k.startswith('disk_')}
    result.update(sample_sha256=sha(raw),summary_sha256=sha(summary),reopened_rows=reopened['count'],
                  both_inside_count=ns_in_window,mean_ms=round(statistics.mean(lat)/1e6,5),warmup_s=warmup)
    print(tag,len(lat),result['transactions_per_s'],result['p50_ms'],result['p99_ms'],result['restarts'],reopened['count'],flush=True)
    with (out/'measures.jsonl').open('a') as f:f.write(json.dumps(result)+'\n')
    for x in d.glob(tag+'.db*'):
        assert x.is_file() and not x.is_symlink()
        x.unlink()
    return result
if __name__=='__main__':
    os.umask(0o077)
    out=p/sys.argv[1]
    assert out.parent==p
    out.mkdir()
    series=[]
    seconds,warmup,bs,reps=map(int,sys.argv[2:6])
    order=list(map(int,sys.argv[6:]))
    for run in range(1,reps+1):
        for c in order if run%2 else reversed(order):
            series.append(measure(out,c,run,seconds,warmup,bs))
    panel={'platform':'Apple M4, macOS arm64, 10 logical cores, 16 GiB','turso':'v0.8.4',
           'driver_sha256':sha(binary),'verifier_sha256':sha(binary.parent/'check-reopen'),'lock_sha256':sha(p/'driver/Cargo.lock'),
           'sources':{f.name:sha(f) for f in (p/'turso/perf/throughput').glob('*.rs')},
           'run_order':sys.argv[2:],'measurements':series}
    (out/'series.json').write_text(json.dumps(panel,indent=2)+'\n')
```

### openloop.py

<!-- extract openloop.py -->
```python
"""Run Turso's open-loop driver. Keep the offered schedule identical and validate every reopen."""
from measure import sha,p
from pathlib import Path
import subprocess as sp,sys,os,json,hashlib,math,csv
os.umask(0o077)
bl=p/'run/target/release/txn-latency'
def pct(ns,q):return sorted(ns)[math.floor((len(ns)-1)*q+.5)]
def run(out,c,rep,seconds,warm):
    tag='turso-c%s-r%s'%(c,rep)
    d=out/tag;d.mkdir()
    command=[bl,'--engine','turso','--connections',str(c),'--mode','concurrent','--io','syscall',
             '--batch-size','10','--checkpointer','1000','--checkpoint-mode','passive','--rate','1000','--arrivals','poisson','--seed','1',
             '--duration',str(seconds),'--warmup',str(warm),'--run',str(rep),'--db-dir',d,'--out-dir',d]
    raw=d/(tag+'.csv')
    with (d/'report.txt').open('wb') as log:
        proc=sp.run(command,cwd=d,stdout=log,stderr=sp.STDOUT,timeout=seconds*4+100)
    if proc.returncode:
        print((d/'report.txt').read_text()[-880:],flush=True)
        proc.check_returncode()
    with raw.open() as f:rows=list(csv.DictReader(f))
    due=sorted(int(r['scheduled_ns']) for r in rows)
    assert all(0<=n<(warm+seconds)*10**9 for n in due)
    panel=[r for r in rows if not int(r['warmup'])]
    assert len(panel)==sum(n>=warm*10**9 for n in due)
    assert all(int(r['scheduled_ns'])>=warm*10**9 for r in panel)
    assert all(int(r['total_ns'])==sum(int(r[k+'_ns']) for k in ['queue','begin','work','commit']) for r in panel)
    summary={k:[pct([int(r[k+'_ns']) for r in panel],q) for q in (.5,.99,.999,1)] for k in ['queue','total','commit']}
    db=d/(tag+'.db')
    stats=json.loads(sp.check_output([bl.parent/'check-latency',db,str(10*len(rows)),str(rep),'passive'],cwd=d,text=True,timeout=80))
    z=dict(connections=c,rep=rep,schedule=hashlib.sha256(json.dumps(due).encode()).hexdigest(),
           rows_checked=stats['count'],sample_sha256=sha(raw),measured=len(panel),restarts=sum(int(r['restarts']) for r in panel),ns=summary)
    print(tag,z['measured'],z['restarts'],summary['total'],stats['count'],flush=True)
    with (out/'latency.jsonl').open('a') as f:f.write(json.dumps(z)+'\n')
    return z
if __name__=='__main__':
    out=p/sys.argv[1]
    assert __debug__ and out.parent==p
    out.mkdir()
    seconds,warm=map(int,sys.argv[2:4])
    rows=[]
    for rep in range(1,4):
        for c in ([1,8,16,32] if rep%2 else [32,16,8,1]):
            rows.append(run(out,c,rep,seconds,warm))
    assert len(set(x['schedule'] for x in rows))==1
    summary=dict(benchmark=sha(bl),verifier=sha(bl.parent/'check-latency'),lock=sha(p/'open-driver/Cargo.lock'),rate=1000,
        seed=1,warmup=warm,duration=seconds,batch=10,quantiles=[.5,.99,.999,1],measurements=rows,
        sources={f.name:sha(f) for f in (p/'turso/perf/latency').glob('*.rs')})
    (out/'series.json').write_text(json.dumps(summary,indent=2)+'\n')
```

### js/verify.mjs

<!-- extract js/verify.mjs -->
```js
import {connect} from '@tursodatabase/database'
import {strict as assert} from 'node:assert'
const c=await connect(process.argv[2])
try{
  const s=await c.prepare("select count(*) as n from test_table")
  const n=Number((await s.get()).n)
  assert.equal(n,Number(process.argv[3]))
  const a=await c.prepare("select id,data from test_table order by id desc limit 1")
  const x=await a.get()
  assert.equal(x.data,'run'+process.argv[4]+'_'+String(x.id))
  console.log(JSON.stringify({count:n,lastId:Number(x.id)}))
}finally{await c.close()}
```

### cross-check.py

<!-- extract cross-check.py -->
```python
from pathlib import Path
import sys,subprocess as sp,json,hashlib,tempfile
root=Path(__file__).resolve().parent
src=Path(sys.argv[1]).resolve()
expected=int(sys.argv[2])
run=int(sys.argv[3])
def sha(p):
    with p.open('rb') as f:return hashlib.file_digest(f,'sha256').hexdigest()
files=sorted(src.parent.glob(src.name+'*'))
control={p.name:{'sha256':sha(p),'bytes':p.stat().st_size} for p in files}
log=dict(artifacts=control,modes={})
for mode in ('node','strict','passive','strict-2','passive-2'):
    with tempfile.TemporaryDirectory(dir=root/'tmp') as base:
        d=Path(base)
        for f in files:
            sp.run(['cp','-c',f,d/f.name],check=True)
            assert sha(d/f.name)==control[f.name]['sha256']
        args=[str(d/src.name),str(expected),str(run)]
        cmd=['node',root/'js/verify.mjs',*args] if mode=='node' else [root/'run/target/release/check-reopen',*args,mode.split('-')[0]]
        r=sp.run(cmd,cwd=d,text=True,capture_output=True,timeout=80)
        if r.returncode:
            assert 'WAL has committed frames but logical log header is missing' in r.stderr,r.stderr[-300:]
            log['modes'][mode]='missing logical log header'
        else:
            got=json.loads(r.stdout)
            assert got['count']==expected
            log['modes'][mode]=got
        print(mode,log['modes'][mode],flush=True)
assert all(sha(p)==control[p.name]['sha256'] for p in files)
(root/'cross-check.json').write_text(json.dumps(log,indent=2)+'\n')
```

### js/traces.mjs

<!-- extract js/traces.mjs -->
```js
import {connect} from '@tursodatabase/database'
import {readFileSync,mkdtempSync,writeFileSync} from 'node:fs'
import {resolve} from 'node:path'
import {strict as assert} from 'node:assert'
const variant=process.argv[2]||'default'
const F=JSON.parse(readFileSync('business/mesh-fixture.json'))
const out=mkdtempSync(resolve('mesh-check-'))
const num=v=>typeof v==='bigint'?Number(v):v
const rows=async(c,s,...p)=>(await c.prepare(s).all(...p)).map(r=>Object.values(r).map(num))
const open=async(name)=>{
 const c=await connect(out+'/'+name,variant==='experimental'?{experimental:['without_rowid']}:{})
 await c.exec("PRAGMA journal_mode='mvcc'")
 await c.exec('PRAGMA synchronous=FULL')
 const mode=await rows(c,'PRAGMA journal_mode')
 assert.equal(mode[0][0].toLowerCase(),'mvcc')
 return c
}
const init=async(name)=>{
 const c=await open(name)
 let executed=0,info=0
 for(const [i,sql] of F.boot.entries()){
    if(/PRAGMA (journal_mode|synchronous)/i.test(sql))continue
    try{
      if(/PRAGMA table_info/i.test(sql)){const a=await rows(c,sql);assert(a.length>0);info++}
      else {
        let stmt=sql
        if(['adapted','diagnostic','guarded'].includes(variant))stmt=stmt.replace(/ WITHOUT ROWID/gi,'').replace('key TEXT PRIMARY KEY,','key TEXT PRIMARY KEY NOT NULL,')
        if(variant==='diagnostic'&&i===38)continue
        if(variant==='guarded'&&i===38)stmt=stmt.replaceAll('json_extract(content,', "json_extract(CASE WHEN message_type = 'record' AND role = 'user' THEN content END,")
        await c.exec(stmt);executed++
      }
    }catch(e){console.error('startup',i,sql.slice(0,34),e.message);throw e}
 }
 assert.equal(executed,variant==='diagnostic'?37:38);assert.equal(info,5)
 return c
}
const send=async(c,j)=>{
 for(const entry of F.bound.slice(j*2,j*2+2)){
  const r=await c.prepare(entry.sql).run(...entry.parameters.map(v=>typeof v==='number'?BigInt(v):v)).catch(e=>{console.error('send',j,entry.sql.slice(0,19));throw e})
  assert.equal(num(r.changes),1)
 }
}
async function baseline(){
 const c=await init('base')
 for(let i=0;i<3;i++){
   await c.exec('BEGIN CONCURRENT')
   await send(c,i)
   await c.exec('COMMIT')
 }
 for(const [i,s] of F.check.entries())assert.deepEqual(await rows(c,s),F.expected[i])
 await c.close()
 const d=await open('base')
 for(const [i,s] of F.check.entries())assert.deepEqual(await rows(d,s),F.expected[i])
 await d.close()
 return {boot:variant==='diagnostic'?37:38,tableInfo:5,bindings:6,rows:F.expected.map(r=>r.length),reopen:true}
}
async function race(k,reverse){
 const name='race'+k+'-'+reverse
 const a=await init(name),b=await open(name),r=await open(name)
 await a.exec('BEGIN CONCURRENT');await b.exec('BEGIN CONCURRENT')
 await send(a,0);await send(b,2)
 const first=await rows(a,'SELECT seq FROM journal ORDER BY seq')
 const second=await rows(b,'SELECT seq FROM journal ORDER BY seq')
 assert.deepEqual(first,[[1]]);assert.deepEqual(second,[[2]])
 assert.deepEqual(await rows(r,'SELECT seq FROM journal'),[])
 await (reverse?b:a).exec('COMMIT')
 const visible=(await rows(r,'SELECT seq FROM journal ORDER BY seq')).flat()
 const h=Math.max(...visible)
 await (reverse?a:b).exec('COMMIT')
 const all=(await rows(r,'SELECT seq FROM journal ORDER BY seq')).flat()
 const tail=(await rows(r,'SELECT seq FROM journal WHERE seq>? ORDER BY seq',BigInt(h))).flat()
 const missed=all.filter(x=>!visible.includes(x)&&!tail.includes(x))
 assert.deepEqual(all,[1,2])
 assert.deepEqual(missed,reverse?[1]:[])
 assert.equal((await rows(r,F.check[0])).length,2)
 await r.close();await b.close();await a.close()
 return {reverse,visible,tail,missed,all}
}
const main=async()=>{
 const result={variant,baseline:await baseline(),cases:[]}
 for(let k=0;k<5;k++)for(const rev of [true,false])result.cases.push(await race(k,rev))
 writeFileSync(out+'/result.json',JSON.stringify(result,null,2))
 console.log(JSON.stringify([result.baseline,result.cases.length,...result.cases.slice(0,2)]))
}
main().catch(e=>{console.error(String(e.message).slice(0,200),e.stack?.split('\n').slice(1,3));process.exitCode=1})
```

### js/check-inbox.mjs

<!-- extract js/check-inbox.mjs -->
```js
import {DatabaseSync} from 'node:sqlite'
import {createHash} from 'node:crypto'
import {join} from 'node:path'
import {connect} from '@tursodatabase/database'
import {mkdtempSync,readFileSync,writeFileSync} from 'node:fs'
import {strict as assert} from 'node:assert'
const F=JSON.parse(readFileSync('business/mesh-fixture.json'))
const out=mkdtempSync('read-check-')
const mesh=process.argv[2]
const readQ=(file,prefix)=>{
  const s=readFileSync(join(mesh,'agent-component/turn/'+file+'.ts'),'utf8')
  const queries=s.split('\x60').filter(t=>t.startsWith(prefix)&&t.includes('consumedByTurnId')&&t.includes('ORDER BY position, created_at, id'))
  assert.equal(queries.length,1)
  return queries[0]
}
const work=[readQ('agent-inbox','SELECT id FROM message'),readQ('session-read-model','SELECT id, content, created_at AS createdAt FROM message')]
const guard=t=>t.replaceAll('json_extract(content,',"json_extract(CASE WHEN message_type = 'record' AND role = 'user' THEN content END,")
const sha=t=>createHash('sha256').update(t).digest('hex')
const ref=new DatabaseSync(':memory:')
const open=async()=>{
 const c=await connect(out+'/data')
 await c.exec("PRAGMA journal_mode='mvcc'")
 await c.exec("PRAGMA synchronous=FULL")
 return c
}
let c=await open()
for(const s of F.boot){
 if(/PRAGMA (journal_mode|synchronous|table_info)/i.test(s))continue
 ref.exec(s)
 await c.exec(guard(s.replace(/ WITHOUT ROWID/gi,'').replace('key TEXT PRIMARY KEY,','key TEXT PRIMARY KEY NOT NULL,')))
}
const active='agent-message'
const label='task-notification'
const record=(id,i,origin,consumedByTurnId,threadId='room',role='user',message_type='record',created=77)=>{
 const content=origin===false?'plain text':JSON.stringify({metadata:{mesh:{origin,consumedByTurnId}}})
 return [id,role,content,'completed',BigInt(created),message_type,null,null,JSON.stringify({threadId}),BigInt(i),null,null,0n,1n]
}
const facts=[
 record('b',3,active),record('a',3,label),record('z',3,label,null,'room','user','record',52),
 record('c',1,active),record('other',0,active,null,'other'),record('done',0,label,'t'),
 record('unknown',0,'direct'),record('bot',0,false,null,'room','assistant'),record('raw',0,false,null,'room','user','chat')
]
const bind=F.bound[1].sql
async function put(group){
 ref.exec('BEGIN IMMEDIATE')
 await c.exec('BEGIN CONCURRENT')
 for(const args of group){
  assert.equal(Number(ref.prepare(bind).run(...args).changes),1)
  assert.equal(Number((await c.prepare(bind).run(...args)).changes),1)
 }
 ref.exec('COMMIT')
 await c.exec('COMMIT')
}
const norm=rows=>rows.map(row=>Object.values(row).map(x=>typeof x==='bigint'?Number(x):x))
const results={inputs:facts.length,queries:work.map(sha),phases:[]}
const check=async(name,exp)=>{
 const group={name,controls:[],engines:[]}
 for(const [j,q] of work.entries()){
  const expected=norm(ref.prepare(q).all('room'))
  const projected=expected.map(r=>r[0])
  assert.deepEqual(projected,exp)
  group.controls.push(projected)
  for(const [variant,sql] of [['original',q],['guarded',guard(q)]]){
   let actual
   try{actual=norm(await c.prepare(sql).all('room'))}
   catch(e){if(!e.message.includes('malformed JSON'))throw e;actual='malformed JSON'}
   const plan=norm(await c.prepare('EXPLAIN QUERY PLAN '+sql).all('room')).map(x=>x.at(-1))
   let same=true
   try{assert.deepEqual(actual,expected)}catch{same=false}
   group.engines.push({j,variant,same,ids:typeof actual==='string'?actual:actual.map(r=>r[0]),plan})
  }
 }
 results.phases.push(group)
}
await put(facts)
await check('before',['c','z','a','b'])
await put([record('c',1,active,'turn-1'),record('a',3,active,'turn-1'),record('done',0,label)])
await check('after',['done','z','b'])
await c.close();c=await open()
await check('reopen',['done','z','b'])
await c.close();ref.close()
writeFileSync(out+'/result.json',JSON.stringify(results,null,2)+'\n')
console.log(out,results.phases.map(v=>v.engines.map(r=>r.same)),results.phases[0].engines[0].plan)
```

### js/constraint.mjs

<!-- extract js/constraint.mjs -->
```js
import {mkdtempSync,writeFileSync} from 'node:fs'
import {connect} from '@tursodatabase/database'
import {strict as assert} from 'node:assert'
const out=mkdtempSync('constraint-')
const num=v=>typeof v==='bigint'?Number(v):v
const rows=async(c,s)=>(await c.prepare(s).all()).map(x=>Object.values(x).map(num))
const open=async(name)=>{
 const c=await connect(out+'/'+name)
 for(const s of ["PRAGMA journal_mode='mvcc'",'PRAGMA synchronous=FULL','PRAGMA foreign_keys=ON'])await c.exec(s)
 assert.equal((await rows(c,'PRAGMA journal_mode'))[0][0].toLowerCase(),'mvcc')
 assert.equal((await rows(c,'PRAGMA foreign_keys'))[0][0],1)
 return c
}
const cases={
 fk:{
  seed:['CREATE TABLE parent(id INTEGER PRIMARY KEY)','CREATE TABLE child(id INTEGER PRIMARY KEY,p INTEGER REFERENCES parent(id))','INSERT INTO parent VALUES(1)'],
  a:'INSERT INTO child VALUES(11,1)',b:'DELETE FROM parent WHERE id=1',
  q:'SELECT (SELECT count(*) FROM child),(SELECT count(*) FROM parent)',
  possible:v=>v[0]===0||v[1]>0
 },
 unique:{
  seed:['CREATE TABLE u(id INTEGER PRIMARY KEY,key TEXT UNIQUE)'],
  a:"INSERT INTO u VALUES(1,'shared')",b:"INSERT INTO u VALUES(2,'shared')",q:"SELECT count(*),count(DISTINCT key) FROM u",
  possible:v=>v[0]===v[1]
 },
 row:{
  seed:['CREATE TABLE jobs(id INTEGER PRIMARY KEY,n INTEGER)','INSERT INTO jobs VALUES(1,0)'],
  a:'UPDATE jobs SET n=n+1 WHERE id=1',b:'UPDATE jobs SET n=n+1 WHERE id=1',q:'SELECT n FROM jobs',
  possible:(v,n)=>v[0]===n
 },
 reserve:{
  seed:['CREATE TABLE claim(id INTEGER PRIMARY KEY,slot INTEGER UNIQUE)'],
  a:'INSERT INTO claim VALUES(1,1)',b:'INSERT INTO claim VALUES(2,1)',q:'SELECT count(*) FROM claim',
  possible:(v,n)=>v[0]===n&&n===1
 },
 separate:{
  seed:['CREATE TABLE todo(id INTEGER PRIMARY KEY,n INTEGER)','INSERT INTO todo VALUES(1,0),(2,0)'],
  a:'UPDATE todo SET n=n+1 WHERE id=1',b:'UPDATE todo SET n=n+1 WHERE id=2',q:'SELECT sum(n) FROM todo',
  possible:(v,n)=>v[0]===n&&n===2
 }
}
async function run(kind,k,reverse){
 const name=kind+'-'+k+'-'+reverse
 const spec=cases[kind]
 const a=await open(name)
 for(const stmt of spec.seed)await a.exec(stmt)
 const b=await open(name)
 const report={kind,k,reverse,errors:[],commits:[]}
 const exec=async(c,id,phase,sql)=>{
  try{await c.exec(sql);return true}
  catch(e){
   const message=String(e.message).slice(0,190)
   report.errors.push({id,phase,message})
   try{await c.exec('ROLLBACK')}catch(e2){report.errors.at(-1).rollback=e2.message.slice(0,140)}
   return false
  }
 }
 for(const c of [a,b])await c.exec('BEGIN CONCURRENT')
 const prev=await rows(a,spec.q)
 assert.deepEqual(await rows(b,spec.q),prev)
 const one=await exec(a,'a','dml',spec.a)
 const two=await exec(b,'b','dml',spec.b)
 const order=[[one,a,'a'],[two,b,'b']]
 for(const [active,c,id] of reverse?order.reverse():order){
   if(active&&await exec(c,id,'commit','COMMIT')) report.commits.push(id)
 }
 const visible=await rows(a,spec.q)
 await b.close();await a.close()
 const r=await open(name)
 const after=await rows(r,spec.q)
 report.final=after[0]
 report.ok=spec.possible(report.final,report.commits.length)&&JSON.stringify(visible)===JSON.stringify(after)
 await r.close()
 return report
}
const reports=[]
for (const kind of Object.keys(cases)){
 for(let k=1;k<=5;k++)for(const rev of [false,true])reports.push(await run(kind,k,rev))
 console.log(kind,JSON.stringify(reports.at(-2)),JSON.stringify(reports.at(-1)))
}
writeFileSync(out+'/result.json',JSON.stringify(reports,null,2)+'\n')
console.log(out,reports.length,reports.filter(r=>r.ok).length)
```

### js/fk.mjs

<!-- extract js/fk.mjs -->
```js
import {DatabaseSync} from 'node:sqlite'
import {connect} from '@tursodatabase/database'
import {strict as assert} from 'node:assert'
import {mkdtempSync,writeFileSync,readFileSync} from 'node:fs'
const sqlite=process.argv.includes('--sqlite')
const version=sqlite?process.versions.sqlite:JSON.parse(readFileSync(new URL('./node_modules/@tursodatabase/database/package.json',import.meta.url))).version
const out=mkdtempSync('fk-'+version+'-')
const num=v=>typeof v==='bigint'?Number(v):v
const rows=async(c,s)=>(await c.prepare(s).all()).map(x=>Object.values(x).map(num))
const open=async(name)=>{
 const path=out+'/'+name
 const c=sqlite?new DatabaseSync(path):await connect(path)
 if(!sqlite)await c.exec("PRAGMA journal_mode='mvcc'")
 await c.exec("PRAGMA synchronous=FULL")
 await c.exec("PRAGMA foreign_keys=ON")
 if(!sqlite)assert.equal((await rows(c,'PRAGMA journal_mode'))[0][0].toLowerCase(),'mvcc')
 assert.deepEqual(await rows(c,'PRAGMA foreign_keys'),[[1]])
 return c
}
const exec=async(c,sql)=>await c.exec(sql)
const begin=sqlite?'BEGIN IMMEDIATE':'BEGIN CONCURRENT'
const inspect=async c=>({
 parents:await rows(c,'SELECT id FROM parent ORDER BY id'),
 children:await rows(c,'SELECT id,p FROM child ORDER BY id'),
 orphans:await rows(c,'SELECT c.id FROM child c LEFT JOIN parent p ON c.p=p.id WHERE p.id IS NULL')
})
const doOne=async(mode,order,closing,k)=>{
 const name=[mode,order,closing,k].join('-')
 const a=await open(name)
 await a.exec('CREATE TABLE parent(id INTEGER PRIMARY KEY, guard INTEGER NOT NULL DEFAULT 0)')
 await a.exec('CREATE TABLE child(id INTEGER PRIMARY KEY,p INTEGER NOT NULL REFERENCES parent(id))')
 await a.exec('INSERT INTO parent(id) VALUES(1)')
 const b=await open(name)
 const cs={A:a,B:b},fail=[],commits=[],live=new Set()
 const plan={A:['INSERT INTO child(id,p) VALUES(11,1)'],B:['DELETE FROM parent WHERE id=1']}
 if(mode==='guarded')plan.A.unshift('UPDATE parent SET guard=guard+1 WHERE id=1')
 const start=async id=>{
   await exec(cs[id],begin)
   live.add(id)
   if(mode!=='serial')assert.deepEqual(await inspect(cs[id]),{parents:[[1]],children:[],orphans:[]})
 }
 const step=async(id,phase)=>{
   if(!live.has(id))return
   let attempted=0
   try{
    if(phase==='dml'){
      for(const sql of plan[id]){
        attempted++
        const z=await cs[id].prepare(sql).run()
        assert.equal(num(z.changes),1)
      }
    }else{ await exec(cs[id],'COMMIT');commits.push(id);live.delete(id) }
   }catch(e){
     if(!/write-write conflict|foreign key constraint|busy snapshot/i.test(e.message))throw e
     fail.push([id,phase,attempted,e.message.slice(0,150)])
     try{await exec(cs[id],'ROLLBACK')}catch(x){if(!/no transaction is active/i.test(x.message))throw x}
     live.delete(id)
   }
 }
 if(mode==='serial'){
   for(const id of order){await start(id);await step(id,'dml');await step(id,'commit')}
 }else{
   for(const id of order)await start(id)
   for(const id of order)await step(id,'dml')
   for(const id of closing)await step(id,'commit')
 }
 assert.equal(live.size,0)
 const saved=await inspect(a)
 await b.close();await a.close()
 const fresh=await open(name)
 const after=await inspect(fresh)
 assert.deepEqual(saved,after)
 const check=sqlite?await rows(fresh,'PRAGMA foreign_key_check'):null
 if(sqlite)assert.deepEqual(check,[])
 await fresh.close()
 const allowed=commits.length===1&&fail.length===1&&after.orphans.length===0
 return {mode,order,closing,k,fail,commits,after,allowed}
}
const results=[]
for(const mode of sqlite?['serial']:['serial','parallel','guarded']){
 for(const order of ['AB','BA'])for(const closing of mode==='serial'?[order]:['AB','BA']){
    for(let k=0;k<5;k++)results.push(await doOne(mode,order,closing,k))
 }
 const set=results.filter(r=>r.mode===mode)
 console.log(version,mode,set.length,set.filter(r=>!r.allowed).length,JSON.stringify(set.at(-1)))
}
writeFileSync(out+'/result.json',JSON.stringify({version,sqlite,results},null,2)+'\n')
console.log(out)
```

### js/fk-cold.mjs

<!-- extract js/fk-cold.mjs -->
```js
import {mkdtempSync,readFileSync,copyFileSync,writeFileSync,readdirSync} from 'node:fs'
import {connect} from '@tursodatabase/database'
import {DatabaseSync} from 'node:sqlite'
import {strict as assert} from 'node:assert'
import {join} from 'node:path'
const v=JSON.parse(readFileSync(new URL('./node_modules/@tursodatabase/database/package.json',import.meta.url))).version
const dir=process.argv[2]
const {version,results}=JSON.parse(readFileSync(join(dir,'result.json')))
assert.equal(version,v)
const out=mkdtempSync('verify-fk-')
const norm=q=>q.map(row=>Object.values(row).map(Number))
const read=async path=>{
 const c=await connect(path)
 assert.equal(String(Object.values((await c.prepare('PRAGMA journal_mode').all())[0])[0]).toLowerCase(),'mvcc')
 await c.exec('PRAGMA foreign_keys=ON')
 const parents=norm(await c.prepare('SELECT id FROM parent ORDER BY id').all())
 const children=norm(await c.prepare('SELECT id,p FROM child ORDER BY id').all())
 const o=norm(await c.prepare('SELECT id FROM child WHERE NOT EXISTS(SELECT 1 FROM parent WHERE parent.id=child.p)').all())
 await c.exec('PRAGMA wal_checkpoint(TRUNCATE)')
 await c.close()
 return {parents,children,orphans:o}
}
const checks=[]
for(const r of results){
 const key=[r.mode,r.order,r.closing,r.k].join('-')
 for(const name of readdirSync(dir).filter(n=>n.startsWith(key)))copyFileSync(join(dir,name),join(out,name))
 const onDisk=await read(join(out,key))
 assert.deepEqual(onDisk,r.after)
 assert.deepEqual(await read(join(out,key)),onDisk)
 const q=new DatabaseSync(':memory:')
 q.exec('PRAGMA foreign_keys=OFF; CREATE TABLE parent(id INTEGER PRIMARY KEY); CREATE TABLE child(id INTEGER PRIMARY KEY,p INTEGER NOT NULL REFERENCES parent(id));')
 for(const row of onDisk.parents)q.prepare('INSERT INTO parent VALUES(?)').run(...row)
 for(const row of onDisk.children)q.prepare('INSERT INTO child VALUES(?,?)').run(...row)
 q.exec('PRAGMA foreign_keys=ON')
 const violations=q.prepare('PRAGMA foreign_key_check').all()
 assert.deepEqual(violations.map(r=>[r.table,Number(r.rowid),r.parent]),r.after.orphans.map(a=>['child',a[0],'parent']))
 q.close()
 checks.push({key,violations:violations.length})
}
const n=checks.reduce((n,r)=>n+r.violations,0)
console.log(out,version,checks.length,n)
writeFileSync(out+'/result.json',JSON.stringify({version,sqlite:process.versions.sqlite,checks},null,2)+'\n')
```

### net-asm.py

<!-- extract net-asm.py -->
```python
from pathlib import Path
def once(src,a,b):
    assert src.count(a)==1,a
    return src.replace(a,b)
src=Path('cuts-driver/src/main.rs').read_text()
key='fn state(c: &Arc<Connection>) -> serde_json::Value {'
src=once(src,key,'''fn incoming() -> Vec<(u64, String)> {
    let file = env::var("LAB_REQUESTS").unwrap();
    let v: Vec<(u64, String)> = serde_json::from_slice(&fs::read(file).unwrap()).unwrap();
    assert!([16,64].contains(&v.len()));
    for (op,payload) in &v {
        assert!(*op>0 && *op < (1<<55));
        assert!(payload.len()==2048 && payload.bytes().all(|x|x.is_ascii_hexdigit()));
    }
    v
}
'''+key+'''
    if env::var("LAB_REQUESTS").is_ok() {
        let v=incoming();
        for row in rows(c, "SELECT id,worker,length(payload) FROM journal ORDER BY id"){
            let id=row[1] as usize;
            let (op,x)=&v[id-1];
            assert_eq!(row[0],*op as i64);
            let q=format!("SELECT count(*) FROM journal WHERE id={op} AND worker={id} AND payload=x'{x}'");
            assert_eq!(rows(c,&q),vec![vec![1]]);
        }
    }''')
src=once(src,'let run = num(4);','let _run = num(4);')
src=once(src,'let rid=run*10000+id as u64;','let (rid,payload)=incoming()[id-1].clone();')
src=once(src,'({rid},{id},zeroblob(1024))',"({rid},{id},x'{payload}')")
out=Path('net-driver');(out/'src').mkdir(parents=True)
(out/'Cargo.toml').write_text(once(Path('cuts-driver/Cargo.toml').read_text(),'hadb-cuts','hadb-net'))
(out/'Cargo.lock').write_bytes(Path('cuts-driver/Cargo.lock').read_bytes())
(out/'src/main.rs').write_text(src)
```

### submit.py

<!-- extract submit.py -->
```python
"""One private, local client. The submitted payload is generated in this process."""
import json,secrets,sys,os,socket,time,hashlib
port,member=map(int,sys.argv[1:3])
payload=secrets.token_hex(1024)
op=secrets.randbelow((1<<51)-1)+1
h=hashlib.sha256(bytes.fromhex(payload)).hexdigest()
def send(kind):
    with socket.create_connection(('127.0.0.1',port),timeout=60) as s:
        m=dict(kind=kind,pid=os.getpid(),member=member,id=op,body_hash=h)
        if kind=='write':m['payload']=payload
        s.sendall(json.dumps(m,separators=(',',':')).encode()+b'\n')
        with s.makefile('rb') as f:resp=f.readline(4096)
        return json.loads(resp) if resp else None
start=time.monotonic_ns()
first=send('write')
final=send('lookup')
end=time.monotonic_ns()
assert (first is None)==(member%2==0)
assert first is None or first==final
assert final['id']==op and final['body_hash']==h
assert final['result'][:2]==[member,1] and len(final['result'])==3
print(json.dumps(dict(pid=os.getpid(),member=member,start=start,end=end,immediate=first is not None,receipt=final)))
```

### network.py

<!-- extract network.py -->
```python
"""Loopback bridge for a bounded cohort. Not SCAP, no authentication or production listener."""
from contextlib import ExitStack
from pathlib import Path
import probe as p
import base64,json,os,secrets,socket,subprocess as sp,sys,time
p.EXE=p.BASE/'run/target/debug/hadb-net'
def write_requests(ops):
    f=p.ROOT/('fixture-'+secrets.token_hex(10))
    f.write_bytes(p.enc(ops));os.environ['LAB_REQUESTS']=str(f);return f
def delete_requests(f):
    os.environ.pop('LAB_REQUESTS');f.unlink()
def accept(listener,kind,workers):
    conn,_=listener.accept();conn.settimeout(50)
    try:
        with conn.makefile('rb') as inp:
            req=json.loads(inp.readline(4096))
        id=req['member']
        assert req['kind']==kind and workers[id].pid==req['pid']
        return conn,id,req
    except BaseException:
        conn.close();raise
def restore(b,n):
    h,t=b.head()
    seed=b.load(h['seed'])
    pack=json.loads(b.load(h['ref']))
    assert pack['seed']==h['seed'] and pack['scope']==b.pre and pack['n']==n and h['count']==n
    raw=base64.b64decode(pack['frames'],validate=True)
    assert len(raw)==h['end']==pack['end'] and sorted(pack['order'])==list(range(1,n+1))
    f=write_requests(pack['ops'])
    try:state=p.read(seed,raw,n)
    finally:delete_requests(f)
    assert state['tasks']==[z['result'] for z in pack['receipts']]
    witness=sorted([[op,j,1024] for j,(op,x) in enumerate(pack['ops'],1)])
    assert state['journal']==witness
    assert b.head()==(h,t)
    for j,(op,payload) in enumerate(pack['ops'],1):
        assert pack['receipts'][j-1]==dict(id=op,result=state['tasks'][j-1],
                body_hash=p.digest(bytes.fromhex(payload)),ordinal=pack['order'].index(j)+1)
    return pack['receipts']
def order_by_oracle(base,raw,z,ops):
    # This costly test oracle identifies the one new member at every complete frame.
    seq=[];end=0
    dim=os.environ.pop('LAB_DIM')
    try:
        for off,size,a,b in z['positions']:
            assert off==end
            end+=size
            r=p.read(base,raw[:end],len(ops))
            now={t[1] for t in r['journal']}
            assert set(seq)<now
            new,=now-set(seq);seq.append(new)
            assert r['tasks']==[v if i in now else [i,0,0] for i,v in enumerate(z['returning'],1)]
    finally:os.environ['LAB_DIM']=dim
    assert end==len(raw) and sorted(seq)==list(range(1,len(ops)+1))
    return seq
def serve(store,n,dim,run):
    assert (n==64 and dim==0) or (n==16 and dim in [512,1536])
    os.environ['LAB_DIM']=str(dim)
    b=p.Bucket(store,f'round-{run}-{n}-{dim}')
    initial=p.seed(n)
    first=b.dep(initial)
    b.put('head',p.enc(dict(seed=first,ref=None,end=0,count=0)))
    workers={}
    with ExitStack() as stack:
        listener=stack.enter_context(socket.socket())
        listener.bind(('127.0.0.1',0));listener.listen(100);listener.settimeout(40)
        port=listener.getsockname()[1]
        def close_children():
            for t in workers.values():
                if t.poll() is None:t.kill()
            for t in workers.values():t.wait(timeout=6);t.stdout.close()
        stack.callback(close_children)
        for i in range(1,n+1):
            workers[i]=sp.Popen([sys.executable,p.BASE/'submit.py',str(port),str(i)],stdout=sp.PIPE)
        assert len(set(t.pid for t in workers.values()))==n
        group={};channels={}
        for _ in range(n):
            sock,id,req=accept(listener,'write',workers)
            stack.callback(sock.close)
            assert id not in group and req['body_hash']==p.digest(bytes.fromhex(req['payload']))
            group[id]=(req['id'],req['payload']);channels[id]=sock
        assert all(t.poll() is None for t in workers.values())
        ops=[group[j] for j in sorted(group)]
        assert len(set(k for k,v in ops))==len(set(v for k,v in ops))==n
        h,e=b.head()
        base=b.load(h['seed']);assert base==initial
        f=write_requests(ops)
        try:
            with p.stage(base,b'',n,run) as (z,raw):
                assert z['arrivals']==n and z['log_tx']==n
                seq=order_by_oracle(base,raw,z,ops)
                receipts=[dict(id=op,body_hash=p.digest(bytes.fromhex(x)),
                      ordinal=seq.index(j)+1,result=z['returning'][j-1]) for j,(op,x) in enumerate(ops,1)]
                packed=p.enc(dict(scope=b.pre,n=n,seed=first,ops=ops,order=seq,end=len(raw),
                          frames=base64.b64encode(raw).decode(),receipts=receipts))
                ref=b.dep(packed)
                assert b.load(ref)==packed
                assert b.head()==(h,e) and not p.read(base,b'',n)['journal']
                b.put('head',p.enc(dict(seed=first,ref=ref,count=n,end=len(raw))),e)
        finally:delete_requests(f)
        # The writer has been killed and its directory removed. Rebuild independently.
        known=restore(b,n)
        assert known==receipts
        for j,sock in channels.items():
            if j%2:sock.sendall(p.enc(known[j-1])+b'\n')
            sock.shutdown(socket.SHUT_WR)
            sock.close()
        # New readers consult bucket contents again. Lookups never call SQL DML.
        retrieved=restore(b,n)
        sent=set()
        for _ in range(n):
            sock,id,req=accept(listener,'lookup',workers)
            with sock:
                assert id not in sent and 'payload' not in req
                r=retrieved[id-1]
                assert req['id']==r['id'] and req['body_hash']==r['body_hash']
                sock.sendall(p.enc(r)+b'\n');sent.add(id)
        checks=[]
        for j,t in workers.items():
            reply=t.communicate(timeout=30)[0]
            assert t.returncode==0
            client=json.loads(reply)
            assert client['pid']==t.pid and client['member']==j and client['receipt']==receipts[j-1]
            checks.append(client)
        assert max(c['start'] for c in checks)<min(c['end'] for c in checks)
        return dict(run=run,n=n,dim=dim,pids=len(workers),overlap=True,frames=z['log_tx'],
              order=seq,receipts_checked=len(checks),immediate=sum(c['immediate'] for c in checks),
              reply_omitted=n//2,lookups=len(sent),fresh_recoveries=2,original_writer_killed=True,
              original_payload_bytes=n*1024,all_request_bodies_checked=True,frames_size=len(raw),pack_size=len(packed))
if __name__=='__main__':
    data={'binary':p.digest(p.EXE.read_bytes()),'source':p.digest((p.BASE/'net-driver/src/main.rs').read_bytes()),'rounds':[]}
    with p.store() as s:
        for run in range(1,int(sys.argv[2])+1):
            for n,dim in [(16,512),(16,1536),(64,0)]:
                z=serve(s,n,dim,run)
                assert z['immediate']==n//2
                data['rounds'].append(z)
                print(run,n,dim,z['receipts_checked'],z['order'][:6],flush=True)
    (p.ROOT/'network.json').write_text(json.dumps(data,indent=2)+'\n')
```
