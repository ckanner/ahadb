# SQLite on S3 本地对照实验

2026-12-31 · [结论、数值和适用范围](sqlite-on-s3.md) · [原评审](README.md)

以下代码只在独立临时目录创建合成数据。真实组件包括 Mesh 的 SQLite 账本实现、SQLite、sqlite-vec 和 Litestream CLI。[Moto](https://docs.getmoto.org/en/stable/docs/server_mode.html) 在本机回环地址模拟 S3。脚本没有启动 Mesh 服务，也没有访问 PG、AWS 或 TOS。局部进程被强杀，模拟对象服务保留在另一个进程。这是丢失计算节点的对照，无法模拟云端硬件故障。

## 1. 复测

从本文所在目录使用 macOS arm64、Node 26.15.0、Python 3.13.7、uv 和已经安装好依赖的相邻 Mesh 工作树。原测试节点上的 `node_modules/.bin/esbuild` 为 0.28.2，`better-sqlite3` 为 12.11.1，内嵌 SQLite 3.53.2。需要 Mesh 原有的 TypeScript 路径映射。脚本通过 `env -i` 隔离用例，不需要云账号。安装 Python 依赖和下载 [Litestream v0.5.21](https://github.com/benbjohnson/litestream/releases/tag/v0.5.21) 使用公网。摘要来自该版发行清单。不同系统需同步调整二进制、校验值和 `vectors.cjs` 中的扩展路径。

```sh
set -eu
mesh=$(cd ../../../mesh && pwd -P)
test "$(git -C "$mesh" rev-parse HEAD)" = 4336f2e989b30bd3e3e1d0b2685871b42ae273ce
out=$(mktemp -d /tmp/ahadb-sqlite-repro.XXXXXXXX)
printf '临时目录 %s\n' "$out"
python3 - "$out" <<'PY'
import pathlib, re, sys
doc = pathlib.Path("sqlite-probes.md").read_text()
root = pathlib.Path(sys.argv[1])
for name in ("sqlite-proof.cjs", "race.cjs", "copy.cjs", "worker.cjs", "vectors.cjs",
             "verify.cjs", "integration.py", "cas.py"):
    match = re.search(r"<!-- extract " + re.escape(name) + r" -->\n```\w+\n(.*?)\n```\n", doc, re.S)
    assert match, name
    (root / name).write_text(match.group(1) + "\n")
PY
(
  cd "$mesh"
  printf '%s\n' "export { SessionSqliteFile, digestAllLedgers } from './mesh-scale/session/session-store.ts'" |
    node_modules/.bin/esbuild --bundle --platform=node --format=cjs --packages=external --outfile="$out/mesh-api.cjs"
)
cd "$out"
export UV_CACHE_DIR="$out/uvcache"
uv venv --python 3.13.7
uv pip install --python .venv/bin/python 'moto[server]==5.2.7' 'boto3==1.45.11' 'botocore==1.45.11' 'Werkzeug==3.1.9' 'sqlite-vec==0.1.9'
file=litestream-0.5.21-darwin-arm64.tar.gz
curl -fsSL "https://github.com/benbjohnson/litestream/releases/download/v0.5.21/$file" -o "$file"
printf '%s  %s\n' 9a0de599040b90a68f14c8329a173805ca96093f43d37f9053035299ccca6e03 "$file" | shasum -a 256 -c -
tar -xzf "$file" litestream
run_sqlite_probe() {
  env -i HOME="$out" PATH="$PATH" NODE_PATH="$mesh/node_modules" AWS_EC2_METADATA_DISABLED=true "$@"
}
run_sqlite_probe node sqlite-proof.cjs
run_sqlite_probe node copy.cjs
run_sqlite_probe node race.cjs
run_sqlite_probe .venv/bin/python cas.py
for mode in plain retry; do
  run_sqlite_probe .venv/bin/python integration.py "$mode"
  run_sqlite_probe PROBE_VEC=1 .venv/bin/python integration.py "$mode"
done
for trial in 1 2 3; do
  run_sqlite_probe .venv/bin/python integration.py batch one
  run_sqlite_probe .venv/bin/python integration.py batch
done
```

对照时关注断言、恢复的序号与摘要、L0 请求数。临时路径、压缩大小、定时合并次数和模拟服务耗时可变化。`sync -wait -json` 返回数字，`restore -txid` 需要 16 位十六进制文本。首次用十进制 `1` 复原旧版本时 CLI 拒绝，格式化后通过。初次把全部 PUT 都算作 L0 的断言也失败了，守护进程日志显示一次额外 L1 合并。最终脚本按对象路径区分 L0，保留全部 PUT 的计数。用例会清除自己创建的 live 工作目录，其他临时文件可保留供核对。

## 2. 源码

### 2.1 并发读写、快照和业务日志补放

<!-- extract sqlite-proof.cjs -->
```js
const fs = require('node:fs'),
  path = require('node:path'),
  assert = require('node:assert/strict'),
  DB = require('better-sqlite3'),
  { SessionSqliteFile, digestAllLedgers } = require('./mesh-api.cjs');
const root = fs.mkdtempSync(path.join(__dirname, 'probe-'));
const msg = (i) => ({
  t: 'message',
  id: 'msg' + i,
  role: 'user',
  content: 'm'.repeat(1024),
  createdAt: 1700000000000 + i,
});
const rows = (db) => db.prepare('select count(*) as n from message').get().n;
const tail = (store, after) =>
  store.db.prepare('select seq,op as payload from journal where seq>? order by seq').all(after);
const bytes = (p) => fs.statSync(p).size;
function probe() {
  const s = SessionSqliteFile.createEmpty('a', root),
    db = s.db;
  let reader = new DB(s.filePath, { timeout: 0 }),
    writer = new DB(s.filePath, { timeout: 0 });
  db.pragma('wal_autocheckpoint=0');
  db.pragma('wal_checkpoint(TRUNCATE)');
  console.log(
    'versions',
    require('better-sqlite3/package.json').version,
    db.prepare('select sqlite_version() as ver').get().ver,
    db.pragma('journal_mode', { simple: true }),
  );
  db.exec('BEGIN IMMEDIATE');
  db.prepare('INSERT INTO meta(k,v) VALUES(?,?)').run('a', '1');
  assert.equal(rows(reader), 0);
  assert.throws(
    () => writer.exec('BEGIN IMMEDIATE'),
    (e) => e.code === 'SQLITE_BUSY',
  );
  db.exec('ROLLBACK');
  writer.exec('BEGIN IMMEDIATE;ROLLBACK');
  reader.exec('BEGIN');
  assert.equal(rows(reader), 0);
  s.applyLocal([msg(1)]);
  assert.equal(rows(reader), 0);
  assert.equal(rows(writer), 1);
  assert.throws(
    () => reader.prepare('INSERT INTO meta(k,v) VALUES(?,?)').run('x', '2'),
    (e) => e.code === 'SQLITE_BUSY_SNAPSHOT',
  );
  reader.exec('ROLLBACK');
  assert.equal(rows(reader), 1);
  console.log('simultaneous writer BUSY, old reader 0 new reader 1, stale-upgrade BUSY_SNAPSHOT');
  reader.close();
  writer.close();
  const stable = path.join(root, 'stable.db');
  s.applyLocal(Array.from({ length: 511 }, (_, i) => msg(i + 2)));
  assert.equal(s.maxJournalSeq(), 512);
  s.markJournalShippedThrough(512);
  db.prepare('VACUUM INTO ?').run(stable);
  const wal = s.filePath + '-wal',
    before = bytes(wal);
  s.applyLocal([msg(513)]);
  let delta = bytes(wal) - before;
  const journal = tail(s, 512);
  const target = digestAllLedgers(db);
  assert.equal(journal.length, 1);
  const newest = path.join(root, 'newest.db');
  db.prepare('VACUUM INTO ?').run(newest);
  console.log(
    'size bytes full/old',
    bytes(stable),
    'new',
    bytes(newest),
    'WAL increase',
    delta,
    'payload row',
    Buffer.byteLength(journal[0].payload),
    'row wrapper',
    Buffer.byteLength(JSON.stringify(journal)),
  );
  s.close();
  for (const p of [s.filePath, s.filePath + '-wal', s.filePath + '-shm']) fs.rmSync(p, { force: true });
  const old = SessionSqliteFile.openExisting('a', stable);
  assert.equal(rows(old.db), 512);
  assert.notDeepEqual(digestAllLedgers(old.db), target);
  old.applyRecoveredBatch(journal);
  assert.equal(rows(old.db), 513);
  assert.deepEqual(digestAllLedgers(old.db), target);
  assert.equal(old.maxJournalSeq(), 513);
  assert.equal(old.db.pragma('integrity_check', { simple: true }), 'ok');
  let n = old.applyLocal([msg(514)]).lastJournalSeq;
  assert.equal(n, 514);
  old.close();
  console.log(
    'previous snapshot only 512; replaying one in-memory op 513; matched ledgers',
    Object.keys(target).length,
    'next seq',
    n,
  );
}
probe();
```

### 2.2 直接拷贝主文件的反例

<!-- extract copy.cjs -->
```js
const fs = require('node:fs'),
  path = require('node:path'),
  DB = require('better-sqlite3'),
  assert = require('node:assert/strict');
const root = fs.mkdtempSync(path.join(__dirname, 'backup-'));
(async () => {
  const db = new DB(root + '/a.db');
  db.pragma('journal_mode=WAL');
  db.pragma('wal_autocheckpoint=0');
  db.exec("create table x(t text);insert into x values ('a'),('b'),('c');delete from x where t='b';");
  db.pragma('wal_checkpoint(TRUNCATE)');
  db.exec("insert into x values ('d')");
  fs.copyFileSync(root + '/a.db', root + '/plain.db');
  db.prepare('VACUUM INTO ?').run(root + '/vac.db');
  await db.backup(root + '/backup.db');
  for (const f of ['a', 'plain', 'vac', 'backup']) {
    let check = new DB(root + '/' + f + '.db', { readonly: true });
    const rows = check
      .prepare('select t from x order by t')
      .all()
      .map((x) => x.t);
    const integrity = check.pragma('integrity_check', { simple: true });
    console.log(f, rows, integrity);
    assert.equal(integrity, 'ok');
    assert.deepEqual(rows, f === 'plain' ? ['a', 'c'] : ['a', 'c', 'd']);
    check.close();
  }
  db.close();
})().catch((e) => {
  console.error(e);
  process.exitCode = 1;
});
```

### 2.3 合成会话写入进程

<!-- extract worker.cjs -->
```js
const { SessionSqliteFile, digestAllLedgers } = require('./mesh-api.cjs');
const readline = require('node:readline');
const s = SessionSqliteFile.createEmpty('agent', process.argv[2]);
const msg = (i) => ({
  t: 'message',
  id: 'msg' + i,
  role: 'user',
  content: 'm'.repeat(1024),
  createdAt: 1700000000000 + i,
});
let i = 512;
s.applyLocal(Array.from({ length: i }, (_, j) => msg(j + 1)));
const vs = process.env.PROBE_VEC ? require('./vectors.cjs') : null;
if (vs) vs.setup(s, msg);
function log() {
  let n = s.db.prepare('SELECT COUNT(*) n FROM message').get().n;
  console.log(
    JSON.stringify({
      n,
      seq: s.maxJournalSeq(),
      digest: digestAllLedgers(s.db),
      vectors: vs?.inspect(s.db, n),
    }),
  );
}
log();
readline.createInterface({ input: process.stdin }).on('line', (c) => {
  if (c === 'write') {
    i++;
    if (vs) vs.write(s, msg(i), i);
    else s.applyLocal([msg(i)]);
  }
  log();
});
```

### 2.4 实验用业务行与 512、1536 维向量

<!-- extract vectors.cjs -->
```js
const assert = require('node:assert/strict'),
  crypto = require('node:crypto');
const vec = (dim, a, b) => {
  const v = new Float32Array(dim);
  v[0] = a;
  v[1] = b;
  return Buffer.from(v.buffer);
};
const dims = [512, 1536];
function bind(db) {
  db.loadExtension(__dirname + '/.venv/lib/python3.13/site-packages/sqlite_vec/vec0.dylib');
  assert.equal(db.prepare('select vec_version() v').get().v, 'v0.1.9');
  for (const d of dims) {
    const z = db.prepare('select vec_distance_cosine(?,?) n').get(vec(d, 0, 0), vec(d, 1, 0));
    assert.equal(z.n, null);
  }
}
function add(db, id, scope, a, b) {
  db.prepare('insert into item(id,scope) values(?,?)').run(id, scope);
  for (const d of dims) db.prepare('insert into features(id,dim,v) values (?,?,?)').run(id, d, vec(d, a, b));
}
function setup(s, msg) {
  const db = s.db;
  bind(db);
  db.exec(
    'CREATE TABLE item(id INTEGER PRIMARY KEY,scope TEXT NOT NULL); CREATE TABLE features(id INTEGER NOT NULL,dim INTEGER NOT NULL,v BLOB NOT NULL CHECK(length(v)=4*dim),PRIMARY KEY(id,dim),FOREIGN KEY(id) REFERENCES item(id))',
  );
  db.transaction(() => {
    add(db, 1, 'other', 1, 0);
    add(db, 2, 'me', 1, 1);
    add(db, 3, 'me', 0, 1);
    add(db, 4, 'me', 1, 1);
  })();
  const before = inspect(db, 512);
  const bad = db.transaction(() => {
    s.applyLocal([msg(513)]);
    add(db, 5, 'me', 1, 0);
    db.prepare('update features set v=? where id=5 and dim=1536').run(vec(512, 1, 0));
  });
  assert.throws(bad, (e) => e.code === 'SQLITE_CONSTRAINT_CHECK');
  assert.equal(s.maxJournalSeq(), 512);
  assert.equal(db.prepare('select count(*) n from message').get().n, 512);
  assert.deepEqual(inspect(db, 512), before);
}
function inspect(db, n) {
  const ans = {};
  assert.equal(db.prepare('select count(*) n from item').get().n, n - 508);
  assert.equal(db.prepare('select count(*) n from features').get().n, 2 * (n - 508));
  for (const d of dims) {
    const a = db
      .prepare(
        "select item.id,vec_distance_cosine(v,?) dist from item join features using(id) where scope='me' and dim=? order by dist,item.id limit 2",
      )
      .all(vec(d, 1, 0), d);
    const ids = a.map((x) => x.id);
    assert.deepEqual(ids, n === 512 ? [2, 4] : n === 513 ? [5, 2] : [5, 6]);
    ans[d] = ids;
  }
  const hash = crypto.createHash('sha256');
  for (const { v } of db.prepare('select v from features order by id,dim').all()) hash.update(v);
  return { ids: ans, hash: hash.digest('hex') };
}
function write(s, x, n) {
  s.db.transaction(() => {
    s.applyLocal([x]);
    add(s.db, n - 508, 'me', 1, 0);
  })();
}
module.exports = { setup, bind, inspect, write };
```

### 2.5 恢复后重开并复核

<!-- extract verify.cjs -->
```js
const { SessionSqliteFile, digestAllLedgers } = require('./mesh-api.cjs');
const s = SessionSqliteFile.openExisting('agent', process.argv[2]);
const n = s.db.prepare('select count(*) n from message').get().n;
const vs = process.env.PROBE_VEC ? require('./vectors.cjs') : null;
if (vs) vs.bind(s.db);
console.log(
  JSON.stringify({
    n,
    seq: s.maxJournalSeq(),
    digest: digestAllLedgers(s.db),
    vectors: vs?.inspect(s.db, n),
    integrity: s.db.pragma('integrity_check', { simple: true }),
  }),
);
s.close();
```

### 2.6 阻断上传、杀进程、丢本地盘及批次对照

<!-- extract integration.py -->
```python
import json, os, sys, shutil, logging, tempfile, threading, time, subprocess as sp, selectors, sqlite3
from pathlib import Path
from moto.server import create_backend_app
from werkzeug.serving import make_server
import boto3

logging.getLogger("werkzeug").disabled = True
base = Path(__file__).resolve().parent
root = Path(tempfile.mkdtemp(prefix="ls-", dir=str(base))).resolve()
live = root / "live"
live.mkdir()
LS = str(base / "litestream")
db = str(live / "agent.sqlite")
sock = str(root / "ctrl.sock")
cfg = root / "ls.yml"
log = root / "ls.log"
denied = threading.Event()
calls = []
moto = create_backend_app("s3")


def gate(env, start):
    method = env["REQUEST_METHOD"]
    block = denied.is_set() and method in ("PUT", "POST", "DELETE", "PATCH")
    calls.append((method, env["PATH_INFO"], block, env.get("CONTENT_LENGTH")))
    if block:
        data = b"<Error><Code>AccessDenied</Code><Message>probe</Message></Error>"
        start("403 Forbidden", [("Content-Type", "application/xml"), ("Content-Length", str(len(data)))])
        return [data]
    return moto(env, start)


server = make_server("127.0.0.1", 0, gate, threaded=True)
threading.Thread(target=server.serve_forever, daemon=True).start()
url = "http://127.0.0.1:" + str(server.server_port)
bucket = "sandbox-ltx"
os.environ.update(
    AWS_ACCESS_KEY_ID="test",
    AWS_SECRET_ACCESS_KEY="test",
    AWS_REGION="us-east-1",
    AWS_DEFAULT_REGION="us-east-1",
    NO_PROXY="127.0.0.1,localhost",
    AWS_EC2_METADATA_DISABLED="true",
    AWS_MAX_ATTEMPTS="1",
)
client = boto3.client("s3", endpoint_url=url, region_name="us-east-1")
client.create_bucket(Bucket=bucket)
cfg.write_text(f"""socket:
  enabled: true
  path: {sock}
dbs:
  - path: {db}
    monitor-interval: 2s
    replica:
      type: s3
      bucket: {bucket}
      path: main
      region: us-east-1
      endpoint: {url}
      force-path-style: true
      sync-interval: 1h
""")
branches = {}
processes = []


def spawn(args, **opts):
    p = sp.Popen(args, cwd=root, **opts)
    processes.append(p)
    return p


def kill_all():
    for p in reversed(processes):
        if p.poll() is None:
            p.kill()
            p.wait(timeout=5)


def output(args, timeout=14, ok=True):
    result = sp.run(args, cwd=root, timeout=timeout, capture_output=True, text=True)
    if ok and result.returncode:
        raise RuntimeError((result.returncode, result.stderr[-550:], result.stdout[-550:]))
    return result


def row(do_write=False):
    if do_write:
        node.stdin.write("write\n")
        node.stdin.flush()
    with selectors.DefaultSelector() as selector:
        selector.register(node.stdout, selectors.EVENT_READ)
        assert selector.select(8)
        doc = json.loads(node.stdout.readline())
    assert doc["seq"] == doc["n"] and len(doc["digest"]) == 11
    branches[doc["n"]] = doc
    return doc["n"]


def remote():
    return sorted((x["Key"], x["Size"]) for x in client.list_objects_v2(Bucket=bucket).get("Contents", []))


def sync(n, ok=True):
    r = output([LS, "sync", "-wait", "-timeout", "4", "-json", "-socket", sock, db], ok=ok)
    if not "batch" in sys.argv:
        print(n, "sync", r.returncode, r.stdout[-270:].strip(), r.stderr[-210:].strip(), flush=True)
    if ok:
        result = json.loads(r.stdout)
        assert result["replica_txid"] >= result["txid"]
        return result["txid"]
    assert r.returncode != 0 and any(x[2] for x in calls)


def restore(n, txid=None):
    path = root / f"back{n}.sqlite"
    args = [LS, "restore", "-config", str(cfg), "-o", str(path)]
    if txid is not None:
        args += ["-txid", format(int(txid), "016x")]
    res = output(args + [db])
    result = json.loads(output(["node", str(base / "verify.cjs"), str(path)]).stdout)
    assert result.pop("integrity") == "ok"
    assert result == branches[n], (result["n"], n)
    print(
        "RESTORED",
        txid or "latest",
        "seq",
        n,
        "11 ledgers equal, integrity ok",
        result.get("vectors", {}).get("ids", ""),
        flush=True,
    )


try:
    print("run", root.name, sys.argv[1:], flush=True)
    node = spawn(
        ["node", str(base / "worker.cjs"), str(live)], stdin=sp.PIPE, stdout=sp.PIPE, text=True, bufsize=1
    )
    assert row() == 512
    with open(log, "w") as fp:
        daemon = spawn([LS, "replicate", "-config", str(cfg)], stdout=fp, stderr=sp.STDOUT)
    for i in range(160):
        if Path(sock).exists() or daemon.poll() != None:
            break
        time.sleep(0.05)
    assert daemon.poll() == None and Path(sock).exists()
    time.sleep(0.2)
    v1 = sync(512)
    before = remote()
    if "batch" in sys.argv:
        start = len(calls)
        for i in range(513, 529):
            assert row(True) == i
            if "one" in sys.argv or i == 528:
                sync(i)
        extra = sorted(set(remote()) - set(before))
        puts = [x for x in calls[start:] if x[0] == "PUT" and not x[2]]
        l0 = [o for o in extra if o[0].startswith("main/0000/")]
        l0puts = [x for x in puts if "/main/0000/" in x[1]]
        print(
            "16 new rows: L0 PUT",
            len(l0puts),
            "L0 bytes",
            sum(x[1] for x in l0),
            "total PUT",
            len(puts),
            "all bytes",
            sum(x[1] for x in extra),
        )
        assert len(l0) == len(l0puts) == (16 if "one" in sys.argv else 1)
        assert all(k.startswith("main/000") for k, v in extra)
        kill_all()
        shutil.rmtree(live)
        restore(528)
        restore(512, v1)
        sys.exit(0)
    assert row(True) == 513
    v2 = sync(513)
    after = remote()
    assert v1 != v2 and before != after
    print("size before", before, "extra", sorted(set(after) - set(before)), flush=True)
    denied.set()
    assert row(True) == 514
    with sqlite3.connect("file:" + db + "?mode=ro", uri=True) as read:
        assert read.execute("select count(*) from message").fetchone()[0] == 514
    read.close()
    sync(514, False)
    assert remote() == after
    print("blocked requests", sum(int(x[2]) for x in calls), "local reader saw", 514, flush=True)
    n = 513
    if "retry" in sys.argv:
        denied.clear()
        v3 = sync(514)
        assert v2 != v3
        n = 514
    kill_all()
    denied.clear()
    shutil.rmtree(live)
    restore(n)
    restore(512, v1)
except Exception:
    if log.exists():
        print("tail", log.read_text()[-960:])
    print("last", calls[-5:])
    raise
finally:
    kill_all()
    server.shutdown()
    server.server_close()
```

### 2.7 用独立的整库快照模型验证条件写、接管和分支

<!-- extract cas.py -->
```python
import json, os, sqlite3, boto3, hashlib, logging, threading
from botocore.exceptions import ClientError
from moto.server import create_backend_app
from werkzeug.serving import make_server

logging.getLogger("werkzeug").disabled = True
server = make_server("127.0.0.1", 0, create_backend_app("s3"), threaded=True)
threading.Thread(target=server.serve_forever, daemon=True).start()
url = "http://127.0.0.1:" + str(server.server_port)
b = "mocked-branches"


def new():
    return boto3.client(
        "s3",
        aws_access_key_id="test",
        aws_secret_access_key="test",
        region_name="us-east-1",
        endpoint_url=url,
    )


a, z = new(), new()


def put(c, k, v, **cond):
    return c.put_object(Bucket=b, Key=k, Body=v, **cond)["ETag"]


def get(c, k):
    r = c.get_object(Bucket=b, Key=k)
    return r["Body"].read(), r["ETag"]


def append(raw, req, op):
    db = sqlite3.connect(":memory:")
    try:
        if raw:
            db.deserialize(raw)
        else:
            db.executescript(
                "create table history (req text primary key, op text); create table count(n integer); insert into count values(0);"
            )
        if req:
            with db:
                prior = db.execute("select op from history where req=?", (req,)).fetchone()
                if prior:
                    if prior[0] != op:
                        raise ValueError()
                    return raw
                db.execute("insert into history values(?,?)", (req, op))
                db.execute("update count set n=n+1")
        return db.serialize()
    finally:
        db.close()


def show(raw):
    db = sqlite3.connect(":memory:")
    db.deserialize(raw)
    assert db.execute("pragma integrity_check").fetchone() == ("ok",)
    ops = db.execute("select op from history order by rowid").fetchall()
    assert db.execute("select n from count").fetchone() == (len(ops),)
    db.close()
    return [op for (op,) in ops]


def expect412(fn):
    try:
        fn()
    except ClientError as e:
        assert e.response["ResponseMetadata"]["HTTPStatusCode"] == 412
        return
    raise AssertionError("stale writer incorrectly accepted")


def upload(c, raw):
    key = "obj/" + hashlib.sha256(raw).hexdigest()
    put(c, key, raw, IfNoneMatch="*")
    return key


def publish(c, k, epoch, num, obj, etag=None):
    body = json.dumps(dict(epoch=epoch, revision=num, snapshot=obj)).encode()
    return put(c, k, body, **({"IfMatch": etag} if etag else {"IfNoneMatch": "*"}))


def read(c, k):
    raw, etag = get(c, k)
    head = json.loads(raw)
    raw = get(c, head["snapshot"])[0]
    assert head["snapshot"] == "obj/" + hashlib.sha256(raw).hexdigest()
    return head, etag, raw


try:
    a.create_bucket(Bucket=b)
    base = append(None, None, None)
    put(a, "nocas", base)
    pa = get(a, "nocas")[0]
    pz = get(z, "nocas")[0]
    put(a, "nocas", append(pa, "a", "A"))
    put(z, "nocas", append(pz, "b", "B"))
    no = show(get(z, "nocas")[0])
    assert no == ["B"]
    print("no guard: both PUT OK, only", no)
    initial = upload(a, base)
    expect412(lambda: upload(z, base))
    publish(a, "main", 1, 0, initial)
    ha, ea, pa = read(a, "main")
    hz, ez, pz = read(z, "main")
    assert ea == ez
    part_a = upload(a, append(pa, "a", "A"))
    takeover = publish(z, "main", 2, 0, hz["snapshot"], ez)
    part_b = upload(z, append(pz, "b", "B"))
    eb = publish(z, "main", 2, 1, part_b, takeover)
    expect412(lambda: publish(a, "main", 1, 1, part_a, ea))
    h, etag, raw = read(a, "main")
    assert (h["epoch"], etag, show(raw)) == (2, eb, ["B"])
    print("head CAS: duplicate object 412, old writer 412, current", show(raw))
    fork = publish(a, "fork", 1, 0, h["snapshot"])
    assert read(z, "fork")[0]["snapshot"] == h["snapshot"]
    expect412(lambda: publish(a, "fork", 1, 0, h["snapshot"]))
    # Intentionally disregard the response (lost ACK), then a later request commits.
    publish(z, "main", 2, 2, upload(z, append(raw, "a", "A")), etag)
    _, e3, p3 = read(z, "main")
    publish(z, "main", 2, 3, upload(z, append(p3, "c", "C")), e3)
    _, _, p4 = read(a, "main")
    assert append(p4, "a", "A") == p4
    try:
        append(p4, "a", "changed")
    except ValueError:
        pass
    else:
        raise AssertionError("id reused with different content")
    assert show(p4) == ["B", "A", "C"]
    assert show(read(a, "fork")[2]) == ["B"]
    publish(a, "fork", 1, 1, upload(a, append(raw, "d", "D")), fork)
    assert show(read(z, "main")[2]) == ["B", "A", "C"]
    assert show(read(z, "fork")[2]) == ["B", "D"]
    print("discarded ACK + late retry deduplicated; id reuse rejected; parent B,A,C vs fork B,D")
finally:
    server.shutdown()
    server.server_close()
```

### 2.8 16 个 Agent 先读同一个版本再并发更新

每个 Node 工作线程持有独立 SQLite 连接。先等所有线程读到初值 0，释放读事务，再一起放行三个独立的自动提交操作。三列分别模拟无条件写回、带旧值条件写回、数据库内原子累加。该实验只测本机 SQLite，并未接入远程工作区服务。

<!-- extract race.cjs -->
```js
const { Worker, isMainThread, workerData, parentPort } = require('node:worker_threads');
const { once } = require('node:events');
const { mkdtempSync } = require('node:fs');
const path = require('node:path');
const assert = require('node:assert/strict');
const Database = require('better-sqlite3');

async function race() {
  const file = path.join(mkdtempSync(path.join(__dirname, 'race-')), 'team.sqlite');
  const db = new Database(file);
  db.pragma('journal_mode=WAL');
  db.exec('CREATE TABLE team(naive INTEGER, guarded INTEGER, atomic INTEGER); INSERT INTO team VALUES(0,0,0)');
  const agents = Array.from({ length: 16 }, () => new Worker(__filename, { workerData: file }));
  try {
    const finished = agents.map((w) => once(w, 'exit'));
    const reads = await Promise.all(agents.map((w) => once(w, 'message')));
    for (const [r] of reads) assert.deepEqual(r, { naive: 0, guarded: 0 });
    const pending = agents.map((w) => once(w, 'message'));
    for (const w of agents) w.postMessage('write');
    const replies = await Promise.all(pending);
    const exits = await Promise.all(finished);
    assert.ok(exits.every(([code]) => code === 0));
    const sums = [0, 1, 2].map((idx) => replies.reduce((sum, [res]) => sum + res[idx], 0));
    assert.deepEqual(sums, [16, 1, 16]);
    const end = db.prepare('SELECT * FROM team').get();
    assert.deepEqual(end, { naive: 1, guarded: 1, atomic: 16 });
    assert.equal(db.pragma('integrity_check', { simple: true }), 'ok');
    console.log('16 workers, changed rows', sums, 'final', end);
  } finally {
    await Promise.all(agents.map((w) => w.terminate()));
    db.close();
  }
}

if (isMainThread) {
  race().catch((err) => {
    console.error(err);
    process.exitCode = 1;
  });
} else {
  const db = new Database(workerData, { timeout: 10000 });
  const r = db.prepare('SELECT naive, guarded FROM team').get();
  parentPort.once('message', () => {
    const a = db.prepare('UPDATE team SET naive=?').run(r.naive + 1);
    const b = db.prepare('UPDATE team SET guarded=? WHERE guarded=?').run(r.guarded + 1, r.guarded);
    const c = db.prepare('UPDATE team SET atomic=atomic+1').run();
    db.close();
    parentPort.postMessage([a.changes, b.changes, c.changes]);
  });
  parentPort.postMessage(r);
}
```
