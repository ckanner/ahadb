# SCAP 实验复现说明与探针

2026-12-31 · [查看实验范围、数值和限制](scap-verification.md) · [查看保存的数值及摘要](scap-observations.json) · [回到决策讨论](scap-decision.md)

## 1. 准备合成业务输入

以下操作使用临时目录和专用 Linux 测试虚拟机。探针会创建随机测试凭据、私有数据库、子进程和临时服务，强杀自己的服务并删除试验缓存。不要把已有业务目录设为实验目录。实验只需要回环网络，下载源码、编译依赖和二进制时需要公网。不要提供业务密钥、云账号或真实数据库。日志和带随机测试凭据的配置留在试验环境，核对后销毁。

在 ahadb 本文所在目录运行第一段。主机使用 Node 26.15.0、esbuild 0.28.2、better-sqlite3 12.11.1，以及相邻 Mesh 工作树已安装的依赖。这里只调用 SQLite 会话类。

```sh
set -eu
umask 077
mesh=$(cd ../../../mesh && pwd -P)
test "$(git -C "$mesh" rev-parse HEAD)" = 4336f2e989b30bd3e3e1d0b2685871b42ae273ce
out=$(mktemp -d /tmp/ahadb-scap-repro.XXXXXXXX)
printf '临时目录 %s\n' "$out"
python3 - "$out" <<'PY'
from pathlib import Path
import re, sys
doc = Path('scap-lab.md').read_text()
dst = Path(sys.argv[1])
for name in ('capture.cjs', 'probe.py', 'clients.mjs', 'cost.py', 'cost.mjs', 'vec.c',
             'turso-probe.mjs', 'audit.py'):
    m = re.search(r'<!-- extract ' + re.escape(name) + r' -->\n```\w+\n(.*?)\n```\n', doc, re.S)
    assert m, name
    (dst / name).write_text(m.group(1) + '\n')
PY
(
  cd "$mesh"
  printf '%s\n' "export { SessionSqliteFile } from './mesh-scale/session/session-store.ts'" |
    node_modules/.bin/esbuild --bundle --platform=node --format=cjs --packages=external --outfile="$out/mesh-api.cjs"
)
cd "$out"
env -i HOME="$out" PATH="$PATH" NODE_PATH="$mesh/node_modules" node capture.cjs
shasum -a 256 mesh-fixture.json
```

取主机生成的 `mesh-fixture.json`，以及 `probe.py`、`clients.mjs`、`cost.py`、`cost.mjs`、`vec.c`、`turso-probe.mjs`、`audit.py`，放进专用测试虚拟机内同一个全新目录。所需 SQL 输入仅含合成数据和从本机代码截取的操作。文档中没有打包 Mesh 原始代码或业务库。

## 2. 在 Linux arm64 复测

本次使用 Debian 13、4 核和 4 GiB 内存，私有本地文件系统，Node 22.16.0、Rust 1.90.0、Python 3.13.5、Clang 19。需要 rustup、Git、编译工具、CMake、libclang-dev、libssl-dev、支持 AWS SigV4 的 curl 和 tar。以下以用户默认 Rust 目录为例。SeaweedFS 摘要对应 [4.51 的 linux_arm64.tar.gz](https://github.com/seaweedfs/seaweedfs/releases/tag/4.51)。如使用其他 CPU 需另核对发行包和摘要。原实验预取了构建依赖，并通过离线缓存构建，以下给出等价的准备步骤。

```sh
set -eu
umask 077
L=$(pwd -P)
test -f "$L/mesh-fixture.json"
test ! -e "$L/scap"
git clone https://github.com/ckanner/scap.git "$L/scap"
git -C "$L/scap" checkout --detach ed4e40e961b4365eb92355ec2053c6402cc537f1
curl -fsSL https://github.com/seaweedfs/seaweedfs/releases/download/4.51/linux_arm64.tar.gz -o weed.tgz
printf '%s  %s\n' 4772e7de6a3b8711eb53587a1c156aee67ebfc24536d15d85cd74a0d70ad53ec weed.tgz | sha256sum -c -
tar xzf weed.tgz weed
export CARGO_BUILD_JOBS=3 CARGO_INCREMENTAL=0 RUSTUP_TOOLCHAIN=1.90.0
export LIBCLANG_PATH=/usr/lib/llvm-19/lib PYTHONDONTWRITEBYTECODE=1
cd "$L/scap"
cargo +1.90.0 fetch --locked
export CARGO_NET_OFFLINE=true
python3 -B experiments/object-service/build.py --target-dir "$L/build1" --evidence "$L/bld1"
cargo +1.90.0 test --workspace --lib --bins --all-features --locked -- --test-threads=1 >"$L/rust-tests.log" 2>&1
for n in node-codec node; do
  (cd "sdk/$n" && npm test >"$L/$n.unittest" 2>&1)
done
(
  cd sdk/node
  npm run test:http >"$L/http.log" 2>&1
  npm run test:controller-http >"$L/controller.log" 2>&1
)
python3 -B experiments/group-commit/run.py --binary "$L/build1/release/scapd" \
  --build-record "$L/bld1/build.json" --node "$(command -v node)" --weed "$L/weed" \
  --evidence "$L/gr1" >"$L/gr1.log" 2>&1
python3 -B experiments/group-commit/oracle.py "$L/gr1" >"$L/oracle.log" 2>&1
python3 -B experiments/group-commit/controls.py "$L/gr1" >"$L/controls.log" 2>&1
python3 -B experiments/object-restore-runtime/run.py --server "$L/build1/release/scapd" \
  --node "$(command -v node)" --weed "$L/weed" --evidence "$L/restore" >"$L/restore.log" 2>&1
cd "$L"
for n in b1 off1 on1 off2 on2 b2 off3 on3 b3; do
  flag=
  case "$n" in on*) flag=on;; b*) flag=batch;; esac
  python3 -B probe.py "$n" $flag >"$n.log" 2>&1
done
python3 -B cost.py cost1 >cost1.log 2>&1
H=$(echo "$HOME"/.cargo/git/checkouts/libsql-*/d8bc862/libsql-ffi/bundled/src)
A=$(python3 -c "import json; a=json.load(open('bld1/build.json'))['native_archives']; print(next(p for p in a if p.endswith('/liblibsql.a')))")
test -f "$H/sqlite3.h"
cc -O2 -I"$H" vec.c "$A" -lm -ldl -lpthread -o vec
./vec
mkdir tu
mv turso-probe.mjs tu/
(
  cd tu
  npm install --no-audit --no-fund --ignore-scripts --save-exact @tursodatabase/database@0.8.4
  for n in 1 2 3; do timeout 25 node turso-probe.mjs >"tu$n.log" 2>&1; done
)
python3 -B audit.py
```

`audit.py` 抽取本地测量并检查关键断言，`vec.c` 由进程退出状态和输出独立核对。继续检查日志，确认 `bootBatchFailed` 没有发生，`PRAGMA` 拒绝原因与数量正确，同一行冲突出现在何处，以及冷恢复用的缓存是否全部丢弃。对成本和排队时间应按新观测重新计算，不能要求不同主机得到相同毫秒数和合组大小。构建产物还可能受工具链和目录影响。脚本内的拒绝项和测试数绑定本次版本，变更版本应先分析新行为。

[数值文件](scap-observations.json)在 `observation.json` 以外另附 `separate_github_actions_pr77`。这一项摘自 [GitHub Actions 制品](https://github.com/ckanner/scap/actions/runs/46503276609/job/142146707624)，含来源、摘要、每组到达数、成功数和请求成本。本机脚本只再现主线及 Turso 对照，不下载或运行 PR 候选。

## 3. 捕获合成会话的 SQL 与参数

<!-- extract capture.cjs -->
```js
const fs = require('node:fs')
const DB = require('better-sqlite3')
const trace=[]
const bound=[]
const prepare = DB.prototype.prepare
DB.prototype.prepare=function(sql){
 const p=prepare.call(this,sql)
 if(/^(INSERT INTO journal |INSERT INTO message )/.test(sql)){
   const run=p.run
   p.run=function(...args){ bound.push({sql,parameters:args});return run.apply(this,args) }
 }
 return p
}
require.cache[require.resolve('better-sqlite3')].exports = new Proxy(DB, {
  construct(t,args) { return new t(args[0], {...args[1],verbose: s=>trace.push(s)}) }
})
const {SessionSqliteFile}=require('./mesh-api.cjs')
const s=SessionSqliteFile.createEmpty('mesh-probe',__dirname)
const boot = trace.splice(0)
const op={t:'message',id:'m1',role:'user',content:'杭州 Agent ☁',createdAt:1712345678901}
s.applyLocal([op])
const data=trace.splice(0)
s.applyLocal([{...op,content:'修改结果',createdAt:op.createdAt+1}])
const update=trace.splice(0)
s.applyLocal([{...op,role:'assistant',id:'m2',content:'ok'}])
const second=trace.splice(0)
const check=['SELECT id, role, content, created_at FROM message ORDER BY id','SELECT seq, op, shipped FROM journal ORDER BY seq']
const expected=check.map(sql=>s.db.prepare(sql).raw().all())
for(const [k,t] of Object.entries({boot,data,update,second})) console.log(k,t.length,JSON.stringify(t.map(s=>s.replace(/^--.*$/gm,'').trim().replace(/\s+/g,' ').slice(0,31))).slice(0,1080))
s.close()
console.log(bound.map(b=>[b.sql.slice(0,22),b.parameters.length]))
if(bound.length!==6 || bound.some(x=>x.parameters.includes(undefined)))throw Error('invalid statement capture')
fs.writeFileSync(__dirname+'/mesh-fixture.json',JSON.stringify({boot,bound,check,expected}))
```

## 4. 控制独立实例、阻塞发布与冷启动

<!-- extract probe.py -->
```python
import importlib.util, os, secrets, hashlib, json, sys, time, shutil, subprocess as sp, http.client
from pathlib import Path
base=Path(__file__).resolve().parent
src=base/'scap'
exe=base/'build1/release/scapd'
sys.path.insert(0,str(src/'experiments/group-commit'))
spec=importlib.util.spec_from_file_location('group_run',src/'experiments/group-commit/run.py')
module=importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)
net=module.NET
scope=module.SCOPE
group='on' in sys.argv
os.umask(0o077)
p=base/sys.argv[1]
p.mkdir()
events=p/'trace'
events.mkdir()
backend=net.Backend(base/'weed',p/'local')
proxy=net.Proxy(backend.port,events)
members=range(11,31)
tokens={i:secrets.token_hex(32) for i in members}
ports={};busy=set()
for host in 'abc':ports[host]=net.free_port(busy)
(p/'clients.json').write_text(json.dumps(dict(tokens=tokens,scope=scope,endpoints={k:f'http://127.0.0.1:{v}/v1' for k,v in ports.items()})))
servers={};workers=[]
def launch(key):
    port=ports[key]
    cache=p/('cache'+key)
    cache.mkdir()
    cfg=module.configuration('primary',port,cache,proxy.endpoint if key=='a' else backend.endpoint,tokens[11])
    cfg['worker_instance']=str(4400+ord(key))
    cfg['credentials']=[dict(sha256=hashlib.sha256(tokens[i].encode()).hexdigest(),deployment='1',tenant='7' if i!=30 else '9',principal=str(i),provision=i==11) for i in members]
    cfg['admission'].update(queued_total=80,queued_per_tenant=48,queued_per_database=32,data_intake=40,timeout_ms=20000)
    if not group: cfg['admission'].pop('group_commit')
    path=p/('config'+key+'.json');path.write_text(json.dumps(cfg))
    with (p/(key+'.log')).open('wb') as log:
        servers[key]=sp.Popen([str(exe),str(path)],stdout=log,stderr=sp.STDOUT,env=dict(os.environ,SCAP_TEST_ACCESS=backend.access,SCAP_TEST_SECRET=backend.secret))
    for j in range(240):
        if servers[key].poll()!=None:raise RuntimeError('service failed startup, '+key)
        c=http.client.HTTPConnection('127.0.0.1',port,timeout=.2)
        try:
            c.request('GET','/healthz')
            r=c.getresponse()
            if r.status==200 and json.loads(r.read())['status']=='alive':return
        except OSError:pass
        finally:c.close()
        time.sleep(.05)
    raise RuntimeError('service startup deadline')
def stop(key):
    s=servers[key]
    if s.poll() is None:s.kill();s.wait(10)
    shutil.rmtree(p/('cache'+key),ignore_errors=False)
def spawn(action,target='a'):
    child=sp.Popen(['node',str(base/'clients.mjs'),action,str(p),target],cwd=base)
    workers.append(child)
    return child
def wait(child):
    if child.wait(48)!=0:raise RuntimeError('client error')
def call(action,target='a'):wait(spawn(action,target))
try:
    print('group_commit',group,'source',sp.check_output(['git','-C',str(src),'rev-parse','HEAD'],text=True).strip(),flush=True)
    backend.start()
    launch('a');launch('b')
    call('setup')
    if 'batch' in sys.argv:
        proxy.set_phase('batch16')
        call('batch16')
        stats=proxy.metrics()['batch16']
        print('s3','batch16',{k:stats[k] for k in ['head_puts','get_requests','put_requests','http_statuses']},flush=True)
    elif 'onlymesh' not in sys.argv:
        for name in ['shared','distinct']:
            proxy.set_phase(name)
            hold=proxy.arm('hold','/head')
            run=spawn(name)
            assert hold.arrived.wait(10),'not reached'
            time.sleep(.25)
            proxy.clear()
            wait(run)
            stats=proxy.metrics()[name]
            print('s3',name,{k:stats[k] for k in ['head_puts','get_requests','put_requests','http_statuses']},flush=True)
        proxy.set_phase('checks')
        call('checks')
        proxy.set_phase('old-owner')
        old=proxy.arm('hold','/head')
        pending=spawn('late')
        assert old.arrived.wait(10),'late unavailable'
        call('peek','b')
        call('take','b')
        proxy.clear()
        wait(pending)
        stat=proxy.metrics()['old-owner']
        print('stale http statuses',stat['http_statuses'],flush=True)
        assert stat['http_statuses'].get('412')==1
        stop('a');stop('b')
        assert not list(p.glob('cache*'))
        launch('c')
        call('cold','c')
        call('mesh','c')
    else:call('mesh')
    print('test-ok',p.name,flush=True)
finally:
    for w in workers:
        if w.poll() is None:w.kill();w.wait(6)
    for k in servers:
        if servers[k].poll() is None:stop(k)
    proxy.close()
    backend.stop()
```

## 5. 并发进程、权限、回滚与会话对照

<!-- extract clients.mjs -->
```js
import assert from 'node:assert/strict'
import {readFileSync,writeFileSync} from 'node:fs'
import {fork} from 'node:child_process'
import {once} from 'node:events'
import {createHash} from 'node:crypto'
import {Client} from './scap/sdk/node/src/client.js'
const [mode,dir,target='a',who,req]=process.argv.slice(2)
const {endpoints,tokens,scope}=JSON.parse(readFileSync(dir+'/clients.json'))
const client=(id=11,t=target)=>new Client({endpoint:endpoints[t],token:tokens[id],principal:String(id),scope,timeoutMs:22000,recoveryTimeoutMs:35000})
const db=client()
const st=(sql,parameters=[])=>({sql,parameters})
const prep=(d,number,sql)=>d.prepare(sql,{epoch:'1',id:String(number)})
const progress=(x)=>console.log(JSON.stringify(x,(_,v)=>typeof v==='bigint'?v.toString():v))
const sql=(num,id)=>[st('UPDATE count SET n=n+1 WHERE id=1 RETURNING n'),st('INSERT INTO witness(id,who,nonce) VALUES (?,?,random()) RETURNING nonce',[BigInt(num),BigInt(id)])]
const hash=x=>createHash('sha256').update(x).digest('hex')
async function deny(fn,tag){
 try {await fn()}catch(e) {const code=e.code??e.name;progress({rejected:tag,code});return code}
 throw new Error(tag+' unexpectedly succeeded')
}
const q=async(d,s)=> (await d.query([st(s)])).statements[0].rows
const check=async(d,n)=>{
 const [[a,b,c]]=await q(d,'SELECT (SELECT n FROM count),(SELECT count(*) FROM witness),(SELECT count(DISTINCT id) FROM witness)')
 assert.deepEqual([a,b,c],[BigInt(n),BigInt(n),BigInt(n)])
}
async function send(d,num,id,lookup=false){
 const p=prep(d,num,sql(num,id))
 const result=lookup? await d.lookup(p) : await d.execute(p)
 assert.equal(result.state,'committed')
 return {num:Number(num),id:Number(id),n:Number(result.result.statements[0].rows[0][0]),digest:hash(result.rawResult)}
}
async function take(){
 const prev=await db.status()
 const changed=await db.takeover({expectedRevision:prev.revision,nonce:String(Number(prev.revision)+23000)})
 await db.activate({expectedRevision:changed.revision,nonce:String(Number(changed.revision)+25000)})
}
async function run(){
 if(mode==='setup'){
  const created=await db.create({nonce:'1'})
  await db.activate({expectedRevision:created.revision,nonce:'2'})
  const now=await db.status()
  await db.setPolicy({expectedRevision:now.revision,nonce:'3',permissions:Array.from({length:18},(_,i)=>({principal:String(11+i),admin:i===0,read:true,write:i<17}))})
  await db.execute(prep(db,1,[st('CREATE TABLE count(id INTEGER PRIMARY KEY,n INTEGER NOT NULL)'),st('INSERT INTO count VALUES (1,0)'),st('CREATE TABLE witness(id INTEGER PRIMARY KEY,who INTEGER NOT NULL,nonce INTEGER NOT NULL)')]))
  await check(db,0)
  progress({setup:true,worker:target,version:await q(db,'SELECT sqlite_version()')})
 } else if(mode==='child'){
  const d=client(who)
  const go=once(process,'message')
  process.send({ready:true,pid:process.pid})
  await go
  const start=process.hrtime.bigint().toString()
  const ack=await send(d,req,who)
  process.send({ack,start,end:process.hrtime.bigint().toString()},()=>process.disconnect())
 } else if(mode==='shared'||mode==='distinct'){
  const single=mode==='shared',base=single?1000:2000,offset=single?0:16
  const children=Array.from({length:16},(_,i)=>fork(new URL(import.meta.url),['child',dir,target,String(single?12:12+i),String(base+i)],{stdio:['ignore','ignore','inherit','ipc']}))
  const join=(w)=>Promise.race([once(w,'message').then(([r])=>r),once(w,'exit').then(([e])=>{throw new Error('early exit '+e)})])
  const t=setTimeout(()=>children.forEach(w=>w.kill('SIGKILL')),33000)
  try{
    const ready=await Promise.all(children.map(join))
    assert.equal(new Set(ready.map(v=>v.pid)).size,16)
    const ended=children.map(w=>once(w,'exit')),results=children.map(join)
    for(const w of children)w.send('go')
    const times=await Promise.all(results)
    const replies=times.map(r=>r.ack)
    const lastStarted=times.map(r=>BigInt(r.start)).reduce((a,b)=>a>b?a:b)
    const firstEnded=times.map(r=>BigInt(r.end)).reduce((a,b)=>a<b?a:b)
    progress({allInFlight:lastStarted<firstEnded,mode,commonIntervalNs:String(firstEnded-lastStarted)})
    assert(lastStarted<firstEnded)
    assert.ok((await Promise.all(ended)).every(([e])=>e===0))
    const ns=replies.map(r=>r.n).sort((a,b)=>a-b)
    assert.deepEqual(ns,Array.from({length:16},(_,i)=>offset+1+i))
    await check(db,16+offset)
    writeFileSync(dir+'/'+mode+'.json',JSON.stringify(replies))
    progress({mode,processes:16,principals:new Set(replies.map(r=>r.id)).size,ack:replies.length,min:ns[0],max:ns.at(-1)})
  } finally {clearTimeout(t);for(const w of children)if(w.exitCode===null)w.kill('SIGKILL')}
 } else if(mode==='checks'){
  await check(db,32)
  const ack0=JSON.parse(readFileSync(dir+'/shared.json'))[0]
  assert.deepEqual(await send(client(12),1000,12),ack0)
  await deny(()=>send(client(13),1000,13),'id-used-by-another-principal')
  await deny(()=>client(12).execute(prep(client(12),1000,[st('DELETE FROM witness')])),'id-same-principal-different-sql')
  await deny(()=>send(client(28),6710,28),'read-only-grantee')
  await check(client(28),32)
  await deny(()=>q(client(29),'SELECT n FROM count'),'not-on-acl')
  await deny(()=>q(client(30),'SELECT n FROM count'),'other-tenant')
  await deny(()=>send(client(12,'b'),6711,12),'non-owner')
  await deny(()=>db.execute(prep(db,6720,[st('UPDATE count SET n=999'),st('INSERT INTO witness VALUES(1000,11,1)')])),'transaction-rollback')
  await check(db,32)
  progress({dedup:true,counter:32})
 } else if(mode==='peek'){
  await db.open()
  await check(db,32)
  progress({independentReadDuringPublication:32})
 } else if(mode==='batch16'){
  const ss=Array.from({length:16},(_,i)=>sql(1000+i,12)).flat()
  const owner=client(12)
  const answer=await owner.execute(prep(owner,1000,ss))
  assert.equal(answer.state,'committed')
  assert.equal(answer.result.statements.length,32)
  await check(db,16)
  progress({batch16:16,transactions:1,statements:answer.result.statements.length})
 } else if(mode==='late'){
  await deny(()=>send(db,6100,11),'writer-after-takeover')
 } else if(mode==='take'){
  await take()
  const ack=await send(db,6200,11)
  assert.equal(ack.n,33)
  writeFileSync(dir+'/take.json',JSON.stringify([ack]))
  await check(db,33)
  progress({newOwner:true,n:33})
 } else if(mode==='cold'){
  await take()
  await check(db,33)
  const all=['shared','distinct','take'].flatMap(n=>JSON.parse(readFileSync(dir+'/'+n+'.json')))
  for(const original of all) assert.deepEqual(await send(client(original.id),original.num,original.id,true),original)
  const stale=await q(db,'SELECT count(*) FROM witness WHERE id=6100')
  assert.deepEqual(stale,[[0n]])
  progress({coldLookups:all.length,counter:33,staleCount:0})
 } else if(mode==='mesh'){
  const F=JSON.parse(readFileSync('mesh-fixture.json'))
  const pragmas=F.boot.filter(x=>/PRAGMA/i.test(x)),boot=F.boot.filter(x=>!/PRAGMA/i.test(x))
  await deny(()=>db.execute(prep(db,8201,F.boot.map(x=>st(x)))),'original-startup')
  for(const test of ['PRAGMA table_info(message)','BEGIN','SELECT vector_distance_cos(vector32(\'[1]\'),vector32(\'[1]\'))','SELECT vec_distance_cosine(zeroblob(8),zeroblob(8))']) {
    try{let out=await q(db,test);progress({test,answer:out})}catch(e){progress({test,code:e.code??e.name})}
  }
  progress({boot:boot.length,pragmas:pragmas.length})
  for (const [idx,query] of pragmas.entries()){
   await deny(()=>db.execute(prep(db,9001+idx,[st(query)])),query.trim().slice(0,52))
  }
  await deny(()=>db.execute(prep(db,9011,[st('BEGIN CONCURRENT')])),'beginConcurrent')
  for(const name of ['vec_distance_cosine','vector_distance_cos']){
    const one=Buffer.from(new Float32Array([1,0]).buffer)
    await deny(()=>db.query([st('SELECT '+name+'(?,?)',[one,one])]),name)
  }
  const basic=await db.query([st("SELECT json_extract(?, '$.k'), length(?)",['{"k":"ok"}',Buffer.from(new Float32Array([1,0]).buffer)])])
  assert.deepEqual(basic.statements[0].rows,[['ok',8n]])
  try {await db.execute(prep(db,8202,boot.map(x=>st(x))))}
  catch(e){progress({bootBatchFailed:e.code});for(let i=0;i<boot.length;i++){
    try{await db.execute(prep(db,8300+i,[st(boot[i])]))}
    catch(f){progress({stoppedAt:i,sql:boot[i].slice(0,82),code:f.code});throw f}
  }}
  for(let i=0;i<3;i++){
   const ss=F.bound.slice(2*i,2*i+2).map(x=>st(x.sql,x.parameters.map(p=>typeof p==='number'?BigInt(p):p)))
   await db.execute(prep(db,8400+i,ss))
  }
  const res=(await db.query(F.check.map(x=>st(x)))).statements.map(x=>x.rows.map(row=>row.map(p=>typeof p==='bigint'?Number(p):p)))
  assert.deepEqual(res,F.expected)
  progress({mesh:true,messages:res[0].length,journal:res[1].length})
 }
}
run().catch(e=>{console.error(JSON.stringify({mode,name:e.name,code:e.code,reason:String(e.message).slice(0,155),stack:e.stack?.split('\n').slice(1,3)}));process.exitCode=1;if(process.connected)process.disconnect()})
```

## 6. 按对象请求注入延迟

<!-- extract cost.py -->
```python
import importlib.util, os, secrets, hashlib, json, sys, time, shutil, subprocess as sp, http.client
from pathlib import Path
base=Path(__file__).resolve().parent
src=base/'scap'
exe=base/'build1/release/scapd'
sys.path.insert(0,str(src/'experiments/group-commit'))
spec=importlib.util.spec_from_file_location('group_run',src/'experiments/group-commit/run.py')
module=importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)
net=module.NET
scope=module.SCOPE
group='on' in sys.argv
os.umask(0o077)
p=base/sys.argv[1]
p.mkdir()
events=p/'trace'
events.mkdir()
backend=net.Backend(base/'weed',p/'local')
proxy=net.Proxy(backend.port,events)
members=range(11,31)
tokens={i:secrets.token_hex(32) for i in members}
ports={};busy=set()
for host in 'abc':ports[host]=net.free_port(busy)
(p/'clients.json').write_text(json.dumps(dict(tokens=tokens,scope=scope,endpoints={k:f'http://127.0.0.1:{v}/v1' for k,v in ports.items()})))
servers={};workers=[]
def launch(key):
    port=ports[key]
    cache=p/('cache'+key)
    cache.mkdir()
    cfg=module.configuration('primary',port,cache,proxy.endpoint if key=='a' else backend.endpoint,tokens[11])
    cfg['worker_instance']=str(4400+ord(key))
    cfg['credentials']=[dict(sha256=hashlib.sha256(tokens[i].encode()).hexdigest(),deployment='1',tenant='7' if i!=30 else '9',principal=str(i),provision=i==11) for i in members]
    cfg['admission'].update(queued_total=80,queued_per_tenant=48,queued_per_database=32,data_intake=40,timeout_ms=20000)
    if not group: cfg['admission'].pop('group_commit')
    path=p/('config'+key+'.json');path.write_text(json.dumps(cfg))
    with (p/(key+'.log')).open('wb') as log:
        servers[key]=sp.Popen([str(exe),str(path)],stdout=log,stderr=sp.STDOUT,env=dict(os.environ,SCAP_TEST_ACCESS=backend.access,SCAP_TEST_SECRET=backend.secret))
    for j in range(240):
        if servers[key].poll()!=None:raise RuntimeError('service failed startup, '+key)
        c=http.client.HTTPConnection('127.0.0.1',port,timeout=.2)
        try:
            c.request('GET','/healthz')
            r=c.getresponse()
            if r.status==200 and json.loads(r.read())['status']=='alive':return
        except OSError:pass
        finally:c.close()
        time.sleep(.05)
    raise RuntimeError('service startup deadline')
def stop(key):
    s=servers[key]
    if s.poll() is None:s.kill();s.wait(10)
    shutil.rmtree(p/('cache'+key),ignore_errors=False)
def spawn(action,target='a'):
    child=sp.Popen(['node',str(base/'clients.mjs'),action,str(p),target],cwd=base)
    workers.append(child)
    return child
def wait(child):
    if child.wait(48)!=0:raise RuntimeError('client error')
def call(action,target='a'):wait(spawn(action,target))
allstats=[]
orig=proxy.event
extra=0
def event(name,**fields):
    if name=='object_request' and extra>0:time.sleep(extra/1000)
    return orig(name,**fields)
proxy.event=event
try:
    backend.start()
    launch('a')
    call('setup')
    import statistics
    for idx,lag in enumerate((0,5,5,0,0,5)):
        extra=lag
        for seq,kind in enumerate(('warm','serial','batch')):
            phase=kind+'-'+str(idx)
            proxy.set_phase(phase)
            payload=sp.check_output(['node',str(base/'cost.mjs'),str(p),str(1200+idx*100+seq*20),kind],timeout=70)
            ms=json.loads(payload)
            stat=proxy.metrics()[phase]
            item=dict(index=idx,delay=lag,kind=kind,n=len(ms),median=statistics.median(ms),elapsed=round(sum(ms),1),get=stat['get_requests'],put=stat['put_requests'],head=stat['head_puts'],times=ms)
            allstats.append(item)
            print('obs',idx,lag,kind,item['median'],item['elapsed'],item['get'],item['put'],item['head'],flush=True)
    (p/'numbers.json').write_text(json.dumps(allstats))
finally:
    for w in workers:
        if w.poll() is None:w.kill();w.wait(6)
    for k in servers:
        if servers[k].poll() is None:stop(k)
    proxy.close()
    backend.stop()
```

## 7. 按 SDK 调用记录时间

<!-- extract cost.mjs -->
```js
import assert from 'node:assert/strict'
import {readFileSync,writeFileSync} from 'node:fs'
import {Client} from './scap/sdk/node/src/client.js'
const [dir,start,kind]=process.argv.slice(2)
const {endpoints,tokens,scope}=JSON.parse(readFileSync(dir+'/clients.json'))
const db=new Client({endpoint:endpoints.a,token:tokens[12],principal:'12',scope,timeoutMs:24000})
const st=(sql,parameters=[])=>({sql,parameters})
const inc=i=>[st('UPDATE count SET n=n+1 WHERE id=1 RETURNING n'),st('INSERT INTO witness(id,who,nonce) VALUES (?,?,random()) RETURNING nonce',[BigInt(i),12n])]
const run=(i,l)=>db.execute(db.prepare(l,{epoch:'1',id:String(i)}))
const ms=[]
for(let i=0;i<(kind==='batch'?1:16);i++){
 const id=Number(start)+i
 const before=performance.now()
 if(kind==='warm'){
  const x=await db.query([st('SELECT n FROM count WHERE id=1')])
  assert.equal(x.statements[0].rows.length,1)
 }else{
   const x=await run(id,kind==='serial'?inc(id):Array.from({length:16},(_,j)=>inc(id+j)).flat())
   assert.equal(x.state,'committed')
 }
 ms.push(+(performance.now()-before).toFixed(2))
}
console.log(JSON.stringify(ms))
```

## 8. 单独核对已链接的 libSQL 向量计算

<!-- extract vec.c -->
```c
#include <sqlite3.h>
#include <stdio.h>
#include <math.h>
#include <assert.h>
int main(){
  for(int d=512;d<=1536;d+=1024){
    sqlite3 *db=0;sqlite3_stmt *wr=0,*q=0; char sql[380];
    assert(sqlite3_open(":memory:",&db)==0);
    snprintf(sql,sizeof sql,"create table m(id integer primary key, topic text, emb f32_blob(%d));begin;",d);
    assert(sqlite3_exec(db,sql,0,0,0)==0);
    assert(sqlite3_prepare_v2(db,"insert into m values(?,?,?)",-1,&wr,NULL)==0);
    for(int i=1;i<=5;i++){
      if(i==5) assert(sqlite3_exec(db,"commit;begin;",0,0,0)==0);
      float v[1536]={0};
      v[0]=i==3?0:1;v[1]=i==1 || i==5?0:1;
      sqlite3_bind_int(wr,1,i);
      sqlite3_bind_text(wr,2,i==1?"other":"music",-1,SQLITE_STATIC);
      sqlite3_bind_blob(wr,3,(void*)v,d*4,SQLITE_TRANSIENT);
      assert(sqlite3_step(wr)==SQLITE_DONE);
      sqlite3_reset(wr);
    }
    assert(sqlite3_exec(db,"rollback;",0,0,0)==0);
    float v[1536]={1};
    assert(sqlite3_prepare_v2(db,"SELECT id,vector_distance_cos(emb,?) AS d FROM m WHERE topic='music' ORDER BY d,id LIMIT 2",-1,&q,NULL)==0);
    sqlite3_bind_blob(q,1,v,d*4,SQLITE_TRANSIENT);
    for(int i=1;i<=2;i++){
     int rc=sqlite3_step(q);
     if(rc!=SQLITE_ROW){printf("failed: %s\n",sqlite3_errmsg(db));return 2;}
     assert(sqlite3_column_int(q,0)==2*i);
     double r=sqlite3_column_double(q,1);
     assert(fabs(r-(1-1/sqrt(2)))<1e-5);
     printf("%d top%d id=%d cosine-distance=%.7f\n",d,i,2*i,r);
    }
    assert(sqlite3_step(q)==SQLITE_DONE);
    sqlite3_finalize(q);sqlite3_finalize(wr);sqlite3_close(db);
  }
}
```

## 9. Turso 新引擎对照

<!-- extract turso-probe.mjs -->
```js
import {connect} from '@tursodatabase/database'
import {fork} from 'node:child_process'
import {once} from 'node:events'
import {mkdtempSync} from 'node:fs'
import {tmpdir} from 'node:os'
import {join} from 'node:path'
import {strict as assert} from 'node:assert'
const file=process.argv[2]||join(mkdtempSync(join(tmpdir(),'local-turso-')),'test.db')
const connectMvcc=async()=>{
 const db=await connect(file)
 await db.exec("PRAGMA journal_mode='mvcc'")
 return db
}
const vals=async db=>(await db.prepare("select id,n from foo order by id").all()).map(row=>Number(row.n))
const err=e=>({message:e.message?.slice(0,153),code:e.code,ns:e.name})
if (process.argv[2]){
 let child,stage='open',res
 try{
  child=await connectMvcc()
  stage='begin-concurrent'
  await child.exec('BEGIN CONCURRENT')
  stage='update'
  await child.exec('UPDATE foo SET n=n+10 WHERE id=2')
  stage='commit'
  await child.exec('COMMIT')
  res={ok:true}
 } catch (e){res={stage,error:err(e)}} finally {if(child)await child.close()}
 process.send(res);process.disconnect()
} else {
 const a=await connectMvcc()
 await a.exec('CREATE TABLE foo (id INTEGER PRIMARY KEY, n INTEGER NOT NULL)')
 await a.exec('INSERT INTO foo VALUES (1,0),(2,0)')
 const b=await connectMvcc()
 await a.exec("BEGIN CONCURRENT")
 await b.exec("BEGIN CONCURRENT")
 await a.exec("UPDATE foo SET n=n+1 WHERE id=1")
 await b.exec("UPDATE foo SET n=n+1 WHERE id=2")
 console.log('two active txn views',await vals(a),await vals(b))
 await a.exec('COMMIT')
 await b.exec('COMMIT')
 console.log('nonoverlap commits',await vals(a))
 assert.deepEqual(await vals(a),[1,1])
 await a.exec("BEGIN CONCURRENT")
 await b.exec("BEGIN CONCURRENT")
 await vals(a);await vals(b)
 let step='update-second'
 await a.exec("UPDATE foo SET n=n+1 WHERE id=1")
 try{
  await b.exec("UPDATE foo SET n=n+2 WHERE id=1")
  step='commit-first'
  await a.exec('COMMIT')
  step='commit-second'
  await b.exec('COMMIT')
  console.log('same-row both succeeded')
 }catch(e){
   console.log('conflict',step,err(e))
   if(step==='update-second')await a.exec('COMMIT')
   try{await b.exec('ROLLBACK')}catch{}
 }
 console.log('after conflict',await vals(a))
 await b.close()
 const forked=fork(new URL(import.meta.url),[file],{stdio:['ignore','inherit','inherit','ipc']})
 const exited=once(forked,'exit')
 const bound=setTimeout(()=>forked.kill('SIGKILL'),12000)
 forked.on('message',m=>console.log('other process',JSON.stringify(m)))
 const code=await exited
 clearTimeout(bound)
 console.log('other process exit',code,'final',await vals(a))
 await a.close()
}
```

## 10. 本地证据汇总

<!-- extract audit.py -->
```python
from pathlib import Path
import ast,json,hashlib,re
def get(p):return json.loads(Path(p).read_text())
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def select(x,*keys):return {k:x[k] for k in keys}
b=get('bld1/build.json')
res={'source_commit':b['source_commit'],'release_sha256':b['binary']['sha256'],'libsql_archive_sha256':next(iter(b['native_archives'].values()))}
assert res['release_sha256']==sha('build1/release/scapd')
res['probe_sha256']={p:sha(p) for p in ('clients.mjs','probe.py','mesh-fixture.json','cost.mjs','cost.py','tu/turso-probe.mjs','vec.c')}
res['rust_tests']=[int(n) for n in re.findall(r'^test result: ok. (\d+) passed; 0 failed; 0 ignored',Path('rust-tests.log').read_text(),re.M)]
assert sum(res['rust_tests'])==1020
res['node_tests']={}
for k in ('node.unittest','node-codec.unittest','http.log','controller.log'):
 t=Path(k).read_text()
 assert '# fail 0' in t
 res['node_tests'][k]=int(re.search(r'# pass (\d+)',t).group(1))
g=get('gr1/result.json')
assert g['status']=='passed'
res['group_contract']=select(g['oracle'],'accepted_heads','aws','committed_independent_requests','cold_original_lookups','group_sizes','production_slo')
res['group_contract']['controls']=len(g['controls']['controls'])
assert get('restore/run.json')['status']==get('restore/independent-audit.json')['status']==get('restore/negative-controls.json')['status']=='PASS'
res['restore']={'scenarios':get('restore/result.json')['cases'],'controls':len(get('restore/negative-controls.json')['controls'])}
runs={}
for name in ('off1','on1','off2','on2','off3','on3','b1','b2','b3'):
 t=Path(name+'.log').read_text()
 assert 'test-ok '+name in t
 sample={}
 for ln in t.splitlines():
  if ln.startswith('s3 '):
   _,phase,r=ln.split(' ',2)
   v=ast.literal_eval(r)
   assert list(v['http_statuses'])==['200']
   sample[phase]=[v[k] for k in ['head_puts','get_requests','put_requests']]
  elif ln.startswith('{"allInFlight":'):
   v=json.loads(ln);assert v['allInFlight'] and int(v['commonIntervalNs'])>0
   sample[v['mode']+'_overlap_ms']=round(int(v['commonIntervalNs'])/1e6,2)
 if not name.startswith('b'):
  records=[json.loads(s) for s in t.splitlines() if s.startswith('{"') and '"event":' not in s]
  assert [r['ack'] for r in records if 'ack' in r]==[16,16]
  assert {'independentReadDuringPublication':32} in records
  assert {'coldLookups':33,'counter':33,'staleCount':0} in records
  assert {'mesh':True,'messages':2,'journal':3} in records
  assert t.count('"code":"DENIED"')==3
  assert t.count('"code":"REQUEST_CONFLICT"')==2
  assert '"code":"FENCED"' in t and '"code":"CONFLICT"' in t
  assert "'412': 1" in t
  obj=[json.loads(s) for s in t.splitlines() if s.startswith('{"') and json.loads(s).get('event')=='object_response']
  late=[s for s in obj if s.get("status")==412]
  assert len(late)==1 and late[0]['path'].endswith('/head') and late[0]['method']=='PUT' and late[0]['if_match']
  rhs=[r['code'] for r in records if 'rejected' in r]
  assert rhs.count('ENGINE')==12
  sample['old_head_put_status']=late[0]['status']
  sample['verified_originals']=33
 runs[name]=sample
res['comparison']={'order':['head_put_subset','total_get','total_put'],'runs':runs}
res['latency_samples_ms']=get('cost1/numbers.json')
res['turso']={}
for i in range(1,4):
 t=Path(f'tu/tu{i}.log').read_text()
 assert 'nonoverlap commits [ 1, 1 ]' in t and 'Write-write conflict' in t and 'Locking error' in t
 res['turso'][i]='two connection writes OK, same row conflict, second process open rejected'
Path('observation.json').write_text(json.dumps(res,indent=2)+'\n')
print('Audit OK',len(runs), 'runs',sum(res['rust_tests']), 'rust',sum(res['node_tests'].values()),'node',len(res['latency_samples_ms']))
```

## 11. 补充试验，任务并发名额

在最初的主机上从本文目录单独运行。不需要虚拟机或 SCAP，使用主机上 Mesh 的 `better-sqlite3` 和安装在新目录的同版本 Turso 新引擎。每轮使用全新合成数据。依赖下载需要公网。结果与远程存储的并发度、延迟无关。

```sh
set -eu
umask 077
mesh=$(cd ../../../mesh && pwd -P)
test "$(git -C "$mesh" rev-parse HEAD)" = 4336f2e989b30bd3e3e1d0b2685871b42ae273ce
out=$(mktemp -d /tmp/ahadb-limits.XXXXXXXX)
printf '临时目录 %s\n' "$out"
python3 - "$out" <<'PY'
from pathlib import Path
import re,sys
doc=Path('scap-lab.md').read_text()
for name in ('limits.mjs','sqlite-limits.cjs'):
    m=re.search(r'<!-- extract '+re.escape(name)+r' -->\n```\w+\n(.*?)\n```\n',doc,re.S)
    assert m,name
    (Path(sys.argv[1])/name).write_text(m.group(1)+'\n')
PY
cd "$out"
env -i HOME="$PWD" PATH="$PATH" TMPDIR="$PWD" npm_config_cache="$PWD/cache" \
  npm install --registry=https://registry.npmjs.org --no-audit --no-fund --ignore-scripts --save-exact @tursodatabase/database@0.8.4
env -i HOME="$PWD" PATH="$PATH" TMPDIR="$PWD" node limits.mjs >outcomes.jsonl
env -i HOME="$PWD" PATH="$PATH" TMPDIR="$PWD" NODE_PATH="$mesh/node_modules" node sqlite-limits.cjs >sqlite-outcomes.jsonl
wc -l outcomes.jsonl sqlite-outcomes.jsonl
shasum -a 256 limits.mjs sqlite-limits.cjs outcomes.jsonl sqlite-outcomes.jsonl
```

两个脚本都断言了当前观察，包括能触发超额的反例。换版本后若断言失败，需先核对实际隔离行为。这里的 `guard` 只演示所有竞争者先碰同一条配额记录。脚本假设候选任务已就绪，只测并发领取。完整服务应把领取失败和占用名额的回滚放在同一事务内。

<!-- extract limits.mjs -->
```js
import { strict as assert } from 'node:assert'
import { connect } from '@tursodatabase/database'
import { mkdtempSync } from 'node:fs'
import { join } from 'node:path'
const root = mkdtempSync(join(process.cwd(), 'limit-tests-'))
const query = async (db, sql) => (await db.prepare(sql).all())
const current = async db => Number((await query(db, "SELECT count(*) AS n FROM jobs WHERE lane=1 AND active=1"))[0].n)
async function open(file) {
  const db = await connect(file)
  await db.exec("PRAGMA journal_mode='mvcc'")
  return db
}
const commit = db => db.exec('COMMIT')
const begin = db => db.exec('BEGIN CONCURRENT')
async function once(test, limit, round) {
  const file = join(root, test + '-' + limit + '-' + round + '.db')
  const a = await open(file)
  await a.exec('CREATE TABLE jobs(id INTEGER PRIMARY KEY, lane INTEGER, active INTEGER)')
  await a.exec('INSERT INTO jobs VALUES (1,1,0),(2,1,0)')
  await a.exec('CREATE TABLE quota(id INTEGER PRIMARY KEY, used INTEGER)')
  await a.exec('INSERT INTO quota VALUES (1,0)')
  const b = await open(file)
  const x = 1 + round % 2
  const y = 3 - x
  const quota = db => query(db, 'UPDATE quota SET used=used+1 WHERE id=1 AND used<' + limit + ' RETURNING used')
  const claim = (db,id) => query(db,
    'UPDATE jobs SET active=1 WHERE id=' + id + ' AND active=0 AND (SELECT count(*) FROM jobs WHERE lane=1 AND active=1)<' + limit + ' RETURNING id')
  await begin(a)
  await begin(b)
  assert.equal(await current(a),0)
  assert.equal(await current(b),0)
  let outcome = ''
  if(test==='guard') {
    assert.equal((await quota(a)).length,1)
    assert.equal((await claim(a,x)).length,1)
    await assert.rejects(()=>quota(b),/Write-write conflict/i)
    try {await b.exec('ROLLBACK')} catch(e) {assert.match(String(e),/no transaction|not in a transaction/i)}
    await commit(a)
    await begin(b)
    const granted = (await quota(b)).length
    if(granted) assert.equal((await claim(b,y)).length,1)
    await commit(b)
    assert.equal(granted,limit-1)
    outcome=granted?'conflict-retry-allowed':'conflict-retry-refused'
  } else {
    assert.equal((await claim(a,x)).length,1)
    if(test==='stale') await commit(a)
    const changed=(await claim(b,y)).length
    if(test==='overlap') await commit(a)
    await commit(b)
    outcome=changed?'two-claimed':'one-claimed'
  }
  await b.close()
  await a.close()
  const c = await open(file)
  const final=await current(c)
  const used=Number((await query(c, 'SELECT used FROM quota WHERE id=1'))[0].used)
  await c.close()
  assert.equal(final,test==='guard'?limit:2)
  if(test==='guard') assert.equal(used,final)
  return {test,limit,round,outcome,final,used}
}
for(const [test,limit] of [['overlap',1],['stale',1],['guard',1],['guard',2]]) {
  for(let round=0;round<10;round++) console.log(JSON.stringify(await once(test,limit,round)))
}
```

<!-- extract sqlite-limits.cjs -->
```js
const { strict: assert } = require('node:assert')
const { fork } = require('node:child_process')
const { once } = require('node:events')
const { mkdtempSync } = require('node:fs')
const { join } = require('node:path')
const DB = require('better-sqlite3')
const count = 'SELECT count(*) FROM jobs WHERE lane=1 AND active=1'
if (process.argv[2]) {
  const [, , file, test, k, max] = process.argv
  const db = new DB(file,{timeout:5000})
  assert.equal(db.prepare(count).pluck().get(),0)
  process.once('message', () => {
    const id = test === 'same' ? 1 : Number(k)
    const guard = test === 'split' ? '' : ' AND ('+count+') < '+Number(max)
    const op = db.prepare('UPDATE jobs SET active=1 WHERE id=? AND active=0'+guard+' RETURNING id')
    const results = db.transaction(() => op.all(id)).immediate()
    db.close()
    process.send({n:results.length}, () => process.disconnect())
  })
  process.send({pid:process.pid})
} else {
  const root=mkdtempSync(join(process.cwd(),'sqlite-limit-'))
  async function run(test,limit,round) {
    const file=join(root,test+'-'+limit+'-'+round+'.db')
    const setup=new DB(file)
    assert.equal(setup.pragma('journal_mode=WAL',{simple:true}),'wal')
    setup.exec('CREATE TABLE jobs(id INTEGER PRIMARY KEY, lane INTEGER, active INTEGER); INSERT INTO jobs VALUES(1,1,0),(2,1,0)')
    setup.close()
    const kids=[1,2].map(k=>fork(__filename,[file,test,String(k),String(limit)]))
    const exits=kids.map(w=>once(w,'exit'))
    const timer=setTimeout(()=>kids.forEach(w=>w.kill('SIGKILL')),12000)
    const message=w=>Promise.race([once(w,'message').then(([v])=>v),once(w,'exit').then(()=>{throw Error('early child exit')})])
    try {
      const ready=await Promise.all(kids.map(message))
      assert.notEqual(ready[0].pid,ready[1].pid)
      const claims=kids.map(message)
      for(const w of kids)w.send('go')
      const hit=(await Promise.all(claims)).reduce((sum,r)=>sum+r.n,0)
      assert((await Promise.all(exits)).every(([n])=>n===0))
      const db=new DB(file)
      const final=db.prepare(count).pluck().get()
      db.close()
      assert.equal(hit,final)
      assert.equal(final,test==='split'?2:test==='same'?1:limit)
      return {test,limit,round,hit,final}
    }finally{clearTimeout(timer);for(const w of kids)if(w.exitCode===null)w.kill('SIGKILL')}
  }
  ;(async()=>{
    for(const [test,limit] of [['split',1],['conditional',1],['conditional',2],['same',2]])
      for(let round=0;round<10;round++) console.log(JSON.stringify(await run(test,limit,round)))
  })().catch(e=>{console.error(e);process.exitCode=1})
}
```
