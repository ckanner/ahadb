# 实测补充　BEGIN CONCURRENT 何时取得快照

2027-01-01 UTC · [执行器方案](transactions.md) · [历史证据](evidence.md) · [设计评审](review.md)

**结论。** 不同版本的开始语句具有可观察差异。对 ahadb 的适配，必须在组内还没有任何提交时，让每个连接在实际事务中**读取目标库里一条真实的受控记录**，核对该代的预期版本并进入屏障。只记录 BEGIN 返回、常量查询或连接建立不足以证明快照已固定。这项处理不赋予写权，也不能防止快照隔离下的写偏斜。

## 1. 源码和观察

- [v0.8.4 的指令生成](https://github.com/tursodatabase/turso/blob/72eafab83fee6ad5876657c5861b1fc9e5a39ec1/core/translate/transaction.rs#L59-L86)在处理并发开始语句时发出 Transaction 指令。[该版本说明](https://github.com/tursodatabase/turso/blob/72eafab83fee6ad5876657c5861b1fc9e5a39ec1/docs/sql-reference/statements/transactions.mdx#L141-L172)描述开始时取得快照。
- [v0.9.0-pre.13 的指令生成](https://github.com/tursodatabase/turso/blob/9dac09cc8c8ae86654ae7f688867ba2b069639df/core/translate/transaction.rs#L65-L75)转为延迟物化。[主线文档的具体取样](https://github.com/tursodatabase/turso/blob/0bbea098f9bf9d1628157c1b3f816de8250fc649/docs/sql-reference/statements/transactions.mdx#L169-L197)也提醒开始和第一条语句之间可能有提交。以下以实际执行的 npm 版本为准。

macOS arm64、Node 26.15.0，`@tursodatabase/database`、common 和 Darwin 原生包在各自目录同版本安装。双连接指向同一临时文件，MVCC，显式 FULL。每个调度由 A 开启事务，按下表做可选动作，B 完成一次同库行更新并提交。先从 B 确认已写，再从 A 读两次，回滚 A 后必须读到最新值。旧值、新值均相对本轮 B 的写入。每格各 20 轮。

| A 在 B 提交前的动作 | 0.8.4 旧值 / 新值 | 0.9.0-pre.13 旧值 / 新值 |
|---|---:|---:|
| BEGIN CONCURRENT，未执行其他语句 | 20 / 0 | 0 / 20 |
| BEGIN CONCURRENT，SELECT 1 | 20 / 0 | 0 / 20 |
| BEGIN CONCURRENT，读另一张表的一条真实控制记录 | 20 / 0 | 20 / 0 |
| BEGIN CONCURRENT，读目标行 | 20 / 0 | 20 / 0 |
| BEGIN DEFERRED，未执行其他语句 | 0 / 20 | 0 / 20 |

主表为两个独立进程分版本各 100 个受控调度。初探的三种调度和复跑不重复合并统计。统计是确定的本地交错，不代表并发度、随机故障概率、分布式快照或云服务性能。

**上线检查。** 需要同库真实读、外层已批准切点与引擎实际快照三者匹配。候选采用仅服务可读的已有元数据行，绑定数据代与物理基线，结合发布闸门核验当前切点。不能只读外部元数据缓存。旧事务仍持有读版本时，不能让新代接管复用连接。任何升级都要重跑以下调度和完整约束、回滚、恢复实验。

## 2. 复现

分别在仓库外两个临时目录安装单一版本。保留 `PROJECT` 指向 ahadb 仓库根目录供第二个例子读文档。先运行下列设置，再在每个版本目录用 `node --input-type=module` 从标准输入运行两个 JavaScript 块。

```sh
export PROJECT="$PWD"
work=$(mktemp -d)
for version in 0.8.4 0.9.0-pre.13
do
  mkdir "$work/$version"
  (cd "$work/$version" && npm install --prefix "$PWD" --no-save --package-lock=false \
    --ignore-scripts --no-audit --no-fund "@tursodatabase/database@$version")
done
```

本轮实际安装包的完整性标识取自临时目录 `node_modules/.package-lock.json`。包的完整性与上游 Git 版本分别记录，未证明 npm 二进制与源码逐位可复现。

```text
database 0.8.4 sha512-jPkAsBhJg0pT4t/t/GARCQ2J+8/+I0znOpyM3BmwLIBR+u1dPYSBNetJdoQW+6sVULQsuYpEkjEU9SGQBwyz5g==
database-common 0.8.4 sha512-7GguqHmnZjnEzflnstsyT9boWOEi3huyeFusBS/xHnQ6OV1kYyA6ONamL9Xqsz9qQlNO9WaMmtxMiYvMiLoqeA==
database-darwin-arm64 0.8.4 sha512-9gD8DH/pH/ZXcwoDC95K9aPPAWIdGJk+RLTIiXLNLsi8MLJey0xQemqUKqEYuhm8VNy4+g67z9vmVb5YZCHHwA==
database 0.9.0-pre.13 sha512-c5ydmdfsI5XLEWvUANEcdIad043sXJboZqXV7d56SbzOf0uXSFj5ZcyDQH0t+Fe8cnYqi6VqHYxP20pUz7KPQg==
database-common 0.9.0-pre.13 sha512-50urRjDhCr6fBnjvRLwnuLqI5wwpNPCmRIP1afUzgxhAYEr5uqrGVxyks+7J4N80/vPMF7oIyl0sjpA/PVuaqQ==
database-darwin-arm64 0.9.0-pre.13 sha512-KCVVLaD8PTX3xcTGIjMnbjE7WGKWFxQNTdR0iP83q2w/+QXd7+nVmIdszPmTw1J/eb+5I4v9AU3W8XregQHdhQ==
```

### 快照交错

```js
import {connect} from '@tursodatabase/database'
import {strict as assert} from 'node:assert'
import {mkdtempSync, readFileSync, rmSync} from 'node:fs'
import {resolve} from 'node:path'
const pkg = JSON.parse(readFileSync('node_modules/@tursodatabase/database/package.json'))
const dir = mkdtempSync(resolve('snapshot-'))
const path = dir + '/data.db'
const open = async () => {
  const c = await connect(path)
  await c.exec("PRAGMA journal_mode='mvcc'")
  await c.exec("PRAGMA synchronous=FULL")
  assert.equal((await c.prepare("PRAGMA journal_mode").get()).journal_mode.toLowerCase(), 'mvcc')
  return c
}
const value = async c => Number((await c.prepare("SELECT v FROM t WHERE id=1").get()).v)
const a = await open()
await a.exec("CREATE TABLE t(id INTEGER PRIMARY KEY,v INTEGER NOT NULL)")
await a.exec("INSERT INTO t VALUES(1,0)")
await a.exec("CREATE TABLE control(id INTEGER PRIMARY KEY,epoch INTEGER NOT NULL)")
await a.exec("INSERT INTO control VALUES(1,7)")
const b = await open()
const table = {}
try {
  for (const mode of ['begin-only', 'literal', 'read-control', 'read-row', 'deferred']) {
    const counts = {old:0, updated:0}
    for(let i=0;i<20;i++){
      const before=await value(b)
      await a.exec(mode==='deferred'?'BEGIN DEFERRED':'BEGIN CONCURRENT')
      if(mode==='literal')assert.equal(Number((await a.prepare('SELECT 1 AS v').get()).v),1)
      if(mode==='read-control')assert.equal(Number((await a.prepare('SELECT epoch FROM control WHERE id=1').get()).epoch),7)
      if(mode==='read-row')assert.equal(await value(a),before)
      await b.exec('BEGIN CONCURRENT')
      await b.exec('UPDATE t SET v=v+1 WHERE id=1')
      await b.exec('COMMIT')
      assert.equal(await value(b),before+1)
      const saw=await value(a)
      assert.ok(saw===before || saw===before+1)
      counts[saw===before?'old':'updated']++
      assert.equal(await value(a),saw)
      await a.exec('ROLLBACK')
      assert.equal(await value(a),before+1)
    }
    table[mode]=counts
  }
  assert.equal(table['read-row'].old,20)
  assert.equal(table['read-control'].old,20)
  assert.equal(await value(a),100)
  console.log(JSON.stringify({node:process.version,version:pkg.version,table}))
} finally {
  await b.close()
  await a.close()
  rmSync(dir,{recursive:true,force:true})
}
```

### 事务样例

从[候选 API](service.md)读取第一个 JSON 事务，仅提取两条 SQL、参数与行数断言。直接调用内核，未发送 API 请求，不使用或复用示例请求 ID。先正常更新，再用旧 revision 检查断言回滚，最后用新 revision 触发第二句唯一冲突，检查第一句未残留。两个 Turso 版本各得到 `success, stale, unique`，最终版本 10，事件只有一条。另用 Python 的 SQLite 3.49.1 作相同 SQL 的本地事务参照，结果一致。

```js
import {connect} from '@tursodatabase/database'
import {strict as assert} from 'node:assert'
import {mkdtempSync, readFileSync,rmSync} from 'node:fs'
import {resolve} from 'node:path'
const body=JSON.parse(readFileSync(process.env.PROJECT+'/docs/ahadb-v1/service.md','utf-8').split('```json\n')[1].split('```')[0])
const pkg=JSON.parse(readFileSync('node_modules/@tursodatabase/database/package.json'))
const dir=mkdtempSync(resolve('example-'))
const a=await connect(dir+'/d')
const results=[]
try{
 await a.exec('PRAGMA journal_mode=mvcc')
 await a.exec('PRAGMA synchronous=FULL')
 await a.exec("CREATE TABLE notes(id INTEGER PRIMARY KEY,title TEXT,revision INTEGER)")
 await a.exec("CREATE TABLE note_events(op TEXT UNIQUE,note_id INTEGER,kind TEXT)")
 await a.exec("INSERT INTO notes VALUES(22,'初稿',9)")
 for(const revision of ['9','9','10']){
    body.statements[0].params[2].i64=revision
    await a.exec("BEGIN CONCURRENT")
    try{
      for(const s of body.statements){
        const params=s.params.map(o=>'text' in o?o.text:BigInt(o.i64))
        const rows=await a.prepare(s.sql).all(...params)
        if('expect_rows' in s&&s.expect_rows!==rows.length)throw Error("stale")
      }
      await a.exec('COMMIT')
      results.push('success')
    }catch(err){
      results.push(err.message==='stale'?'stale':(/unique/i.test(err.message)?'unique':err.message))
      try{await a.exec('ROLLBACK')}catch(roll){results.push('rollback:'+roll.message)}
    }
 }
 const check=await a.prepare("SELECT title,revision,(SELECT count(*) FROM note_events) as n FROM notes WHERE id=22").get()
 console.log(pkg.version,results,check)
 assert.deepEqual(results,['success','stale','unique'])
 assert.equal(Number(check.revision),10)
 assert.equal(Number(check.n),1)
 assert.equal(check.title,'第二版')
} finally{await a.close();rmSync(dir,{recursive:true,force:true})}
```

本页不修改 ahadb、Mesh 或 Turso 的程序源码。所用数据库在临时目录，脚本结束清理。该测试未覆盖 SDK 传输、Rust 集成、raft-rs、多 AZ 持久化和 TOS / S3。
