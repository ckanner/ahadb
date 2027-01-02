# Mesh 单工作区双向迁移演练

这组测试只生成合成数据。它在一次性私有 PostgreSQL、真实 Turso MVCC 文件和另一份 SQLite 消费账本之间核对六个切点。[业务来源和验收边界](../../docs/ahadb-v1/mesh-rehearsal.md)列出对应的 Mesh 代码和未验证路径。这里没有生产迁移程序、连接串入口或对外派发器。

## 运行

使用非 root 账户、Node 24.22.1 或 26.15.0 以及带 `postgres`、`initdb`、`pg_ctl` 的 PostgreSQL 18 或 19。仓库根目录执行下列命令，`PG_BIN` 指向安装目录中的绝对路径。

```sh
export PG_BIN=/absolute/path/to/postgresql/bin
npm ci --prefix experiments/mesh-migration --ignore-scripts --no-audit --no-fund
npm test --prefix experiments/mesh-migration
```

- 已有完整 npm 缓存时可给 `npm ci` 增加 `--offline`。本包的 [配置](.npmrc)将两个相邻夹具复制到自己的 `node_modules`，相邻包代码改变后需重新安装。[锁文件](package-lock.json)固定 `pg` 8.23.1 和 `@tursodatabase/database` 0.8.4。不要省略平台可选依赖。
- 复用 [PG 启动器](../mesh-pg-reference/cluster.mjs)。它生成私有临时目录，清除 PG 环境配置，只开放目录内的 Unix 套接字，核对数据目录、版本、同步提交和隔离级别，退出时停实例再删目录。测试未配置真实 PG、Mesh 或对象存储地址。两个 `SIGKILL` 只针对本实验新建的 Turso 复制子进程。
- 测试按顺序启动，单项超时 30 秒，PG 夹具总计 90 秒。任一版本、锁等待、冲突类别、关闭或清理检查失败都需要查明原因。没有可用 PG 或 Turso 原生绑定时直接失败。

## 判读

进程退出码必须为 0，TAP 必须恰有 5 项通过，失败、取消、跳过和待办均为 0。还要有一条下面的标记。标记只描述第一项主时序，其余四项必须独立通过。

```text
MESH_REHEARSAL full=1 forward=2,3 reverse=4,5 returned=6 kills=2 effects=2
```

| 测试 | 失败时优先检查 |
|---|---|
| 固定快照、争抢、双崩溃、写入后回切 | [业务时序](schedule.mjs)、[进程断点](crash.mjs)、[独立消费端](sink.mjs) |
| 新端首笔写之前回切 | [门状态、晚到复制与提升的共同写入点](frames.mjs) |
| 篡改全量或增量 | [十张合成表及类型编解码](fixture.mjs)、[切点和进度](frames.mjs) |
| 两库同时损坏 | [独立逐行、逐前缀业务真值](oracle.mjs)，切点 3 的 181 个字段值逐个投毒 |
| 迁移后约束 | [真实 SQL 正反例](migration.test.mjs)，检查串行键、操作步骤、事件序号、发布游标和外发去重键 |

本实验测到的行为限于这些固定事务和本地内核。共享多数派提交、ahadb 服务、真实 Mesh 客户端、生产密钥、全量迁移、故障域和回切时限都需单独验收。
