# Mesh 任务认领的 PostgreSQL 真值对照

[迁移场景](../../docs/ahadb-v1/mesh.md) · [十四项测试](contract.test.mjs) · [合成表](schema.sql) · [观测与锁等待](fixture.mjs) · [可选 Turso 差分](compare.mjs)

**同样的事务级咨询锁，在不同隔离级别下会产生不同结果。** 两个连接先锁住不同任务，然后按同一个并发键排队，名额为一。PG 默认的 `READ COMMITTED` 在取得锁后的下一条语句能看见胜者，本例最终一项运行。改成 `REPEATABLE READ`，排队之前已经取得的快照仍然看不到胜者，两项都能提交。[隔离级别的快照规则](https://www.postgresql.org/docs/18/transaction-iso.html)解释了这个差异。移植到快照隔离的执行器时，限额需要共同更新的保护行、唯一槽位或等价的提交校验。

这是一份合成 SQL 对照。它给 T60 的任务认领、回执和事件入口提供可执行样本。尚未运行 Mesh 应用、完整迁移表、跨工作区权限、接管或回切。它不能证明 ahadb 已能替换 PG。

**加入共享写入条件后的正对照。** 两个连接都在旧快照下完成任务、槽位、消息、事件、回执五张表的私有写入，然后更新同一个名额行。独立连接必须观察到等待胜者的事务 ID。先提交者赢得名额，落后方必须返回 40001，后续查询返回 25P02，回滚后五表均只见胜者，换一个提交顺序重测。PG 参考实现验证了这个保护条件的效果，ahadb 仍须在自己的批准路径上做到这一点。

## 版本选择

本地 Mesh 提交 `4336f2e989b30bd3e3e1d0b2685871b42ae273ce` 的 `docker-compose.ci-local.yml` 使用 pgvector 的 pg18 镜像。按 [PostgreSQL 官方发布表](https://www.postgresql.org/support/versioning/)，对照保留同主版本的 [18.7](https://www.postgresql.org/ftp/source/v18.7/)，另测 [19.0](https://www.postgresql.org/ftp/source/v19.0/)。[Linux CI](../../.github/workflows/cloud-native.yml) 从官方归档按 SHA-256 校验后[编译](https://www.postgresql.org/docs/19/install-make.html)，不修改宿主数据库。不安装 pgvector，不用于向量等价证明。

## 运行

从仓库根目录以普通用户运行。需要 PostgreSQL 18 或 19 的 `postgres`、`initdb` 和 `pg_ctl` 在同一个绝对目录。以本机安装位置设置 `PG_BIN`，Linux 示例为 `/usr/lib/postgresql/18/bin`，macOS 可用 `$(brew --prefix postgresql@18)/bin`。参考环境为 PostgreSQL 18.4、Node 24.22.1、[node-postgres](https://node-postgres.com/apis/client) 8.23.1，npm 依赖见[锁文件](package-lock.json)。

```sh
set -eu
export PG_BIN=/usr/lib/postgresql/18/bin
npm ci --prefix experiments/mesh-pg-reference --ignore-scripts --no-audit --no-fund
npm test --prefix experiments/mesh-pg-reference
```

PG 独立运行应输出 14 项通过，零失败、取消、忽略及待办。要直接与同一份 Turso 合成输入核对，需有对应的 `experiments/mesh-acceptance` 源码及其本机原生依赖。只指定可信检出的实验目录，该目录中的测试模块会被执行。

```sh
npm ci --prefix experiments/mesh-acceptance --ignore-scripts --no-audit --no-fund
MESH_ACCEPTANCE_DIR="$PWD/experiments/mesh-acceptance" npm test --prefix experiments/mesh-pg-reference
```

附加对照在两项不同提交顺序的测试内执行，TAP 中应有两条 `Turso 0.8.4 and PG agree on 3 committed prefixes across 5 tables`。未设变量时只做 PG 及固定预期值检验。显式设置却缺少夹具、版本不符或原生依赖无法加载都会失败。

[实例管理](cluster.mjs)清除测试进程继承的 PG 连接变量，在私有临时目录[初始化新库](https://www.postgresql.org/docs/18/app-initdb.html)，禁用 TCP，使用权限为 0700 的[专用 Unix socket](https://www.postgresql.org/docs/18/runtime-config-connection.html)。每个用例有独立 schema 和三个不同的后端 PID。每次连接核对数据目录、无 TCP、运行实例与指定二进制完整版本相符、fsync、同步提交和初始隔离级别。正常结束、断言失败、SIGINT 或 SIGTERM 会[停止实例](https://www.postgresql.org/docs/18/app-pg-ctl.html)并清理，仍有 postmaster 标记时拒绝删除数据目录。SIGKILL 和机器掉电无法由进程内清理处理。

实际阻塞边最多观察 3 秒。PG 锁等待上限 5 秒，语句上限 8 秒，单测上限 15 秒，整组另设 90 秒计时器。实例管理命令各限 30 秒。CI 应另设作业超时，以覆盖原生调用挂起。

## 对照来源与判据

取自本地 Mesh `4336f2e989b30bd3e3e1d0b2685871b42ae273ce`，与本机跟踪的 `dfa725188651eb7032c58c4d5f6729171741e53a` 的 `mesh-scale/durable/` 内容相同。以下行号相对该目录。运行时只使用合成数据，无需 Mesh 检出或现有服务。

| 测试数 | 业务入口 | 直接检验 |
|---|---|---|
| 3 | `engine.ts` 639–660、732–755 | 两种提交顺序均有两个未提交的独立写集。第三连接看不到脏数据。同一任务被锁时竞争方无候选，回滚后另一位 worker 能取得它。尚未到期的第三项不可选 |
| 4 | `engine.ts` 666–705、`durable-schema.ts` 181–189 | 同名 `ser:`、`con:` 互不占锁。串行键和并发键各跑一次等待后复查，绕开串行锁另由部分唯一索引拒绝。另测旧快照超额反例，以及三个到期任务依次竞争两个名额 |
| 2 | `agent-chat-admission-gate.ts` 249–263、`engine.ts` 280–303、624–637 | 关闸更新必须等先取得 FOR SHARE 的事务提交。随后仍有候选，但准入行已关闭。另测错误 owner、旧 attempt、未来 attempt、有效替换和过期租约 |
| 2 | `engine.ts` 1051–1092、2094–2144，`durable-schema.ts` 193–232 | 最后一条语句触发指定主键的 23505，随后 25P02，回滚没有残留行或通知。重复发同一事件仍有两条通知，事件正文和原始结果未被重写。两个消费方争同一 ID 只有一次成功 |
| 1 | [工作区撤权要求](../../docs/ahadb-v1/mesh.md) | 专用低权限角色先读第一页，撤销 SELECT 后同一连接沿用已准备语句请求下一页，收到 42501。仍有权限的连接可读第二页。此处使用原生 PG 权限，未测试 Mesh 应用鉴权 |

锁等待由第三连接同时核对 [pg_blocking_pids](https://www.postgresql.org/docs/18/functions-info.html) 和 [pg_locks](https://www.postgresql.org/docs/18/view-pg-locks.html) 的未授权锁类型及具体持有者。观察到阻塞后才放行。通知使用随后提交的独立标记作为边界，[NOTIFY 规则](https://www.postgresql.org/docs/18/sql-notify.html)允许跨事务重复。不能用一次静默超时判断事务没有派发事件。

## 投影边界

- 使用 [SKIP LOCKED](https://www.postgresql.org/docs/18/sql-select.html) 选择已到可见时间的普通任务。为获得稳定的合成顺序，在相同可见时间后附加任务 ID。省略所属队列、泳道、死亡归因和过期回收流程。准入开关由调用方遵守，PG 不会自动禁止绕过门闩的 SQL。
- 两边各有任务 1、2 和未来可见的任务 3。Alice 占槽 2，Bob 占槽 1。每种提交顺序分别核对空前缀、第一笔和两笔提交后的任务、槽位、消息、事件、回执五表。各表分别全扫描。PG 将已到期、未来可见和有效租约映射为 10、11、20，JSONB 里的十六进制结果与 Turso BLOB 的十六进制串比较。
- Mesh 事件 ID 取 `operation_id:seq`，本例每项首个事件的局部序号都是 0。另有预先分配的测试位置，用于对齐 Turso 全局顺序。槽位、请求标记、位置和五表同事务是本次目标场景，不能据此推断现有 Mesh 已按这个模式提交。
- PG 的后提交连接在前一笔提交后刷新快照，能看见两笔修改。Turso 的旧快照仍只看见自己的修改。跨引擎只比较第三连接看到的已提交前缀。事件投递、消费标记与真实外部副作用之间的原子性尚未验证。
