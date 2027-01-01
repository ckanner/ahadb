# ahadb 用 SQLite 做 Agent 工作区，S3 和 TOS 保存数据

2026-12-31 · 备选路线，待讨论 · [原评审](README.md) · [Mesh 主库约束](mesh-decision.md) · [本地复现实验](sqlite-probes.md) · [后续对照 SCAP 主线的结论](scap-decision.md)

**我的建议是先验证真正的 SQLite 加对象存储。** 把一个可以共享、休眠、恢复和分支的工作区定义为一个数据库。如果一个团队的 5 个 Agent 要共享记忆，就让 5 个 Agent 连接同一个工作区。一个 Agent 同时处理两个需要隔离的任务，可以分别打开两个分支。库的边界由共享关系决定。

这个取舍建立在两个假设上。第一批应用愿意使用 SQLite 方言和配套客户端，同一库的写操作能拆成短事务。计算节点允许使用可丢弃的临时文件或内存，丢掉整台机器不能丢已确认的数据。若产品必须兼容既有 PG 客户端，或要求 Mesh 共享主库原样迁移，优先走[原生 PG 方案](mesh-decision.md)。如果要求活跃库也完全不能物化到本地，整库按需恢复的原型只能用作正确性对照，下一步需要按页读取。

| 要解决的问题 | 第一版选择 | 必须拿到的证据 |
|---|---|---|
| SQL 与文件 | 直接嵌入 SQLite，指定版本、编译选项和可用扩展。支持参数查询、事务批次、导出一致的 `.sqlite` 文件 | 原生工具能打开导出文件并读普通表。扩展函数和虚拟表按依赖清单另验 |
| 多 Agent 共享 | 每个活动的 `(tenant, db, branch)` 只有一个写入服务实例。不同库可分布在不同机器。一个实例托管很多库 | 同库读者使用已发布快照，竞争更新不丢失，旧实例失去写权后无法发布 |
| 网络接口 | Mesh 共址代码保留原有 SQLite 读取。远程服务先提供 TypeScript SDK、参数化执行和显式原子批次 | 一批中途报错全部回滚，断线重试不重复扣减。若选 Hrana，需以真实驱动验收 |
| 向量与关系行 | 普通表存定长 f32 BLOB，事务内一起修改，用标量函数做过滤后的精确 Top-K | 重启、分支和回滚后业务行与向量一致，维度、距离、空值、零向量和并列排序有明确规则 |
| 分支与持久性 | 单地域内的多 AZ 存储。先从明确保留的已发布版本创建可写分支 | 本地全丢后恢复最后确认的状态，父子互不覆盖，删除一个分支不影响另一个。暂缓任意时间 PITR |

## 1. SQLite 的协议具体指什么

[SQLite 是进程内库](https://sqlite.org/serverless.html)，没有一个由原生 `sqlite3` 客户端共同使用、等价于 PG Wire 的网络协议。要把「兼容 SQLite」拆成三项对外承诺。

1. **执行行为。** 用真正的 SQLite 执行 SQL，就能复用其解析器、查询优化器、B-tree、事务和索引。Rust 可以负责接入、路由、资源调度、对象存储和恢复。这条路线可以删去 [RFC-0001](../rfc-0001-architecture.md) 首版里的 PG Wire、`pg_catalog`、自研 SQL/MVCC 和 SlateDB 表存储。持久化和并发接管仍然需要工程验证。
2. **文件与驱动。** 本机的 `better-sqlite3`、Python `sqlite3` 可以打开导出的标准文件。想让 `sqlite3.connect("s3://…")` 或普通 CLI 直连在线可写库，需要额外的 [VFS](https://sqlite.org/vfs.html)、客户端或本地代理，且写权仍要受控。[SQLite 官方网络建议](https://sqlite.org/useovernet.html)和 [AWS Mountpoint 限制](https://docs.aws.amazon.com/AmazonS3/latest/userguide/mountpoint.html)说明了直接共享在线文件的风险。尤其不能让多台主机通过挂载桶来共享 WAL 锁。
3. **远程调用。** 建议先做 `execute(sql, params)` 与 `batch(statements, requestId, expectedRevision?)`，给批次明确定义全成功或全回滚，返回结果和提交版本。需要现成客户端时，再以 [Hrana 3](https://github.com/tursodatabase/libsql/blob/main/docs/HRANA_3_SPEC.md) 及 [Turso SQL over HTTP](https://github.com/tursodatabase/turso/blob/main/serverless/PROTOCOL.md) 对照 [`@libsql/client` 的实际调用](https://github.com/tursodatabase/libsql-client-ts/blob/main/packages/libsql-client/src/http.ts)。`/v3/pipeline` 能顺序执行多个请求，原子性要靠明确的事务。若允许跨请求事务，还要支持连接绑定、baton、超时回滚和接管断线。当前没有做驱动互操作测试。

远程执行用户 SQL 时，服务端先校验租户、工作区与分支权限，限制 `ATTACH`、任意文件读写、危险 PRAGMA、动态加载扩展和直接操纵事务边界。限定每条查询的时间、内存、结果集和临时文件资源。可以参考 [SQLite 防护建议](https://www.sqlite.org/security.html)及[编译期授权回调](https://www.sqlite.org/c3ref/set_authorizer.html)。业务请求去重记录与提交元数据要受服务保护。

## 2. 在 Mesh 里从哪里开始

对照相邻仓库本地 `main`，提交 `4336f2e989b30bd3e3e1d0b2685871b42ae273ce`。以下是代码里的工作方式，没有对线上部署作假设。

- 会话账本（`../mesh/mesh-scale/session/session-store.ts#L1-L31`）已经把每次会话放进一个 SQLite 文件。持久操作和业务日志在同一本地事务（`../mesh/mesh-scale/session/session-store.ts#L1090-L1138`）写入。流式草稿等临时内容不入账。运行时已经有按会话排队的提交逻辑（`../mesh/mesh-scale/agent/production-session-runtime.ts#L919-L994`），并处理上一笔失败及实例切换。
- 提交确认（`../mesh/mesh-scale/session/journal.ts#L155-L221`）调用带持有者和代次检查的 PG 日志追加（`../mesh/mesh-scale/session/fenced-writes.ts#L102-L145`）。压缩策略（`../mesh/mesh-scale/session/compaction-policy.ts#L20-L29`）默认以 512 条或 8 MiB 为触发条件，还有时间间隔限制。上传快照、发布和裁剪日志（`../mesh/mesh-scale/session/journal.ts#L258-L314`）与恢复快照后补放日志（`../mesh/mesh-scale/session/journal.ts#L368-L399`）已经分开。可用对象存储保存快照，PG 仍保存快照引用和之后的增量。
- 读取接口（`../mesh/agent-component/turn/session-port.ts#L84-L101`）和 LLM 调用账本（`../mesh/agent-component/turn/llm-invocation-ledger.ts#L129-L147`）同步使用 `prepare()`。若保留此 API，先让 SQLite 和工作区执行器共址。若改成独立远程服务，需改异步接口或把相关逻辑放到服务端。通用 SQLite 适配器（`../mesh/shared/database.ts#L60-L66`）不能代替这层改造。
- 项目交接克隆（`../mesh/mesh-scale/session/handover-chat-clone.ts#L1-L10`）需要脱敏和重新绑定业务身份。数据库快照分支适合同权限范围内的试验。跨用户交接继续执行应用层的授权、转换和重建，不可直接交付原始数据文件。
- 共享主库的启动检查（`../mesh/mesh-scale/host/resolve-host-env.ts#L8-L15`）和调度器（`../mesh/mesh-scale/durable/engine.ts#L624-L704`）依赖 PG。任务认领用 `FOR UPDATE SKIP LOCKED`，还用到事务级 advisory lock、LISTEN/NOTIFY、PG 扩展和隔离级别。先拿会话或新工作区做对照，主库维持原状。

快照实现的注释（`../mesh/mesh-scale/session/journal.ts#L9-L16`）记录过整库操作令线上 HTTP 事件循环停顿 3–25 秒的情况，现已移到独立工作线程。这个数字来自仓库记录，本次没有复测。整库上传只用来做正确性对照，常规提交走增量，压实快照留给后台。

**最有价值的业务验证**是用同一段会话轨迹对比现有 PG 日志加对象快照和仅用对象存储的工作区。现有 `SessionOp` 只覆盖定义过的业务操作。若对外开放任意 SQL，要捕获提交后的数据库页或等价的物理增量，确保 DDL、触发器、自动生成值都能还原。仅重放用户提交的 SQL 文本无法作出这个保证。

## 3. 多 Agent 同一库怎么工作

```text
Agent A ─┐
Agent B ─┼─ 有权限的请求 → 定位工作区和分支 → 单个活跃写入实例
Agent C ─┘                                   ├─ 短事务队列 + 原生 SQLite
                                             ├─ 只允许读取已发布版本
                                             └─ 不可变数据 → 条件更新分支指针 → 确认
```

普通 SQLite [允许多个读事务，单库同一时刻只有一个写事务](https://sqlite.org/lang_transaction.html)。[WAL](https://sqlite.org/wal.html) 让同机读者能持有旧快照，同时写者追加新数据。多台客户端可以通过服务共享这一个库，多个计算节点分别修改各自的本地副本会产生冲突。

例如 A 和 B 都读到任务版本 7，然后分别调用模型。提交时，服务在短事务中执行 `UPDATE task SET …, revision=revision+1 WHERE id=? AND revision=7` 并检查影响行数。第一笔把版本推进到 8，第二笔拿到冲突，重新读后再决定如何处理。排队可以消除两个事务同时持写锁的情况，无法替业务判断两个先前的决定是否仍有效。抢单场景还要把「抢到任务」的确认放在外部工具执行之前，并使用幂等业务键。

- 已知会写时可从 `BEGIN IMMEDIATE` 开始。旧读快照升级遇到 [`SQLITE_BUSY_SNAPSHOT`](https://sqlite.org/isolation.html) 要重新开始事务。模型调用、工具网络请求和等待人工确认均放在事务之外。
- 业务事务结束后，还有一次远端发布。**第一版最简单的安全做法**是在一个分支开始写到远端结果明确之前暂停发放新读事务。或者保留可读的上一发布版本。已打开的快照可按约定读完。收到提交失败或结果未知时隔离工作副本，查清分支指针后再继续。切换时还要阻止旧实例继续提供声称为最新的读。
- 写入成功返回已发布的版本号。需要读己之写的请求携带最低版本，路由到达到该版本的副本。并发排队、队列上限、超时、读快照存活时间及同库长查询对其他库的影响都要压测。

## 4. 远端哪一步完成后才能回成功

**对已经跑起来的 Mesh**，保留 PG 日志作为最近写入的持久化依据，快照降低恢复成本。在原流程旁边用合成数据验证新方案，不要求应用同时向两个系统提交。

**对要求对象存储独立恢复的 ahadb**，建议分两步。先以整库快照实现可检查的对照，第二步再将数据对象换成周期快照和提交增量。一直保留同一个可验证的发布规则。

1. 每个分支有一个小对象 `head`，内含库身份、不可回退的持有者代次、唯一提交标识、版本号和足以恢复的清单引用。新实例用旧 ETag 条件更新同一个对象取得新代次。每次内容都必须唯一，避免回到旧 ETag。租约控制流量，真正阻止旧写者的是发布时的比较。旧实例不得读入新 ETag 后用旧数据强制重试。
2. 写入本地事务，记录请求 ID、请求内容摘要、影响行数或可重放的返回值。将相应快照或已提交的增量写到唯一键，`If-None-Match: *` 防覆盖。校验数据和恢复链完整后，用 `If-Match: <先前 ETag>` 发布新的 `head`。两步之间崩溃只留下未引用对象。底层不支持原子条件写时，这个方案必须停用或改用强一致元数据服务。
3. 发布成功才可确认并向其他请求开放。比较失败则拒绝旧写者。响应丢失时读当前版本和持久化请求记录，区分已完成、待重试和冲突。相同请求 ID 绑定同一内容，去重历史要覆盖约定的重试期。不能仅查看最后一笔请求。恢复以已发布的清单为准，不能挑桶里序号最大的上传。
4. 分支从保留的已提交版本共享不可变对象，新写入生成自己的对象。分支建立要与垃圾回收协调，所有分支、读者和恢复点都不再引用的对象才可回收。创建引用可以很轻，按需还原完整工作副本仍有下载和重放成本。

这是一种候选协议。**默认 Litestream 没有实现这里完整的分支发布与接管机制。** 接入时要隔离每代写入路径，能指定恢复到已发布的精确位置，确保压缩与清理不会删除被引用历史。超时、迟到的旧写者、同时接管、分支删除与重建、回收中的恢复都要实测。

## 5. 本机实际验证了什么

使用 Mesh 账本实现（`../mesh/mesh-scale/session/session-store.ts#L1019-L1035`）、`better-sqlite3 12.11.1` 内置的 SQLite 3.53.2、Litestream 0.5.21、sqlite-vec 0.1.9、Moto 5.2.7。消息是合成数据。**没有调用 Mesh 的完整提交屏障，没有用真实 PG 做这些 SQLite 测试，没有访问云桶。** [代码、版本和复测命令](sqlite-probes.md)已从新目录提取重跑。

| 实验 | 观察结果 | 设计影响 |
|---|---|---|
| 同一文件 3 个连接 | A 持有写事务，B 零等待抢写得 `SQLITE_BUSY`。A 提交后，已有读者看 0 条，新读者看 1 条。旧读者升级写得 `SQLITE_BUSY_SNAPSHOT` | 队列负责写入，读者明确快照，旧决策做条件更新 |
| 16 个 Node 工作线程，各有独立连接 | 先让所有连接读到 0 再放行。每个都把旧值加一写回，16 次更新均报告命中但结果只有 1。加旧值条件后只有 1 次命中，其余 15 次需要重新判断。直接在 SQLite 里执行 `SET n=n+1` 得 16。独立三轮及文档复跑一致 | 写事务排队仍可能丢掉应用层的增量。可交换的操作让数据库直接算，有前置假设的操作携带版本号。这是本机连接测试 |
| 只复制在线主文件 | 主库 3 行，直接复制 `.db` 只有 2 行，仍通过 `integrity_check`。[Online Backup](https://sqlite.org/backup.html) 与 [VACUUM INTO](https://sqlite.org/lang_vacuum.html) 均得到 3 行 | 文件结构正确不代表恢复达到了目标版本 |
| 512 条消息后再写 1 条 | 压实快照 1,605,632 B。追加一条 1 KiB 重复文本后，WAL 文件增长 28,840 B，业务日志 JSON 载荷 1,106 B。删工作副本后快照只有 512 条，向 `applyRecoveredBatch` 补放内存中保存的一条操作后到 513，11 张账本表摘要一致，下一条序号为 514 | 只传旧快照会漏尾部。这里手工标记已发，未测试 PG 传输 |
| 远端拒写 | 512、513 分别 `sync -wait` 成功。拒绝上传 514，另一个本地连接已看见 514。杀掉本地写进程和复制进程，删除本地库及其元数据，模拟 S3 最新只恢复到 513。另一轮取消拒绝再同步后恢复到 514 | 同步失败后不能把 514 当成功，也不能向客户端保证它永远不会出现 |
| 还原历史 | 在上述两种结局中，用 `-txid 0000000000000001` 均还原到 512。最新版本和该旧版本均核对 11 表摘要和完整性 | Litestream 的 txid 与业务序号不同。仅验证即时还原，长期保留要另验 |
| 关系行和向量 | 在同一 DB 加合成表，按 Mesh 的 512 维（`../mesh/modules/shared/property-types/vector.ts#L12`）和 1536 维（`../mesh/modules/mesh-bgm-library/definitions.ts#L39`）各存一份。注入长度错误，消息、操作日志、业务行与两份向量均回滚。恢复后向量字节摘要相同，按范围过滤再按余弦距离和 ID 排序，两个维度的前两项都从 `[2,4]` 到 `[5,2]`，重试成功到 `[5,6]` | 检验数行上的精确查询。此次零向量距离为 NULL。未验证大规模检索、HNSW、pgvector 兼容性 |
| 两份独立工作副本 | 无条件覆盖两次都成功，A 消失，仅余 B。另一个实验用两个客户端固定交错操作，更新代次后旧写者发布及同名不可变对象覆盖均收到 412。忽略一次成功响应再提交下一笔，重试去重成功，父库为 B、A、C，分支为 B、D | 单独的 SQLite 整库快照条件写模型，与 Litestream 两组实验独立。没有验证真实并发云请求和完整故障切换 |

**同样 16 条新增消息，何时同步会显著改变请求数。** 两边都执行 16 次本地提交。以下为从文档提取后两次、每次三轮的观测值，排除初始快照。L0 是 Litestream 刚生成的增量，不含后台合并。

| 确认策略 | L0 PUT / 新增 L0 字节 | 观测窗口内全部 PUT | 清空本地后 |
|---|---|---|---|
| 每条强制同步 | 16 / 234,602 B | 第一次 17、17、17，第二次 16、17、17。更早的独立三轮有 16–18 次 | 均恢复到 528 |
| 最后一次合并同步 | 1 / 25,454 B | 六轮各 1 次 | 均恢复到 528 |

重复文本易压缩，批量确认延长第一笔等待。该对照没有加入自建 `head` 更新、冷启动、长期保留和真实网络成本。若每次发布需要一次增量 PUT 和一次指针 PUT，16 次独立发布仅这两项就要 32 次，合成一次则需 2 次。前提是业务容许整个批次一起确认。实际计费要用两云真实日志计算。

## 6. 现有方案能借用多少

| 资料 | 已经解决的部分 | ahadb 还要决定的部分 |
|---|---|---|
| [SQLite 官方 Cloud Backed SQLite](https://sqlite.org/cloudsqlite/doc/trunk/www/index.wiki) | 分块、缓存、共享，提供扩展存储接口 | 页面列出的内建后端为 Azure 和 Google。应用仍要协调跨进程写者，读者要刷新 |
| [Litestream 工作方式](https://litestream.io/how-it-works/)、[可写 VFS](https://litestream.io/guides/vfs-write-mode/)、[强制同步](https://litestream.io/reference/sync/)、[指定位置恢复](https://litestream.io/reference/restore/) | 默认异步增量备份。可写 VFS 有本地缓冲并假定单一写者。守护进程模式可强制同步并等待远端复制进度 | 可用作本地对照。要将一次业务请求和实际复制进度对应起来，并另做发布、读可见性、分支保留和接管。此次没有测 VFS |
| [Turso Cloud 持久性](https://turso.tech/what-is-turso)、[分段与 WAL](https://turso.tech/blog/how-does-the-turso-cloud-keep-your-data-durable-and-safe) | 官方介绍将主数据分成 128 kB 段，提交前将 WAL 持久化到 S3 Express | [S3 Express One Zone](https://docs.aws.amazon.com/AmazonS3/latest/userguide/storage-class-intro.html) 的故障域与多 AZ 目标不同。不可把托管服务能力直接推到开源库或 TOS。[Turso 的新引擎](https://docs.turso.tech/turso-cloud) 有并发写，属于另一种引擎，所查托管版文档标为可选 beta |
| [Cloudflare Durable Objects](https://blog.cloudflare.com/sqlite-in-durable-objects)、[Rivet 的 SQLite 分层存储](https://rivet.dev/blog/2026-07-31-how-we-built-the-first-zero-disk-s3-tiered-storage-engine-for-sqlite/) | 前者在发送外部响应前等待相关写入得到确认。后者把高频写入放在独立存储层，冷数据进入 S3 | 若对象存储直接确认导致同库排队过长，可以评估有持久性的热日志服务。这会引入额外的部署和运维成本 |
| [sqlite-vec](https://github.com/asg017/sqlite-vec)、[SQLite 官方 Vec1](https://www.sqlite.org/vec1.html) 与[使用说明](https://www.sqlite.org/vec1doc.html) | 前者提供本次使用的余弦距离函数，仍处于 1.0 前。后者支持精确模式和需要训练的 ANN | 可先把可移植的向量数据作为普通列，固定扩展或内置距离函数。以后用真实候选数量和过滤条件评估 Vec1，避免先取全局前 K 再过滤导致漏结果 |

## 7. 两个云都要过的验收

把 AWS 和火山引擎当成独立部署目标，按一个工作区归属一个地域评估。首轮建议使用专用、从未开过版本控制的桶以简化回收。要支持版本化桶需另验删除标记、历史版本和回收策略。

- **AWS** 用 S3 通用桶、[Standard 多 AZ](https://docs.aws.amazon.com/AmazonS3/latest/userguide/DataDurability.html)，核对[条件写](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html)。验证首次创建、同 ETag 竞争、过期 ETag、并发删除和超时丢响应。处理 409 与 412 时重读状态再决定是否重试。
- **火山引擎** 用 TOS 标准存储并显式启用[多 AZ](https://docs.volcengine.com/docs/torch-object-storage/multi-a-zredundancy?lang=zh)。[原生 PutObject](https://docs.volcengine.com/docs/torch-object-storage/put-object?lang=zh)列出 `if-match`、`if-none-match: *` 及 412。版本开启或暂停时 `x-tos-forbid-overwrite` 会失效，该参数不能替代基于旧 ETag 的更新。[S3 兼容入口](https://docs.volcengine.com/docs/torch-object-storage/compatibility-with-the-amazon-s-3-protocol?lang=zh)要单独验证条件头生效、地域签名及虚拟主机寻址。若复用 Mesh 自定义端点默认值（`../mesh/mesh-scale/session/snapshot-store.ts#L134-L145`），检查 `MESH_SCALE_SNAPSHOT_S3_FORCE_PATH_STYLE=0`（`../mesh/mesh-scale/session/snapshot-store.ts#L199-L214`）。本地 Moto 用了路径寻址，不能代表 TOS。
- **共同测试**要同时发起两个条件写，确认最多一方赢。再注入上传完成但未发布、发布成功丢响应、旧实例迟到、空缓存重启、滞后副本读取、合并中断、分支与回收竞争。故障后逐笔核对成功请求集合、请求去重、账本、向量和版本。条件更新语义无法验证时，禁止用该接口作为发布依据。

## 8. 何时值得继续

我会先以新的共享 Agent 工作区做试验，保留 Mesh 现有会话持久化作为基线。用同一份脱敏或合成轨迹，分别测 1、4、16 个 Agent 操作同库以及同等数量的独立库，记录写队列等待、提交 p50/p95/p99、首条正确读取、空闲卸载后恢复、每轮工具调用的请求数和费用。再按实际库体积分组，确认是否值得做按块加载。

- 若短事务排队满足业务要求，快照和增量恢复在预算内，先交付 SQLite 工作区和明确提交点分支。无需为了初版另建一个 Raft 集群。
- 若主要瓶颈是对象存储等待，先合并允许一起确认的操作。若仍超预算，保留现有 PG 日志或引入复制日志，对外相应说明数据持久化依赖。
- 若主要瓶颈是同一个热库内大量写事务竞争，或迁移要求现有 PG 语义，优先原生 PostgreSQL。若只要求 SQLite 方言，可独立对照支持并发写的兼容引擎。

这次没有修改两份 RFC、实现 ahadb 服务、迁移 Mesh 或进行真云认证。上面的建议只用于决定下一个原型方向。
