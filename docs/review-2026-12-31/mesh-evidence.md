# Mesh 兼容性对照与复核记录

2026-12-31 · [返回决策讨论](mesh-decision.md) · [原架构评审](README.md)

## 1. 取样边界

- 使用相邻仓库 `../mesh` 的本地 `main`，提交 `4336f2e989b30bd3e3e1d0b2685871b42ae273ce`。本地跟踪的 `origin/main` 为 `ed308c452a0a75007be6e59a7d260d1b2fc96b2a`，相差 5 个提交，文件差异仅在管理界面的滚动行为、测试与说明。没有拉取或切换业务分支。下文链接按两个仓库相邻放置。
- ahadb 仍处于 RFC 阶段。PG 测试在临时目录和专用本机数据库执行，未连接业务库，未读取实际业务连接配置，未访问 AWS 或火山的业务资源。引擎对照、本地 AWS 风格模拟端点和官方文档各自只能证明其覆盖的部分。
- 用 `git ls-files` 取 `agent-component`、`main-component`、`mesh-table-component`、`recommendation-component`、`integrations`、`mesh-scale`、`modules`、`services`、`shared`、`lro` 十个目录内的 JS/TS 文件（含 m/c 变体）。排除声明、测试及样例目录和文件、生成目录、验证脚本、工具、夹具、第三方代码及构建产物。Babel 成功解析 2,850 个文件，检查 177,068 个字符串和模板字面量，模板插值用占位符替代。
- 按文件去重后，28 个文件含 `ON CONFLICT`，21 个含行锁表达式，5 个含 `SKIP LOCKED`，9 个含咨询锁调用，20 个含目录相关标识。**这是筛查线索。** 拼接 SQL、interaqt 在运行时生成的 SQL 会漏计，类型声明和诊断字符串也会命中。决策使用逐处阅读、实际执行、并发交错三类证据，未用这些数量推断生产频率。

## 2. 原始测试与额外对照

本机 macOS arm64，PostgreSQL 18.4，pgvector 0.8.2，pg_trgm 1.6，PL/pgSQL，`pg_stat_statements` 1.12，Node.js 26.15.0，`pg` 8.22.0，interaqt 4.16.1，Vitest 5.1.0。业务仓库的本机 interaqt 是 4.14.0，本次在临时目录取 锁文件（`../mesh/pnpm-lock.yaml#L282-L299`）指定的 4.16.1，按锁文件里的 SHA-512（`../mesh/pnpm-lock.yaml#L4416-L4417`）校验，未变更业务依赖。其余依赖复用本机安装，未做整个依赖树的干净安装。

复制所需的已跟踪源码和测试资源，在临时目录构造独立的应用、主机和测试账号配置，限定回环地址。通过 Vitest invariants 配置（`../mesh/vitest.invariants.config.ts#L7-L36`）以 2 个 worker 执行指定文件，包含原有的全局模板安装，未执行完整的 CI 编排。使用临时专用库、独立的运行 ID 和主机配置，保留原始断言与超时。可用同版本的 Mesh 测试环境重放下表文件，必须使用可丢弃的独占数据库。套件会创建临时数据库和角色、终止测试连接、建索引、迁移和回滚。

| 原始测试文件 | 同轮通过 |
|---|---:|
| 升级、回滚、索引修复与目录指纹（`../mesh/tests/invariants/evolution/migration/mesh-scale-schema-fingerprint.test.ts`） | 72 |
| 连接归属、事务和断线（`../mesh/tests/invariants/pg-contract/durable-poolclient-passthrough.test.ts`） | 69 |
| 会话租约与接管（`../mesh/tests/invariants/pg-contract/session-lease-ownership-double-parity.test.ts`） | 12 |
| 审计保护（`../mesh/tests/invariants/pg-contract/audit-evidence-protection.pg.test.ts`）、旧版升级（`../mesh/tests/invariants/pg-contract/audit-evidence-legacy-upgrade.pg.test.ts`）、迁移（`../mesh/tests/invariants/pg-contract/audit-evidence-migration.pg.test.ts`）、迁移后校验（`../mesh/tests/invariants/pg-contract/audit-evidence-post-migration.pg.test.ts`） | 9 + 1 + 2 + 1 |
| 团队首次入账竞争（`../mesh/tests/invariants/pg-contract/team-first-funding-concurrency.pg.test.ts`）、邀请名额竞争（`../mesh/tests/invariants/pg-contract/team-invite-limits-concurrency.pg.test.ts`）、积分使用清单（`../mesh/tests/invariants/pg-contract/credit-usage-list.pg.test.ts`） | 4 + 2 + 8 |
| 网盘搜索（`../mesh/tests/invariants/pg-contract/drive-search-page.pg.test.ts`）、索引和服务查询（`../mesh/tests/invariants/pg-contract/declared-indexes-served-queries.pg.test.ts`）、BGM 检索（`../mesh/tests/invariants/pg-contract/bgm-library-native-nearest.contract.test.ts`） | 2 + 10 + 3 |
| 连接限额（`../mesh/tests/invariants/pg-contract/request-connection-quota.pg.test.ts`）、连接池生命周期（`../mesh/tests/invariants/pg-contract/pooled-business-controller-lifecycle.pg.test.ts`）、数据库模板（`../mesh/tests/invariants/pg-contract/scratch-database-schema-template.pg.test.ts`） | 8 + 1 + 1 |
| **合计 16 个原文件** | **205 / 205，57.65 秒** |

**保留的失败记录。** 初次准备时临时副本缺少本机生成的 JSON、被引用的数据文件和前端包，测试加载中止。最小配置又缺少应用节点、测试用签名材料、主库结构、测试主机路径和网盘上传策略，导致部分套件载入或运行失败。补齐这些本机夹具后，最后一个连接池用例单独通过，再重跑上表全部原文件通过。未跳过用例，未替换应用查询，未以一次重跑宣称生产可用。

**运行时抽样。** 最后一轮开始前重置专用库集群的 `pg_stat_statements`，设置 `track=all`。结束时按下表所示的查询文本模式汇总 `calls`，包含建库、模板、框架、触发器、测试辅助和业务 SQL。各项会重叠，数字只代表本轮。失败语句不保证进入统计，未在本轮命中的功能也可能由其他工作流使用。

| 匹配的行为 | 调用次数 |
|---|---:|
| 以 `BEGIN ISOLATION LEVEL READ COMMITTED` 开头 | 397 |
| 以 `BEGIN ISOLATION LEVEL SERIALIZABLE` 开头 | 4 |
| 以 `SAVEPOINT` 开头 | 213 |
| 含 `ON CONFLICT` | 1,414 |
| 含 `FOR UPDATE` 或 `FOR SHARE` | 1,035 |
| 含 `pg_advisory_*` 或 `pg_try_advisory_*` 的锁或解锁调用 | 629 |
| 以 `CREATE [UNIQUE] INDEX CONCURRENTLY` 开头 | 248 |
| 以 `GRANT` 或 `REVOKE` 开头 | 1,161 |

**额外向量验证。** 原 BGM 文件（`../mesh/tests/invariants/pg-contract/bgm-library-native-nearest.contract.test.ts#L25-L33`）为加速把 300 条测试数据降为 16 维，另在空表检查 1536 维 HNSW。临时副本只将 `FIXTURE_DIMENSIONS` 从 16 改成 1536，pgvector [0.8.2](https://github.com/pgvector/pgvector/tree/v0.8.2) 和 [1.0.0](https://github.com/pgvector/pgvector/tree/v1.0.0) 均通过 3 项。原文件在两个版本也都通过。这证明指定夹具上能取足 200 条、命中稀有风格并支持生产维数，无法证明更大数据量的延迟或召回率。额外轮次未并入 205。

## 3. 多 Agent 共享数据库的交错实验

### 3.1 原始任务认领函数

使用 esbuild 0.28.2 只打包 `claimOperation`（`../mesh/mesh-scale/durable/engine.ts#L586-L846`）、`ensureDurableSchema`（`../mesh/mesh-scale/durable/durable-schema.ts#L115-L267`）、会话租约（`../mesh/mesh-scale/session/lease.ts`）及所需依赖。原样调用函数，使用真实索引与触发器，在传入的 PG 客户端外观察 SQL 并控制 A 的提交时机。未改写 SQL 和结果。没有运行 worker 宿主、业务回调或整个生产拓扑。

复核时按以下顺序建立两个事务连接 A、B 和一个观察连接 C，用临时库或专用空 schema，避免连接池更换后端。

1. 建好 durable 和 lease 表。两个 `mesh_op` 任务的 `operation_id` 为 1、2，`status='runnable'`，`visible_at` 分别比当前时间早两分钟、一分钟。同一个业务队列，同一个 `concurrency_key`，上限 1，`serialize_key` 为空。提交字段（`../mesh/mesh-scale/durable/engine-lro-client.ts#L73-L90`）会把声明的并发限制写入任务。真实例子（`../mesh/modules/mesh-avatar/lro/libraryTransfer.ts#L139-L146`）的限制也是 1。
2. 两个连接都设置本轮的 `default_transaction_isolation`。让函数自己发 `BEGIN`。以不同的 worker ID、60 秒租期、`queue` 策略和 `baseline` 身份调用。A 执行到即将发送 `COMMIT` 时暂停。
3. B 开始。确认 A 和 B 的 `FOR UPDATE OF op SKIP LOCKED` 分别返回 1 和 2。C 用 `SELECT $1 = ANY(pg_blocking_pids($2))` 验证 B 确在等待 A。此时才放行 A 的 `COMMIT`。等待两个调用都结束，读取任务状态和返回值。没有按固定等待时间猜测锁顺序。
4. 清除**试验库**的两条任务和认领记录，更改隔离级别、上限或键后重新执行。重建独立 schema 的 10 轮均得到下表。表中“无”表示函数没有领到任务。

| 约束 | 隔离 | B 复查时的计数 | A / B 返回 | 最终运行数 |
|---|---|---:|---|---:|
| 同一并发键，上限 1 | 读已提交 | 1 | 1 / 无 | 1 |
| 同一并发键，上限 1 | 可重复读 | 0 | 1 / 2 | **2** |
| 同一并发键，上限 1 | 可串行化 | 0 | 1 / `40001` | 1 |
| 同一并发键，上限 2 | 读已提交 | 1 | 1 / 2 | 2 |
| 只设同一串行键 | 读已提交 | 不使用计数 | 1 / 无 | 1 |
| 只设同一串行键 | 可重复读 | 不使用计数 | 1 / 无，触发唯一冲突处理 | 1 |

串行键的部分唯一索引（`../mesh/mesh-scale/durable/durable-schema.ts#L181-L189`）和 `23505` 后重开事务（`../mesh/mesh-scale/durable/engine.ts#L808-L825`）解释了最后一组。并发键的普通索引无法执行“最多 N 个”的约束。另以简化候选集和原始加锁、计数 SQL 做了回滚对照，A 回滚后 B 成功认领，最终运行数 1。依据见 [PG 行锁](https://www.postgresql.org/docs/18/sql-select.html#SQL-FOR-UPDATE-SHARE)、[咨询锁](https://www.postgresql.org/docs/18/explicit-locking.html#ADVISORY-LOCKS)和[隔离级别](https://www.postgresql.org/docs/18/transaction-iso.html)。

### 3.2 会话所有权

提取 lease.ts 的表定义、条件插入、释放及续租 SQL（`../mesh/mesh-scale/session/lease.ts#L47-L186`），仅展开表名和返回列。在同一个会话 ID 上，A 插入后暂不提交，B 执行同样的条件插入。第三个连接观察到 B 等锁后，让 A 提交。读已提交下 B 返回 0 行，符合上层查询当前持有者的分支。可重复读和可串行化下 B 都返回 `40001`。A 释放后 B 以新事务取得 `fence=2`，A 使用旧凭证续租更新 0 行，B 的批量续租更新 1 行。这里用外层事务制造可控等待，未将这些返回值泛化到所有时序。

### 3.3 对象存储客户端探针

Rust `object_store=0.14.2` 开启 `aws` 特性，Tokio 1.55.1。本机回环 HTTP 模拟端点使用无效的测试身份，按请求返回指定响应。测试仅检查客户端处理，未验证云服务端的签名、持久性、原子性或一致性。

| 测试 | 本机观察 | 上游代码 |
|---|---|---|
| `PutMode::Create`，带自定义属性 `slatedbputid` | 两种寻址方式都发 `If-None-Match: *` 和参与签名的 `x-amz-meta-slatedbputid`。模拟成功响应返回成功，HEAD 回传测试属性时可读回 | [条件头](https://github.com/apache/arrow-rs-object-store/blob/v0.14.2/src/aws/mod.rs#L252-L274)、[元数据前缀](https://github.com/apache/arrow-rs-object-store/blob/v0.14.2/src/aws/client.rs#L64) |
| 分别模拟 `409 ConditionalRequestConflict` 和 `412 PreconditionFailed` | 两次分别得到 `AlreadyExists`。仅看最外层错误名无法断言对手已取得写权，也不能盲目重试 | [状态映射](https://github.com/apache/arrow-rs-object-store/blob/v0.14.2/src/client/retry.rs#L158-L178)、[SlateDB 写入身份核验](https://github.com/slatedb/slatedb/blob/v0.19.0/slatedb/src/retrying_object_store.rs#L123-L171)、[日志写与隔离标记](https://github.com/slatedb/slatedb/blob/v0.19.0/slatedb/src/wal/slatedb/store.rs#L215-L244) |
| 路径和虚拟主机寻址，各返回两页列举结果 | 默认请求路径含桶名，开启虚拟主机选项后路径只含键。`list_with_delimiter` 均发 `list-type=2` 并携带续页令牌取得两个键 | [寻址配置](https://github.com/apache/arrow-rs-object-store/blob/v0.14.2/src/aws/builder.rs#L960-L974)、[火山兼容入口要求](https://docs.volcengine.com/docs/torch-object-storage/compatibility-with-the-amazon-s-3-protocol?lang=zh) |

原型使用的 `object_store` 与开源 Neon 的 AWS SDK 需要分别验收。已核对 [Neon 自定义端点代码](https://github.com/neondatabase/neon/blob/fa504217c61bbcaf5c512d75830564541f917f8f/libs/remote_storage/src/s3_bucket.rs#L119-L127)，未编译或部署 Neon。TOS 兼容接口表列出 `ListObjects`，另有[原生 V2 文档](https://docs.volcengine.com/docs/torch-object-storage/listobjectsv-2?lang=zh)。端点对参数的处理、跨页恢复和错误码需要实测。先前 [SlateDB 探针](evidence.md#L51-L120)也说明写结果未知、旧写者和克隆时 WAL 复制需要单独处理。
