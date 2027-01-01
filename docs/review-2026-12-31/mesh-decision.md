# ahadb 第一版要兼容到哪一步

2026-12-31 · 基于 Mesh 主库的设计讨论稿 · [本次实验与复核方法](mesh-evidence.md) · [原评审](README.md)

**已确定的是 AWS 和中国区火山引擎都需要支持。** 下面把 Mesh 当作第一个需要兼容的已有应用，尚未假定它一定迁库。这个前提改变了[原评审](README.md#7-最需要讨论的三件事)里针对间歇访问小库的建议。

| 要讨论的决策 | 当前建议 | 验收界限 |
|---|---|---|
| 首个 PG 目标 | 保留 PostgreSQL 18 执行器，以 Mesh 的驱动、DDL、角色、扩展及真实并发行为定义支持清单 | 支持列出的 Mesh 工作流。当前 [RFC 的 Rust SQL 子集](../rfc-0001-architecture.md#L258-L265)可验证独立小库，无法原样承接 Mesh 主库 |
| P1b 要验哪家云 | AWS S3 Standard 通用桶和火山 TOS 标准存储多 AZ 桶都列为首验，各自在本地地域部署、独立出报告 | 每条线分别验证恢复、并发和故障。若部署的是托管 PG，另验主备切换与恢复，不能据此认定自研对象存储后端已通过 |
| 分支与持久性 | 首版开发分支从命名的、一致且保留的已提交状态创建。生产主库保留独立备份和按时间恢复能力。按所选引擎确定提交点 | SlateDB 原型可先验单地域多 AZ 的远端 WAL。原生 PG 使用 PG 的持久化协议。Neon 使用 Safekeeper 多数派 |

## 1. Mesh 用 PG 来做什么

Mesh 的业务存储和任务、会话存储共享一个逻辑主库。入口会检查两套配置的主机、端口和库名，冲突时拒绝启动。连接身份检查（`../mesh/mesh-scale/host/resolve-host-env.ts#L8-L14`）和进程启动检查（`../mesh/mesh-scale/production/process-schema-requirements.ts#L60-L85`）说明，只把任务表或会话表移到另一数据库就会改变应用架构。

| 业务行为 | 对数据库的要求 | Mesh 代码 |
|---|---|---|
| 多 Agent 在同一库抢任务 | 不同会话能并发，争抢同一名额时能跳过锁定行、按业务键加锁、在拿锁后读到最新提交，再决定是否更新 | 任务认领（`../mesh/mesh-scale/durable/engine.ts#L624-L704`）、业务并发上限（`../mesh/modules/mesh-studio-order/lro/studioOrderMaterialSettle.ts#L28-L36`） |
| 会话接管、过期续租 | 条件 UPSERT、数据库时间、`RETURNING`、批量 `unnest`。接管后用递增的 `fence` 拒绝旧持有者续租 | 会话租约（`../mesh/mesh-scale/session/lease.ts#L88-L176`） |
| 团队、身份、路由 | interaqt 和 Node.js `pg` 共用 PG 的事务约定。团队操作指定读已提交，消费 MFA 恢复码、部分路由取值指定可串行化。还需要保存点、连接绑定、SQLSTATE 和提交结果未知的处理 | 团队（`../mesh/modules/mesh-team/open-team.ts#L59`）、MFA（`../mesh/modules/identity-access/mfa-recovery.ts#L28`）、路由（`../mesh/modules/mesh-agent/model-routing/capture-request-routing.ts#L106`）、事务适配（`../mesh/shared/dbclients/PostgreSQL.ts#L765-L846`） |
| 发布、迁移、审计 | 活库差异分析、目录反查、在线索引、PL/pgSQL 触发器、表和列授权、函数与序列权限。按版本检查对象定义，漂移会影响启动 | 迁移打包（`../mesh/scripts/ci/pr-migration-package.ts#L8-L14`）、目录查询（`../mesh/mesh-scale/schema/schema-fingerprint-runtime.ts#L248-L339`）、准入触发器（`../mesh/mesh-scale/durable/agent-chat-admission-gate.ts#L206-L234`）、审计策略（`../mesh/shared/audit-evidence/install.ts#L13-L59`） |
| 实时通知、异步投递 | `LISTEN`、`pg_notify`、会话级咨询锁、断线重订阅与补查。需要保留后端连接身份 | 项目监听（`../mesh/modules/mesh-project-live-sync/listener.ts#L1-L13`）、通知（`../mesh/modules/mesh-project-live-sync/publish.ts#L167-L176`）、会话锁（`../mesh/mesh-scale/session/advisory-lock.ts#L66-L82`） |
| 网盘模糊搜索和 BGM 检索 | `pg_trgm` 的 GIN 索引、`vector(1536)`、余弦距离、事务内 `SET LOCAL`、HNSW 在线建索引。稀有风格先按 JSON 筛选再精确排序 | 网盘索引（`../mesh/modules/mesh-drive/entity-indexes.ts#L22-L46`）、维数（`../mesh/modules/mesh-bgm-library/definitions.ts#L39`）、两条检索路径（`../mesh/modules/mesh-bgm-library/search.ts#L139-L188`）、索引脚本（`../mesh/scripts/bgm-library/embedding-index.ts#L22-L42`） |

### 两个任务竞争一个名额时的反例

同一库里有两条可以运行的任务 A、B，共享一个 `concurrency_key`，并发上限为 1。两个 worker 各锁到一条不同的任务。A 拿到该业务键的事务级咨询锁，更新自己的行，在提交前暂停。B 已经选完候选行，阻塞在同一把锁上。等 A 提交后，B 再统计还有多少任务在跑。

在 PostgreSQL 18.4 上调用原始 `ensureDurableSchema` 和 `claimOperation`，用第三个连接确认 B 确实在等 A。每种时序重复 10 次，结果一致。

| 会话隔离级别 | B 拿到锁后看到的运行数 | 最终结果 |
|---|---:|---|
| `READ COMMITTED` | 1 | B 放弃认领，1 条运行 |
| `REPEATABLE READ` | 0 | B 也提交，**2 条运行，超过上限** |
| `SERIALIZABLE` | 0 | B 收到 `40001`，1 条运行。调用者要处理事务失败 |

[PostgreSQL 的隔离文档](https://www.postgresql.org/docs/18/transaction-iso.html)解释了这种差异。读已提交下，拿到锁后执行的新语句能看到 A 的提交。固定快照仍停留在原来的候选扫描时刻。两笔写落在不同的行上，单纯的写写冲突检测无法保护跨行的数量上限。把上限改成 2，读已提交允许两条都运行。换用有部分唯一索引的 `serialize_key`（`../mesh/mesh-scale/durable/durable-schema.ts#L181-L189`），固定快照下也只运行一条。两种约束需要分别验证。

**同库并发是必须支持的能力。** 多个 Agent 可以从多个进程建立会话，独立事务可以同时工作。即使一个库只有一个写节点，它也需要正确处理上述竞争。实验说明把 PG 默认隔离静默换为 SI 会改变业务结果。没有发现现用默认配置存在这个超额问题，也没有据此推断尚未实现的 ahadb 已有此缺陷。

## 2. 第一版该选哪条路

**把兼容目标定为“指定版本的 Mesh 能按原语义运行”。** 第一个基准组合建议 PostgreSQL 18、`pg` 8.22.0、interaqt 4.16.1、`vector` 0.8.2、`pg_trgm` 1.6 和 PL/pgSQL。Mesh CI（`../mesh/.github/workflows/tests.yml#L214-L220`）以 PG 18 为基准。[AWS RDS 的 PG 18.4 列](https://docs.aws.amazon.com/AmazonRDS/latest/PostgreSQLReleaseNotes/postgresql-extensions.html)与[火山 RDS 的 PG 18 列](https://docs.volcengine.com/docs/rds-for-pg/list-of-supported-plugins?lang=zh)有上述扩展交集。小版本和地域需按实际可用组合锁定。仓库火山 Terraform 模块的默认值（`../mesh/deploy-tool/terraform/modules/cloud/volcengine/rds-postgresql/variables.tf#L47-L51`）仍为 PG 14，不能拿它推断线上版本。选型前也要核验真实实例的扩展版本和应用账号授权，尤其是启动前只读检查（`../mesh/mesh-scale/production/main-db-extensions.ts#L1-L27`）。

| 优先解决的用户问题 | 选择 | 代价与验证 |
|---|---|---|
| Mesh 现有主库可迁移，业务代码和迁移行为保留 | **推荐原生 PG 执行器**。先跑两云 PG 的基线，再做统一建库、隔离、连接、恢复、分支管理 | 可以用托管 PG 快速验证业务。持久卷和主备能力由对应平台提供，无法据此承诺任意计算节点直接从自有桶开库 |
| 要兼顾 PG 语义、存算分离和低成本分支 | 评估 Neon 式 PG 计算层、WAL 服务、Pageserver 和对象存储 | 需额外部署和运维，核对 PG 版本、扩展、权限、专用会话、TOS 和恢复。计算可丢弃，存储服务仍有持久状态 |
| 首批用户是独立、可休眠的 Agent 工作区，能为支持清单写新 SQL | 保留 SlateDB 原型，独立命名库、同库多会话、原子关系与向量写入、过滤后精确 Top-K | 把 Node `pg` 提到首批，再留 `psql`、Psycopg、pgvector 作为互操作测试。公开 SI 语义，拒绝无法兑现的隔离级别与扩展。业务主库继续留在 PG |

**优先只投入一条产品路线。** 若按 Mesh 优先，先验证第一行。PG 执行器可以限定支持的 PG 版本、扩展和工具，没必要承诺所有第三方 C 扩展。若零盘和对象存储是硬约束，就把第二行的技术验证提前。它会改变 [RFC-0001 第 1 节](../rfc-0001-architecture.md#L12-L24)和 [RFC-0002 的事务接口](../rfc-0002-module-interfaces.md#L187-L203)，需要重新定义存储接口与运维责任。

**把 P1a 从“能连上”改成“能运行选定工作流”。** 先在候选端用有独立迁移权限和应用权限的账号依次执行建库、安装与升级、启动检查、业务并发和故障恢复。保留相同的驱动、事务隔离、断线语义和断言。首批复用[本地已通过的 16 个原始测试文件](mesh-evidence.md#L18-L30)，增加上面的竞争时序、通知断线补查和带业务行、索引、向量的同事务提交及回滚。再按环境分别核验完整发布链、数据迁移、故障切换和回退。测试框架创建库或终止连接所需的管理权限应与业务授权分开。

还有三个容易被忽略的产品差异。

- **Neon 托管服务和自建开源组件有各自的约束。** 托管服务[限制超级用户权限](https://neon.com/docs/reference/compatibility)。[事务池](https://neon.com/docs/connect/connection-pooling)不能保留 `LISTEN` 和会话级咨询锁需要的会话状态。首轮先走直连，迁移、长期监听和会话锁保持独占连接，再对普通事务逐项验证是否可走连接池。
- **Mesh 主库可能一直有流量。** LRO 循环（`../mesh/mesh-scale/production/lro-app.ts#L461-L491`）默认参数为 80 ms 轮询、5 秒租约，另有通知与定时补查（`../mesh/mesh-scale/durable/outbox-wakeup.ts#L78-L114`）。这两个配置值不能换算成实际 QPS 或可保证的写延迟。评估缩容应同时测空闲后台流量、活跃库数、唤醒后第一个正确结果和每个任务的总成本。
- **BGM 适合作为检索对照。** 现有查询（`../mesh/modules/mesh-bgm-library/search.ts#L139-L188`）会取 200 条候选，区分 HNSW 和先过滤再精确排序。自研路线可以拿脱敏或合成数据重放同样的查询结果。若要原样跑脚本，还要能实际建索引、检查有效性并保留会话参数。不要把这个切片的成功外推为整个应用已可拆库。

## 3. AWS 和火山引擎一起首验

将两家云视为**两个独立部署目标**。一个数据库落在选定的一个地域里，每个库有明确的写入权威。跨云复制、同一主库跨国双写和跨地域故障零丢失均未被要求。若选择自建对象存储引擎，P1b 两个后端都必须出具同级别结果。工程上可先拿 S3 校准，再在同一阶段跑 TOS。

| 事项 | AWS | 火山引擎 |
|---|---|---|
| 起步配置 | S3 通用桶，Standard，单 Region 内至少 3 个 AZ。[持久性](https://docs.aws.amazon.com/AmazonS3/latest/userguide/DataDurability.html) | 独立普通桶，标准存储，显式选择多 AZ。国内可选北京、上海、广州，以计算所在地域为准。[多 AZ 文档](https://docs.volcengine.com/docs/torch-object-storage/multi-a-zredundancy?lang=zh) |
| 条件创建 | `If-None-Match: *`，同名对象触发 `412`。和并发删除相撞可能出现 `409`，分片完成失败时重试方式也不同。[条件写](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html) | [PutObject](https://docs.volcengine.com/docs/torch-object-storage/put-object?lang=zh) 和[完成分片](https://docs.volcengine.com/docs/torch-object-storage/complete-multi-part-upload?lang=zh)均列出 `If-None-Match: *` 和 `412`，优先用此路径。S3 兼容入口要单独验证 |
| 一致性 | [S3 读写及列举一致性](https://docs.aws.amazon.com/AmazonS3/latest/userguide/Welcome.html#ConsistencyModel) | [TOS 基本概念](https://docs.volcengine.com/docs/torch-object-storage/common-concepts?lang=zh)说明同一对象强一致。对 WAL 恢复所需的跨请求可见性、[多页列举](https://docs.volcengine.com/docs/torch-object-storage/listobjectsv-2?lang=zh)和并发变更另做验收 |

**自建 Neon 接 TOS 有一个具体适配点。** [火山 S3 兼容文档](https://docs.volcengine.com/docs/torch-object-storage/compatibility-with-the-amazon-s-3-protocol?lang=zh)要求地域专属 S3 域名、V4 签名和虚拟主机寻址，例如 `https://<bucket>.tos-s3-cn-beijing.volces.com/<key>`。该文档也说明兼容接口可能忽略部分参数。本次核对的 [Neon 提交 fa504217](https://github.com/neondatabase/neon/blob/fa504217c61bbcaf5c512d75830564541f917f8f/libs/remote_storage/src/s3_bucket.rs#L119-L127)在配置自定义端点时强制 `force_path_style(true)`。需要让这条代码路径支持虚拟主机寻址，再验证各读写组件。仅针对这个版本的直连路径下结论。

SlateDB 采用的 [object_store 0.14.2](https://github.com/apache/arrow-rs-object-store/blob/v0.14.2/src/aws/builder.rs#L960-L974)默认也是路径寻址，但可显式切换。提供自定义端点且打开虚拟主机方式时，端点要含桶名。首验还要确认实际签名、委托凭证刷新和自定义对象元数据能往返。

**版本控制要按接口区分。** TOS 的 `x-tos-forbid-overwrite: true` 在版本控制为 `Enabled` 或 `Suspended` 时失效，不能将该限制直接套到标准条件头上。建议首轮统一用专用的、从未开启过版本控制的桶，简化删除标记和回收测试。在 TOS 上用 [GetBucketVersioning](https://docs.volcengine.com/docs/torch-object-storage/get-bucket-versioning?lang=zh)核对空状态，[暂停不能恢复至从未开启](https://docs.volcengine.com/docs/torch-object-storage/using-versioning?lang=zh)。若使用专有头，这一检查及防配置漂移是硬条件。标准条件头下，可另验启用版本控制、当前删除标记、旧版本保留和清理策略。现有业务桶保持原状。

**两云对象后端至少跑以下故障场景。** 这些是待执行的真实环境验收项。

1. 多客户端用不同内容同时创建同一 WAL 或清单键，恰有一个胜者，失败方不能覆盖成功方。故意关闭条件头作反向对照，测试必须能查出覆盖。零字节隔离标记也要测。
2. 服务端成功、客户端丢回包，再遇 `409/412`。区分本次写、竞争者写和无法确定，检查 HEAD 元数据、对象内容、授权失败和无效重试。无法判断时中止服务并核实，禁止无条件覆盖。
3. 超过 1,000 个对象翻页，覆盖前缀、续页、范围读、复制和并发清理。用新客户端重建日志，验证没有漏掉已确认的连续日志。若用分片，另验完成、重复完成和未完成分片回收。
4. 提交前、已持久未回包、回包后分别强杀，清空计算缓存后重开。并发接管时，旧节点不得确认新写或继续承诺强一致读。校验已确认事务全部可见、明确中止的均不可见、结果未知的只能整笔有或整笔无，行、索引与向量同步。
5. 对数据库前缀禁用会自行过期或把热数据归档的生命周期规则。验证分支引用、父库删除、GC、独立备份与恢复。分云记录提交 p50/p95/p99、失败率、接管耗时和单位任务请求成本。

## 4. 分支、备份和提交各自要保证什么

### 先用开发分支解决已有的问题

Mesh 先安装模板再复制测试库（`../mesh/tests/invariants/support/isolated-test-database.ts#L54-L65`），使用 `CREATE DATABASE … TEMPLATE … STRATEGY WAL_LOG`。这可以作为首个分支场景。以同一份完整业务模型为起点，创建多个可写隔离库，分别跑迁移和并发测试，核对父子和兄弟分支互不污染，再测销毁与空间回收。[PG 的模板复制](https://www.postgresql.org/docs/18/sql-createdatabase.html)有源库活动连接限制，适合固定的测试模板。

建议首版公开 `branch(source, checkpoint_id)` 的语义。创建点必须覆盖完整提交，绑定源库身份、世代、模式和事务位置。先验证空闲模板，再验证在途事务不会被复制一半。分支使用独立写权限，默认禁止生产 worker、回调、发信和扣费，隔离对象前缀和外部凭证。否则即使数据库分支互相隔离，克隆出来的待办任务也可能触发真实副作用。

- SlateDB 通过检查点保留共享 SST，可能还要复制尾部 WAL。[此前本地样本](evidence.md#L106-L120)分别观察到 11 次及 0 次复制。保留点和活跃后代必须共同约束 GC。测创建返回、第一次正确读取、第一次成功写入和增量存储，先不承诺常数时间。
- 原生 PG 的 [`CHECKPOINT`](https://www.postgresql.org/docs/18/sql-checkpoint.html)推动脏页落盘。要得到可独立打开的副本，还需要模板、存储快照、基准备份与所需 WAL，或具备版本历史的存储层。[Neon 分支](https://neon.com/docs/introduction/branching)可在保留窗口内基于历史状态分支。

### 生产恢复单独验收

Mesh 的组织会话发布设计（`../mesh/docs/enterprise-org/design/part-c-sessions-rollout.md#L171`）把按时间点恢复纳入迁移回退路径。一份上线检查表（`../mesh/docs/issue-3285/issue-3285.md#L413`）要求有可用备份或时间点恢复，并把可用性与保留期（`../mesh/docs/issue-3285/issue-3285.md#L575`）列为待确认项。仓库没有证明线上已经开启特定保留天数。

建议首版开发分支接受指定检查点。若要接管 Mesh 生产主库，保留独立备份和有明确保留窗口的 PITR，演练误删、错误迁移、恢复到新库、权限校验、外部任务去重、切流和回切。单地域冗余无法单独解决误删或整地域灾难。恢复窗口、可容忍数据损失量（RPO）、恢复时间（RTO）由业务确认，不能从对象持久性数字推算。[PG 连续归档](https://www.postgresql.org/docs/18/continuous-archiving.html) · [AWS RDS 时间点恢复](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/USER_PIT.html) · [火山 RDS 恢复](https://docs.volcengine.com/docs/rds-for-pg/recovery-from-a-backup-set?lang=zh)

### 什么时候可以回 COMMIT 成功

| 架构 | 客户端成功点 | 首版建议 |
|---|---|---|
| 原生 PG | 默认同步提交依赖 WAL 持久化。跨 AZ 保障取决于主备同步策略、确认级别和故障切换条件 | 若要承载生产主库，选对应地域具备同步冗余的方案，实测断主与恢复。[PG WAL 参数](https://www.postgresql.org/docs/18/runtime-config-wal.html#GUC-SYNCHRONOUS-COMMIT)、[AWS 多 AZ 主备](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/Concepts.MultiAZSingleStandby.html) |
| Neon 类架构 | [Safekeeper 多数派确认 WAL](https://neon.com/docs/introduction/architecture-overview)后即可成功，长期数据再进入对象存储 | 接受持久 WAL 服务的成本与故障域，核验复制分布、接管和远端备份。没有必要叠加另一套自研 Raft |
| SlateDB 小库 | 写者有权提交，可恢复的日志前缀已覆盖该事务，`await_durable()` 成功，并向其他会话开放一致的持久视图 | **同意首验先用同地域多 AZ 对象存储，不先建独立 Raft 集群**。确认后能在丢失计算节点和缓存时完整恢复。丢回包按未知处理，靠业务请求 ID 查询和去重 |

SlateDB 的一次普通 PUT 或本地 `commit()` 返回都不能独立证明整笔事务可恢复。还需把所有写操作放在同一原子批次，验证日志顺序、元数据、旧写者隔离、恢复路径及其他会话的可见性。[原验证及可见性反例](README.md#L53-L64)给出了本地证据。两家云分别测尾延迟对心跳、任务认领、入账和故障接管的影响，才有依据决定要不要追加同步日志服务。

## 5. 这轮讨论需要拍板的取舍

1. **优先顺序。** 我建议以 Mesh 的业务、迁移和并发行为作为第一条兼容验收线。若首发必须直接使用自有的 S3 和 TOS 作为数据库存储，同期验证 Neon 式架构的 TOS 适配和 WAL 成本。若最重要的是大量独立、间歇访问的小库，保留自研子集的前提是明确一个能独立部署、允许改 SQL 的首个业务。
2. **运营边界。** 我建议首版允许开发分支从已提交点创建，允许单地域独立部署。生产迁移前再依据实际写延迟预算、可接受停写时长、备份保留与恢复演练作放行决定。两个云目标已经明确，不用再从中二选一。

本轮没有更改任何 RFC、Mesh 源文件、线上库或云配置。原生 PG 的本地对照通过不代表 Neon、ahadb 或两家云已取得相同结果。
