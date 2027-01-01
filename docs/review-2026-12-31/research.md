# ahadb 技术调研与方案取舍

2026-12-31 · [返回评审](README.md) · [本地实验](evidence.md) · [复现指南](probes.md)

版本依据为发布页、注册表与对应版本源码。厂商资料用于确认公开的产品行为，论文用于提出值得验证的机制。厂商基准与论文性能数字都没有当作 ahadb 性能。本文没有连接用户云账户、创建桶或产生云端基准结果。

## 1. 最接近的路线

需要同时验证两个假设。第一，大量小库平时几乎不访问，按需使用比持续运行数据库实例划算。第二，客户愿意为关系数据与向量的一致性、可丢弃分支和现有驱动接入，接受一个明确限定的 SQL 子集。这两项有一项不成立，自研内核的收益就要重算。

| 对照 | 已有方案解决什么 | ahadb 要证明什么 |
|---|---|---|
| [Neon 架构](https://neon.com/docs/introduction/architecture-overview)与[分支](https://neon.com/docs/introduction/branching) | 计算层运行 Postgres，Safekeeper 多数派确认 WAL，长期历史放对象存储。分支建立在可追溯的历史上。 | 用多少 PG 兼容性换来多少活跃库密度。直接等对象 PUT 的提交延迟需要独立测量。真实 PG + pgvector 是首要业务对照组。 |
| [Turso](https://turso.tech/what-is-turso) 与[每 Agent 一库](https://turso.tech/blog/a-database-per-agent-how-turso-and-neon-give-different-answers) | SQLite 兼容路径，强调大量独立小库、低空闲成本和按需运行。后者是厂商自述。 | 数据库代表一个长期工作区，或一个短暂任务，决定生命周期、连接预算和清理策略。一个 Agent 拥有多个任务不一定需要多个长期写者。 |
| [DB9 架构](https://db9.ai/docs/overview/)、[SQL](https://db9.ai/docs/sql/)与[分支](https://db9.ai/docs/guides/branching-workflows/) | 直接覆盖 PG 协议、TiKV 上的 SQL、向量和 Agent 分支。 | 这些功能组合本身已有供给。差异化要用相同任务的部署复杂度、空闲成本、首查延迟与数据可迁移性证明。 |
| [Aurora DSQL](https://docs.aws.amazon.com/aurora-dsql/latest/userguide/working-with.html) | 采用 PG 的解析、规划、优化和类型等组件，仍需单列受支持的 SQL 行为。 | 只复用解析器的 ahadb 更需要面向驱动的兼容清单。维持单库单写，不引入跨库分布式事务。 |
| [RockLake](https://trickle-labs.github.io/rocklake/architecture/overview/) 与 [BucketDB](https://docs.rs/crate/bucketdb/0.1.0) | 前者针对 DuckLake 目录查询将 PG 协议请求翻译到 SlateDB，后者提供对象存储上的事务 SQL 和库/HTTP 入口。 | 小而完整的客户端流程可以先验证架构。它们各自的定位和成熟度并不等于通用 PostgreSQL 兼容证明。 |
| [turbopuffer](https://turbopuffer.com/docs/architecture)、[LanceDB](https://docs.lancedb.com/oss/v0-42-0/indexing/incremental-indexing)、[S3 Vectors](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-vectors.html) | 提供对象存储检索、异步索引与增量、或独立向量服务。 | 用一笔 SQL 事务实现行和向量的一致更新，比较写后可读、带过滤召回、权限和恢复成本。独立向量 API 需要额外的跨系统一致性设计。 |

**决策试验**　用同一批脱敏工作负载跑「真实 PG + pgvector」「ahadb 单库 + 原生 WAL」「若只需检索，关系库 + 专用索引」。固定地区、客户端位置、向量精度、数据集、并发、冷暖比例、查询正确性和耐久性。比较每 1,000 次完整任务总费用、每万空闲库月成本、首个可读结果、提交 p99、恢复时间、错误率及需要修改的客户端代码。包括新建、连接池初始化、写入、读回、分支、删除和 GC，别只比较一条热查询。

如果主要客户必须支持原样 `pg_dump`、生产 ORM 迁移和第三方扩展，优先真实 PG。若绝大多数请求是大规模 ANN，优先比较专用引擎。若工作负载以短时状态、事务记忆、隔离沙盒为主，ahadb 路线值得投入。

## 2. 依赖与客户端基线

| 组件 | 本次核查 | 对 RFC 的影响 |
|---|---|---|
| PostgreSQL | [官方版本表](https://www.postgresql.org/support/versioning/)列出 19.0 和 18.7。PG 18 仍在维护。 | 保留 18 作为方言基线。解析器内嵌版本、运行对照库版本、客户端版本和协议版本要分别记录。主版本升级应重跑差异集。 |
| SlateDB | [v0.19.0，12 月 30 日](https://github.com/slatedb/slatedb/releases/tag/v0.19.0)，crate 源提交 `53c649b24ee07ab9c5ef80aca482cc7909222285`。 | 引入可对接外部 epoch 的能力，更新了读者水位、交接和 WAL。按版本锁定源码，不能直接复制旧教程。 |
| object_store | [0.14.3 的 Cargo.toml](https://docs.rs/crate/object_store/0.14.3/source/Cargo.toml) 声明 Rust 1.95。SlateDB 0.19.0 要求 `^0.14.2`。 | 项目现有 rustc 1.93.1 下，本次以 `=0.14.2` 跑通。升级工具链后评估新补丁，或明确锁版本和 Cargo.lock。检查 `cargo tree -d`，避免两套不互通的 Trait。 |
| pg_query | [18.1.0](https://docs.rs/crate/pg_query/18.1.0) 的[入口](https://github.com/pganalyze/pg_query.rs/blob/20f3a182dc74ef0406752548bc6fb79fbfb591b1/src/query.rs#L22-L40)需要 parser options。 | 语法可解析并不代表能执行。`vector(1536)`、`<=>` 和 `ivfflat` 都通过，错误维度的字面量也能通过。记录 C 编译器和 libclang 环境，别承诺固定首次编译耗时。 |
| pgwire | [0.45.0 变更](https://github.com/sunng87/pgwire/blob/c675aeb37b1ae3e210fb899071b70f863f9ca050/CHANGELOG.md) 与[处理器](https://github.com/sunng87/pgwire/blob/c675aeb37b1ae3e210fb899071b70f863f9ca050/src/api/query.rs)已提供协议基础设施。 | 可复用 Portal、分批取数与格式处理。事务块、参数含义、SQLSTATE、对象生命周期和取消后的清理仍需应用实现。[默认特性依赖检查](evidence.md)通过，未构建 ahadb 协议服务。 |
| pgvector | [1.0.0 于 12 月 8 日发布](https://github.com/pgvector/pgvector/blob/v1.0.0/CHANGELOG.md)，HNSW 默认开启迭代扫描，IVFFlat 默认 probes 取列表数平方根，并新增索引异步 I/O。 | 若比较性能，写清精确扫描或 ANN、过滤、索引参数和版本。首版只声明 vector 类型、三种距离和指定查询形态。 |
| Python | [pgvector-python 0.5.1](https://github.com/pgvector/pgvector-python/blob/v0.5.1/CHANGELOG.md)、Psycopg 3.3.11。 | 向量参数用 `Vector` 或已注册的 ndarray，读回验证类型、字节、距离及排序。普通列表保留为负对照。 |
| SIMD | [SimSIMD 6.5.16](https://docs.rs/crate/simsimd/6.5.16) 已在 Apple M4 运行。[NumKong](https://github.com/ashvardanian/NumKong) 可作另一个内核候选。 | 用固定测试向量选择内核，尤其是零向量、极小数、累加溢出、近似并列和非对齐数据。为 x86 与 ARM 各跑同一套数值对照，首版无需绑定更多内核。 |

**兼容性分层**　第一层只声明指定客户端能握手和执行目标 SQL。第二层加注册、自定义类型 OID、参数推断、重复 prepare、二进制读写和异常恢复。第三层把每个工具的一段真实旅程作为独立测试。PG 的 [3.0/3.2 协商](https://www.postgresql.org/docs/18/protocol-overview.html) 与 [Simple/Extended 消息流](https://www.postgresql.org/docs/18/protocol-flow.html) 是基线。

| 客户端 | 建议固定的最短旅程 | 额外依赖或易漏项 |
|---|---|---|
| psql | 连接、普通查询、事务出错后回滚，再分别验 `\dt`、`\d` | 用 `psql -X -E` 保存实际目录查询。按工具版本记录，避免伪报高版本后触发未实现的目录分支。 |
| Psycopg + pgvector | 注册、写入、预编译复用、文本与二进制结果、回滚、断连重连 | [TypeInfo 查询的真实调用方](https://github.com/pgvector/pgvector-python/blob/v0.5.1/pgvector/psycopg/register.py)，可选类型缺失也要返回正确行集。 |
| [LangChain PGVectorStore](https://github.com/langchain-ai/langchain-postgres/blob/main/langchain_postgres/v2/engine.py) | 初始化表、带元数据写入、过滤检索、按 ID 删除 | 自带初始化路径会创建扩展，涉及 SQLAlchemy、异步连接和列定义。预建表模式单列。 |
| [LlamaIndex PGVectorStore](https://github.com/run-llama/llama_index/blob/main/llama-index-integrations/vector_stores/llama-index-vector-stores-postgres/llama_index/vector_stores/postgres/base.py) | 自动建表和预配两条路径，写入节点、metadata 过滤、删除、重启 | 扩展、schema、JSON/JSONB、索引、驱动和模型配置都会改变 SQL。 |
| [OpenAI Agents SDK](https://openai.github.io/openai-agents-python/beta/sessions/sqlalchemy_session/) | 选 SQLAlchemySession 后端，建会话、追加、截取、重启、清理 | 这是独立的会话存储集成，向量查询成功无法覆盖该旅程。 |
| pgx、tokio-postgres、Prisma、Drizzle、DBeaver | 逐个固定版本、连接参数、探测、迁移或 introspection、参数查询和错误恢复 | 尚无互操作证据。未经指定版本实跑的项目都标「待验证」。 |

自研 SQL 的边界应以语义为单位。能解析但不支持的 AST、事务选项、DDL 和查询形态明确拒绝，不能忽略子句继续执行。若要提前试 [DataFusion 的 TableProvider](https://datafusion.apache.org/library-user-guide/custom-table-providers.html)，从只读快照上验证类型映射、过滤是否完全下推、剩余谓词、投影与 LIMIT 的顺序。首版保留单一写执行路径。

## 3. SlateDB 的实际契约

### 3.1 需要在封装层落实的行为

- [事务与序号](https://github.com/slatedb/slatedb/blob/v0.19.0/slatedb/src/db_transaction.rs)及[状态等待](https://github.com/slatedb/slatedb/blob/v0.19.0/slatedb/src/db_status.rs#L306-L344)明确区分内存处理完成和远端持久化。等待句柄本身不替代刷盘调度。关闭自动刷新时需显式 flush 或可靠后台策略。`SerializableSnapshot` 有读写冲突检测，但不能仅凭名字宣告完整 PG SERIALIZABLE。
- [默认配置](https://github.com/slatedb/slatedb/blob/v0.19.0/slatedb/src/config.rs#L1112-L1138)中 WAL 周期为 100 ms，Manifest 轮询为 1 s，L0 目标 64 MiB，内置压实与 GC 默认开启。10 ms 是 RFC 假设。配置重试次数、端到端超时与取消预算，防止服务请求在后端重试时无限悬挂。
- [缓存构造](https://github.com/slatedb/slatedb/blob/v0.19.0/slatedb/src/db/builder.rs#L293-L320)在共享缓存时需要独立 `db_cache_id`。启用对应缓存实现时，[块和元数据默认上限](https://github.com/slatedb/slatedb/blob/v0.19.0/slatedb/src/db_cache/mod.rs#L43-L47)各为 512 MiB 与 128 MiB。这是容量上限，不能当启动常驻内存。应共享总预算、按租户配额计费，隔离库、分支、数据世代，避免复用路径造成旧缓存命中。
- [发布说明](https://github.com/slatedb/slatedb/releases/tag/v0.19.0)明确提及前三个 minor 版本的读取窗口。长期休眠租户和旧分支可能跨过该窗口。上线前应有格式清册、升级前巡检与压实、旧检查点/克隆恢复演练、新旧版本读写与回退矩阵。应用自己的行格式也要独立版本化。

### 3.2 接管和只读副本

接管时区分三个问题。谁有权开库，谁能使写入持久化，谁还能对外提供强读。[EpochClaim](https://github.com/slatedb/slatedb/blob/v0.19.0/slatedb/src/config.rs#L486-L510) 支持默认自增、期望当前值和严格更大的外部 token。[原生 WAL 初始化](https://github.com/slatedb/slatedb/blob/v0.19.0/slatedb/src/wal/slatedb/writer_init.rs#L78-L162)还需竞争 WAL 文件号，写入 fence 标记并重放。在旧写者抢先写入的情况下要刷新 Manifest、尝试后继位置。对象存储只判断某个键的前提条件，不能自动读取别的对象里的 epoch。

建议的接管顺序为获取授权令牌 → 条件开库 → 完成存储隔离及重放 → 校验恢复水位 → 发布可服务路由。外部 token 过期或打开失败后要能重新取得更高 token。应测旧写者暂停恢复、两个新节点竞选、已领到 epoch 却启动失败、路由陈旧和跨进程重试。旧连接被切断时不承诺会话状态迁移。

[DbReader 三种模式](https://github.com/slatedb/slatedb/blob/v0.19.0/slatedb/src/db_reader.rs#L48-L74)的权限和 GC 行为不同。`ManagedCheckpoint` 会写检查点。`Checkpoint(id)` 固定视图。`FollowLatest` 无保护，旧文件被清理会读失败。[打开说明](https://github.com/slatedb/slatedb/blob/v0.19.0/slatedb/src/db_reader.rs#L1020-L1043)还指出打开时的 WAL 重放有竞争窗口。需要最新写时先 refresh、检查水位，再在同一数据世代上取快照。显式读写事务和需读自己的写入的会话默认留在主库。

### 3.3 分支、恢复与后台工作

[克隆说明](https://slatedb.io/docs/design/clones/)给出共享 SST、复制尾部 WAL 和保留父库检查点的条件。文档中仍可见旧的 `Admin::create_clone` 写法。本次按 [0.19.0 Admin 源码](https://github.com/slatedb/slatedb/blob/v0.19.0/slatedb/src/admin.rs#L829-L868)实跑了以下路径。

```rust
let admin = AdminBuilder::new(target_path, store).build();
let source = CloneSourceSpec::with_checkpoint(source_path, cp.id);
admin.create_clone_builder_from_source(source).build().await?;
```

- [CheckpointScope](https://github.com/slatedb/slatedb/blob/v0.19.0/slatedb/src/config.rs#L670-L705) 的 `Durable` 以持久数据为界，`All` 会刷 WAL 并尽量刷 MemTable，背压下不能假设尾部已清空。要以确切的业务提交点分支，先建立短写屏障并核对序号。避免把请求到达与检查点完成之间的并发事务误纳入。
- [原生 clone_wal](https://github.com/slatedb/slatedb/blob/v0.19.0/slatedb/src/wal/slatedb/admin.rs#L128-L155)按区间逐个复制。分支耗时受 Manifest 大小、祖先数量、WAL 文件数、条件写、请求延迟和重放量影响。分别记录「创建返回」「第一次读」「第一次写」和「父库可回收」四个时点。
- 建议先做控制面分支操作。若提供 `CREATE DATABASE … TEMPLATE …`，明确事务块限制、源库活动连接、权限与超时的行为。标准 [PG CREATE DATABASE](https://www.postgresql.org/docs/18/sql-createdatabase.html) 要求在事务块外执行，对模板库连接也有限制。若允许在活跃源库上分支，应明确列为 ahadb 的行为差异。
- 删除流程覆盖创建中断、同一请求重试、父库先删、祖孙克隆、TTL 到期、GC 并发和撤权。先停服与解除路由，再安全释放引用，跨分支共享文件时不能直接递归删父前缀。
- [PG 的 PITR](https://www.postgresql.org/docs/18/continuous-archiving.html)明确依赖可恢复基线与后续历史。ahadb 应先承诺按保留的检查点恢复。任意时间点恢复另建时间到提交序号的映射、历史保留/缺口检测、重放截止语义和恢复演练。发生错误写入后的恢复宜先建新库再切换。
- [分布式压实设计](https://slatedb.io/rfcs/0025-distributed-compaction/)由协调器调度，工作节点执行任务。[独立 GC](https://slatedb.io/docs/tutorials/standalone-garbage-collector/)单独管理。外置压实后要监测 L0 积压、写阻塞、最长积压时间、过期检查点、删除失败和每活跃库成本。

## 4. 对象存储支持矩阵

对每个「厂商 × 区域 × 桶类型与版本配置 × API × SDK 版本」单独认证。建议用四种状态区分资料支持、适配器已实现、故障测试通过和生产支持。本次只有 InMemory 和 LocalFS 做过部分本地验证。以下云端均为资料核查。

| 后端 | 本次确认的条件 | 建议处理 |
|---|---|---|
| InMemory / LocalFS | 内存随进程消失。LocalFS 需要保留根目录。进程强杀不等于电源中断或云端故障。 | InMemory 用于交错和故障注入。LocalFS 的持久根与缓存目录必须分开，拒绝路径相同或互相包含的危险配置。 |
| AWS S3 通用桶 | [条件写](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html)针对当前键，已有对象通常返回 412，并发删除可能返回 409。版本桶的当前删除标记也影响判定。[读取一致性](https://docs.aws.amazon.com/AmazonS3/latest/userguide/)按实际 API 验。 | 首个真实云后端。禁用绕开条件写或破坏存活数据的生命周期规则。409 区分普通 PUT 和分段完成的恢复流程，412 区分同一请求丢响应和其他写者。 |
| S3 Express One Zone | [AWS 说明](https://docs.aws.amazon.com/solutions/writing-high-transaction-workloads-on-amazon-s3-express-one-zone/)为单可用区服务。 | WAL 是唯一未刷入 SST 的已确认数据时，单区故障域会直接影响承诺。目录桶另验条件写、LIST、鉴权和复制。不能直接继承标准桶认证。 |
| Cloudflare R2 | [条件操作](https://developers.cloudflare.com/r2/api/s3/conditional-operations/)已说明同键并发和删除竞争。[一致性文档](https://developers.cloudflare.com/r2/reference/consistency/)区分直接访问与缓存路径。 | 使用官方对象 API，测保留元数据、分页与并发、超时和回放，单独记录端点与版本。 |
| MinIO | [社区仓库](https://github.com/minio/minio)标注于 2026-04-25 归档。 | 可以保留已验证的固定镜像作为本地夹具，固定摘要并记录来源。社区版和其他发行方式分开评估。其通过不能证明 AWS S3 或 R2 通过。 |
| Google Cloud Storage | [创建前提条件](https://docs.cloud.google.com/storage/docs/request-preconditions)支持 generation match 0，按 live object 判断。 | 用原生适配路径，认证删除、非当前版本和并发创建的组合。 |
| Azure Blob | [条件标头](https://learn.microsoft.com/en-us/rest/api/storageservices/specifying-conditional-headers-for-blob-service-operations)有按操作划分的支持范围。 | 分别测整对象、块上传最终提交和复制。 |
| 阿里云 OSS | [PutObject](https://www.alibabacloud.com/help/en/oss/developer-reference/putobject) 的 `x-oss-forbid-overwrite` 在版本控制启用或暂停时失效。[分片完成](https://www.alibabacloud.com/help/en/oss/developer-reference/completemultipartupload)也需核验。 | 不合格桶拒绝启动。确认在请求签名之前注入正确标头、响应映射和元数据回读。只在 Rust trait 外套一层并不能证明已透传。 |
| 腾讯云 COS | [PUT Object](https://cloud.tencent.com/document/product/436/7749)有 `x-cos-forbid-overwrite: true`，开版本控制时失效。示例冲突是 HTTP 409。 | 先分桶验证原生条件与具体错误码，不预设必须引入 etcd。 |
| 无可靠条件创建的旧后端 | 外部协调器可以序列化元数据决策，但原生 WAL 还依赖同一物理键的排他创建。 | 默认拒绝。只托管 Manifest 指针不足以保护 WAL、旧写者、复制和 GC，需另证端到端协议。 |

**同一组认证用例**

1. 同键并发创建，只有一个内容胜出。检查新建后 GET、HEAD、前缀 LIST 与分页完整性。覆盖删除标记、复制目的已存在、最终分段提交和超时后重试。
2. 代理层让 PUT 已落地却丢失响应，校验重试使用的请求元数据能否由 HEAD 回读。[SlateDB 重试代码](https://github.com/slatedb/slatedb/blob/v0.19.0/slatedb/src/retrying_object_store.rs#L385-L452)会尝试识别原请求。丢失元数据可能改变错误类别，不能把所有 409 或 412 一律当成租约失效。
3. Range GET 截断、乱序、短读、错误缓存、凭据轮换、429/5xx、权限不足。必要时限流和有界退避，不允许以空数据继续。
4. 两个实际实例竞争同一前缀，旧节点恢复、丢确认、后台 GC、分支中断、读者落后和重开组合。以持久化回执与独立事务历史为准，记录错误可否重试。
5. 租户 A 不能读取、复制、分支、缓存命中或删除租户 B 的对象。路径由受信任的目录生成。父子共享 SST 时要能撤销用户权限，同时保留服务内部必要的读取权。

## 5. 向量检索路线

### 首先算清楚读了多少数据

`50,000 × 1,536 × 4 = 307,200,000 B`，约 293 MiB。以原始向量算，若持续有效读取为 1 GiB/s，仅传输约 286 ms。假设全部在 5 ms 内读完，需要 61.44 GB/s。实际还有行头、过滤、解码、LSM 多版本和结果返回，压缩或高命中缓存会改变实际读取量。256 个 1536 维 f32 质心需要 1,572,864 B，即 1.5 MiB。A 223 的「几百 KB」只可能对应更小维度或不同编码。

本次[本地计数](evidence.md#4-向量与对象读取)说明，有没有预读和索引元数据缓存都能改变执行成本。保序前缀只保证逻辑相邻，L0 重叠、多个 sorted run、跨 SST 和跨块都可能让一次逻辑扫描产生多次请求。单独的 `nprobe` 不能预测物理 GET 数。

建议先保留内联向量，与另两种布局做同数据对照。

| 布局 | 优点 | 需要实测的代价 |
|---|---|---|
| 行内向量 | 单键更新，读一行直接得到向量 | 只取 id/tag 可能仍读取大值。更新小字段时会重写大行。 |
| 同事务的向量列族式前缀 | 逻辑上拆为 `row/pk` 与 `vector/column/pk`，仍在同一 KV 事务 | 读完整行多一次访问，稀疏回表需按键排序和合并。行、向量更新与删除要有一致性校验。 |
| 分块向量 + 小增量 | 可以连续读取，利于缓存、压缩与批处理 | 需要快照边界、更新覆盖、删除标记、块重建与版本回收。规模尚小时优先避免。 |

**可执行的选择方法**　以 1k、10k、50k、200k 行，384/1536 维，0.1%、1%、10%、100% 通过率，k=10/100 为初始点。覆盖热内存、仅索引元数据热、完全冷、并发写入、压实与唤醒。对每个点比较「顺序扫加谓词」「标量索引加有序批量回表」「后续 ANN 加重检」。以相同候选真值验证结果。记录每查询 GET、字节、并发、CPU、RSS、p50/p95/p99 和每千次成本。用测得的交叉点触发切换，放弃固定 5 万行分水岭。

### ANN 如何保留事务边界

1. 从一致快照 `s0` 构建新代，登记构建中状态。提交后的变更要有不中断的增量来源，按提交顺序回放到 `s1`，核对缺口后原子发布新代与水位。
2. 读快照 `r` 只用对该视图可见的代。合并可见索引候选、尚未覆盖的增量和当前事务写缓冲，排除已删除及旧版本，重检过滤，必要时取原向量重排。对旧快照保留旧代或回退精确检索。
3. 过滤后不足 k 时继续取候选，达到预算后按公开模式降级，精确模式必须回到精确算法或明确失败。长期追踪 filtered recall@k、少返回比例、索引滞后、写放大和查询成本。
4. 分布漂移需要重训或局部重平衡。`[0x31][table][index][generation][cluster][pk]` 可避免两代混读。索引压缩、量化造成的近似误差和权限/删除泄漏按不同门槛处理，后者必须为零。

**资料与启发**

- [SPFresh，SOSP 2023](https://www.microsoft.com/en-us/research/publication/spfresh-incremental-in-place-update-for-billion-scale-vector-search/)给出分区增量重平衡方法。移到不可变 SST 时需另算写放大和代次切换。
- [turbopuffer 的 WAL 与异步索引](https://turbopuffer.com/docs/architecture)和 [LanceDB 增量索引](https://docs.lancedb.com/oss/v0-42-0/indexing/incremental-indexing)说明为什么要把索引覆盖水位、未索引增量和查询可见性写清楚。
- [RemoteANN，2026 年 10 月预印本](https://arxiv.org/abs/2610.25172)讨论 IVF、RaBitQ 与簇内外重排。[WaRP，2026 年 10 月预印本](https://arxiv.org/abs/2610.29689)把区间合并、请求预算和可用并发一起优化。适合指导下一轮对象存储实验，尚不能当作 ahadb 上的收益。
- 图索引要区分常驻内存导航、SSD 与直接访问远端。可比较内存路由加连续叶块、IVF-Flat、IVF-PQ 和本地缓存图。不要写死所有 HNSW 查询都有固定次数的串行网络跳转。

## 6. WAL、租户密度与账单

A 127 的 100,000 PUT/s 适用于 1,000 个活跃库每个 10 ms 窗口都有数据且每窗刷一次的理想情景。原生实现会[跳过空缓冲](https://github.com/slatedb/slatedb/blob/v0.19.0/slatedb/src/wal/slatedb/writer.rs#L420-L438)。同时存在大小触发、手动 flush、重试、打开时的 fence 和其他后台写入，该数值也不是整个系统的硬上界。

为便于替换假设，取每库写事务到达为独立泊松过程、每个非空固定窗口一个 WAL PUT、每库平均每秒 λ 次，窗口 Δ 秒，活跃库数 N。设定 30 天持续同一负载。此处的 `$0.005 / 千次` 是 [AWS 示例价格](https://aws.amazon.com/blogs/database/automate-postgresql-audit-log-extraction-and-analysis-with-amazon-s3/)，实际报价用[目标区域价目](https://aws.amazon.com/s3/pricing/)重算。

```text
每秒 WAL PUT ≈ N × (1 − exp(−λΔ)) / Δ
月 PUT 费 ≈ 每秒 WAL PUT × 2,592,000 × 单次 PUT 价
若各租户不同，按租户逐个相加，按实际工作时段积分。
```

| 每库每秒写事务 | 1,000 库、10 ms 窗口的 PUT/s | 30 天仅 WAL PUT 费用，美元 |
|---:|---:|---:|
| 0 | 0 | 0 |
| 0.1 | 99.95 | 1,295 |
| 1 | 995.02 | 12,895 |
| 10 | 9,516.26 | 123,331 |
| 100 | 63,212.06 | 819,228 |
| 每窗非空 | 100,000 | 1,296,000 |

这张表没有计入存储、压实、GC、LIST、GET、计算、出口或副本。活跃库总数、写入占空比和并发形状必须来自客户。举例说，1000 库每库 0.1 次/s 若**全部**可在同一聚合器同一窗口合并，理想下约 63.21 次/s，节省约 1.58 倍。每库 10 次/s 同样假设下约 100 次/s，节省约 95 倍。拆成多个节点和故障域、需额外寻址和索引时还要打折。故 50–100 倍只能写成待验证场景。

对低频任务还要算 **库开着但不写** 的成本。本次空闲 3.25 秒仍观察到 LIST 与 GET 类调用。拿 [AWS S3 Standard 的 LIST 示例价](https://aws.amazon.com/blogs/storage/run-spark-31-faster-and-optimize-compute-costs-with-amazon-s3-express-one-zone-on-amazon-emr/)做敏感性分析，若每个常驻库恰好每秒产生一次计费 LIST，1,000 库 30 天就是 12,960 美元。这是条件估算，不能直接把内存计数外推为账单。按业务同时优化卸载阈值与唤醒成本，记录峰值活跃库而非注册库总数。

### 可比较的演进路径

1. **独立库原生 WAL**。按租户分级提交、合并短写、共享缓存和线程预算、及时卸载。严格提交需要等到远端成功。周期刷盘的平均额外等待只在均匀相位等条件下近似 Δ/2，还要加上传与排队。
2. **分组共享物理库**。用租户前缀实现多个逻辑库共用 WAL，可参考 [SlateDB 分段压实](https://slatedb.io/docs/design/segmented-compaction/)。故障、租约、配额、克隆与回收单位随之改变，分段压实本身不提供租户授权或独立恢复。
3. **独立库 + 共享日志服务**。保留独立分支与库级接管。`with_wal_object_store` 只更换对象后端。[0.19 构造器](https://github.com/slatedb/slatedb/blob/v0.19.0/slatedb/src/db/builder.rs#L271-L291)与[可插拔 WAL 设计](https://slatedb.io/rfcs/0030-pluggable-wal/)可用于定制，但仍须定义每库 epoch、WAL 序号、全局批次与偏移映射、幂等恢复、ACK 条件、按库读取/克隆、最慢租户对 GC 的影响、限流和密钥生命周期。不能让每个租户再写一个同步索引对象抵消节省。
4. **跨可用区复制日志**。若一开始就要求跨可用区可靠的极低提交延迟，先做独立的 quorum 写入基准，并重写唯一事实来源。[OSDI 2026 的 LogDrive](https://www.usenix.org/conference/osdi26/presentation/vickers)提供持久化与排序分离的研究参照。三节点这个数字本身无法保证小于 5 ms。

**投入次序建议**　先交付独立库正确性与计量，再看主要成本是持续轮询、WAL、扫描还是保留历史。只在有代表性轨迹和端到端收益证据后引入共享日志服务，且先做同前缀双主、丢响应、跨租户回放与删除隔离验证。
