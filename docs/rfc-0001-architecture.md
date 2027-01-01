# RFC-0001: ahadb 总体架构设计

- **状态**　历史草稿。原 PG / SlateDB 架构已由 [ahadb 技术方案](ahadb-v1/README.md)重新评估。保留原行号供核对。
- **版本**: v0.1
- **目标语言与工具链**: Rust（已验证本地环境 `rustc 1.93.1` / `cargo 1.93.1`）
- **关联文档**: [RFC-0002 核心模块接口与 Trait 契约](./rfc-0002-module-interfaces.md)

---

## 1. 背景与定位

**ahadb** 是一个面向 **AI 应用与多租户场景** 的云原生、零盘（Zero-Disk）、高可用分布式 **PostgreSQL 协议数据库**。

核心设计哲学融合了当下三条最前沿架构路线的优势：
1. **PostgreSQL 生态友好（类 Neon）**：对外提供 PostgreSQL Wire Protocol v3，原生兼容 `psql`、主流驱动（`psycopg`/`pgx`/`tokio-postgres`）、ORM 与 AI 框架（LangChain/LlamaIndex）；支持 O(1) 零拷贝分支（Branching）与时间旅行恢复（PITR）。
2. **零盘多租户无状态化（类 Turso Cloud + SlateDB）**：计算节点无持久化本地盘，对象存储（S3 兼容协议）是唯一的持久化事实来源；采用 **Database-per-Tenant / per-Agent** 模型，单集群低成本托管海量独立库，空闲库自动卸载（Scale-to-Zero），故障秒级无盘切换。
3. **原生向量与关系事务一体化（类 `pgvector` + 对象存储向量演进）**：内置 `vector(N)` 类型与 `<->`/`<=>`/`<#>` 算子，**关系行、二级索引、向量数据写入同一套 MVCC KV 引擎，天然共享同一个 ACID 事务**，彻底消除外部向量库的双写不一致问题。

### 1.1 明确的非目标（Non-Goals）

为了避免陷入 3~5 年难以收敛的工程黑洞，以下能力明确**不属于 ahadb V1–V3 的目标**：
- **不做单库跨机水平分片的分布式事务**（即不对标 TiDB X / Aurora DSQL 的单表百亿行跨节点 2PC/OCC 多写）。ahadb 的水平扩展粒度是 **租户库（Database）级别** + **单库多只读副本（Read Replicas）**。
- **不支持加载原生 PostgreSQL C 语言扩展**（如 PostGIS C `.so` 插件）。所有扩展能力（如 `pgvector`）在 Rust 内核中原生实现。
- **不做重度 OLAP 数仓引擎**：OLTP 事务与向量检索由自研执行器处理；复杂分析场景在后期通过可选集成 Apache DataFusion 补齐，而非从零重写分析优化器。

---

## 2. 系统总体分层架构

```text
           psql / psycopg / pgx / Prisma / LangChain / LlamaIndex
                                 │  PostgreSQL Wire Protocol v3 (TCP/TLS)
                                 ▼
┌─────────────────────────────────────────────────────────────────────────┐
│  Layer 1: Router / Proxy (无状态接入与路由层, Phase 2+)                   │
│   • 解析连接串 database 名称 (tenant / branch 标识)                       │
│   • 租户亲和路由 (同库请求优先落同节点，保障缓存命中率)                    │
│   • 休眠库自动唤醒 (Scale-to-Zero → 毫秒级拉取 Manifest 挂载)              │
└───────────────────────────────┬─────────────────────────────────────────┘
                                │
        ┌───────────────────────┴───────────────────────┐
        ▼                                               ▼
┌───────────────────────────────────────┐ ┌───────────────────────────────┐
│  Layer 2: Compute Node (Active Writer)│ │  Read Replica Nodes (×N)      │
│  ┌─────────────────────────────────┐  │ │  • 基于 SlateDB DbReader       │
│  │ ahadb-wire                      │  │ │  • 跟踪最新 Manifest /         │
│  │  pgwire (Simple + Extended)     │  │ │    Checkpoint 提供只读快照     │
│  │  pg_catalog 虚拟视图             │  │ │  • 本地 RAM/NVMe 缓存加速      │
│  ├─────────────────────────────────┤  │ └───────────────┬───────────────┘
│  │ ahadb-sql                       │  │                 │
│  │  pg_query.rs (PG 18 官方解析器)  │  │                 │
│  │  Planner / MVCC Txn / Executor  │  │                 │
│  ├─────────────────────────────────┤  │                 │
│  │ ahadb-vector                    │  │                 │
│  │  vector(N) / simsimd SIMD 算子  │  │                 │
│  │  FlatScan → IVF-Flat / IVF-PQ   │  │                 │
│  ├─────────────────────────────────┤  │                 │
│  │ ahadb-storage (SlateDB 封装层)   │  │                 │
│  │  Db / DbTransaction (SI 隔离)   │  │                 │
│  │  MemTable + L1 RAM / L2 NVMe    │  │                 │
│  └──────────────┬──────────────────┘  │                 │
└─────────────────┼─────────────────────┘                 │
                  │ ① WAL 写入 (可插拔)                    │ ② Cache Miss
                  ▼                                       │    Range GET
┌───────────────────────────────────────┐                 │
│  Layer 3: Pluggable WAL & Fencing     │                 │
│   • Phase 1: SlateDB 原生 S3 WAL      │                 │
│   • Phase 2: 跨租户共享 WAL Batcher    │                 │
│   • Phase 4(可选): 轻量 3 节点 Raft WAL│                 │
│   • Fencing: 对象存储 PutIfNotExists   │                 │
│     或可选轻量协调器 (etcd)            │                 │
└─────────────────┬─────────────────────┘                 │
                  │ ③ 不可变 SST & Manifest 持久化         │
                  ▼                                       ▼
┌─────────────────────────────────────────────────────────────────────────┐
│  Layer 4: Unified Object Storage (object_store Trait 抽象)               │
│     LocalFS │ InMemory │ MinIO │ AWS S3 │ R2 │ GCS │ 阿里云 OSS │ 腾讯云  │
│   • Immutable SSTables (表行 + 二级索引 + 向量块统一存储)                  │
│   • Manifest 版本链 (Epoch Fencing + O(1) Shallow Clone / PITR)          │
└─────────────────────────────────▲───────────────────────────────────────┘
                                  │ ④ 后台读取合并
┌─────────────────────────────────┴───────────────────────────────────────┐
│  Layer 5: Elastic Background Workers (Phase 3+)                         │
│   • 独立 Compactor Worker (基于 SlateDB Compactor 分离前台 OLTP 负载)     │
│   • 异步 Vector Indexer (大库 K-Means 聚类构建 IVF 索引块)                │
└─────────────────────────────────────────────────────────────────────────┘
```

### 2.1 Rust Workspace 目录规划

```text
ahadb/
├── Cargo.toml                  # Workspace 根配置与统一依赖版本管理
├── docs/
│   ├── rfc-0001-architecture.md
│   └── rfc-0002-module-interfaces.md
├── crates/
│   ├── ahadb-common/           # 核心基础类型、DataType、Value、Vector、AhaError/SQLSTATE
│   ├── ahadb-storage/          # 对象存储工厂、SlateDB 封装、KeyCodec 保序编码、跨云适配器
│   ├── ahadb-catalog/          # Catalog 元数据管理、DDL 事务变更、pg_catalog 虚拟表
│   ├── ahadb-vector/           # 向量距离 SIMD 计算 (simsimd)、Flat/IVF 索引抽象与编码
│   ├── ahadb-sql/              # pg_query AST 绑定、逻辑/物理规划、事务状态机、执行器
│   ├── ahadb-wire/             # pgwire 协议适配 (Simple/Extended Query, 鉴权, vector 编解码)
│   ├── ahadb-cluster/          # 多租户生命周期、Lease/Fencing、Branch/Clone、ReadReplica 路由
│   └── ahadb-server/           # 主二进制入口、CLI 参数、配置加载、优雅关闭与可观测性
└── tests/                      # 端到端集成测试 (psycopg/psql 兼容测试、故障恢复与 DST 仿真)
```

---

## 3. 基于 SlateDB 的存储引擎演进策略

**核心原则**：上层（`ahadb-catalog` / `ahadb-sql` / `ahadb-vector`）**严禁直接 import `slatedb` 类型**，必须全部通过 `ahadb-storage` 定义的 `KvEngine` / `KvTxn` / `KvSnapshot` Trait 交互。

### 3.1 Phase 1 直接复用的 SlateDB 成熟能力
选择 SlateDB（Apache 2.0, Rust）作为底座，可以直接省去数万行极易出 Bug 的底层 S3 LSM 代码：
1. **原生对象存储 LSM-Tree**：基于 `object_store` crate，WAL + MemTable + 不可变 SSTable + 本地块缓存（`DbBuilder::with_db_cache`）开箱即用。
2. **原生快照隔离事务**：通过 `db.begin(IsolationLevel::Snapshot)` 获得 `DbTransaction`，提供多 Key 原子提交与写写冲突检测（`ErrorKind::Transaction`），正好满足 `行数据 + 二级索引 + 向量数据` 的原子更新。
3. **原生只读副本**：通过 `DbReader::open`（支持实时跟随 Manifest 或固定 Checkpoint 模式），无需自己造轮子即可实现 Read Replica。
4. **原生 O(1) 零拷贝分支与检查点**：通过 `Checkpoint` 防止 GC 误删 SST，配合 `Admin::create_clone` 秒级创建 Shallow Clone，父子库共享历史不可变 SST，新写入完全隔离。
5. **WAL 与 SST 存储解耦**：通过 `DbBuilder::with_wal_object_store` 可将高频 WAL 指向更低延迟的存储桶（如 S3 Express / 本地高速 MinIO / 未来自定义 WAL 存储），冷 SST 留在廉价标准对象存储。
6. **原生 Epoch Fencing 机制**：通过 `slatedb_txn_obj` 乐观并发控制与 Manifest 轮询检测，天然防止双主同时写坏同一租户前缀。

### 3.2 Phase 2–4 对 SlateDB 的演进与定制点
随着租户数从“十位数”扩展到“数万个”，单纯“每租户一个独立 SlateDB 实例直写 S3”会遇到两个已知瓶颈，我们在架构上预先留好演进接口：
1. **跨租户 WAL 聚合（Cross-Tenant WAL Batching，Phase 2 核心演进）**：
   - **问题**：1000 个小租户如果各自按 `flush_interval = 10ms` 独立 PUT WAL，会产生 `100,000 PUT/s` 的对象存储 API 账单。
   - **演进路径**：利用 SlateDB 的 `with_wal_object_store` 钩子或定制 `SharedWalStore` 层，把同一计算节点上多个活跃租户的 WAL 写入在内存缓冲层聚合成 **单个共享物理 WAL 对象** 批量写入对象存储；故障恢复时按租户 ID 解包重放，把 API 写成本压低 **50~100 倍**。
2. **低延迟强一致 WAL 插件（Phase 4 可选）**：
   - 对延迟敏感（要求 `<5ms` 提交延迟）的租户，通过实现自定义 `ObjectStore` / `WalBackend` 对接 3 节点跨 AZ 的轻量 Raft WAL 集群，业务层代码零改动。
3. **Compactor 物理分离（Phase 3）**：
   - 关闭在线 Writer 节点内的重型 Compaction，启用独立的无状态 Compactor Worker 集群（复用 SlateDB `compactor` 模块）异步合并 SST 并清理过期文件。

---

## 4. 统一 KV 编码规范（保序字节编码）

为了支持高效的范围扫描（Range Scan）、前缀扫描（Prefix Scan）与 MVCC 事务一致性，所有关系数据、二级索引、向量数据统一映射到同一个按字典序排序的字节空间。

### 4.1 全局 Key 空间布局

所有单库（Database）内 Key 均采用 **固定 1 字节命名空间标签（Tag）** 开头，确保各区域永不冲突：

| 命名空间 | Tag | Key 格式（Big-Endian 保序编码） | Value 格式 |
| :--- | :--- | :--- | :--- |
| **系统元信息** | `0x01` | `[0x01][meta_key_bytes]` | Schema 版本、数据库属性、序列计数器（`u64`） |
| **表与索引定义** | `0x02` | `[0x02][schema_id: u32][table_id: u32]` | Postcard/Bincode 序列化的 `TableSchema` |
| **表名映射索引** | `0x03` | `[0x03][schema_name\0][table_name\0]` | `[schema_id: u32][table_id: u32]` |
| **表主行数据** | `0x10` | `[0x10][table_id: u32][encoded_pk_bytes]` | 二进制紧凑编码的行记录（列偏移表 + 列值 + 内联向量） |
| **二级索引** | `0x20` | `[0x20][table_id: u32][index_id: u32][encoded_index_cols][encoded_pk_bytes]` | 空值（或 `INCLUDE` 覆盖列字节） |
| **向量索引元数据** | `0x30` | `[0x30][table_id: u32][index_id: u32][0x00]` | 质心数组（Centroids）、量化码本、索引版本与统计 |
| **向量分簇倒排项** | `0x31` | `[0x31][table_id: u32][index_id: u32][centroid_id: u32][encoded_pk_bytes]` | 压缩/原始向量字节 + 轻量标量过滤摘要 |

> **关键设计说明**：
> 1. **保序编码规则（Order-Preserving Encoding）**：
>    - 有符号整数（`i16`/`i32`/`i64`）：最高符号位取反后按 Big-Endian 存储（`val ^ (1 << 63)`），确保负数严格排在正数之前。
>    - 浮点数（`f32`/`f64`）：按 IEEE 754 保序转换（正数翻符号位，负数全位取反）。
>    - 变长字符串/字节数组：在复合键中使用转义分隔编码（`0x00` 转义为 `0x00 0xFF`，结尾补 `0x00 0x00`），保证任意复合索引前缀可精确比较且无歧义。
>    - `NULL` 值编码：在每列前加 1 字节标志位（`0x00` 表示 NULL，`0x01` 表示非 NULL），使 `ORDER BY ... NULLS FIRST/LAST` 语义清晰。
> 2. **无显式主键的表**：自动生成单调递增隐藏主键 `_rowid: i64`（通过事务内预分配段号降低序列热点）。
> 3. **为什么不额外在 Key 里手写 MVCC `@ts`？**
>    - 在 Phase 1–2 基于 SlateDB `DbTransaction(IsolationLevel::Snapshot)` 时，**SlateDB 内部已经为每个 Key 维护了序列号（SeqNum）与快照可见性**！上层不需要重复造一层 MVCC 版本编码，直接省掉大量 GC 和可见性判断复杂度；如果未来某些表需要自定义行级锁或更长历史版本，再通过 SlateDB `Checkpoint` 实现时间旅行（PITR）。

---

## 5. 核心数据流与高可用机制

### 5.1 写路径（Write Path）
1. 客户端通过 PG Wire 发送 `BEGIN`（或单条语句自动提交）。
2. `ahadb-sql` 通过 `pg_query::parse` 生成 PG AST，经 Binder 校验 `ahadb-catalog` 中的表/列/类型（含 `vector(dim)` 维度校验），生成物理执行计划。
3. 在当前会话绑定的 `KvTxn` 中执行写入：
   - 写入主行 `[0x10]...`；
   - 同步写入/删除所有受影响的二级索引 `[0x20]...`（唯一索引在写入前先点查判重）；
   - 如果表建有向量索引，同步写入对应簇的 `[0x31]...` 条目（Phase 1 Flat 模式无需额外写索引条目，直接随主行原子落盘）。
4. 客户端发送 `COMMIT` → 调用 `KvTxn::commit().await`：
   - SlateDB 在内存校验写写冲突（Snapshot Isolation）；若冲突返回 PG 标准错误码 `40001` (`serialization_failure`)，提示客户端重试。
   - 写入 WAL（经过 Group Commit 聚合刷入对象存储）确认持久后，返回客户端 `CommandComplete`。
   - 后台异步将满的 `MemTable` 刷成不可变 L0 SST 并通过条件写更新 Manifest。

### 5.2 读路径（Read Path）与只读副本
- **主节点读**：在 `KvTxn` 或只读 `KvSnapshot` 内读取，命中顺序：`WriteBatch`（本事务未提交写）→ `MemTable` → `L1 RAM BlockCache` → `L2 Local NVMe Cache` → 对象存储 `Range GET`。
- **只读副本（Read Replica）**：计算节点以 `DbReader` 模式打开同一租户前缀，定期拉取最新 Manifest（或在读一致性要求高时等待指定 `Checkpoint/SeqNum`），共享只读缓存，实现读算力无限水平扩展。

### 5.3 多租户调度、Scale-to-Zero 与零脑裂高可用（Phase 2–3）
1. **租户生命周期状态机**：`Cold (仅在对象存储)` → `Loading (拉取最新 Manifest + 重放末尾 WAL)` → `Active (服务读写)` → `IdleTimeout` → `Flushing & Evicted (刷盘并释放内存回 Cold)`。
2. **故障自动切换与 Fencing**：
   - 每个租户库在同一时刻只允许一个 Active Writer，由 Lease/Epoch 标识。
   - 节点 A 失联超时 → Router 将新连接调度到健康节点 B → 节点 B 打开该租户 SlateDB 实例，通过对象存储条件写（`PutIfNotExists`）原子推进 Manifest `writer_epoch = old_epoch + 1`。
   - 节点 A 若发生 GC 停顿或网络分区后复活，其下一次任何 Manifest/WAL 写操作都会因 `writer_epoch` 落后被对象存储条件写直接拒掉（Fencing Error），节点 A 立即关闭该租户句柄并断开旧连接，**严格保证零脑裂**。
3. **O(1) 数据库分支（Branching）与时间旅行（PITR）**：
   - 扩展 SQL / 控制面命令（兼容标准 PG 风格：`CREATE DATABASE dev_branch TEMPLATE main_db` 或自定义 `CREATE BRANCH`）：
   - 对父库调用 SlateDB `create_checkpoint` 拿到固定 `checkpoint_id` → 调用 `Admin::create_clone` 生成子库 Manifest（指向父库同一批不可变 SST）。
   - 耗时 **< 50ms**、零数据拷贝，AI Agent 可低成本为每个任务/实验创建独立可读写沙盒库！

---

## 6. 原生向量引擎设计（兼容 `pgvector`）

### 6.1 PG 协议与 SQL 语法兼容面
为了让 LangChain、LlamaIndex、OpenAI Agents SDK、`pgvector-python` 开箱即用，Phase 1 即支持：
- **类型**：`vector(N)`（32 位浮点，后续扩展 `halfvec(N)`）；文本格式 `'[0.1, 0.2, 0.3]'` 与 PG 二进制格式双向编解码（注册固定自定义 OID，并在 `pg_catalog.pg_type` 中暴露 `vector` 供驱动自动探测）。
- **运算符**：
  - `<->`：欧氏距离（L2 Distance）
  - `<=>`：余弦距离（Cosine Distance，`1 - cosine_similarity`）
  - `<#>`：负内积（Negative Inner Product，保持与 `pgvector` 一致以便 `ORDER BY ASC`）
- **核心查询模式识别**：
  ```sql
  SELECT id, content, embedding <=> $1 AS dist
  FROM documents
  WHERE tenant_tag = 'kb_1'
  ORDER BY embedding <=> $1
  LIMIT 10;
  ```
  规划器自动识别 `ORDER BY <vec_col> <op> <const_vec> LIMIT k`，下推为 `VectorTopK` 物理算子（而非全量排序）。

### 6.2 两阶段向量检索演进（兼顾开发速度与对象存储物理特性）
- **Phase 1（单库 < 5 万向量，零索引运维）**：
  - **SIMD Flat Scan + 最小堆 Top-K**：直接扫描表行（或先走标量索引过滤大幅缩小候选集），调用 `simsimd::SpatialSimilarity`（自动启用 AVX2 / AVX-512 / ARM NEON 硬件加速）计算距离，维护大小为 `k` 的堆。
  - **优势**：几万条 1536 维向量扫描仅需数毫秒；**100% 召回率**；天然支持任意复杂 `WHERE` 条件与事务快照隔离。
- **Phase 2–4（单库 5 万 ~ 千万级向量，对象存储原生 IVF-Flat / IVF-PQ）**：
  - **为何不把传统 HNSW 图直接存对象存储**：HNSW 需要 20~50 次串行随机指针跳转，在 S3 上会产生严重尾延迟。
  - **对象存储原生方案（IVF 分簇）**：
    1. `CREATE INDEX ON documents USING ivfflat (embedding vector_cosine_ops) WITH (lists = 256)` 触发后台 Worker 采样做 K-Means 聚类，质心数组存入 `[0x30]`（体积仅几百 KB，常驻计算节点内存）。
    2. 每个向量按最近质心归入 `[0x31][centroid_id][pk]`，在 LSM-Tree 的 SSTable 中**同一簇的向量物理连续存放**！
    3. 查询时在内存对质心做 SIMD 搜索，选出最近的 `nprobe` 个簇，并发发起 **1~`nprobe` 次前缀范围扫描（对应极少数次对象存储 Range GET）**，结合本地块缓存 + SIMD 精排输出 Top-K。
    4. 新写入的向量在事务内实时归入最近质心，**写入立即可搜（Real-time Freshness）**，后台异步定期分裂过大的簇（平滑演进至 SPFresh 思路）。

---

## 7. 跨云对象存储兼容性策略

ahadb 面向任意 S3 兼容及主流云对象存储，不做单云锁定。通过 `ahadb-storage` 统一封装 `object_store::ObjectStore`：

| 对象存储后端 | 基础读写 (GET/PUT/Range/List) | 原子防覆盖 (`PutIfNotExists`) 实现方式 | 备注 |
| :--- | :--- | :--- | :--- |
| **LocalFS / InMemory** | 原生支持 | 文件系统原子创建 / 内存锁 | 本地开发、单机部署、单元测试与 DST |
| **AWS S3 / Cloudflare R2 / MinIO** | 原生 S3 API | 标准 `If-None-Match: *` | 零盘模式首选，开箱即用 |
| **Google Cloud Storage (GCS)** | 原生支持 | `ifGenerationMatch=0`（`object_store` 内置适配） | 开箱即用 |
| **Azure Blob Storage** | 原生支持 | `If-None-Match: *`（`object_store` 内置适配） | 开箱即用 |
| **阿里云 OSS** | 兼容 S3 读写 | 适配器注入专有头 `x-oss-forbid-overwrite: true` | 在 `ahadb-storage` 写一个薄装饰器即可适配 |
| **腾讯云 COS / 私有老旧存储** | 兼容 S3 读写 | 若不支持条件写，开启可选外置 `MetadataCoordinator`（etcd / 小型 Raft）托管 Manifest 指针 | 99.99% SST 数据仍放对象存储，零锁定 |

---

## 8. 确定性仿真测试（DST）与工程质量保障

汲取 FoundationDB / Turso / TigerBeetle 的核心工程经验，从 Phase 1 第一天起贯彻以下约束：
1. **副作用抽象**：所有非确定性来源（`Clock`、`ObjectStore`、`Rng`、后续的 `Network`）均通过 Trait 注入，核心存储与事务状态机禁止直接调用 `SystemTime::now()` 或散乱起裸线程。
2. **故障注入测试矩阵（Chaos & Fault Injection）**：
   - 在 `InMemory` 对象存储之上包装一层 `FaultyObjectStore`，按确定性随机种子注入：PUT 超时后实际成功、Range GET 延迟乱序、`412 Precondition Failed` 抢锁冲突、进程随时模拟掉电重启。
   - 验证核心不变量（Invariants）：已返回 `COMMIT OK` 的事务重启后 100% 可见；未提交事务绝不泄漏；二级索引与向量索引与主表数据严格一致；双主并发切换绝不损坏数据。
3. **PG 协议兼容性测试集**：CI 集成 `psql`、`psycopg3`（含 `pgvector` 客户端库）自动化回归测试。

---

## 9. 分阶段实施路线图（Roadmap）

### Phase 1：单节点零盘 PG + 原生向量 MVP（当前下一阶段目标）
- [ ] 初始化 Rust Workspace 与 8 个核心 crate 骨架。
- [ ] `ahadb-storage`：接入 `slatedb` + `object_store`（支持 `memory://`、`file://`、`s3://` MinIO/AWS），实现 `KeyCodec` 保序编码与事务封装。
- [ ] `ahadb-catalog`：持久化表结构/索引定义 + 基础 `pg_catalog` 虚拟表（`pg_type`, `pg_class`, `pg_namespace`, `pg_attribute`, `pg_database`）。
- [ ] `ahadb-vector`：实现 `vector(N)` 类型、`simsimd` SIMD 距离算子（L2/Cosine/IP）与 Flat Top-K 扫描。
- [ ] `ahadb-sql`：接入 `pg_query` (PG 18) 解析核心子集：`CREATE/DROP TABLE`、`CREATE INDEX`、`INSERT/UPDATE/DELETE`（含 `RETURNING`）、`SELECT`（`WHERE`/`ORDER BY`/`LIMIT`/`OFFSET`/聚合/`INNER & LEFT JOIN`）、显式事务 `BEGIN/COMMIT/ROLLBACK`。
- [ ] `ahadb-wire` + `ahadb-server`：基于 `pgwire` 同时实现 Simple Query 与 Extended Query（支持参数绑定 `$1, $2`），提供完整二进制启动命令。
- **Phase 1 验收标准**：用 `psql` 和 Python `psycopg` + `pgvector` 连上 ahadb，执行建表、事务读写、向量相似度搜索；杀掉进程、清空本地缓存、重启连接同一 MinIO/LocalFS 路径，数据 100% 完整恢复。

### Phase 2：多租户无盘 + Scale-to-Zero + O(1) 分支
- [ ] 多库隔离管理（按 `database` 名称映射独立对象存储前缀）、LRU 自动卸载空闲库与请求触发毫秒级唤醒。
- [ ] 基于 SlateDB `Checkpoint` + `Admin::create_clone` 实现 `CREATE DATABASE ... TEMPLATE ...` O(1) 零拷贝分支与 PITR 快照。
- [ ] 设计并落地 `SharedWalStore` 实现同节点跨租户 WAL 聚合写，大幅压缩对象存储 PUT 成本。

### Phase 3：分布式高可用 + 读写分离 + 独立 Compactor
- [ ] 实现无状态 `ahadb-router`（租户亲和路由、健康检查、读写分离）。
- [ ] 多节点自动 Failover 与 Epoch Fencing 验证，接入只读副本（`DbReader`）。
- [ ] 将 Compactor 拆分为独立无状态后台 Worker 进程。
- [ ] 完善 DST 故障注入测试套件与阿里云 OSS 适配层。

### Phase 4：生产级增强
- [ ] 实现对象存储原生 `IVF-Flat` / `IVF-PQ` 向量索引及后台异步聚类 Worker，支持千万级向量检索。
- [ ] 提供可选的 3 节点轻量 Raft WAL 后端插件（满足 `<5ms` 核心 OLTP 写延迟需求）。
- [ ] 可选挂接 Apache DataFusion 加速复杂分析查询，深化 `pg_catalog` 以兼容 Prisma/Drizzle/DBeaver。

---

## 10. 待确认的开放问题（Open Questions）

在进入 Phase 1 编码前，以下 3 个细节请确认是否按默认建议执行：
1. **默认事务隔离级别**：PostgreSQL 默认是 `READ COMMITTED`，而 SlateDB 原生事务模型是 `SNAPSHOT ISOLATION`（对应 PG 的 `REPEATABLE READ`）。**默认建议**：ahadb 默认直接提供更强的 `SNAPSHOT ISOLATION`（对写冲突返回 `40001`），后续再按需兼容语句级读已提交语义。
2. **Phase 1 SQL 解析器选择**：`pg_query` crate 依赖本地 C 编译器编译静态库（首次编译约 30~60 秒），但换来 100% 官方 PG 18 语法兼容（天然无痛解析 `<=>` 向量运算符和 `vector(1536)` 语法）。**默认建议**：直接采用 `pg_query`。
3. **跨云对象存储首版验证目标**：Phase 1 默认先支持 `InMemory`、`LocalFS`、标准 `S3`（兼容 AWS S3 / R2 / MinIO），阿里云 OSS 专有头适配器放在 Phase 2/3 或提前到 Phase 1？
