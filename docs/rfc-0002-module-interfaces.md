# RFC-0002: ahadb 核心模块接口与 Trait 契约定义

- **状态**　历史草稿。原 PG / SlateDB 架构已由 [ahadb 技术方案](ahadb-v1/README.md)重新评估。保留原行号供核对。
- **关联文档**: [RFC-0001 ahadb 总体架构设计](./rfc-0001-architecture.md)
- **目标**: 明确 Rust Workspace 各 crate 的依赖关系、核心数据结构、错误处理与 Trait 边界，确保底层存储（SlateDB）与上层 SQL/协议/向量引擎解耦，为 Phase 1 编码和后续演进（跨租户 WAL、分布式路由、DST 确定性测试）提供稳定契约。

---

## 1. Crate 依赖 DAG（严禁循环依赖）

```text
                    ahadb-server (bin)
                     /      │       \
                    ▼       ▼        ▼
             ahadb-wire  ahadb-cluster
                 │          │
                 ▼          │
             ahadb-sql ◄────┘
            /    │    \
           ▼     ▼     ▼
 ahadb-catalog  ahadb-vector
          \      │      /
           ▼     ▼     ▼
           ahadb-storage (唯一允许依赖 slatedb / object_store 的 crate)
                 │
                 ▼
            ahadb-common (纯数据结构、类型系统、错误与 SQLSTATE，零重依赖)
```

**架构红线**：
1. 只有 `ahadb-storage` 允许直接依赖 `slatedb` 和 `object_store`。
2. 只有 `ahadb-wire` 允许直接依赖 `pgwire`。
3. 只有 `ahadb-sql` 允许直接依赖 `pg_query`。
4. 所有系统时钟与随机数调用必须通过 `ahadb-common` 的抽象 Trait 注入，保证未来无缝接入 DST。

---

## 2. `ahadb-common`：类型系统、错误与基础设施抽象

### 2.1 标识与数据类型

```rust
pub type TenantId = String;
pub type DatabaseId = String;
pub type SchemaId = u32;
pub type TableId = u32;
pub type IndexId = u32;
pub type ColumnId = u16;
pub type RowId = i64;

/// AhaDB 支持的核心列数据类型（Phase 1 聚焦高频 PG + AI 类型）
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum DataType {
    Bool,
    Int16,
    Int32,
    Int64,
    Float32,
    Float64,
    Text,
    Bytea,
    TimestampTz,          // UTC 微秒级时间戳 (i64)
    Uuid,                 // [u8; 16]
    Jsonb,                // 结构化 JSON 二进制表示
    Vector(u16),          // pgvector 兼容：固定维度 f32 向量，如 vector(1536)
}

/// 运行时标量值
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Null,
    Bool(bool),
    Int16(i16),
    Int32(i32),
    Int64(i64),
    Float32(f32),
    Float64(f64),
    Text(String),
    Bytea(Vec<u8>),
    TimestampTz(i64),
    Uuid([u8; 16]),
    Jsonb(serde_json::Value),
    Vector(Vec<f32>),
}
```

### 2.2 统一错误模型与 PG SQLSTATE 映射

所有内部错误必须能确定性映射为标准 PostgreSQL `SQLSTATE`，保证上层驱动/ORM 正确处理重试与异常：

```rust
#[derive(Debug, thiserror::Error)]
pub enum AhaError {
    #[error("syntax error: {0}")]
    Syntax(String),                        // -> 42601 (syntax_error)

    #[error("undefined table: {0}")]
    UndefinedTable(String),                // -> 42P01 (undefined_table)

    #[error("duplicate table: {0}")]
    DuplicateTable(String),                // -> 42P07 (duplicate_table)

    #[error("unique violation on {constraint}: {detail}")]
    UniqueViolation {
        constraint: String,
        detail: String,
    },                                     // -> 23505 (unique_violation)

    #[error("vector dimension mismatch: expected {expected}, got {actual}")]
    VectorDimensionMismatch {
        expected: usize,
        actual: usize,
    },                                     // -> 22000 (data_exception)

    #[error("serialization failure (write conflict): {0}")]
    SerializationConflict(String),         // -> 40001 (serialization_failure)

    #[error("writer fenced out (epoch superseded): {0}")]
    Fenced(String),                        // -> 57P01 (admin_shutdown / reconnect)

    #[error("storage error: {0}")]
    Storage(String),                       // -> XX000 (internal_error)

    #[error("unsupported feature: {0}")]
    Unsupported(String),                   // -> 0A000 (feature_not_supported)
}

impl AhaError {
    pub fn sqlstate(&self) -> &'static str { /* 映射到标准 5 字符 PG SQLSTATE */ }
}
```

### 2.3 DST 友好的时钟抽象

```rust
pub trait Clock: Send + Sync + 'static {
    /// 返回当前 UTC 微秒时间戳
    fn now_micros(&self) -> i64;
}
```

---

## 3. `ahadb-storage`：零盘 KV 引擎抽象与 KeyCodec

### 3.1 对象存储配置与工厂

```rust
#[derive(Debug, Clone, Deserialize)]
pub enum ObjectStoreConfig {
    InMemory,
    LocalFs { root: PathBuf },
    S3 {
        bucket: String,
        region: String,
        endpoint: Option<String>,          // 支持 MinIO / R2 / 自定义 S3 网关
        access_key_id: Option<String>,
        secret_access_key: Option<String>,
        allow_http: bool,
    },
    AliyunOss {                            // Phase 2/3：封装 x-oss-forbid-overwrite 适配
        bucket: String,
        endpoint: String,
        access_key_id: String,
        access_key_secret: String,
    },
}

#[derive(Debug, Clone, Deserialize)]
pub struct StorageEngineConfig {
    pub data_store: ObjectStoreConfig,
    pub wal_store: Option<ObjectStoreConfig>, // 可选独立高速 WAL 对象存储 (对应 SlateDB with_wal_object_store)
    pub local_cache_dir: Option<PathBuf>,     // L2 本地 NVMe 缓存目录（可随时清空）
    pub local_cache_max_bytes: u64,
    pub flush_interval_ms: u64,               // Group Commit 刷盘间隔，如 10ms
    pub enable_embedded_compactor: bool,      // Phase 1 为 true，Phase 3 拆出独立 Worker 后为 false
}
```

### 3.2 核心 KV 引擎与事务 Trait（屏蔽 SlateDB 细节）

```rust
pub type Bytes = bytes::Bytes;
pub type KvPair = (Bytes, Bytes);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxnIsolation {
    Snapshot,                              // 映射 SlateDB IsolationLevel::Snapshot
    SerializableSnapshot,                  // 预留可串行化快照隔离
}

#[derive(Debug, Clone)]
pub struct CheckpointInfo {
    pub id: uuid::Uuid,
    pub manifest_id: u64,
    pub expire_time_micros: Option<i64>,
}

/// 单个租户数据库对应的 KV 存储引擎实例
#[async_trait]
pub trait KvEngine: Send + Sync + 'static {
    /// 开启一个读写事务（Snapshot Isolation）
    async fn begin(&self, isolation: TxnIsolation) -> Result<Box<dyn KvTxn>, AhaError>;

    /// 开启只读快照（无写缓冲与冲突追踪开销）
    async fn snapshot(&self) -> Result<Box<dyn KvSnapshot>, AhaError>;

    /// 创建持久化 Checkpoint（用于只读副本固定版本、PITR 与 O(1) 分支克隆）
    async fn create_checkpoint(
        &self,
        ttl_secs: Option<u64>,
    ) -> Result<CheckpointInfo, AhaError>;

    /// 优雅刷盘并关闭租户引擎（Scale-to-Zero 卸载与优雅停机使用）
    async fn close(&self) -> Result<(), AhaError>;
}

/// 只读快照扫描接口
#[async_trait]
pub trait KvSnapshot: Send + Sync {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>, AhaError>;

    /// 左闭右开区间扫描 [start, end)
    async fn scan(
        &self,
        start: &[u8],
        end: &[u8],
    ) -> Result<Box<dyn KvIterator>, AhaError>;
}

/// 读写事务接口（组合 Snapshot 读能力 + 原子写提交）
#[async_trait]
pub trait KvTxn: KvSnapshot {
    async fn put(&mut self, key: &[u8], value: &[u8]) -> Result<(), AhaError>;
    async fn delete(&mut self, key: &[u8]) -> Result<(), AhaError>;

    /// 原子提交；若发生写写冲突，映射为 AhaError::SerializationConflict (40001)
    async fn commit(self: Box<Self>) -> Result<(), AhaError>;

    /// 回滚丢弃写缓冲
    async fn rollback(self: Box<Self>) -> Result<(), AhaError>;
}

/// 异步 KV 迭代器
#[async_trait]
pub trait KvIterator: Send {
    async fn next(&mut self) -> Result<Option<KvPair>, AhaError>;
}
```

### 3.3 保序编码器契约（`KeyCodec`）

```rust
pub mod key_codec {
    pub const NS_META: u8 = 0x01;
    pub const NS_TABLE_DEF: u8 = 0x02;
    pub const NS_TABLE_NAME: u8 = 0x03;
    pub const NS_ROW: u8 = 0x10;
    pub const NS_INDEX: u8 = 0x20;
    pub const NS_VEC_META: u8 = 0x30;
    pub const NS_VEC_CLUSTER: u8 = 0x31;

    /// 将多列键（主键或索引列）编码为严格保序字节流
    pub fn encode_tuple(values: &[Value], out: &mut Vec<u8>) -> Result<(), AhaError>;
    pub fn decode_tuple(types: &[DataType], input: &mut &[u8]) -> Result<Vec<Value>, AhaError>;

    /// 构造表主行 Key 与整表扫描区间 [start, end)
    pub fn encode_row_key(table_id: TableId, pk: &[Value]) -> Result<Vec<u8>, AhaError>;
    pub fn table_row_range(table_id: TableId) -> (Vec<u8>, Vec<u8>);

    /// 构造二级索引前缀扫描区间
    pub fn index_prefix_range(
        table_id: TableId,
        index_id: IndexId,
        prefix_vals: &[Value],
    ) -> Result<(Vec<u8>, Vec<u8>), AhaError>;

    /// 构造向量簇扫描区间 [0x31][table_id][index_id][centroid_id]
    pub fn vector_cluster_range(
        table_id: TableId,
        index_id: IndexId,
        centroid_id: u32,
    ) -> (Vec<u8>, Vec<u8>);
}
```

---

## 4. `ahadb-catalog`：元数据目录与 `pg_catalog` 兼容

```rust
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ColumnDef {
    pub id: ColumnId,
    pub name: String,
    pub data_type: DataType,
    pub nullable: bool,
    pub default_expr: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum IndexKind {
    BTree { unique: bool },
    VectorIvfFlat {
        metric: VectorMetric,
        lists: u32,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexDef {
    pub id: IndexId,
    pub name: String,
    pub column_ids: Vec<ColumnId>,
    pub kind: IndexKind,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TableSchema {
    pub schema_id: SchemaId,
    pub table_id: TableId,
    pub name: String,
    pub columns: Vec<ColumnDef>,
    pub primary_key: Vec<ColumnId>,        // 为空则使用隐式 _rowid
    pub indexes: Vec<IndexDef>,
    pub version: u64,
}

/// 所有 DDL 变更都在调用方的 KvTxn 内完成，确保 DDL 本身也是事务原子的
#[async_trait]
pub trait Catalog: Send + Sync {
    async fn get_table(
        &self,
        txn: &dyn KvSnapshot,
        schema: &str,
        name: &str,
    ) -> Result<Option<TableSchema>, AhaError>;

    async fn create_table(
        &self,
        txn: &mut dyn KvTxn,
        schema: &str,
        def: TableSchema,
    ) -> Result<TableSchema, AhaError>;

    async fn drop_table(
        &self,
        txn: &mut dyn KvTxn,
        schema: &str,
        name: &str,
    ) -> Result<TableId, AhaError>;

    async fn create_index(
        &self,
        txn: &mut dyn KvTxn,
        table_id: TableId,
        index: IndexDef,
    ) -> Result<IndexDef, AhaError>;

    async fn next_rowid(
        &self,
        txn: &mut dyn KvTxn,
        table_id: TableId,
    ) -> Result<RowId, AhaError>;
}
```

**`pg_catalog` 虚拟表支持策略**：
- 在 SQL Binder 层拦截 `pg_catalog.*` 与 `information_schema.*` 查询，由 `Catalog` 实时动态投影返回结果（无需落盘冗余副本）。
- Phase 1 必须覆盖：`pg_type`（重点暴露 `vector` 自定义类型 OID）、`pg_namespace`、`pg_class`、`pg_attribute`、`pg_database`、`pg_settings`（满足 `psql \dt \d`、`psycopg` 类型加载、SQLAlchemy / LangChain 初始化探测）。

---

## 5. `ahadb-vector`：原生 SIMD 向量计算与渐进式索引契约

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum VectorMetric {
    L2,            // 对应 pgvector `<->`
    Cosine,        // 对应 pgvector `<=>`
    InnerProduct,  // 对应 pgvector `<#>` (返回负内积，统一按升序取最小 Top-K)
}

#[derive(Debug, Clone)]
pub struct VectorHit {
    pub pk_bytes: Bytes,
    pub distance: f32,
}

#[derive(Debug, Clone)]
pub struct VectorSearchParams {
    pub metric: VectorMetric,
    pub top_k: usize,
    pub nprobe: usize,                     // IVF 模式下探测的质心数量，Flat 模式忽略
}

/// 底层 SIMD 距离算子（封装 simsimd::SpatialSimilarity）
pub fn compute_distance(metric: VectorMetric, a: &[f32], b: &[f32]) -> Result<f32, AhaError>;

/// 向量索引统一抽象：使 SQL 执行器无感切换 FlatScan (Phase 1) 与 IVF-Flat/PQ (Phase 2-4)
#[async_trait]
pub trait VectorIndex: Send + Sync {
    /// 事务内同步写入一条向量索引记录
    async fn insert_entry(
        &self,
        txn: &mut dyn KvTxn,
        pk_bytes: &[u8],
        vector: &[f32],
    ) -> Result<(), AhaError>;

    /// 事务内同步删除一条向量索引记录
    async fn delete_entry(
        &self,
        txn: &mut dyn KvTxn,
        pk_bytes: &[u8],
        old_vector: &[f32],
    ) -> Result<(), AhaError>;

    /// 在快照上执行 Top-K 近似或精确搜索，支持外部传入标量过滤谓词
    async fn search(
        &self,
        snap: &dyn KvSnapshot,
        query: &[f32],
        params: &VectorSearchParams,
    ) -> Result<Vec<VectorHit>, AhaError>;
}
```

**编码细节**：
- 向量持久化二进制格式：`[dim: u16 (LE)][f32 * dim (LE)]`，读取后零拷贝/对齐切片直接喂给 `simsimd`。
- 文本解析支持标准 `pgvector` 格式 `'[0.1, -0.25, 3.14]'`，PG 协议同时支持文本传输和 `pgvector` 二进制格式（`[dim: u16 BE][unused: u16 BE][f32 * dim BE]`），保证 Python `pgvector` 注册类型后能直接以二进制高效收发。

---

## 6. `ahadb-sql`：会话事务、规划器与执行器接口

### 6.1 会话与显式事务状态机

```rust
pub enum TxnState {
    Idle,                                  // 无显式事务，单条 SQL 自动开启并提交
    InTransaction(Box<dyn KvTxn>),         // 处于 BEGIN ... COMMIT 之中
    Failed(AhaError),                      // 事务内发生错误，仅允许 ROLLBACK (遵循 PG 语义)
}

pub struct Session {
    pub session_id: u64,
    pub database: DatabaseId,
    pub current_schema: String,            // 默认 "public"
    pub txn_state: TxnState,
    pub params: HashMap<String, String>,   // 如 search_path, statement_timeout, ivfflat.probes
}
```

### 6.2 查询执行输出契约

```rust
#[derive(Debug, Clone)]
pub struct ColumnMeta {
    pub name: String,
    pub data_type: DataType,
}

#[derive(Debug, Clone)]
pub struct Row {
    pub values: Vec<Value>,
}

/// 统一执行结果，直接映射为 pgwire Response
pub enum QueryOutput {
    Rows {
        columns: Vec<ColumnMeta>,
        rows: Vec<Row>,                    // Phase 2 优化为异步 Stream<Item = Result<Row>>
    },
    CommandTag {
        tag: String,                       // 如 "INSERT 0 1", "CREATE TABLE", "BEGIN", "COMMIT"
        rows_affected: u64,
    },
}

/// SQL 引擎主入口
#[async_trait]
pub trait SqlEngine: Send + Sync {
    /// 执行单条或多条 SQL（Simple Query）
    async fn execute_simple(
        &self,
        session: &mut Session,
        sql: &str,
    ) -> Result<Vec<QueryOutput>, AhaError>;

    /// 解析并验证带占位符 ($1, $2) 的语句（Extended Query: Parse）
    async fn prepare(
        &self,
        session: &Session,
        sql: &str,
        param_types: &[Option<DataType>],
    ) -> Result<PreparedPlan, AhaError>;

    /// 绑定参数并执行（Extended Query: Bind + Execute）
    async fn execute_prepared(
        &self,
        session: &mut Session,
        plan: &PreparedPlan,
        params: &[Value],
    ) -> Result<QueryOutput, AhaError>;
}
```

### 6.3 核心物理算子集合（Phase 1 最小闭环）
- `SeqScan`（全表扫描 + 谓词下推）
- `PkPointGet` / `IndexRangeScan`（主键点查 / 二级索引范围扫描 + 回表）
- `VectorTopKScan`（SIMD Flat Scan / IVF 检索 + 可选 `WHERE` 过滤）
- `Filter` / `Project` / `Sort` / `LimitOffset`
- `HashAggregate`（`COUNT`, `SUM`, `AVG`, `MIN`, `MAX`, `GROUP BY`）
- `NestedLoopJoin` / `HashJoin`（`INNER JOIN`, `LEFT JOIN`）
- `Insert` / `Update` / `Delete`（支持 `RETURNING`）

---

## 7. `ahadb-wire`：PostgreSQL Wire Protocol v3 适配层

基于 `pgwire` crate 构建，核心职责：
1. **`StartupHandler`**：
   - 解析启动包中的 `user`、`database`、`application_name`。
   - 支持 `NoAuth`（开发模式）与 `SCRAM-SHA-256` 鉴权（生产模式），以及可选 TLS 握手。
   - 根据 `database` 名向 `TenantManager` 获取/唤醒对应的租户实例，绑定到当前 TCP 连接的 `Session`。
2. **`SimpleQueryHandler`**：调用 `SqlEngine::execute_simple`，把 `QueryOutput` 编码为 `RowDescription` + `DataRow` + `CommandComplete`；错误则映射为 PG `ErrorResponse`（附带准确 `SQLSTATE`）。
3. **`ExtendedQueryHandler`**：实现 `Parse` / `Bind` / `Describe` / `Execute` / `Sync` 全生命周期，支持主流驱动的 Prepared Statement 缓存和二进制参数传递。
4. **自定义类型 OID 注册**：为 `vector` 分配稳定 OID（例如 `16384` 起步，或与 `pg_type` 表保持一致），在 `Type` 映射层实现 `Value::Vector` 的文本和二进制编解码。

---

## 8. `ahadb-cluster`：多租户、分支与高可用预留契约（Phase 2–3）

即便 Phase 1 先以单节点运行，也在接口层预先锁定多租户与分支契约，避免后期大规模返工：

```rust
#[derive(Debug, Clone)]
pub struct TenantSpec {
    pub database_id: DatabaseId,
    pub object_prefix: String,             // 对象存储路径前缀，如 "tenants/{db_id}"
    pub parent_branch: Option<(DatabaseId, uuid::Uuid)>, // 来源父库与 Checkpoint ID
    pub read_only: bool,
}

/// 管理单节点上多租户引擎的按需加载、缓存、休眠卸载与 O(1) 分支
#[async_trait]
pub trait TenantManager: Send + Sync {
    /// 获取活跃的租户引擎；若处于 Cold 休眠态则自动从对象存储唤醒挂载
    async fn acquire(&self, db_id: &str) -> Result<Arc<dyn KvEngine>, AhaError>;

    /// O(1) 零拷贝创建数据库分支（底层调用 SlateDB Checkpoint + Admin::create_clone）
    async fn create_branch(
        &self,
        source_db: &str,
        target_db: &str,
        checkpoint_id: Option<uuid::Uuid>,
    ) -> Result<TenantSpec, AhaError>;

    /// 主动驱逐闲置超过阈值的租户库（Scale-to-Zero）
    async fn evict_idle(&self, idle_threshold: Duration) -> Result<usize, AhaError>;
}

/// Phase 3 分布式租户租约与路由契约
#[async_trait]
pub trait LeaseCoordinator: Send + Sync {
    /// 尝试为当前节点抢占租户写入权，返回单调递增 Epoch
    async fn acquire_writer_lease(
        &self,
        db_id: &str,
        node_id: &str,
        ttl: Duration,
    ) -> Result<u64, AhaError>;

    /// 续约；若返回 AhaError::Fenced，计算节点必须立刻卸载租户引擎
    async fn renew_writer_lease(
        &self,
        db_id: &str,
        node_id: &str,
        epoch: u64,
    ) -> Result<(), AhaError>;

    /// 查询某租户当前所在的 Writer 节点地址（供无状态 Router 转发）
    async fn locate_writer(&self, db_id: &str) -> Result<Option<String>, AhaError>;
}
```

---

## 9. Phase 1 最小端到端验收脚本（目标态）

Phase 1 完成后，以下代码应无需修改即可直接连上 `ahadb-server` 跑通：

```python
import psycopg
from pgvector.psycopg import register_vector

with psycopg.connect("postgresql://postgres@127.0.0.1:5432/demo_agent") as conn:
    register_vector(conn)
    conn.execute("""
        CREATE TABLE memories (
            id BIGINT PRIMARY KEY,
            tag TEXT NOT NULL,
            content TEXT NOT NULL,
            embedding vector(3) NOT NULL
        );
    """)
    conn.execute("CREATE INDEX idx_memories_tag ON memories (tag);")
    conn.execute(
        "INSERT INTO memories (id, tag, content, embedding) VALUES (%s, %s, %s, %s)",
        (1, "fact", "AhaDB runs zero-disk on S3", [0.1, 0.2, 0.9]),
    )
    conn.execute(
        "INSERT INTO memories (id, tag, content, embedding) VALUES (%s, %s, %s, %s)",
        (2, "fact", "Vector and SQL share one ACID txn", [0.15, 0.22, 0.88]),
    )
    rows = conn.execute(
        """
        SELECT id, content, embedding <=> %s AS dist
        FROM memories
        WHERE tag = 'fact'
        ORDER BY embedding <=> %s
        LIMIT 2
        """,
        ([0.12, 0.21, 0.89], [0.12, 0.21, 0.89]),
    ).fetchall()
    print(rows)
```

重启 `ahadb-server` 并清空本地缓存目录后，再次查询 `memories`，结果应与重启前完全一致。
