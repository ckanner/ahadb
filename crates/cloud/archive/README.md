# T40 · 单库连续归档

`ahadb-archive` 用在[提交协议 B](../../../docs/ahadb-v1/quorum.md)的后台。它对一个固定数据库、物理代和日志组代建立不可变对象链，回读并实际复核后，才允许推进连续水位。调用者须提供已经由日志组决定的来源、独立验证器和受保护的对象访问。这里没有更改原对象协议 A。

## 信任与线程边界

1. 日志驱动在可信前缀上固定 `Stream`、已提交上界 `C` 和选定的已应用位置 `D`。物理位置为 `index, term`，SQL 位置为 `cut, root`。另外用 `Base::position` 和 `Position::advance` 在可信来源上计算 `history`。它覆盖镜像、控制状态、每条命令和原结果，与切段方式无关。绝不能拿待验证的对象反算自己的批准依据。
2. 在独立资源池中创建 [Worker](src/lib.rs)，调用 `archive_base` 或 `archive_segment`。这些是阻塞方法。前台、共识线程和状态机线程都不等待这个池。适配器负责 deadline、取消、独立连接和流式限长。库内没有隐式重试、轮询或异步运行时。
3. 先条件创建数据，再条件创建清单。成功、同键已存在、超时均用独立 `Get` 精确回读相同键并逐字节比较。创建超时且读取也失败返回 `Unconfirmed`。凭据失效、限流、不可用会停止本轮。只允许按原来源、原对象名和原字节有界重试。内容不符需要停下来查错。
4. 写完清单后重新读取整个依赖集合，先逆序核对清单，再从基线开始正向验证。逐物理位置连续，任期不倒退，批准必须引用上一个 SQL 根并推进一次逻辑切点。拒绝、配置、控制与归档进度也进入历史。其他数据库仅携带 32 字节的可信覆盖描述，不能附结果。全是进度的尾部保留在日志并随下一段上传。
5. `Audit` 必须在隔离目录校验 profile、可用密钥、真实镜像、每笔增量消费末端、索引、回执与业务控制。它失败时没有 `Verified`。该凭据在进程内私有构造。`install` 只比较流身份、可信来源、精确前态和终态，不调用对象接口。当前同一证明可重复安装，过时、冲突和跨代均拒绝。首次基线必须由组确认有资格覆盖此前历史。
6. 恢复时使用受保护的 `Checkpoint::encode()` 和另行可信保存的 `digest()`，按明确流调用 `Checkpoint::decode`、`Archive::resume`、`restore`。目标可以包含归档末端后连续、已决定的日志尾部。目标必须精确匹配，缺少对象、错版本、错长度、少一条记录、多一条记录或明文损坏都会失败。没有 LIST、自动降级、重放业务 SQL 或建空库的入口。

`A ≤ D ≤ C` 只适用于这个单库投影。它不能用于宣布整个日志组已经归档，更不能单独批准截断。一个已安装检查点可标记[冻结分支来源](../../../docs/ahadb-v1/storage-lifecycle.md)，该引用本身不授予访问权、派发权或持久 Pin。复制、目标独立激活、恢复保护和回收必须由生命周期层排序。

## 固定格式 v1

见 [format.rs](src/format.rs) 与[独立向量测试](src/tests.rs)。整数均为无符号大端。摘要是 SHA-256 的 32 字节原值，键中使用小写十六进制。字符串常量为 ASCII 原字节，没有尾零。`blob` 是 u32 长度和紧随的内容。未知类型、截断和未消费的多余字节拒绝。

| 字段 | 有序内容 |
| --- | --- |
| `stream_digest` | 对 `ahadb/stream/1`、scope 摘要、group、incarnation、physical_generation 三个 u128、profile 摘要、key_version u32 求摘要。scope 必须绑定部署、租户、数据库、分支和世代 |
| `head` 与 `position` | head 是 index、term、cut 三个 u64 和 root 摘要。position 为 head 加 history 摘要 |
| 对象键 | `ahadb/archive/1/{stream_digest}/{payload或manifest}/{完整对象摘要}`。流摘要也在对象体内 |
| 共同头 | `ahadb/p1` 或 `ahadb/m1`，随后是 stream_digest 和 1 字节的基线标志。1 是基线，0 是段 |
| 基线数据 | 共同头、head、镜像 blob、非空状态 blob。状态须含该 profile 所需的完整元数据、保留结果、事件、控制及日志原点 |
| 段数据 | 共同头，随后逐条编码到末尾。每条含 index、term 两个 u64，类型 u8，批准时附前根与后根，再写完整命令和原结果两个 blob |
| 类型 | 1 批准、2 拒绝、3 控制、4 配置、5 其他 scope 覆盖描述、6 归档进度。批准和拒绝都必须有非空结果封装，即使实际增量为空 |
| `history` | 基线为 `SHA256("ahadb/base/1" ‖ stream_digest ‖ 基线数据去共同头)`。逐条为 `SHA256("ahadb/record/1" ‖ 前 history ‖ 本条完整编码)` |
| 清单，197 字节 | 共同头、上一清单摘要（基线为全零）、本段终点 position、数据对象摘要、数据对象长度 u32 |
| 检查点，172 字节 | `ahadb/c1`、stream_digest、末清单摘要、终点 position、轮次、记录数、数据对象字节总和，末三项均为 u32 |

## 资源与验证范围

每轮最多 1 MiB 数据对象、1 个清单，段最多 128 条记录。每条链最多 1 份基线及 64 段、1,024 条记录、8 MiB 数据对象。一次日志尾部恢复也受单段大小、条数及全链剩余额度限制。超限返回 `Limit`，不能自动换原点或删除历史。上传每次完整复核，链增长时累计读取成本最坏近似二次增长。这里没有宣称生产吞吐或恢复时间。

`Checkpoint::object_bytes()` 包含该闭包的数据与清单。`Recovery.references` 返回实际读取的键和长度。统计总存储量要合并共享前缀，并另外登记未安装对象、失败重试和独立副本。GC 关闭，无自动回收或无人值守长期容量承诺。适配层仍需核算额外的临时内存、密钥、恢复盘和并发额度。

```bash
cd crates/cloud
cargo +1.101.0 fmt -p ahadb-archive -- --check
cargo +1.101.0 clippy -p ahadb-archive --all-targets --all-features --locked -- -D warnings
cargo +1.101.0 test -p ahadb-archive --locked --lib
```

[独立进程实验](../../../experiments/archive-recovery/README.md)覆盖真实 Turso 增量与原结果。组凭据的跨节点认证、生产状态机落盘、共享日志全组快照、密钥托管、生产调度和真实 S3/TOS 均未在本包验证。禁止据此签发客户端 ACK、解除备份保护或回收日志。
