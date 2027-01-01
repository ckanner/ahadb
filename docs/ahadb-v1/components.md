# 技术选型与早期 Raft 实现考证

2027-01-01 UTC · [总方案](README.md) · [执行器](transactions.md) · [多数派日志](quorum.md) · [TiCSE 机制](ticse.md) · [评审](review.md) · [T14 集成决定](engine-gate.md)

**Turso Database 处理单库并行 SQL 事务，TiKV 的 `raft-rs` 提供复制顺序，优先验证 TiKV Raft Engine。** 日志节点复用给多个库，采用有界的持久元数据。RocksDB 是本地持久化对照，SlateDB 是对象存储 KV 对照。ahadb 负责请求身份、结果和增量的原子决定以及热备、归档和租户隔离。下文区分历史版本与[本轮官方版本和锁定决策](versions.md)，候选不代表已集成。

## 1. 那个 Raft 库究竟是什么

最早设计考虑 OpenRaft。[ADR-0006](https://github.com/ckanner/ahadb/blob/4cd99eb3ce404dfa26a8df2536d881f078c9c809/docs/adr/0006-raft-rs-consensus-library.md) 改选 `tikv/raft-rs`。随后[实际锁文件](https://github.com/ckanner/ahadb/blob/4cd99eb3ce404dfa26a8df2536d881f078c9c809/Cargo.lock#L1589-L1610)的 `raft` 和 `raft-proto` 均为 `0.7.0`，源提交 `ad13f3d90780f53aea2488c6a4b76c0d334bf136`，与 [TiKV v8.5.8](https://github.com/tikv/tikv/blob/a1fdd6a59bb9c8a282c15677e1894501a52425cf/Cargo.lock#L6027-L6044) 一致。**早期做过真正的多进程复制、SQL 持久回执、快照追赶和投票成员更换。** 见[本机隔离复核与三个 revision 的对照](raft-replay.md)。

最后同时保留这些实现和新对象路线设计的主线树是 [4cd99eb](https://github.com/ckanner/ahadb/tree/4cd99eb3ce404dfa26a8df2536d881f078c9c809/crates)。[ADR-0020](https://github.com/ckanner/ahadb/blob/4cd99eb3ce404dfa26a8df2536d881f078c9c809/docs/adr/0020-object-storage-native-authority.md) 改变了持久性目标，[fa3866c](https://github.com/ckanner/ahadb/commit/fa3866ca0f88deefee949b532ac09209b852b195) 随后以对象权威原型替换运行时。[对象工作区](../../Cargo.toml) 保留五个生产 crate。独立的 [cloud 工作区](../../crates/cloud/Cargo.toml) 从[决策账本](decision.md)开始。当前 [原生 SQLite 适配](../../crates/ahadb-object-sqlite/Cargo.toml) 链接 `libsql-sys@d8bc862`。现行 A 的代码、PR 和验证继续保留。

| 上游 PR 与主线节点 | 能找回的资产 | 对新实现的处置 |
|---|---|---|
| #2–3 · `910d15e`、`f41f6b5` | [集成约束](https://github.com/ckanner/ahadb/blob/4cd99eb3ce404dfa26a8df2536d881f078c9c809/docs/engineering/raft-rs-integration.md)、RPC 编解码边界 | 重用测试向量、错误分类。新网络和磁盘格式显式版本化 |
| #4–6 · `1607b0f` 至 `56a84c2` | [持久 store](https://github.com/ckanner/ahadb/blob/4cd99eb3ce404dfa26a8df2536d881f078c9c809/crates/scap-raft-store/src/lib.rs#L342-L356)、[串行 driver](https://github.com/ckanner/ahadb/blob/4cd99eb3ce404dfa26a8df2536d881f078c9c809/crates/scap-raft-driver/src/lib.rs#L605-L690)、cell 决定 | 复核 Ready / LightReady 顺序、持久前缀与重启反例。保留每组单线程状态变迁，换掉整组镜像事务 |
| #7–11 · `0a4e79e` 至 `bd5d97e` | SQLite、[mTLS 传输](https://github.com/ckanner/ahadb/blob/4cd99eb3ce404dfa26a8df2536d881f078c9c809/crates/scap-raft-transport/Cargo.toml)、[有界运行时](https://github.com/ckanner/ahadb/blob/4cd99eb3ce404dfa26a8df2536d881f078c9c809/docs/engineering/raft-network-runtime.md)、SDK、冷归档、隔离 worker | 移植互认证、限流和故障断点的测试思路。旧 SQL 帧、冷库及网络协议不能直接解释 Turso 数据 |
| #12 · `662f041` | [持久 learner 与联合成员替换](https://github.com/ckanner/ahadb/blob/4cd99eb3ce404dfa26a8df2536d881f078c9c809/docs/engineering/membership-operations.md) | 用四进程复验重启、追平、移除、旧节点返回。补三 AZ 和真正的独立卷 |
| #13–15 · `b9f5128` 至 `f14b03d` | 基线折叠、旧格式拒绝、查证结果、显式退休 | 复用历史故障序列。改为按库、主体分窗，业务去重、管理回执和存储保留分别计量 |
| #16、#18、#19 | 对象协议和可重放反例 | 保留为 A 及 B 的归档校验参考。不可把每笔 HEAD 更新搬入 B |
| [#17 独立草稿](https://github.com/ckanner/ahadb/commit/9119534e824b67b7777e2db92670c37a86adc13f) | 按库管理版本设想，未合入上述主线 | 单独评估，避免将它当作主线已经消除了管理上限的证据 |

**为什么不能直接回退到那次提交。** [旧实验](https://github.com/ckanner/ahadb/blob/4cd99eb3ce404dfa26a8df2536d881f078c9c809/docs/engineering/g0-evidence.md#L791-L847)记载成员替换 8/8，135 条见证无丢失，也记录故障后仅 228/240 成功、计时误差和管理记录耗尽。一次实验通过不构成跨 AZ 证明。旧上限是每组 32 库、每库 256 KiB、每窗口 128 请求、整组 4,096 条行政记录。最后一项耗尽会堵住必要恢复。[上层 store](https://github.com/ckanner/ahadb/blob/4cd99eb3ce404dfa26a8df2536d881f078c9c809/crates/scap-raft-store/src/lib.rs#L342-L356) 每次复制、校验和编码整个状态。[底层 Rocks](https://github.com/ckanner/ahadb/blob/4cd99eb3ce404dfa26a8df2536d881f078c9c809/crates/scap-raft-rocks/src/lib.rs#L242-L294) 已按变化块构造同步 WriteBatch。即使磁盘只改少量键，CPU 与临时内存仍可能随全组增长。新设计按键增量更新，用恢复核验和后台巡检补足全量检查。本轮从旧源码隔离构建验证，未把历史性能数字算作新测量。

本地复核不切换工作树。上游编号对应[保留的导入标签](../upstream/README.md)。

```sh
git log --first-parent --oneline fa3866c
git show 4cd99eb:docs/adr/0006-raft-rs-consensus-library.md
git show 4cd99eb:Cargo.lock | rg -A 3 '^name = "(raft|raft-proto|rocksdb|protobuf)"'
git show 4cd99eb:crates/scap-raft-driver/src/lib.rs | sed -n '605,690p'
git show 4cd99eb:docs/engineering/g0-evidence.md | sed -n '791,847p'
git log -1 --oneline upstream/scap/pr/17
```

## 2. TiCSE、TiKV 与旧代码各自装了什么

取样固定源码和锁文件。分支会继续变化，`0.7.0` 这个版本号无法区分下表的 Raft 实现。下列短 ID 都可由右侧链接解析到完整提交。

| 对象 | 一致性库 | 节点存储 | 接口和配套 |
|---|---|---|---|
| [SCAP 旧主线](https://github.com/ckanner/ahadb/blob/4cd99eb3ce404dfa26a8df2536d881f078c9c809/Cargo.lock#L1589-L1610) | `raft/raft-proto@ad13f3d9` | [registry rocksdb 0.24.0](https://github.com/ckanner/ahadb/blob/4cd99eb3ce404dfa26a8df2536d881f078c9c809/Cargo.lock#L1762-L1767)，[librocksdb-sys 0.17.3+10.4.2](https://github.com/ckanner/ahadb/blob/4cd99eb3ce404dfa26a8df2536d881f078c9c809/Cargo.lock#L1132-L1135) | [protobuf 2.28.0](https://github.com/ckanner/ahadb/blob/4cd99eb3ce404dfa26a8df2536d881f078c9c809/Cargo.lock#L1518-L1521)，外层 tonic / prost，内部 Raft bytes |
| [TiKV v8.5.8](https://github.com/tikv/tikv/blob/a1fdd6a59bb9c8a282c15677e1894501a52425cf/Cargo.lock#L6027-L6047) | `ad13f3d9` | `raft-engine@3d844051` | 旧代码选 Raft 提交的来源。未继承完整 TiKV 依赖树 |
| [pingcap/ticse，dec6b305](https://github.com/pingcap/ticse/blob/dec6b305a90295375cd18fa7bbf7a48511a99ea6/Cargo.lock#L8213-L8230) | `0d01b203` | 仓内 [rfengine 0.0.1](https://github.com/pingcap/ticse/blob/dec6b305a90295375cd18fa7bbf7a48511a99ea6/Cargo.lock#L8895-L8909)，另有 kvengine | [grpcio 0.10.4，cse 分支](https://github.com/pingcap/ticse/blob/dec6b305a90295375cd18fa7bbf7a48511a99ea6/Cargo.lock#L4628-L4631)、[kvproto d80b6c5](https://github.com/pingcap/ticse/blob/dec6b305a90295375cd18fa7bbf7a48511a99ea6/Cargo.lock#L5912-L5915)、[yatp 64ccad68](https://github.com/pingcap/ticse/blob/dec6b305a90295375cd18fa7bbf7a48511a99ea6/Cargo.lock#L13618-L13621) |
| [tikv/tikv，53f21a71](https://github.com/tikv/tikv/blob/53f21a71e3d81a098c910da18b84b6e928ae07fb/Cargo.lock#L5970-L6031) | `975ce718` | [raft-engine 0.4.2](https://github.com/tikv/tikv/blob/53f21a71e3d81a098c910da18b84b6e928ae07fb/Cargo.lock#L5984-L5987)，另有 [tikv/rust-rocksdb 0.3.0](https://github.com/tikv/tikv/blob/53f21a71e3d81a098c910da18b84b6e928ae07fb/Cargo.lock#L6698-L6701) | [grpcio 0.10.4](https://github.com/tikv/tikv/blob/53f21a71e3d81a098c910da18b84b6e928ae07fb/Cargo.lock#L3493-L3496)、[kvproto a97a75c](https://github.com/tikv/tikv/blob/53f21a71e3d81a098c910da18b84b6e928ae07fb/Cargo.lock#L4409-L4412)、[yatp 9fcf102b](https://github.com/tikv/tikv/blob/53f21a71e3d81a098c910da18b84b6e928ae07fb/Cargo.lock#L10023-L10026) |

- **`raft-rs`** 提供状态转移、选举、复制、读屏障和配置变化的协议核心。应用程序用 `RawNode` 驱动、实现 `Storage`、持久化、网络、快照和调度。单独依赖它不会创建三节点服务。
- **`tikv/raft-engine`** 是本机多组日志引擎。TiKV 有自己的 [raft_log_engine 适配层](https://github.com/tikv/tikv/blob/53f21a71e3d81a098c910da18b84b6e928ae07fb/components/raft_log_engine/Cargo.toml)。[上游说明](https://github.com/tikv/raft-engine/blob/55bccdea42718ab2b4f90cdd9068da53b6bf4c39/README.md#L21-L47)显示索引和 KV 常驻内存、顺序写、同步合批和调用方负责回收。大结果账本不能无限塞进它的内存 KV。[Cargo 清单](https://github.com/tikv/raft-engine/blob/55bccdea42718ab2b4f90cdd9068da53b6bf4c39/Cargo.toml#L54-L95)里 `kvproto` 和 `raft` 出现在开发依赖。下游解析时仍须核对工作区根的 patch 和最终锁文件。
- **TiCSE `RfEngine`** 是另一套实现。[清单](https://github.com/pingcap/ticse/blob/dec6b305a90295375cd18fa7bbf7a48511a99ea6/components/rfengine/Cargo.toml#L14-L34) 依赖内部 kvengine、文件系统和协议等。区分[本地写日志机制](https://github.com/pingcap/ticse/blob/dec6b305a90295375cd18fa7bbf7a48511a99ea6/doc/features/rfengine_design.md)与[异步上传任务](https://github.com/pingcap/ticse/blob/dec6b305a90295375cd18fa7bbf7a48511a99ea6/components/rfengine/src/dfs_worker.rs#L318-L347)。[TiDB X 架构](https://docs.pingcap.com/tidbcloud/tidb-x-architecture/)也区分本地 WAL 和后台持久化到对象存储。我们采用这种分工，另行定义 ahadb 的 ACK 和保留协议。
- **RocksDB** 在本方案仅供日志节点按键持久化。用户表、SQL 索引和快照隔离由 Turso 管理。TiKV 的 Rocks 绑定与旧原型的 registry 包来自不同代码库。用同一名称推断编译、格式或恢复兼容会出错。

## 3. 首轮候选与推翻条件

| 边界 | 第一选择与证据 | 改选所需证据 |
|---|---|---|
| SQL 执行 | [turso_core 0.8.4，MIT](https://github.com/tursodatabase/turso/blob/72eafab83fee6ad5876657c5861b1fc9e5a39ec1/Cargo.toml#L102-L115)，固定 `72eafab83fee6ad5876657c5861b1fc9e5a39ec1`。用过的版本有[本地探针](evidence.md) | 私有可见性、逐请求绑定、约束、恢复或长稳无法满足时阻止放行。小范围上游补丁优先，评估替代内核须通过同一组测试。普通 SQLite 继续作语义参照 |
| 共识 | 对照先跑旧 `ad13f3d9`，新驱动优先验证 TiKV 取样的 `975ce718a4116b43a9491d90292bb4183f1c65d4`。两个包同一 rev | 边界兼容、崩溃、混版本、读和成员变更差分过关才冻结。OpenRaft 保留评估记录，不并行维护两套协议 |
| 单机持久化 | [raft-engine@e7a2224b](https://github.com/tikv/raft-engine/blob/e7a2224be8a097a28280d19fe4b2ba1f0f7193e9/src/engine.rs#L147-L161) 非空同步批，独占卷，严格恢复，应用进度与可回放前缀相符 | [同名版本的同步差异](versions.md)必须覆盖。RocksDB 0.25.0 做单引擎增量对照，历史 0.24.0 保留；严禁靠降低刷盘强度取胜 |
| 内部 RPC | [Tokio、tonic、prost、rustls](network-io.md) 按当前版本固定。独立控制、复制、快照连接。旧原型只作[对照](https://github.com/ckanner/ahadb/blob/4cd99eb3ce404dfa26a8df2536d881f078c9c809/crates/scap-raft-transport/Cargo.toml) | mTLS、背压和 CPU 分析证明传输瓶颈后，再评估替代。当前无需引入完整 Region、PD、kvproto 及跨分片 2PC |
| 运行时 | Tokio 负责有界网络与计时，专用 CPU worker 做 SQL，磁盘同步与快照隔离。任务按库有序，按租户计费 | 参考 [TiCSE 的队列](https://github.com/pingcap/ticse/blob/dec6b305a90295375cd18fa7bbf7a48511a99ea6/components/tikv_util/src/yatp_pool/active_keyspace.rs#L271-L304)，先测等待与公平性。Rust 线程池本身不提供租户保证 |
| 云对象 | 单独验证 0.14.3。在[现有 object_store 0.14.2 适配](../../crates/ahadb-object-store/Cargo.toml)之外增加 provider 能力协商。AWS S3 Standard 与火山 TOS 标准多 AZ 各自认证 | 若 TOS 兼容入口不能证明条件语义，接原生 API。两端均须通过[归档与云端验收](storage-lifecycle.md) |
| 向量 | 先用同事务的行与定长向量，服务端精确距离与过滤。ANN 作为可丢弃派生物 | 只有过滤、删除、授权、召回、恢复、内存与延迟均满足目标，才选具体 ANN 库。暂不另立向量写权威 |
| 控制面 | 复用同一 Raft 实现，独立目录组和资源池。库内屏障落在数据组 | 目录故障不影响具备当前权限证明的已有热库。新增外部协调服务须证明能解决已测瓶颈 |

### 共识升级有一个可观察的行为差异

目标提交 [#604](https://github.com/tikv/raft-rs/commit/975ce718a4116b43a9491d90292bb4183f1c65d4) 涉及 leader 刚当选时的 ReadIndex。读[配置](https://github.com/tikv/raft-rs/blob/975ce718a4116b43a9491d90292bb4183f1c65d4/src/config.rs#L102-L141)和[处理分支](https://github.com/tikv/raft-rs/blob/975ce718a4116b43a9491d90292bb4183f1c65d4/src/raft.rs#L2229-L2297)可见，尚未提交本任期条目时，本地读可能被丢弃，转发读可暂存，仍受容量和上下文限制。驱动必须等本任期准备完成、匹配非空唯一上下文、处理超时和换主，不能把成功调用 `read_index` 当作可读凭证。

[历史驱动 read_index](https://github.com/ckanner/ahadb/blob/4cd99eb3ce404dfa26a8df2536d881f078c9c809/crates/scap-raft-driver/src/lib.rs#L522-L553)已显式调用 `commit_to_current_term()`，同时限制自己的等待读和 Raft 内部队列，使用实例相关前缀加单调票号。建议保留这三个保护。原实现只接收本地 leader 发起的读取，候选如新增转发读，需要单独测转发缓存溢出、上下文碰撞和换主取消。

### 两种节点存储怎样公平比较

先做同一条增量日志和同一份故障脚本。RocksDB 的目标是把同一个持久步骤内的状态放在一个原子批里。Raft Engine 评估两种布局。仅放日志和有界元数据，大账本可以从受保护快照加确定日志重建。若另放一个 KV 引擎，则每次先持久化可重放的日志，再把应用结果和 applied 原子落入 KV，未被可恢复快照覆盖的区间不能裁掉。重启从实际已应用前缀恢复，拒绝指向缺失日志的进度。**不假设两个目录之间存在原子提交。**

测试 1、64、1,024 组共盘，冷热混合、一个热库独占、一个慢租户、一份待追赶快照。固定每笔有效载荷、三副本同步策略、初始容量和安全线。按实际新增字节与回收量核对写放大。观察成功事务/秒、P99/P99.9、CPU、常驻内存、实际刷盘次数、物理写入、回收停顿、重放时长、磁盘接近水位时的可用性。建议预先登记改选门槛，在主要瓶颈档位成本或尾延迟至少改善 20%，其他关键目标不退化，恢复、资源隔离和维护复杂度可接受。20% 是讨论参数，没有测量结论。

## 4. 编译和版本边界

1. **锁文件与工具链。** [ahadb](../../rust-toolchain.toml) 固定 Rust 1.90.0。Turso [该版本工具链](https://github.com/tursodatabase/turso/blob/72eafab83fee6ad5876657c5861b1fc9e5a39ec1/rust-toolchain.toml) 和[本地实验](evidence.md)工具链不同。[TiKV](https://github.com/tikv/tikv/blob/53f21a71e3d81a098c910da18b84b6e928ae07fb/rust-toolchain.toml) 与 [TiCSE](https://github.com/pingcap/ticse/blob/dec6b305a90295375cd18fa7bbf7a48511a99ea6/rust-toolchain.toml) 使用自己的 nightly。先在稳定版按实际目标架构做最小构建，记录编译器、clang、原生库、特性展开与补丁来源。不能从上游 workspace 能编译推导本项目可锁定。
2. **特性与许可证。** 检查 [Turso 默认特性](https://github.com/tursodatabase/turso/blob/72eafab83fee6ad5876657c5861b1fc9e5a39ec1/core/Cargo.toml#L19-L46)，只开启已测的文件、JSON 等功能。依赖变动要复核许可证、通知、维护状态与供应来源。保留归属及补丁清单。上游 MIT 或 Apache-2.0 不能替代[SCAP 代码对外分发条件的确认](../upstream/README.md)。
3. **编解码。** [raft-proto](https://github.com/tikv/raft-rs/blob/975ce718a4116b43a9491d90292bb4183f1c65d4/proto/Cargo.toml#L15-L27) 的 protobuf-codec 使用 2.x，另一项 prost-codec 使用 0.11。TiKV 和 TiCSE 的锁文件均包含 [PingCAP 的 2.8 分支](https://github.com/tikv/tikv/blob/53f21a71e3d81a098c910da18b84b6e928ae07fb/Cargo.lock#L5784-L5787)，旧 SCAP 是 registry 2.28。优先复核旧选择，评估维护和替换成本。外层 RPC 只交换受限 bytes，内部唯一版本编解码，避免混用 prost 类型。录制跨版二进制样本，未知关键字段及不兼容版本拒绝。
4. **升级。** 版本独立记录 `wire / consensus codec / log store / command / SQL engine / recovery profile / archive / client API`。新读端先行，所有投票者、候选接管者和恢复工具证明可读再提交功能开关。首份新格式写入后禁止回退给只能读旧格式的程序。升级和退役都需从独立副本还原验证。

## 5. 建议在本仓库的分工

下面是候选模块边界，名字不表示已经创建 crate。按依赖从下往上测试，实验只装配生产模块。对外不泄露 RawNode、RocksDB 或 Turso 的内部类型。

| 模块 | 拥有的状态或接口 | 依赖方向 |
|---|---|---|
| `protocol`、`state` | 版本化值、请求身份、预算、纯决定函数、归档与迁移规则 | 不读时钟、网络、SQL 和本机磁盘 |
| `log-store`、`raft-driver`、`peer` | 原子持久写、Ready、快照、成员、受限消息 | 通过有序条目调用 state，不能执行用户 SQL |
| `log-service` | 共享调度、提交、查证、ReadIndex、变更流 | 依赖 driver 和 state，单独部署在有持久卷的节点 |
| `engine-turso`、`tx` | 私有执行、封组、冲突、结果、应用和只读快照 | 依赖 protocol，调用 log-service，不能自行宣布提交 |
| `archive`、`restore` | 分段、基线、独立校验、恢复、保留、回收 | 依赖对象适配和日志读写接口，不能直接安装根 |
| `catalog`、`gateway`、`scheduler` | 创建、放置、认证、资源隔离、HTTP、计量 | 管理命令也须由目标日志组确认 |
| `sdk/node`、Python 客户端、Mesh 适配 | 首次发送前持久身份、查证、游标、业务差分 | 只依赖公开合同，不能持有节点凭据 |

当前 [ahadb-sql](../../crates/ahadb-sql/Cargo.toml)、[ahadb-object](../../crates/ahadb-object/Cargo.toml)、[ahadb-service](../../crates/ahadb-service/Cargo.toml) 的输入限制、结果语义、服务测试可以逐项复用。A 的对象格式和恢复入口独立维护。先对照旧测试构建 B，任何原型通过项都不能抵扣 B 的单元覆盖、分布式恢复或真实云认证。
