# 组件决策与可重现版本

2027-01-01 UTC · [架构决策](README.md) · [源码证据](components.md) · [多路复用与 I/O](network-io.md) · [部署矩阵](kubernetes.md)

## 取样准则

先查官方发布与源代码，再按可部署目标锁定。下表是候选输入，不能代替实际 Cargo.lock、镜像摘要、测试编译器或验收。编译依赖用确切发行版或完整 commit；预览版、更新上游、客户端兼容矩阵只进对照。每轮升级保存变化原因、影响闭包、二进制、格式回退与故障差分。cli 工具和原生依赖亦然。

| 类别 | 核验结果与用途 | 第一轮限制 |
|---|---|---|
| Rust | [1.101.0 稳定版](https://blog.rust-lang.org/2026/12/24/Rust-1.101.0/)，edition 2024、resolver 3。[2027-01-01 nightly](https://static.rust-lang.org/dist/2027-01-01/channel-rust-nightly.toml) 配 [cargo-llvm-cov 0.9.4](https://crates.io/crates/cargo-llvm-cov/0.9.4) 收集分支 | 已在独立工具目录安装并核实 rustc 提交 `4fe83d837` 和 `6537fe452`。nightly 只用于测量。旧对象工作区仍用 [1.90.0](../../rust-toolchain.toml) 和既有覆盖组合，保留原门槛 |
| 切点签名 | 2027-01-02 UTC 复查 [crates.io 索引](https://index.crates.io/aw/s-/aws-lc-rs) 的 aws-lc-rs 1.20.0，复用已锁定实现。[对应上游源码](https://github.com/aws/aws-lc-rs/blob/e322e42f8a70793b80699be5cfba8addb5ab66f1/aws-lc-rs/src/ed25519.rs)与本地发行包的模块字节相同。 | 使用严格 PKCS#8 导入、Ed25519 签名与校验。私钥不进入部署清单，独立批准与 [恢复约束](../../crates/cloud/rotation/attestation.md) 须共同满足。 |
| 批次摘要 | [sha2 0.11.3](https://docs.rs/sha2/0.11.3/sha2/)，[锁文件](../../crates/cloud/Cargo.lock)和[独立测试向量](../../crates/cloud/decision/src/tests.rs) | 绑定前态、顺序和字段，不能证明 SQL 执行、权限或落盘 |
| Mesh 参考库 | [PostgreSQL 18.7、19.0](https://www.postgresql.org/support/versioning/) 分别对应 Mesh 本地 CI 主版本与当前新主版本。使用 [pg 8.23.1](https://www.npmjs.com/package/pg/v/8.23.1) 和 [Linux 源码固定校验](../../.github/workflows/cloud-native.yml) | 仅作独立合成 SQL 对照。CI 不接入现有实例，不运行扩展或迁移 |
| SQL | [turso_core 0.8.4](https://crates.io/crates/turso_core/0.8.4)，[源码](https://github.com/tursodatabase/turso/tree/72eafab83fee6ad5876657c5861b1fc9e5a39ec1) | 0.9.0-pre.13 的[快照行为](snapshot-probe.md)有变化。先验证小补丁和隔离的增量发布，拒绝无人维护的长期内核分支 |
| 共识 | [raft-rs 0.7.0](https://github.com/tikv/raft-rs/releases/tag/v0.7.0) 是发布号。`raft` 与 `raft-proto` 优先使用 [TiKV 锁定的 975ce718](https://github.com/tikv/tikv/blob/53f21a71e3d81a098c910da18b84b6e928ae07fb/Cargo.lock#L5970-L5987) | 不混不同 revision 的消息结构。先验证旧 leader、ReadIndex、新任期屏障、重复投递、混版及快照 |
| 多组日志 | 首选 [Raft Engine e7a2224b](https://github.com/tikv/raft-engine/tree/e7a2224be8a097a28280d19fe4b2ba1f0f7193e9)，同版本号 0.4.2 的 [55bccdea](https://github.com/tikv/raft-engine/tree/55bccdea42718ab2b4f90cdd9068da53b6bf4c39) 做差分 | 选修复后提交的缘由见下文。旧实现 [rocksdb 0.24.0](https://crates.io/crates/rocksdb/0.24.0)，新对照 [0.25.0](https://crates.io/crates/rocksdb/0.25.0) |
| 云原生 KV | [SlateDB 0.19.0](https://github.com/slatedb/slatedb/tree/v0.19.0) 的隔离验证。TiCSE 取样 [dec6b305](https://github.com/pingcap/ticse/tree/dec6b305a90295375cd18fa7bbf7a48511a99ea6) | 首版不绑定 TiDB、PD、Region 或第三套写权威。[TiCSE 对照](ticse.md)说明 rfengine 与 kvengine |
| 网络和 I/O | Tokio 1.55.1、hyper 1.13.1、axum 0.8.9、tonic 0.14.11、prost 0.14.6、rustls 0.23.49。流量隔离、HTTP/2、背压、线程模型和替代实验见[网络设计及逐项来源](network-io.md) | 新依赖与 A 锁存在解析差异。新内核独立工作区放在 `crates/cloud`，旧入口不跟随实验升级。工作区边界不构成覆盖豁免 |
| 对象存储 | 首选 [object_store 0.14.3](https://crates.io/crates/object_store/0.14.3) 对照当前 0.14.2，必要时比较 [AWS S3 Rust SDK 1.168.0](https://crates.io/crates/aws-sdk-s3/1.168.0) 和 [OpenDAL 0.60.0](https://crates.io/crates/opendal/0.60.0) | 各自单独证明条件写、完整性与故障恢复。TOS 原生接口或显式适配按实测选择，不凭兼容标识推定 |
| 接口与开发工具 | [Node LTS 26.15.1](https://nodejs.org/dist/index.json)、[Python 3.15.3](https://www.python.org/downloads/) 是新客户端验证目标。JSON 参考 [serde 1.0.230](https://crates.io/crates/serde/1.0.230) / [serde_json 1.0.158](https://crates.io/crates/serde_json/1.0.158) | Node 24.22.1 另测 Mesh，既有 A 流水线的 22.16.0 保持。兼容性按真实应用版本单独确认。协议字节与签名字节有明确格式，不能依赖默认序列化顺序 |
| 平台 | [Kubernetes 版本与支持窗口](kubernetes.md)、Helm 4.3.3、kind 0.33.0 | EKS 与 VKE 共同目标 1.36。开通前按地域和日期核对托管版本、CSI、卷类型，不以最新社区版本代替共同支持集 |
| 交付 | [checkout v7.0.1](https://github.com/actions/checkout/releases/tag/v7.0.1)、[upload-artifact v7.0.2](https://github.com/actions/upload-artifact/releases/tag/v7.0.2)、[setup-node v7.2.0](https://github.com/actions/setup-node/releases/tag/v7.2.0) | 新工作流固定 commit，验证托管 runner 支持。既有 A 单独升级，无权通过更新环境悄悄更改旧性能基线 |

## Raft Engine 的一次真实选型分歧

在 [55bccdea 的 write](https://github.com/tikv/raft-engine/blob/55bccdea42718ab2b4f90cdd9068da53b6bf4c39/src/engine.rs#L142-L145) 中，空批直接成功。[sync](https://github.com/tikv/raft-engine/blob/55bccdea42718ab2b4f90cdd9068da53b6bf4c39/src/engine.rs#L234-L238) 恰好传入空批。这样，异步写再调用 sync 不能充当持久屏障。[修复后](https://github.com/tikv/raft-engine/blob/e7a2224be8a097a28280d19fe4b2ba1f0f7193e9/src/engine.rs#L147-L161)的[显式同步](https://github.com/tikv/raft-engine/blob/e7a2224be8a097a28280d19fe4b2ba1f0f7193e9/src/engine.rs#L246-L259)直接进入日志实现。即使采用新提交也优先使用非空批同步写，成功后才释放依赖其持久化的消息。实际错误可能触发 panic，日志进程须停止相应卷的全部服务并严格恢复，不能捕获后继续确认。

上线前记录每组追加字节、实际同步次数、同步错误、进程退出前后末端。必须另测新文件创建、目录持久化、预分配零尾、撕裂写、盘满、真实断电及独立卷恢复。进程退出后在同一台机器重开会复用内核页缓存。

## SlateDB 的去留标准

[自定义 WAL 入口](https://github.com/slatedb/slatedb/blob/v0.19.0/slatedb/src/db/builder.rs#L285-L291)已存在。[WAL 初始化](https://github.com/slatedb/slatedb/blob/v0.19.0/slatedb/src/wal/mod.rs#L153-L164)涉及写者隔离和重放。[打开写实例](https://github.com/slatedb/slatedb/blob/v0.19.0/slatedb/src/db/builder.rs#L579-L594)仍加载对象清单。调用方提供序列号时要满足[严格递增的顺序要求](https://slatedb.io/docs/design/writes/)，不能混用各组局部 index。

T12 先给同一份已批准决定日志接独立派生索引，再对照缓存命中、冷开、后台压缩、断桶重启和恢复结果。分别阻断 GET、PUT、全断和超时，在每种情形杀掉活跃实例。不能靠桶恢复前无法完成的打开动作接管。即使 KV 合格，也仍需证明 SQL 语义、索引、快照、约束与恢复成本。与 Turso 叠加增加第二份权威、降低断桶承诺或放大资源超出预算时，保留实验结论并退出主路径。

## 复核入口

按[官方稀疏索引格式](https://doc.rust-lang.org/cargo/reference/registry-index.html)读取每包非 yanked 条目、稳定语义版本、rust_version、特性与依赖。Rust 官方发布清单核对公布的 SHA-256 后用指定版本执行 `rustc -Vv`。以 [Node 官方索引](https://nodejs.org/dist/index.json) 的 LTS 字段和 Python 稳定发行列表核验。Git 依赖对照上游完整 SHA、工作区 Cargo.lock 与实际二进制，不能只比较包名。定期或供应链事件发生时由维护者发升级 PR，重新核查发布、回退和受影响的证据。
