# ahadb

**面向 Agent 协作的 SQLite 兼容云数据库。** 一个工作区可以有许多独立的 Agent。它们通过各自的身份访问共享数据，提交任务、事件和原始结果。客户端断线后用同一个请求身份查证。空闲库可以释放计算资源，恢复时校验完整的已提交状态。

[完整方案](docs/ahadb-v1/README.md) · [设计评审与验收](docs/ahadb-v1/review.md) · [组件与 Raft 考证](docs/ahadb-v1/components.md) · [本地测量](docs/ahadb-v1/performance.md) · [验证记录](docs/ahadb-v1/verification.md) · [文档索引](docs/README.md)

[执行路线图](docs/ahadb-v1/roadmap.md) · [阶段状态](docs/ahadb-v1/progress.md) · [版本锁定依据](docs/ahadb-v1/versions.md) · [网络与 I/O](docs/ahadb-v1/network-io.md) · [Kubernetes 双云部署](docs/ahadb-v1/kubernetes.md) · [本地集群验收](docs/ahadb-v1/local-cluster.md)

**产品路线 A，提交协议 B。** 优先保证热库低延迟与可用性。多个工作区共享跨可用区的多数派日志，后台将连续日志和检查点归档到 S3 或 TOS。对象存储短时不可用时，[已就绪热库必须在安全容量内继续写](docs/ahadb-v1/hot-writes.md)。当前有两条独立的运行路径。新 [ahadb-node](crates/cloud/node/README.md) 已可运行固定三票的多租户服务，异步归档与断桶长测仍在开发。继承的 ahadb-server 依照对象协议 A 继续同步等待对象发布，作为回归和迁移对照。两者不能同时写同一逻辑库。

**执行与复制分工。** 先用 [Turso Database 验证同库并行事务](docs/ahadb-v1/transactions.md)，用 [TiKV raft-rs 驱动共享日志](docs/ahadb-v1/quorum.md)，首选 Raft Engine 做持久化验证。每个活跃库由一台执行节点并行处理多个事务，另一可用区预热接管。当前 [双版本实验](docs/ahadb-v1/snapshot-probe.md) 已发现快照时机差异。新服务使用已验证的类型化条件写和原结果查证，尚未覆盖通用 SQL 和 Mesh 的全部操作。

## 当前能运行什么

| 范围 | 当前代码 | 后续目标 |
|---|---|---|
| 接入 | 新服务提供 HTTPS、Python 与 Node SDK，支持条件写、查证和取消。旧服务提供已验证的 SQLite 接口 | 工作区发现、动态撤权及 Mesh 业务操作 |
| 并发 | 新服务由一个 SQL 负责人在同库并行执行不冲突的条件写。旧服务单库顺序执行，可选组提交 | 验证长时混合负载与过载公平性 |
| 存储 | 新服务固定三票、本机独立卷，成功回包需要多数派决定和原始结果。旧服务使用不可变对象与 HEAD 条件发布 | 真实跨区、持续归档和断桶容量认证 |
| 恢复 | 新服务能重新选主和隔离重启，旧服务支持快照与恢复到新数据库 | 外部进度、休眠唤醒、受保护分支与跨故障域演练 |
| 迁移 | [合成 PG 在线回切](docs/ahadb-v1/mesh-stop.md)先停写一组，再逐条核对已知请求。另一组仍可写入 | 共享权限、未知请求盘点、真实业务旁路对照 |
| 云 | 本地 S3 兼容端点用于开发和故障验证 | AWS S3 Standard 和火山引擎 TOS 多 AZ 分别验收 |

这是研发原型。使用受测 SQL、参数和事务接口。不要让多个服务进程共享可写数据库文件，也不要在没有查证原请求的情况下重发结果未知的事务。尚无真实云 SLO、生产可用性或 Mesh 切换结论。

## 本地运行新服务

在 Linux 或 macOS 上使用 Rust 1.101.0、Python 3.15.3、Node 26.15.1 和 OpenSSL 3。下面的[三进程验收](clients/README.md)使用临时合成数据和回环 TLS，会故意终止、重启自己创建的节点。只保留测试报告，无需云端身份。

```sh
cargo +1.101.0 build --locked --manifest-path crates/cloud/Cargo.toml --bin ahadb-node
python3 -B clients/interop/cluster.py crates/cloud/target/debug/ahadb-node
```

需要普通项目内容时，在[新安装](crates/cloud/provision/README.md)上按库启用。支持 [Python 与 Node.js](clients/README.md) 互通，内容可单独写入或附带向量。固定任务的读写、查证与订阅仍受项目和主体授权限制。

长期运行前请阅读[节点安装与启动代](crates/cloud/node/README.md)及[凭证与配置](crates/cloud/provision/README.md)。当前原型有固定日志窗口，卷隔离、外部审批和恢复需要运维参与。

## 本地构建已有对象服务

使用 Linux 私有文件系统、Rust 1.90.0、Clang / libclang、C/C++ 工具链和 Node 22.16.0。工具链准备见[开发环境](dev/environment/README.md)。固定的整套离线环境面向 Linux x86_64。Rust 工作区和 SDK 可以分别测试。

```sh
cargo +1.90.0 build --release --locked -p ahadb-service --bin ahadb-server
cargo +1.90.0 test --workspace --lib --bins --all-features --locked -- --test-threads=1
npm --prefix sdk/node test
npm --prefix sdk/node-codec test
python3 -B scripts/check_repo.py
```

服务需要独立的对象存储、明确的 worker 身份、私有缓存和认证配置。按[启动与身份分配](crates/ahadb-service/README.md#启动)初始化，再运行 `./target/release/ahadb-server /absolute/ahadb-service.json`。只在可证明从未发过身份的新桶执行初始分配。已有环境先读[接管手册](docs/operations/http-service.md)。

## 代码导航

- [`ahadb-service`](crates/ahadb-service) 管理接入、调度、网络、准入和进程生命周期。
- [`ahadb-sql`](crates/ahadb-sql) 与 [`ahadb-object-sqlite`](crates/ahadb-object-sqlite) 管理 SQL、参数、原结果和原生执行。
- [`ahadb-object`](crates/ahadb-object) 与 [`ahadb-object-store`](crates/ahadb-object-store) 管理发布、查证、恢复及条件对象操作。
- [`@ahadb/node`](sdk/node) 和 [`@ahadb/node-codec`](sdk/node-codec) 是私有源码包。控制器命令为 `ahadb-owner-controller`。
- [真实组提交及丢盘恢复](experiments/group-commit/README.md)、[服务故障合同](experiments/object-service/README.md)和[覆盖率门槛](docs/engineering/testability-and-coverage.md)分别验证不同层次。

## 项目来源

ahadb 从 [SCAP 主线](https://github.com/ckanner/scap/tree/ed4e40e961b4365eb92355ec2053c6402cc537f1) 延续开发。[归档](docs/upstream/README.md)保留原始提交、历史失败及 78 个 PR 的代码。旧协议魔数、对象键、散列域和 HTTP 字段保持原值。曾通过的历史检查只归属当时的提交。

[参与开发](CONTRIBUTING.md) · [安全报告](SECURITY.md) · [运行边界](docs/operations/failure-matrix.md)。仓库尚未授予通用开源分发许可，第三方依赖保留各自许可。
