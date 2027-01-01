# ahadb

**面向 Agent 协作的 SQLite 兼容云数据库。** 一个工作区可以有许多独立的 Agent。它们通过各自的身份访问共享数据，提交任务、事件和原始结果。客户端断线后用同一个请求身份查证。空闲库可以释放计算资源，恢复时校验完整的已提交状态。

[技术方案](docs/ahadb-v1/README.md) · [提交协议比较](docs/ahadb-v1/commit-protocol.md) · [本地测量](docs/ahadb-v1/performance.md) · [验证记录](docs/ahadb-v1/verification.md) · [文档索引](docs/README.md)

**正在讨论的选择**　已实现的对象协议可从桶内恢复已确认事务。面向高频热库，建议对照验证共享的跨可用区多数派日志和异步归档。后者让普通小写入可以不等桶，但最新事务的恢复需要保住日志副本。两条路径的故障边界和冻结标准见[方案](docs/ahadb-v1/README.md)。

## 当前能运行什么

| 范围 | 当前代码 | 后续目标 |
|---|---|---|
| 接入 | Rust HTTP 服务，Node 客户端，独立请求身份和结果查证 | Python、批量事务、权限化的工作区接口 |
| 并发 | 支持多进程客户端并发请求。单库 writer 顺序执行 SQL，可选独立事务组提交，默认关闭 | 首个产品版本必须证明不同行的写事务真正在提交前并行执行 |
| 存储 | 原生 SQLite 使用 Linux 私有执行目录。不可变对象经校验后条件更新单库 HEAD，再完成本地发布 | 对照对象存储同步提交与跨可用区共享日志，按恢复与延迟合同选型 |
| 恢复 | 显式接管、已保留结果、快照与恢复到新数据库 | 自动故障接管、休眠唤醒、受保护分支、时间点恢复 |
| 云 | 本地 S3 兼容端点用于开发和故障验证 | AWS S3 Standard 和火山引擎 TOS 多 AZ 分别验收 |

这是研发原型。使用受测 SQL、参数和事务接口。不要让多个服务进程共享可写数据库文件，也不要在没有查证原请求的情况下重发结果未知的事务。尚无真实云 SLO、生产可用性或 Mesh 切换结论。

## 本地构建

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
