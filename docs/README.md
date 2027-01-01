# ahadb 文档

[项目入口](../README.md) · [代码来源、PR 与命名](upstream/README.md) · [开发规范](../CONTRIBUTING.md)

## ahadb 设计与实测

- [首版方案](ahadb-v1/README.md)确定共享跨可用区日志与异步归档。[热库持续写入](ahadb-v1/hot-writes.md)列出对象存储短时故障期间的最低服务、容量和故障验收要求。
- [从 M0 到 M7 的执行表](ahadb-v1/roadmap.md) · [状态](ahadb-v1/progress.md) · [版本与候选](ahadb-v1/versions.md) · [网络多路复用和持久化 I/O](ahadb-v1/network-io.md) · [Kubernetes 与两云](ahadb-v1/kubernetes.md)。
- [设计评审与验收顺序](ahadb-v1/review.md)汇总关键反例、剩余工程风险和待测参数。[组件选型](ahadb-v1/components.md)追溯早期 raft-rs 与 RocksDB，核对 TiCSE、TiKV 的固定版本。
- [执行器和事务](ahadb-v1/transactions.md)配套[Turso 双版本实测](ahadb-v1/snapshot-probe.md)。[共享日志状态机](ahadb-v1/quorum.md)定义批准、读屏障、接管和迁移，[协议模型](ahadb-v1/protocol-models.md)可离线复算。
- [Agent 服务与租户](ahadb-v1/service.md)定义 API、任务、查证、权限和向量。[存储与分支](ahadb-v1/storage-lifecycle.md)及[运维与容量](ahadb-v1/operations.md)规定归档、清理、备份和双云故障处理。
- [提交协议与故障矩阵](ahadb-v1/commit-protocol.md)比较对象同步确认和共享多数派日志。[反例](ahadb-v1/failure-model.md)可以离线复算。
- [本次验证](ahadb-v1/verification.md)记录实际编译、故障测试、初次失败和复核范围。[性能](ahadb-v1/performance.md)列出同机成对样本、待测 SLO 与成本计算方法。
- [Mesh 迁移](ahadb-v1/mesh.md)和[原型实验](ahadb-v1/evidence.md)给出 PG 差异、并行写证据和未解决的兼容问题。
- [研究与评审历史](review-2026-12-31/README.md)保留早期 PostgreSQL、SlateDB、SQLite on S3 和 SCAP 的对照。

## 当前继承的对象协议与历史验证

以下 ADR、工程记录和原始证据描述各自的 SCAP 候选。按版本核对源码，旧结论不能自动外推给 ahadb。

| 主题 | 入口 |
| --- | --- |
| 已接受的目标方案 | [对象存储原生方案](architecture/object-storage-native-proposal.md)、[ADR-0020](adr/0020-object-storage-native-authority.md) |
| 当前实际实现 | [对象运行时](engineering/object-runtime.md)、[ADR-0021](adr/0021-object-native-runtime.md) |
| HTTP 与 Node 接入 | [ADR-0023](adr/0023-authenticated-http-and-node-sdk.md)、[服务配置](../crates/ahadb-service/README.md)、[Node SDK](../sdk/node/README.md)、[恢复手册](operations/http-service.md) |
| 名称目录正式候选 | [ADR-0024](adr/0024-named-catalogue-and-permanent-identities.md)、[协议](architecture/name-catalogue-plan.md)、[服务接口](../crates/ahadb-service/catalogue.md)、[真实切点矩阵](../experiments/object-network/catalogue-matrix.md) |
| HTTP／Node 完整本地验收 | [冻结候选、独立审计与限制](engineering/http-service-validation.md)、[机器证据](evidence/http-service-local-2026-11-07.json) |
| 逻辑协议模型 | [N0 验证](engineering/object-authority-n0.md) |
| 当前状态与剩余工作 | [独立事务组提交验证](engineering/group-commit-validation-2026-11-20.md)、[接续交付计划](engineering/sqlite-s3-delivery-plan.md)、[路线图](engineering/roadmap.md) |
| 同库独立事务 group commit | [完整设计与配置](architecture/independent-group-commit.md)、[真实 HTTP/S3/进程合同](../experiments/group-commit/README.md) |
| 接纳归因与相同 seed 对照 | [生命周期诊断实施合同](architecture/admission-lifecycle-diagnostics.md)、[后续容量与优化出口](engineering/admission-capacity-next.md) |
| 组提交上限 8 与 4 | [相同 seed 比较设计与预登记门槛](architecture/group-width-comparison.md)、[本地与CI验收结果](engineering/group-width-validation-2026-11-23.md) |
| SQLite on S3 与 Turso | [文件安全和吞吐](architecture/sqlite-s3-safety-and-throughput.md)、[Turso 分层对照](architecture/sqlite-s3-turso-review.md) |
| 本地执行目录防护验收 | [冻结候选、真实回归与审计范围](engineering/local-storage-validation.md)、[机器证据](evidence/local-storage-guard-2026-11-07.json) |
| SQLite／NFS 边界 | [本地执行文件防护与验证范围](operations/sqlite-storage-safety.md) |
| 后续实施计划 | [名称目录](architecture/name-catalogue-plan.md)、[N1 生命周期与退休合同](engineering/n1-lifecycle-validation-plan.md) |
| 本批原生修复验收 | [ALTER 与保留结果完整本地验收](engineering/native-integrity-validation.md)、[机器证据](evidence/native-integrity-local-2026-11-06.json) |
| 正确性与验证 | [验证规范](engineering/validation.md)、[覆盖率](engineering/testability-and-coverage.md)、[本地源码身份](engineering/local-validation.md) |
| 运行与故障 | [运行说明](operations/runbooks.md)、[故障矩阵](operations/failure-matrix.md) |

旧三节点原型的事实、代码和证据保留在 [重写前的提交](https://github.com/ckanner/scap/tree/4cd99eb3ce404dfa26a8df2536d881f078c9c809)。它们不约束当前格式或 API，也不计作新实现通过的证据。

- [N1 生命周期真实合同验收](engineering/n1-lifecycle-validation.md)：十二场景、完整原结果／进程账本与失败记录。

- [名称目录有界模型验收](engineering/named-catalogue-model.md)：固定意图、永久身份屏障、发布竞争、910 份原始历史摘要及证明范围。
