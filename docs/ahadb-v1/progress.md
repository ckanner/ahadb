# ahadb 实施进度

[阶段与任务](roadmap.md) · [Milestones](https://github.com/ckanner/ahadb/milestones) · [评审问题](review.md) · [历史实验](verification.md)

2027-01-01 UTC，M0 方案送审时的快照。分支合入、单机通过、云上认证、Mesh 替换四种状态分别核验。当前生产切换结论为 **未准入**。

| 阶段 | 状态 | 已有证据 | 下一项必须通过的检查 |
|---|---|---|---|
| [M0](https://github.com/ckanner/ahadb/issues/2) | 复核中 | [#1](https://github.com/ckanner/ahadb/pull/1) 的候选 983b28b 网络和服务夹具 439 项本地通过；[#10](https://github.com/ckanner/ahadb/pull/10) 的 f949e1c 工具 81 项通过，425/425 语句、196/196 分支。设计、版本及原始证据分别归档 | 各 PR 的最终树、完整 Linux 证据和两轮审查。许可证未授予，不发布软件包 |
| [M1](https://github.com/ckanner/ahadb/issues/3) | 隔离验证中 | [旧 Raft 差分](raft-replay.md)、[快照实验](snapshot-probe.md)、[协议反例](protocol-models.md)。Mesh 本地 SQL、内核和日志探针分支单独送审 | T10–T14 逐项验收，旧原型和内核单测不能证明新协议可用 |
| [M2](https://github.com/ckanner/ahadb/issues/4) | NOT_RUN | 新三副本提交链尚无端到端证据 | 持久多数派、拒绝旧负责人、查证与崩溃恢复 |
| [M3](https://github.com/ckanner/ahadb/issues/5) | NOT_RUN | 已有服务只支持对象协议 A | 新运行时多主机、多租户、并行事务与 SDK 验收 |
| [M4](https://github.com/ckanner/ahadb/issues/6) | NOT_RUN | 已有对象合同作为负对照 | 连续归档、断桶换主、配额耗尽、恢复与回切 |
| [M5](https://github.com/ckanner/ahadb/issues/7) | NOT_RUN | Kubernetes 拓扑已设计 | 本地集群、EKS/S3、VKE/TOS 分别核验 |
| [M6](https://github.com/ckanner/ahadb/issues/8) | NOT_RUN | Mesh 只读盘点和小样 | 真实适配器、旁路差分、切换演练与观察窗口 |
| [M7](https://github.com/ckanner/ahadb/issues/9) | NOT_RUN | 未触碰业务环境 | 全局等价、可恢复的退役计划与显式放量 |

## 失败保留

- [主线 10d7650](https://github.com/ckanner/ahadb/commit/10d765015d3f7d49b2e1a1a0c300c049d792c8f7) 的[两套八格负载](https://github.com/ckanner/ahadb/actions/runs/53082228235)空间预检失败，[分段控制](https://github.com/ckanner/ahadb/actions/runs/53082228253)在实际请求先结束时无法生成额外下载。macOS 本地 equal-seed 另有 10 项依赖 Linux 的 `/proc`。不得混记为通过。
- 增量分流首轮发现 AGENTS 被模型读取、符号链接改变源码资格、主线新推送可能取消旧检查。f949e1c 新增拒绝非普通模式、严格列举名单和独立主线并发组。需保留最早候选失败与最终结果。
- [旧四进程成员实验](raft-replay.md)九轮有两轮失败。后续对照须保留 ready 后重新取读屏障的调度。

## 更新方式

每个阶段 PR 引用任务号、负责人、允许修改路径、精确提交和基线、测试范围、初次失败、负对照、修复和两次复核。GitHub 记录实际 head、合并 SHA 和每个检查的原始地址，避免在同一提交中自引用尚未生成的摘要。只在满足任务全部条件后勾选对应项。后续阶段更新本表，失效的证据回到待验证。
