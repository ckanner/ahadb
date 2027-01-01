# ahadb 实施进度

[阶段与任务](roadmap.md) · [Milestones](https://github.com/ckanner/ahadb/milestones) · [评审问题](review.md) · [历史实验](verification.md)

2027-01-01 UTC，T31 本地目录送审时的快照。分支合入、单机通过、云上认证、Mesh 替换四种状态分别核验。当前生产切换结论为 **未准入**。

| 阶段 | 状态 | 已有证据 | 下一项必须通过的检查 |
|---|---|---|---|
| [M0](https://github.com/ckanner/ahadb/issues/2) | 复核中 | [#1](https://github.com/ckanner/ahadb/pull/1) 以 7525f37 合入，30/30 检查通过，原有 85 个生产文件逐文件四项满分；[#10](https://github.com/ckanner/ahadb/pull/10) 的 f949e1c 工具 81 项通过，425/425 语句、196/196 分支。设计、版本及原始证据分别归档 | 各 PR 的最终树、完整 Linux 证据和两轮审查。许可证未授予，不发布软件包 |
| [M1](https://github.com/ckanner/ahadb/issues/3) | 隔离验证中 | [旧 Raft 差分](raft-replay.md)、[快照实验](snapshot-probe.md)、[协议反例](protocol-models.md)。[本地合成业务](../../experiments/mesh-acceptance/README.md)、[Turso](../../experiments/turso-boundary/README.md)、[Raft Engine](../../experiments/raft-durability/README.md)、[RocksDB](../../experiments/rocks-durability/README.md) 和 [SlateDB](../../experiments/slate-readiness/README.md) 已分开验证 | T10–T14 逐项验收，旧原型和内核单测不能证明新协议可用 |
| [M2](https://github.com/ckanner/ahadb/issues/4) | 局部实现 | [持久化、复制与任务条件写](quorum.md)已在本机验证。出现两种不同的失联结局 | 持久多数派、拒绝旧负责人、查证与崩溃恢复 |
| [M3](https://github.com/ckanner/ahadb/issues/5) | 局部实现 | [外部网关与内部双向流](network-io.md)已通过独立连接测试 | 新运行时多主机、多租户、并行事务与 SDK 验收 |
| [M4](https://github.com/ckanner/ahadb/issues/6) | NOT_RUN | 已有对象合同作为负对照 | 连续归档、断桶换主、配额耗尽、恢复与回切 |
| [M5](https://github.com/ckanner/ahadb/issues/7) | NOT_RUN | Kubernetes 拓扑已设计 | 本地集群、EKS/S3、VKE/TOS 分别核验 |
| [M6](https://github.com/ckanner/ahadb/issues/8) | NOT_RUN | Mesh 只读盘点和小样 | 真实适配器、旁路差分、切换演练与观察窗口 |
| [M7](https://github.com/ckanner/ahadb/issues/9) | NOT_RUN | 未触碰业务环境 | 全局等价、可恢复的退役计划与显式放量 |

## 本机对照

| 对象 | 本地结果 | 本轮能据此作的决定 |
|---|---|---|
| T10 合成工作区 | Node 24.22.1、26.15.0 各 15/15，两个连接操作真实临时库，独立子进程丢回包 | 保留事件和原结果约束。[PG 18.4 合成参考](../../experiments/mesh-pg-reference/README.md) 14/14，五表对照两种顺序各三个切点。真实服务和迁移另验 |
| T11 Turso 0.8.4 | 6/6，实体行固定快照，逐请求记录空帧，16 路并行、同键冲突及负对照 | 将共享名额和外键不变式显式绑定到共同冲突键。未授权的普通并发 DML 不能直接推广到所有事务隔离 |
| T12 Raft Engine | 同为 0.4.2 的两个 Git 版本各 6/6。旧版独立同步 0 次，新版 1 次，注入失败能区分两者 | 候选固定 e7a2224，继续强制同一非空写同步，另验崩溃和设备 |
| T12 RocksDB | 9/9。删唯一活动 WAL 后，严格重开仍可能成功，序列号从 2 退到 0 | 恢复需要外部可信进度及摘要，不能只检查打开成功 |
| T12 SlateDB | 7/7。独立 WAL 支持已开实例的小写入。断主存储后，新实例读清单失败，未进入自定义 WAL 初始化 | 首版就绪热库与预热副本不依赖故障期间重新打开 SlateDB |

合计 49 个不同的集成对照，Node 的重复版本只计一次。全部使用合成输入。复现见[原生 CI](../../.github/workflows/cloud-native.yml)，与第一方单元覆盖分开。Linux、内存上界、同负载性能和三机换主独立验收。

## T13 单库决策

[决策账本](decision.md)实现批次条件验证、逐笔回执、独立取消预算、保护键、业务引用及负责人和 ACL 世代。稳定版与单元插桩各 16 项。两个生产源文件按行、函数、region、分支分别为 137/137、5/5、128/128、28/28 及 152/152、11/11、125/125、32/32。仓库工具 92 项，环境控制 35 项。新工作区单独通过不能抵扣[双工作区门禁](../engineering/cloud-coverage.md)。已提交日志的应用位置、持久性及对外回包继续留给 T20–T22。

## T10 PostgreSQL 差分

#12 的 SQLite / Turso 工作负载新增独立 PG 真值源。测试用三个实际连接，取得锁等待边和后端身份，不凭运行时长猜测。PG 18.4 的提前固定快照反例与共享名额行正例均复现，使用者更换身份或权限被撤回时另验。CI 固定 18.7 和 19.0 的官方源码摘要。本机测试没有启动现有数据库。尚未涵盖 Mesh 完整应用、pgvector、全局权限和跨区。

## 增量选择

仅 cloud 成员的实现改动仍收集两个 Rust 工作区的逐文件单元图。独立 PG / Turso 验收、对象服务 A 的完整故障矩阵和依赖实际生产 crate 的验证按[分区表](../engineering/change-impact.md)触发。本次选择器改动强制全量。94 项工具测试，520/520 语句和 248/248 分支。未重新运行的分区不继承历史候选通过结论。

[PR #1 的 Linux 覆盖产物](https://github.com/ckanner/ahadb/actions/runs/53121248080/artifacts/18394920516) SHA-256 `712ed1cb899b3cdcde467c59bd523cd783019e34bccd31d140c2ce7bb9683fd0`。独立重读 85 份有正分母的生产文件，行 18228、函数 1605、region 27692、分支 3652 均全中。该项只属于 983b28b 的合并树。PG 18.7 与 19.0 从固定官方源码在私有目录分别编译，两套实例各 14 项及两种顺序对照通过。源码按 [#14](https://github.com/ckanner/ahadb/pull/14) 中的 19e0323 核验。

## 失败保留

- [主线 10d7650](https://github.com/ckanner/ahadb/commit/10d765015d3f7d49b2e1a1a0c300c049d792c8f7) 的[两套八格负载](https://github.com/ckanner/ahadb/actions/runs/53082228235)空间预检失败，[分段控制](https://github.com/ckanner/ahadb/actions/runs/53082228253)在实际请求先结束时无法生成额外下载。macOS 本地 equal-seed 另有 10 项依赖 Linux 的 `/proc`。不得混记为通过。
- 增量分流首轮发现 AGENTS 被模型读取、符号链接改变源码资格、主线新推送可能取消旧检查。f949e1c 新增拒绝非普通模式、严格列举名单和独立主线并发组。需保留最早候选失败与最终结果。
- [旧四进程成员实验](raft-replay.md)九轮有两轮失败。后续对照须保留 ready 后重新取读屏障的调度。

- T10 的初版无法区分过期 attempt、槽位错配和重复事件等变异。已补独立判据。T11 的初始重放夹具文件名错误，修正后保留截断、丢帧和额外帧控制。
- T12 一次共用 target 导致变异复用了未修改二进制。重测分离目录。两个来源同版本的 Raft Engine 不能放入同一 vendor，实测 Cargo 退出 101。分开保留清单摘要和编译路径，未知项目仍须经过旧离线校验。

- T13 首轮缺少成员访问的 region，修正后又发现 14 个定向变异中有 10 个未检出，追加反例后全部可检出。新增离线校验让两条旧入口测试因缺少 cloud 配置而失败，补齐独立配置夹具后通过。

- [#10 第三格收尾](https://github.com/ckanner/ahadb/actions/runs/53122363436/job/164500465480)在采样 1316 处达到退出确认时限。[#12 第四格](https://github.com/ckanner/ahadb/actions/runs/53124824030/job/164508143570)在采样 1230 处达到读取次数上限。均发生在校验阶段、后端主动停机期间。289f3a0 将最终存活采样和信号发出严格排序，再收齐身份一致的四份 wait4。原 10 ms、8 次读取和 64 MiB 限制全部保留，原失败仍不计通过。

## T11 执行及恢复

[执行器](../../crates/cloud/owner/README.md)为首个具体任务类型，在同一进程内并行执行并核对私有提交。稳定版与插桩各通过 15 项，3 个生产文件共 504 行、73 函数、617 区域、84 分支，逐文件均全覆盖。独立进程测试覆盖 3 个终止时点。修复过只核对最终行和总长度无法证明各成员边界的问题，保留移动一字节的反例。每个[优化构建](../../experiments/owner-cost/README.md)分别完成 192 个切点和 1,344 次成员校验。当前上限 64 组，重复恢复成本仍随历史增长。M2 多数派和多机换主未据此放行。

## T14 内核集成

[技术决定](engine-gate.md)建议继续进入有界集成。Raft Engine 与 RocksDB 同负载对照保留三种原始配置的 48 组数据，独立源码复测再做 32 组。各组终止后重开并核对全部数据和原结果，两次共 108,800 条，另测 SlateDB 的受阻与恢复。普通 fsync 下的时间对主机并发负载很敏感。Linux 复验、设备掉电、真实跨区和业务验收分开记录。

## T20 本机持久化

TiKV Raft Engine 使用 e7a2224b 与标准文件实现，Raft 数据类型固定 TiKV 975ce718。日志卷 18、见证 14 项通过。5 个生产文件的单元行 605、函数 75、区域 738、分支 158，逐文件各项分子和分母相等。两个[进程实验](../../.github/workflows/cloud-execution.yml)独立运行，覆盖锁冲突、完整有效尾截断、持久化和见证进度不符。首轮暴露尾随路径符号链接与若干错误路径未覆盖，规范化末尾后用真实目录、句柄和故障重验。

实云部署和云端操作保留单独授权。Mesh 仅使用合成数据测试迁移、对账及回切，生产切换另行确认。以上边界不改变各阶段最终验收条件。

## T21 三副本驱动

[驱动](../../crates/cloud/consensus/README.md)首次支持三名固定投票成员、同卷多个组、持久后发包、重启回放和安全读屏障。11 项单测，3 个生产源文件的行、函数、区域、分支分别为 376、27、395、106，逐文件全覆盖。独立[回环实验](../../experiments/consensus-network/README.md)用三个进程验证六阶段顺序。首次 macOS 复现已连接套接字继承非阻塞标志，现显式设置阻塞及时限。原先试图通过高任期投票触发存储故障会遇到租期内拒票，故障测试改用实际带条目的复制来触发见证失败。公网传输、三可用区和 SQL 提交未由此项验收。

## T22 首个可查证的事务类型

[生产库](../../crates/cloud/transaction/README.md)以任务条件写接入 SQL、决策、持久多数派和强读。20 项本库单测与新增的账本鉴权测试通过。事务模块 4 个文件共 626 行、55 个函数、663 个区域和 98 个分支，逐文件单元覆盖满分。初次组合校验拒绝了额外的测试文件命名和一个分支缺口，已合并为单一测试入口并补异域读取反例，验证策略保持不变。移除逻辑切点检查一度被另一项根校验掩盖，改用物理库完好但逻辑账本领先的反例后，干净版本通过，17 个独立变异全部被检出。

[真实三进程](../../experiments/transaction-restart/README.md)独立完成 6 轮，每轮 6 个阶段。覆盖原结果、撤权、整组拒绝、两个不同的未提交尾结局与同时重启。实际应用读到的任务行与原回复字节一致。此处没有验证跨组迁移、快照压缩、公开 API 或多主机业务替换。账号计费一度导致部分 PR 作业在零步骤时停止。2027-01-01 公开仓库后从 #10 恢复 GitHub Actions，逐个核验当前提交的结果。

## T30 外部 HTTPS 与内部 gRPC

[网关](../../crates/cloud/gateway/README.md)和[复制通道](../../crates/cloud/streams/README.md)共 30 项本机单测。9 个生产文件逐个核验 960 行、109 个函数、1,004 个区域和 138 个分支，均为 100%。另有 [6 个客户端连接用例](../../experiments/gateway-network/README.md)和 [3 个内部连接用例](../../experiments/streams-network/README.md)。其中包括真实 TCP 上的流重置、认证失败、节点排空，以及复制通道受阻时的控制消息交付。还需要对接真实三节点提交、SDK 和多租户目录。当前数据不能外推跨可用区吞吐或切换时间。

## T31 租户目录和排队

[目录投影与调度](../../crates/cloud/catalog/README.md)共 17 项本机单测。3 个生产文件的 533 行、54 个函数、512 个区域和 138 个分支逐个达到 100%。另有 [6 项多线程调度测试](../../experiments/catalog-fairness/README.md)，覆盖加权轮转、单库多分支共享上限、队列与运行中撤权、迁移及禁用期间拒绝旧票据。测试的输入是合成的可信管理回执。生成回执的权威服务、租户间实际磁盘和带宽隔离及跨节点撤权仍待验证。

## 更新方式

每个阶段 PR 引用任务号、负责人、允许修改路径、精确提交和基线、测试范围、初次失败、负对照、修复和两次复核。GitHub 记录实际 head、合并 SHA 和每个检查的原始地址，避免在同一提交中自引用尚未生成的摘要。只在满足任务全部条件后勾选对应项。后续阶段更新本表，失效的证据回到待验证。
