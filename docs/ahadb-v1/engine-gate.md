# T14 内核集成决定

2027-01-01 UTC · [任务及后续复验](roadmap.md) · [原生对照](../../.github/workflows/cloud-native.yml) · [隔离执行与持久化](../../.github/workflows/cloud-execution.yml)

**结论为继续有限集成。** M2 使用 Turso Database 0.8.4 的原生并发执行、TiKV raft-rs 的固定 revision 和 TiKV Raft Engine 的同步非空批。保留 RocksDB 对照。决定仅覆盖下列输入，E01–E06、跨区可用性、真实 Mesh 和替换准入仍未通过。

## 冻结的输入与接口

| 层 | 选用和复现依据 | 必须留住的限制 |
|---|---|---|
| 执行器 | [turso_core 0.8.4](../../crates/cloud/owner/Cargo.toml) · [实体与冲突](../../experiments/turso-boundary/README.md) · [逐次捕获](../../crates/cloud/owner/README.md) | 相同任务不能塞入同一组。首个操作只有带版本的任务争抢。需要共享配额的操作必须写共同冲突键。原始结果和零帧也须逐笔绑定 |
| 业务决策 | [决策账本](decision.md) · [PG 与 Turso 对照](../../experiments/mesh-pg-reference/README.md) | 原身份重试不得再次执行 SQL。身份、取消、ACL 和数据在同一复制序列中裁决，查证必须同时有读屏障和已采用切点 |
| 共识 | [TiKV raft-rs 975ce718](https://github.com/tikv/raft-rs/tree/975ce718a4116b43a9491d90292bb4183f1c65d4) · [历史差分](raft-replay.md) | 首个可测形态固定三个投票副本，使用安全读索引，按组推进。日志节点从不自己推断 SQL 已应用。成员迁移须另验 |
| 本地日志 | [TiKV Raft Engine e7a2224b](https://github.com/tikv/raft-engine/tree/e7a2224be8a097a28280d19fe4b2ba1f0f7193e9) · [同名版本的同步差分](../../experiments/raft-durability/README.md) | 一次非空同步批绑定条目和 HardState，复核 term、vote、commit、日志首尾与摘要。仅可替换未提交尾部。独立进度可以拒绝引擎悄悄丢尾 |
| 独立对照 | [RocksDB](../../experiments/rocks-durability/README.md) · [SlateDB](../../experiments/slate-readiness/README.md) · [同负载对照](../../experiments/log-comparison/README.md) | 不凭打开成功推断权威进度。对象存储不可用期间，不依赖新开远端清单。两种实现继续留作差分参照 |

执行器 `ahadb/owner/1` 绑定作用域、镜像、成员、结果、帧及前态，决策 `ahadb/decision/1` 绑定完整授权、请求与结果。两者的根用途不同，接入时须验证二者在同一切点的映射。版本升级需对照固定历史和原回执，禁止用新引擎直接打开旧文件后自动写回。当前未建立对外承诺的跨版本数据库格式。

## 成本对继续集成的影响

1. [执行器复测](../../experiments/owner-cost/README.md)表明，本机可以复用已独立核验的候选，避免批准后再次复制所有前缀。另一个进程无法复用这份内存证明。恢复历史不断变长会重复读写旧日志，必须限制距离并建立可信检查点。现阶段用 64 组上限拒绝无限增长。
2. [日志的原始样本](../../experiments/log-comparison/measurements.csv)中三轮配置各 16 个子进程，按组和键逐项重开核对。macOS 默认同步操作实际不同。对齐普通 fsync 后，组合批的轮间 P50 中位数为 526.5 和 518.5 微秒，无法支持任何倍数宣传。选择 Raft Engine 的主要原因是顺序日志职责、短窗口重开成本和复用 TiKV 生态。生产仍走标准文件实现。Linux 独占卷、跨 AZ 和掉电实验均须另测。
3. 小批进程写入计数相对逻辑字节接近 9 倍，组合批约 1.29 倍。写入计数含文件系统行为。后续在同一硬件上分别测安全批窗口、等待、持久化、组间公平性和错误恢复。不能为降低 p99 关闭同步、顺序检查或取消预留。
4. SlateDB 的独立 WAL 和背压值得保留对照。现有实验无法满足主存储断开时新节点独立接管的前提，故不在已就绪热库的提交路径上引入额外依赖。

## 退出条件与补验

- 任何按请求查证错误、确认丢失、未获准数据泄漏、授权回退、重复副作用、无法证明有效前缀或少数派确认，都停止相应路径。保留原始失败和现有对象协议的保护。
- 当只能靠长期分叉 MVCC、未受控文件读取或无界重开维持正确性时，冻结兼容范围。先评估最小可上游化的捕获及回放接口，仍不成立再比较 TiCSE 式事务 KV。后者还要承担 SQL 层、索引、快照与事务语义成本，不能代替完整 SQLite 执行器。
- TiKV 驱动必须在 [T20–T23](roadmap.md) 复验实际写入、失败重启、独立进度、成员隔离与换主。更换存储库必须重复相同故障矩阵。无多数派禁止降级为直接写对象。
- 只有 [Mesh](mesh.md) 的应用语义差分、[双云独立认证](kubernetes.md)和回切窗口同时具备证据后，才允许讨论真实放量。
