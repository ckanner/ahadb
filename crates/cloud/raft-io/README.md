# ahadb-raft-io

T20 的前置实现。一份卷由一个本地进程独占，可以承载多个 Raft 组。输出只说明当前节点持久化了哪些字节。**未提交的日志尾部不能按已提交记录对外使用。** 多数派、状态机应用、快照、归档、请求去重及客户端 ACK 的条件另见[复制协议](../../../docs/ahadb-v1/quorum.md)。合入依赖 T14 评审。

## 驱动如何接入

| 调用 | 前置条件与返回值 |
|---|---|
| `Volume::create(dir, identity, groups)` | 分配器提供受信的父目录、未使用的卷世代和非空固定清单。路径必须为绝对 UTF-8 路径。现有目录一律拒绝。先同步全组初值，再同步 rewrite 文件、卷目录及父目录。失败后不得自动重建。 |
| `Volume::persist(group, entries, hard)` | 仅提交本轮 Ready 的日志和可选 HardState。非空 `LogBatch` 一次性写入日志、任期、选票、commit 和末端证明，使用 `write(batch, true)`。成功返回新 `Progress`。仅修改 HardState 可以形成非空批。没有实际更新就返回 `Empty`。 |
| `Volume::entry(group, index)` | 读出同版本 `raft-rs` 的原生 `Entry`，包含命令、类型、上下文及旧版同步位。切点及以前、末端以后返回 `None`。保留区间内缺项、索引错误或读取失败均隔离整卷。 |
| `Volume::progress(group)` | 获得本地持久进度。只有 `commit` 及以前属于本地记录的提交前缀。`last_index` 可以更大。`Progress::hard_state()` 提供等价的原生状态。 |
| `Volume::recover(dir, identity, expected)` | 上层须提供独立保留的全部精确进度及身份。启动前检查文件形状、连续段、版本、链接和两条队列。严格打开后逐组核对唯一头、首末索引和完整字节链。缺段、坏尾、整批丢失、额外键、错误世代、超前或落后的预期都失败。 |

启动、同步、重开与查找均为阻塞操作，驱动应使用独占的有界磁盘执行线程。发出依赖持久化的消息前先等该批成功。调用期间返回错误或发生 panic 不能视为确定未写入。进入磁盘操作时先将整卷标为不可用，只有成功才重新开放。上游同步失败可能直接 panic，生产进程应停止该卷并隔离故障。测试中捕获 panic 仅用于检查后续各组都拒绝服务。纯输入校验失败未改变已存进度。

**可信进度是外部依赖。** 调用者应保留 `Identity`、各 `Group` 的完整 `Progress` 和安装关系。不得从待检日志自身复制一份预期。实际头可能因上一次落盘后崩溃领先于外部检查点，该情形需由上层执行对账、补齐或重新安装。当前接口只接受精确相等。启动前由分配器隔离旧进程，运行中不允许外部改名、替换或改写目录。操作系统锁不替代节点身份和集群成员校验。

## 格式与资源

- [依赖清单](Cargo.toml)固定 [Raft Engine e7a2224b](https://github.com/tikv/raft-engine/blob/e7a2224be8a097a28280d19fe4b2ba1f0f7193e9/src/engine.rs#L138-L214) 及 [raft-proto 975ce718](https://github.com/tikv/raft-rs/blob/975ce718a4116b43a9491d90292bb4183f1c65d4/proto/proto/eraftpb.proto#L1-L32)。单元测试直接构造同一提交的 `raft::eraftpb` 类型。启用 `protobuf-codec`，使用 protobuf 2.28.0。未知字段和不支持的类型不能悄悄降级。
- 使用 [std_fs](https://github.com/tikv/raft-engine/blob/e7a2224be8a097a28280d19fe4b2ba1f0f7193e9/src/env/log_fd/plain.rs#L36-L84) 的标准文件同步和无预分配实现。默认 Unix 文件实现可在 Linux 提前扩展文件，异常退出可能留下[未截断的零尾](https://github.com/tikv/raft-engine/blob/e7a2224be8a097a28280d19fe4b2ba1f0f7193e9/src/file_pipe_log/log_file.rs#L76-L127)。此处关闭回收和批压缩，使用 V2、零对齐、`AbsoluteConsistency`。限定 Unix 文件系统。需要另测标准文件实现中的锁和定位开销。
- `deployment, node, volume_incarnation, group, group_incarnation` 为非零 128 位整数。按后两个字段排序，分配从 1 开始的物理槽号。每槽只有一个 KV 键 `ahadb/raft-io/v1`。值依次为上述五个 128 位字段、`term, vote, commit, last_index, last_term` 五个 u64 和 32 字节摘要，共 152 字节，整数均为大端。命令字节由原生条目索引定位，不常驻 KV。
- [摘要链](src/progress.rs)起始为 32 个零。每步 SHA-256 输入为 `ahadb/raft-io/entry/v1` 加一个零字节、前一步摘要、index 和 term 两个 u64、类型 i32、同步位 u8、带各自 u64 长度前缀的 data 与 context。摘要不依赖 protobuf 字段顺序，不提供外部身份认证。
- 从 index 1 连续追加，term 不倒退，commit 不超过尾端也不回退，同一任期不能变更已投出的票。发生冲突时传入首个不同任期起的完整后缀。替换前重读旧链并比对摘要，不能触及已提交前缀，不能在不同前缀后再次使用相同 index 和 term。
- 首轮限额为 1,024 个组、每批 4,096 条、单条编码后 1,152 KiB、整批条目编码总和 8 MiB。驱动还需限制在途字节、持久化落后量、每卷索引内存及磁盘余量。重开和冲突尾替换需要逐条读取全部保留日志。

## 单组日志换代

[上层见证卷](../checkpoint/README.md)负责校验应用快照、原子发布和收回旧目录。`Volume::roll(fresh, group, anchor)` 只构造新的独立引擎，旧引擎在切换成功前保留。切点必须高于当前切点且不超过已提交位置。逐条复核旧的完整保留区间与切点任期、摘要，再按原索引复制其后所有条目，每次复制最多 7 条。新旧卷的完整 `Progress` 必须一致，未提交尾部不会因此变成提交。

新代使用原 KV 键。值在 152 字节头后附加 128 字节 `Anchor`，依次为切点索引、该条目任期（各 8 字节）、日志 SHA-256、应用快照 SHA-256（各 32 字节）和按节点 1、2、3 排列的三个卷世代（各 16 字节），整数大端。`recover_compacted` 要求上层传入独立核验的切点和进度，保留日志从切点加一开始，摘要从切点的原链值继续。没有后缀时，切点就是末端。此处不负责成员认证或选择已发布的代。

落后成员离线安装使用 `create_compacted` 构造起点为指定切点且没有后缀的新引擎，认证来源、检查旧末端并选择活动代由[上层](../checkpoint/README.md)负责。`Progress::extend_verified` 只在值副本上按原有单步校验规则延长日志链，不触碰引擎或推进提交。调用方须自行与独立认证的末端摘要核对。

预写换代由 `Volume::finish_roll(group, anchor, target)` 接收预先构造的空后缀引擎，要求同一部署、节点、卷世代、组和完整切点，目标末端必须恰好等于切点。分别验证两代日志，核对当前源卷的完整链及已提交切点。若预写期间改变了任期或投票，按原硬状态规则先推进目标引擎，再复用同步换代的有界复制流程，保留最新已提交和未提交条目。目标闭合后还须由[上层预写接口](../checkpoint/README.md)按最新精确进度重开、验证和发布。该调用不改动旧代或选举状态。

单代内不调用后台 purge 或 rewrite。换代需要容纳两代日志、快照和同步写入的空间。长时间未换代、大量任期变化和反复覆盖未提交后缀仍能增加磁盘占用。

## 验证

在仓库根目录执行。Rust 1.101.0，覆盖使用 nightly-2027-01-01 和 cargo-llvm-cov 0.9.4。还需要 C/C++ 构建环境和 GNU Autotools 所需的工具。上游 protobuf 构建依赖会编译原生代码。

```sh
set -eu
cd crates/cloud
export CARGO_TARGET_DIR="$(mktemp -d)"
export CARGO_LLVM_COV_TARGET_DIR="$CARGO_TARGET_DIR/nightly"
export CARGO_BUILD_JOBS=2 CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0
cargo +1.101.0 fmt --all -- --check
cargo +1.101.0 clippy --locked -p ahadb-raft-io --all-targets -- -D warnings
cargo +1.101.0 test --locked -p ahadb-raft-io --lib -- --test-threads=1
cargo +nightly-2027-01-01 llvm-cov clean --workspace
cargo +nightly-2027-01-01 llvm-cov --workspace --lib --locked --branch --no-cfg-coverage --no-cfg-coverage-nightly --json --output-path "$CARGO_TARGET_DIR/unit.json" -- --test-threads=1
python3 ../../scripts/check_unit_coverage.py "$CARGO_TARGET_DIR/unit.json" --root . --policy coverage-policy.json
```

[单元测试](src/tests.rs)包含原生同步完成计数、单卷故障注入、真实分段轮换、错误元数据、通过原生 CRC 却不符合预期的条目，以及错误前缀和世代。每个生产文件的四项分母都要大于零且全部覆盖。[独立 SIGKILL 测试](../../../experiments/raft-io-restart/README.md)只装配本包，单独运行，不能计入单元覆盖。
