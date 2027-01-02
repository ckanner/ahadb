# T22 三进程事务、丢回包与日志恢复

本包走 [Node 的公开入口](../../crates/cloud/transaction/src/driver.rs)，按同一条不可重置的历史串起三个真实进程。每个进程持有自己的[复制组](../../crates/cloud/consensus/src/lib.rs)、同步日志卷和 [Turso SQL 投影](../../crates/cloud/transaction/src/projection.rs)。[父测试](tests/restart.rs)只负责装机、发起调用、投递或截断已有消息，再检查可观察的结果。选举、SQL、提案、持久化、权限、提交和恢复都由正式库执行。

## 复现

需要 Linux 或 macOS、loopback TCP、可同步文件系统、原生 C/C++ 工具链和 Rust 1.101.0。测试只杀死自己启动的子进程。无需云账户、固定端口或外部数据库。依赖下载完成后可离线运行。从仓库根目录执行。

```sh
set -eu
cd experiments/transaction-restart
export CARGO_TARGET_DIR="$(mktemp -d)"
export CARGO_BUILD_JOBS=2 CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0
unset AHADB_TX_RESTART_CHILD
cargo +1.101.0 fmt --all -- --check
cargo +1.101.0 fetch --locked
cargo +1.101.0 clippy --frozen --all-targets -- -D warnings
cargo +1.101.0 test --frozen --tests --no-fail-fast -- --test-threads=1 --show-output
```

预期 `transaction_history_survives_process_loss` 一项通过，无失败、忽略或过滤，以下六个标记各出现一次且顺序一致。每段都读取前面保留的日志或原结果。这个独立工作区的依赖均为测试依赖，结果不计入生产代码的单元覆盖。

| 标记 | 必须成立的观察 |
| --- | --- |
| `T22,majority_loss` | 1 当选，拒绝从 2 发起 SQL。隔离 3 后，在一个提案里提交两次真实更新和一次带随机结果的空更新。先检查本地接纳未推进提交位置，再检查 1 和 2 已应用且日志摘要相同，3 仍只有旧前缀。压掉空更新的原回复后杀死全部三个进程 |
| `T22,receipt_recovery` | 错误安装摘要和过旧进度均拒绝开卷。只重启 2、3，2 当选，3 补齐缺失条目。新鲜查询核对成功结果逐字节一致，空更新含 nonce 的原回复摘要一致，三笔成员序号完整。行戳与原结果末八字节一致，空更新未改行。相同索引配不同摘要不得兑现原提案 |
| `T22,fence_revoke_cancel` | 旧基线的 Fence 入日志但被拒绝。新主 2 必须先取得负责人身份，再用准确的 Fence 后状态自行 Activate。停用期间结果待应用、行读和写均被拒绝。旧主 1 回来后不能接管。跨主体复用既有 operation 的两笔 SQL 一起进入日志，整组拒绝，两行均无变化，重启后仍然成立。重复请求、换键重用 operation、改指纹、提交后取消、提交前取消、撤权分别验证，撤权禁止查行、查回执、查 operation 和写入 |
| `T22,overwrite` | 隔离 2，保留其进程、私有 SQL、未提交尾部和在途读。只有本地接纳，没有多数派应用或读结果。另两端重启后 1 当选，以新任期空条目覆盖原索引。旧票据被替代，旧请求仍未知，行未改变。1 按同一接管流程取得执行权并更新该行。接回原进程后无旧读泄露，日志摘要和进度收敛 |
| `T22,all_restart` | 三个进程全部清退，再由曾持有冲突尾部的 2 当选。核对旧批准和拒绝、替代条目、取消、撤权、行戳和原结果。2 接管后按已有版本继续 CAS 成功，最新行和历史回执分别对应正确的 cut |
| `T22,retained_tail` | 再次孤立 2 的本地提案，这次先杀死所有进程。2 恢复后尾索引比提交位置大一，尚未应用。随后选有完整尾部的 2，新任期多数派使同一张原票据获批。查回原结果、读取对应行，再次提交同一请求须转查证 |

两种未提交尾部的后果不同。因此本地接纳、超时和未知都不足以证明取消，也不能授权重放业务 SQL。

## 证据边界

- [进程管理器](tests/support/process.rs)只在父进程创建一次物理基线。每次启动都把相同字节交给 `Seed::from_baseline`，核对安装摘要、节点、独立 PID 和新 boot。每次退出检查 SIGKILL 的真实信号 9，删除对应进程独立的工作和临时目录。仅保留本机日志卷，以此前单独观察的完整进度执行 `Open::Exact`。进度和基线由可信测试方提供。
- [调度器](tests/support/cluster.rs)在 loopback 上传送[测试帧](tests/support/mod.rs)。三个控制连接各自携带该进程产生的真实 Protobuf 复制消息。来源取发包进程，保留 seed、部署、组、组世代和消息字节。分区只丢包，不改主机网络。时间由显式 Campaign 和 Tick 驱动。每一次正常查询都必须在收到实际网络回复之后匹配发起节点和完整 ReadId。旧主即使仍显示 ready，也不能绕开这一条件。
- 丢包点在真实查询已通过多数派屏障、尚未向调用者交付时。子进程只把完整 `Receipt::json()` 的 SHA-256 留给独立观察者，供切主后核对。恢复输入不含该摘要、原回执、SQL 临时文件或父进程读到的行。这里验证事务结果丢失和查证，不涉及生产网关的 HTTP 传输。
- 测试帧上限 8 MiB。单次驱动的报文处理最多 1,024 次。控制端单次套接字等待和启动连接各限 20 秒，场景按 120 秒检查进度，外层作业另设总时限。
- 本地进程退出保留内核缓存和日志卷，不能证明断电持久性、永久丢卷、跨可用区故障或日志与外部见证同时回滚时的恢复。固定成员、单组、可信身份和顺序调度只覆盖[事务验收矩阵](../../docs/ahadb-v1/transactions.md)中相应路径。生产流通道、动态成员、真实鉴权、并发负载和 Mesh 业务仍需分别验收。
