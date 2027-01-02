# 进程终止与本机见证恢复

本包只装配 [ahadb-checkpoint](../../crates/cloud/checkpoint/README.md) 和底层 [ahadb-raft-io](../../crates/cloud/raft-io/README.md) 的公开接口。[测试代码](tests/restart.rs)针对两条路径各运行一个独立写进程，数据库始终保持打开。父进程确认子进程持有独占锁时无法再次打开或新建，再发送 SIGKILL，核对退出信号 9 并重开同一目录。组身份和条目摘要使用预先固定的独立期望，子进程交接标记只表示已进入待终止阶段。

| 场景 | 子进程停止位置 | 父进程核对 |
| --- | --- | --- |
| published | 组 A 已记录提交，组 B 仅持久化尾部，两个发布操作均正常返回 | 更换节点身份必须被拒绝。按原身份重开并逐字节检查两组，B 的 commit 仍为 0。显式提交后再依外部进度重开 |
| blocked | 注入一个外来的 `pending`。B 已写入日志，见证发布遭拒，两个组均已隔离 | 拒绝残留文件且不删除它。测试手动移走自己注入的文件后，再次拒绝旧见证配超前日志，即便外部已知新进度也不补写。最后单独打开内层日志，证明 B 的条目确实存在 |

检查内层日志前所有外层句柄均已退出。这仅用于区分“内层确实落盘、外层拒绝发布”和“根本没写入”。产品不应直接打开内层以绕过见证校验。此处终止的是已确认到达上述阶段的进程。测试没有在系统调用中间断电，没有清空页缓存，也不验证网络分区、多数派、真实云盘或 Mesh 业务数据。

## 复现

需要 Unix 本地文件系统、Rust 1.101.0、Git 和原生 C/C++ 构建工具。从仓库根目录执行。

```sh
set -eu
cd experiments/checkpoint-restart
export CARGO_TARGET_DIR="$(mktemp -d)"
export CARGO_BUILD_JOBS=2 CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0
cargo +1.101.0 fmt --all -- --check
cargo +1.101.0 clippy --locked --all-targets -- -D warnings
cargo +1.101.0 test --locked --tests -- --test-threads=1 --show-output
```

预期 `handoff_after_sigkill` 通过，0 失败、忽略和过滤。输出必须同时包含 `published` 和 `blocked` 两行。每个写进程的就绪等待上限为 30 秒。若父进程意外消失，子进程在发布标记后至多等待 60 秒即自行失败退出。CI 另设整个作业的超时。本包没有产品代码，进程验收不计入单元覆盖。
