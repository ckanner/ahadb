# 同步写确认后杀进程重开

[验收测试](tests/restart.rs)只使用 [ahadb-raft-io](../../crates/cloud/raft-io/README.md) 的公开接口。正式库和独立实验分别使用自己的依赖锁、测试二进制和输出目录。此包仅有测试依赖。运行环境为 Unix、Rust 1.101.0 和 C/C++ 构建环境。

```sh
set -eu
cd experiments/raft-io-restart
export CARGO_TARGET_DIR="$(mktemp -d)"
export CARGO_BUILD_JOBS=2 CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0
cargo +1.101.0 fmt --all -- --check
cargo +1.101.0 clippy --locked --all-targets -- -D warnings
cargo +1.101.0 test --locked --tests -- --test-threads=1
```

预期仅有一项测试，0 忽略、0 过滤。先冻结两个不同组世代的完整预期，包括一条 `commit=1` 的记录与一条 `last_index=1, commit=0` 的记录。进度和摘要来自固定输入，独立于卷内文件。子进程确认两次同步写的结果完全符合预期后，在卷外公布完成标记并等待。父进程最多等待 15 秒，收到标记后发送 SIGKILL 并核对退出信号，不能通过正常关闭补做同步。

先验证把第二组提交位置改成 1 会使重开失败。再用真实预期重开，逐字段比对原生条目，确认第二组仍未提交。单独推进 HardState 后再次重开。最后在临时测试卷中截去第一批之后的全部内容。旧前缀仍满足底层日志格式，使用当前预期必须拒绝。若时间超限、退出信号有误、两条记录混淆或错误预期被接受，验收失败。

这验证的是单机进程死亡与精确进度匹配。操作系统缓存仍在。设备断电、跨节点多数派与业务提交语义需要另行验收。
