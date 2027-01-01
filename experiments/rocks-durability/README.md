# RocksDB 同步写与进程退出恢复对照

**严格重开仍然需要独立的完整性证据。** 同步写成功后退出进程，正常重开能读回两条记录。若先删去唯一的活跃 WAL，已有库仍能打开，序号从预期的 2 变成 0，两条记录都消失。这个反例在 `create_if_missing=false`、严格恢复和 MANIFEST 跟踪全部开启时成立。

这影响日志节点的接管条件。生产适配器应核对库身份、世代和经多数派确认的日志前缀。缺失时必须隔离并补齐，不能将空库直接投入服务。RocksDB 本地序号只用于本次对照，不等同于 Raft 的提交索引。

## 如何复现

[独立工作区](Cargo.toml)只装配 [rocksdb 0.25.0](https://crates.io/crates/rocksdb/0.25.0) 和临时目录库。[锁文件](Cargo.lock) 固定 `librocksdb-sys 0.19.0+11.8.1`，从包内构建原生 C++，未启用压缩插件。需要 Rust 1.101.0、rustfmt、Clippy、C/C++ 编译器、libclang 动态库。Ubuntu 24.04 可安装 `build-essential` 和 `libclang-18-dev`，设置 `LIBCLANG_PATH=/usr/lib/llvm-18/lib`。macOS 可用系统开发工具，设置 `LIBCLANG_PATH="$(xcode-select --print-path)/usr/lib"`、`CC=/usr/bin/clang` 和 `CXX=/usr/bin/clang++`。以上环境变量需要导出。

从仓库根目录执行。CI 用独立构建目录并设置作业超时，默认串行运行测试。每次重开实验的子进程最多运行 20 秒，超时后父进程终止并回收它。

```sh
set -eu
cd experiments/rocks-durability
unset ROCKSDB_LIB_DIR ROCKSDB_INCLUDE_DIR ROCKSDB_STATIC
export CARGO_TARGET_DIR="$(mktemp -d)"
export CARGO_BUILD_JOBS=2 CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0 CXXFLAGS=-g0
cargo +1.101.0 fmt --all -- --check
cargo +1.101.0 clippy --all-targets --locked -- -D warnings
cargo +1.101.0 test --locked --tests -- --test-threads=1 --show-output
cargo +1.101.0 test --release --locked --tests -- --test-threads=1 --show-output
```

两种构建均应运行下表九项，零失败、零忽略、零过滤。子进程会打印一条 `ack_sequence=2`，它只标记库调用成功。父进程同时检查专用退出码 83，不能用零用例、意外退出或一次成功打开代替恢复验证。

## 输入与判据

[测试源码](tests/contract.rs)与 `experiments/raft-durability/` 的对照采用相同逻辑输入。组 7 和 8 写同名键 `durability-probe`，值分别为 8192 个 `0x53` 和 `second group`。RocksDB 用 8 字节大端组号作键前缀，两次 put 共用一个 WriteBatch。恢复检查序号、两组完整值、组 9 缺失和全部键的有序枚举。

子进程[启用 WAL 和同步写](https://github.com/rust-rocksdb/rust-rocksdb/blob/e4aac69f55021e619566b6ca5902665e0ea2af4e/src/db_options.rs#L3948-L3967)，在 DB 析构前退出。父进程先确认只有一份非空 WAL，尚无 SST。故障实验先从同一份原始文件复制并验证健康副本，再单独改变原目录，避免正常重开改写故障样本。首次创建拒绝已有库，所有重开都禁止建库，指定 `AbsoluteConsistency`。

| 测试 | 观察结果与断言 |
|---|---|
| `nonempty_sync_and_restart` | 非空同步批的 WAL 同步计数增量为 1。退出后原目录严格重开，两组值一致 |
| `standalone_sync` | 非空异步写的同步增量为 0，随后 `flush_wal(true)` 成功，增量为 1，WAL 批字节计数未增加 |
| `empty_sync_batch` | 同样先异步写，再提交同步空批。同步增量为 1，批字节计数增加一个空批头，序号仍为 2 |
| `sync_with_disabled_wal_is_rejected_before_mutation` | 同时要求同步和禁用 WAL，收到 [InvalidArgument](https://github.com/facebook/rocksdb/blob/abeebd9630f11bd08c28b7bd43c7bdfc62050654/db/db_impl/db_impl_write.cc#L941-L943)，序号、记录和 WAL 批字节均未增加 |
| `missing_store_cannot_bootstrap_on_reopen` | 拒绝打开不存在的库，拒绝重复建库，移除 CURRENT 后也拒绝重开。允许创建目录或诊断 LOG，但没有补建 CURRENT |
| `strict_wal_checksum_control` | 翻转值中间的一个比特，回读确认差异，严格重开报校验和错误 |
| `strict_truncated_record_control` | 截至 4096 字节，回读确认前缀，严格重开报记录体截断 |
| `strict_zero_tail_control` | 追加 4096 个零字节，确认文件内容后仍成功读回完整记录。对应[上游零记录分支](https://github.com/facebook/rocksdb/blob/abeebd9630f11bd08c28b7bd43c7bdfc62050654/db/log_reader.cc#L611-L618)，不能推断任意损坏尾部均可接受 |
| `missing_live_wal_is_not_a_complete_recovery` | 删除唯一活跃 WAL 后，重开成功却读到空库。测试通过表示复现了缺失检测的局限 |

## 如何解读结果

- 只观察同一个 DB 在单次调用前后的 `WriteWithWal`、`WalFileBytes` 与 `WalFileSynced` 差值，排除启动和析构。[同步写的统计点](https://github.com/facebook/rocksdb/blob/abeebd9630f11bd08c28b7bd43c7bdfc62050654/db/db_impl/db_impl_write.cc#L2394-L2416)和[单独同步的统计点](https://github.com/facebook/rocksdb/blob/abeebd9630f11bd08c28b7bd43c7bdfc62050654/db/db_impl/db_impl.cc#L2086-L2096)不同，后者先计数，测试还要求调用返回成功。库指标无法证明实际系统调用次数，不能与 Raft Engine 的具体文件句柄同步计数直接相除。
- [上游选项说明](https://github.com/facebook/rocksdb/blob/abeebd9630f11bd08c28b7bd43c7bdfc62050654/include/rocksdb/options.h#L657-L691)明确说明，`track_and_verify_wals_in_manifest` 只跟踪已关闭并同步的 WAL。它没有记录本次对活跃 WAL 的同步。另一个实验选项 `track_and_verify_wals` 未启用。删除整份文件与损坏仍然存在的记录是不同故障。
- 初次测试误将截断期望写成 `truncated header`。实际保留了记录头，损坏的是记录体。按[上游读取逻辑](https://github.com/facebook/rocksdb/blob/abeebd9630f11bd08c28b7bd43c7bdfc62050654/db/log_reader.cc#L306-L317)修正为同时检查 `Corruption` 和 `truncated record body`，保留原故障位置。
- 实验只验证本地库调用与同一文件系统上的进程退出。参数冲突在写入前拒绝，不能覆盖写后同步 I/O 失败。实际掉电、云盘、Raft 多数派、性能、业务 SQL 和生产单元覆盖均不在本实验的证明范围内。
