# Raft Engine 同步与严格重开的差分实验

**问题。** 同一个 `0.4.2` 版本号下，已写入的日志能否靠单独调用 `Engine::sync()` 刷盘？[TiKV 取样](https://github.com/tikv/tikv/blob/53f21a71e3d81a098c910da18b84b6e928ae07fb/Cargo.lock#L5984-L5987)使用的旧 revision 在本实验中返回成功，底层同步计数为零。[上游修复](https://github.com/tikv/raft-engine/commit/29a4e7cf89d7f674a0b62c6d3e24535a5d4d9a93)之后，计数为一。

建议将非空批的同步写作为首个生产适配器的验证起点，独立测试错误停止与恢复。这里直接装配两份上游库，**只验证上游行为**。没有引入数据库的提交、授权、日志裁剪或恢复逻辑。实验不能替代第一方单元覆盖、实际多数派、云盘断电或整库恢复验收。

本合同使用 LogBatch.put 写入有界 KV，独立验证 append 介质动作。真实 add_entries、Raft 索引与 Ready 顺序进入 T20。重开子进程最多等待 30 秒。

## 复现

使用 Rust 1.101.0、rustfmt、Clippy、Git、系统 C/C++ 构建工具和私有临时目录。工作区与根目录的依赖锁分开。执行以下命令时从仓库根目录开始。CI 使用每次作业独立的输出目录，按需复用已核对的依赖下载。

```sh
set -eu
cd experiments/raft-durability
export CARGO_TARGET_DIR="$(mktemp -d)"
export CARGO_BUILD_JOBS=2 CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0
cargo +1.101.0 fmt --all -- --check
cargo +1.101.0 clippy --all-targets --locked -- -D warnings
cargo +1.101.0 test --locked --tests -- --test-threads=1 --show-output
cargo +1.101.0 test --release --locked --tests -- --test-threads=1 --show-output
```

核对 [Cargo.toml](Cargo.toml) 和 [Cargo.lock](Cargo.lock) 的完整 Git revision。两个测试二进制 [old](tests/old.rs) 和 [fixed](tests/fixed.rs) 各装配一套引擎，隔离全局指标注册。每个二进制应有下表六项，无忽略和过滤。带 `--show-output` 时故障注入项会显示被捕获的 panic。必须核对注入标记、事件顺序、测试名称和结果，不能从 panic 文本或进程退出码单独判断通过。

## 可观测事实

[公共测试](tests/contract/mod.rs)装配上游 `DefaultFileSystem`。[观察器](tests/contract/observe.rs)在原生写成功后记录文件、偏移和长度，只有原生句柄的 `sync` 成功后才记录同步。上游默认 Unix 实现使用 [Linux fdatasync 或其他 Unix 的 fsync](https://github.com/tikv/raft-engine/blob/e7a2224be8a097a28280d19fe4b2ba1f0f7193e9/src/env/log_fd/unix.rs#L163-L177)。计数区间去掉启动时的文件头操作，在调用返回后、析构之前结束。校验目标是写入数据的同一 `.raftlog` 文件，其他日志或目录同步不能补数。它能证明上游调用了默认文件系统并收到成功，不能证明设备在突然掉电后保住字节。

| 操作或约束 | [旧版 55bccdea](https://github.com/tikv/raft-engine/blob/55bccdea42718ab2b4f90cdd9068da53b6bf4c39/src/engine.rs#L139-L146) | [修复样本 e7a2224b](https://github.com/tikv/raft-engine/blob/e7a2224be8a097a28280d19fe4b2ba1f0f7193e9/src/engine.rs#L140-L159) |
|---|---|---|
| `standalone_sync_fault_reaches_the_native_handle` | 显式同步、空批同步均返回成功，注入仍未触发 | 两种调用均在预期文件上命中注入，校验 panic 原因 |
| `standalone_sync`，先写非空批且 sync=false，再单独 sync | 初写同步 0，后续 0 | 初写同步 0，后续 1 |
| `empty_sync_batch`，同样初写，再写要求同步的空批 | 返回 0 字节，同步 0 | 返回 0 字节，同步 1 |
| `nonempty_sync_and_restart`，同一非空批写两个组，sync=true | 同步 1，严格重开，两个组内容相符 | 同步 1，严格重开，两个组内容相符 |
| `synchronous_write_does_not_hide_failure`，写完后一次同步主动报错 | 指定错误引发 panic | 指定错误引发 panic |
| `strict_zero_tail_control`，比较同一份正确前缀和额外零尾 | 正确前缀恢复，带尾拒绝 | 正确前缀恢复，带尾拒绝 |

- **空批。** [旧 sync](https://github.com/tikv/raft-engine/blob/55bccdea42718ab2b4f90cdd9068da53b6bf4c39/src/engine.rs#L234-L238)通过空批调用 write，后者遇空直接返回。[修复样本](https://github.com/tikv/raft-engine/blob/e7a2224be8a097a28280d19fe4b2ba1f0f7193e9/src/engine.rs#L251-L258)显式调用底层同步。旧版测试通过表示反例已被观察到。
- **失败。** 先委托实际文件写入，再向 append 句柄注入一次同步错误。两版在 [LogFileWriter::sync](https://github.com/tikv/raft-engine/blob/e7a2224be8a097a28280d19fe4b2ba1f0f7193e9/src/file_pipe_log/log_file.rs#L126-L135) 中 panic。测试捕获仅为断言错误来源和没有成功同步，禁止生产代码捕获后继续发回执。写线程失联时，同一卷依赖它的组都须停止确认，恢复从持久前缀重新验证。
- **重开。** 父进程创建独占临时目录，子进程验证非空批的实际写入与同步顺序，输出精确末端并用约定退出码 83 直接退出，跳过引擎析构。父进程使用未包裹的默认引擎及 `AbsoluteConsistency` 严格恢复，用两个组的原字节及不存在的第三组校验。正例关闭压缩并把文件目标设为 8 KiB，批次连同编码超过目标，最后没有预分配余量。它覆盖进程退出，不覆盖系统重启、盘掉电或跨节点接管。
- **零尾。** 保留默认文件大小。某些 [Linux 文件系统会预分配](https://github.com/tikv/raft-engine/blob/e7a2224be8a097a28280d19fe4b2ba1f0f7193e9/src/env/log_fd/unix.rs#L127-L145)，异常退出可能略过[关闭时截断](https://github.com/tikv/raft-engine/blob/e7a2224be8a097a28280d19fe4b2ba1f0f7193e9/src/file_pipe_log/log_file.rs#L79-L88)。若没有自然零尾，在独立负例追加 4 KiB 零并同步，输出区分 `native padding` 与 `injected padding`。只把子进程已知末端以内的字节复制至独立见证目录，原样本保持后缀。严格模式必须恢复正确前缀并拒绝带尾样本。生产恢复并不天然拥有这个见证，必须另证连续末端和已确认数据覆盖，不能按字节值猜测可截断位置或自动退回容错模式。

## 本机验证记录

2027-01-01 UTC，macOS 27.0.1 ARM64，rustc 1.101.0 `4fe83d837`。锁文件 SHA-256 `a6792c9c2ec6ab4a9e34738500c537ed11240490221fb19a817d976373b831c0`。初始开发与 Release 各五轮，每轮两个二进制各 5/5。复核后增加独立同步故障对照和子进程超时，重新隔离构建开发模式两个二进制各 6/6。实际末端 8,337 字节，两个模式均无自然零尾，负例采用显式追加。Linux 原生预分配、真实云盘断电、生产适配器与 Raft 复制结果在该次本机验证中均为 `NOT_RUN`。

**负对照与失败记录。** 装配时首次编译尚缺公共测试模块，补齐后编译通过。对源码副本逐项替换 old / fixed 指向的引擎、去掉非空批同步、关掉错误注入、启用尾部容错、读错第二组，共六项。初次复用同一个构建输出目录时，回到原树的一轮仍执行了“读错第二组”副本，两个重开用例失败。仅对该实验包清理并重建，按目标核对测试名和二进制摘要。再次执行六种变异时各用独立构建目录，复用第三方依赖前清理实验包并确认重新编译，每个变异均被相应测试拒绝。后续增量验证不得跨变异复用第一方产物。
