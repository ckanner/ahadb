# T14 本地同步日志与恢复对照

**建议继续验证 Raft Engine，保留 RocksDB 作为同负载对照。** 两者均能在本次进程终止后读回完整数据和原结果。对齐到 macOS 普通 `fsync` 后，组合批的 P50 很接近，Raft Engine 的写进程峰值内存和重新打开耗时较低。P99 波动很大，不能据此给引擎排名或承诺跨区时延。SlateDB 的附加实验只回答 WAL 写受阻时内存如何增长、何时出现背压。

这个独立测试包覆盖 [T14](../../docs/ahadb-v1/roadmap.md) 的单机日志指标。它直接装配三套上游库，不依赖 T20 适配器，不实现持久格式、SQL、事务、复制、裁剪或业务协议。样本使用确定性合成记录，不含 Mesh 业务数据。结果供后续工程决策参考，不能计入产品单元覆盖。

## 复现

在 Linux 或 macOS 本地可写文件系统上，从仓库根目录执行。需要 Git、Rust 1.101.0、rustfmt、Clippy、系统 C++ 工具链、Clang 和 libclang。Linux 还需可读的 `/proc/self/io`。在 macOS 上按已安装的开发工具为 bindgen 设置 `LIBCLANG_PATH`。CI 默认按 [Cargo.lock](Cargo.lock) 从源码构建 C++，不要继承指向其他 RocksDB 版本的环境变量。

```sh
set -eu
cd experiments/log-comparison
export CARGO_TARGET_DIR="$(mktemp -d)"
export CARGO_BUILD_JOBS=2 CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0
unset ROCKSDB_LIB_DIR ROCKSDB_INCLUDE_DIR ROCKSDB_STATIC
cargo +1.101.0 fmt --all -- --check
cargo +1.101.0 clippy --locked --all-targets -- -D warnings
cargo +1.101.0 test --locked --tests -- --test-threads=1 --show-output
```

默认应有 `paired` 2 项、`pressure` 1 项通过，均无忽略和过滤。完整结果包含平台标记 `LOG_MODE`、表头 `LOG_HEADER`、16 行 `LOG_RESULT` 和 2 行 `PRESSURE`。父进程每次等待子写进程至多 60 秒，SlateDB 每档限 15 秒。CI 另设作业上限，覆盖编译、原生调用和父进程重开。任何超时、异常退出、读回不一致都应失败。故障测试不设吞吐门槛。若只改 WAL 阻断实验，可在同一候选和锁文件下增量跑 `--test pressure`。

macOS 附加对照用以下命令。若平台、底层库或构建标志改变，先重新核对实际同步调用。

```sh
cargo +1.101.0 tree --locked --no-default-features -e features -i raft-engine
cargo +1.101.0 clippy --locked --no-default-features --all-targets -- -D warnings
cargo +1.101.0 test --locked --no-default-features --test paired -- --test-threads=1 --show-output
```

## 先核对持久性

- [Raft Engine e7a2224b](https://github.com/tikv/raft-engine/blob/e7a2224be8a097a28280d19fe4b2ba1f0f7193e9/src/engine.rs#L147-L161) 用非空 `LogBatch`、`write(batch, true)`、严格恢复，禁用日志回收与[批压缩](https://github.com/tikv/raft-engine/blob/e7a2224be8a097a28280d19fe4b2ba1f0f7193e9/src/log_batch.rs#L819-L820)。默认 [`std_fs`](https://github.com/tikv/raft-engine/blob/e7a2224be8a097a28280d19fe4b2ba1f0f7193e9/src/env/log_fd/plain.rs#L76-L83) 调用 [Rust 1.101.0 的 File::sync_all](https://github.com/rust-lang/rust/blob/4fe83d837d4fb63f0c49e9bf5c74ea07cb8ced25/library/std/src/sys/fs/unix.rs#L1268-L1281)。其 Apple 路径是 `fcntl(F_FULLFSYNC)`，Linux 是 `fsync`。
- [rust-rocksdb 0.25.0](https://docs.rs/rocksdb/0.25.0/rocksdb/struct.WriteOptions.html#method.set_sync) 配套 `librocksdb-sys 0.19.0+11.8.1`，每批一个 `WriteBatch`。开启 WAL，自动刷新、`sync=true`、`use_fsync=true`、严格恢复和 manifest 中的 WAL 校验，关闭压缩。最多两个后台作业，写缓冲 32 MiB，启用统计。上游 [Fsync](https://github.com/facebook/rocksdb/blob/v11.8.1/env/io_posix.cc#L1827-L1851) 受 `HAVE_FULLFSYNC` 控制。本机 [build.rs](https://github.com/rust-rocksdb/rust-rocksdb/blob/e4aac69f55021e619566b6ca5902665e0ea2af4e/librocksdb-sys/build.rs#L225-L244) 取样未开启它。用 `otool -tvV` 与 `otool -rv` 核对已链接归档对应的 `io_posix.o`，在 `PosixWritableFile::Fsync` 内的调用重定位指向 `_fsync`。这能说明构建产物的调用路径，不能证明介质兑现了刷盘。
- 因此保留最初的 `pilot` 和正式默认 `std` 两组观测，同时单独记录两边均使用普通 `fsync` 的 `unix`。后者在 macOS 选取上游 [Unix 后端](https://github.com/tikv/raft-engine/blob/e7a2224be8a097a28280d19fe4b2ba1f0f7193e9/src/env/log_fd/unix.rs#L127-L176)，读写实现也随之改变。只用于诊断差异，不能据此降低生产同步强度。Linux 下即使传 `--no-default-features` 也保持 `std_fs`，避免切入 `fallocate` 预分配与 `fdatasync` 的恢复条件。已用 `cargo tree --target x86_64-unknown-linux-gnu` 检查解析，Linux 运行仍为 `NOT_RUN`。

## 负载与故障判据

[paired.rs](tests/paired.rs) 每种同步配置固定 4 轮。引擎在奇数轮按 Raft、Rocks 顺序执行，偶数轮反转。前两轮先小批，后两轮先组合批。每次使用独立临时目录和新进程。两个组 7、8 的记录与最新序号在同一批持久化。每组记录值含大端的组号、序号、两段长度、增量和含序号的原结果。Raft Engine 只用原生 Entry 存放记录，KV 中每组仅有一项进度。RocksDB 使用同样的 16 字节有序键和完全相同的值。

| 负载 | 每组每批记录数 | 单条增量和原结果 | 每次计时记录 | 每次逻辑字节 |
| --- | ---: | --- | ---: | ---: |
| Small | 1 | 512 B + 64 B | 512 | 327,680 |
| Grouped | 4 | 4,096 B + 256 B | 2,048 | 9,007,104 |

- 每次预热 16 批，再计量 256 个连续同步批，无并行请求。每条按 16 B 逻辑键、24 B 值头及两段负载计算，另计每组每批 16 B 进度键和 8 B 值。即便底层省略显式键也按相同逻辑字节计数。合成数据重复度高，双方均关闭压缩。
- 延迟从分配和构造输入开始，至写 API 返回并回收本批临时值。按升序样本的 `ceil(n × p)` 排名取 P50 和 P99，单位为单批。wall 是计时循环耗时。CPU 为子进程各线程 user 和 system 时间之和，RSS 是截至循环结束的进程生命周期峰值，含初始化和预热。重开、遍历校验由父进程分别计时，不计入写时延。
- 写进程完成测量后公布观察标记并停驻，保持数据库打开。父进程检查标记、发送 SIGKILL、确认终止信号 9，使用同目录严格重开。每次逐条校验含预热的 544 或 2,176 条记录、原结果、键顺序和每组进度。额外核对 Raft 两组的首尾索引、KV 键集合与 RocksDB 最后序号。负对照分别篡改进度、交换记录、翻转原结果最后一字节、添加或丢弃一行，要求检查器逐类拒绝。负对照针对校验器输出流，没有篡改磁盘文件。
- 本实验杀进程的时点在全部同步返回后。页缓存保留，可能有后台任务完成。校验按组内索引验证可回放前缀，不能证明并发全序、写入途中原子性、跨节点多数派、真正掉电安全或冷启动性能。Raft 按索引逐条读取，RocksDB 顺序迭代，两者读取成本不同。小窗口禁止出现 SST，观察不到长期压实、回收及设备磨损。

## 实测与计量范围

[48 个样本的逐轮数值](measurements.csv) 保留全部三组，每行对应一个完整恢复成功的写进程。每组 4,096 个计时批、20,480 条计时记录，含预热共验证 21,760 条。下表按每组 4 次的各列中位数汇总，P99 另列四轮最小至最大值。CPU 先逐轮相加再取中位数。这里没有合并延迟分布。

| 样本 | 负载 | 引擎 | P50 µs | P99 µs | 各轮 P99 范围 µs | wall ms | CPU ms | 峰值 MiB | 重开 ms | 校验 ms |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| pilot | Small | Raft | 3970.2 | 7379.6 | 6208.3–9962.3 | 1024.1 | 55.45 | 11.84 | 3.1 | 10.2 |
| pilot | Small | Rocks | 83.4 | 307.8 | 235.6–973.8 | 27.0 | 20.93 | 17.29 | 28.8 | 9.5 |
| pilot | Grouped | Raft | 4825.4 | 9623.6 | 6073.8–13888.3 | 1221.3 | 225.43 | 12.27 | 4.9 | 210.0 |
| pilot | Grouped | Rocks | 587.0 | 1980.3 | 1130.9–7909.9 | 170.4 | 153.06 | 26.32 | 271.2 | 250.4 |
| std | Small | Raft | 4097.2 | 10826.1 | 8291.5–18853.3 | 1290.5 | 44.20 | 11.83 | 2.2 | 6.5 |
| std | Small | Rocks | 68.8 | 233.1 | 171.6–9040.8 | 20.2 | 17.14 | 17.27 | 26.9 | 6.2 |
| std | Grouped | Raft | 5729.2 | 16994.7 | 8791.8–30962.5 | 1700.4 | 165.27 | 12.21 | 2.9 | 138.8 |
| std | Grouped | Rocks | 471.4 | 6130.8 | 728.3–8089.0 | 228.9 | 124.23 | 26.27 | 218.0 | 181.4 |
| unix | Small | Raft | 64.8 | 2110.8 | 173.8–5438.3 | 36.3 | 16.26 | 11.73 | 2.6 | 9.8 |
| unix | Small | Rocks | 92.1 | 5362.6 | 230.9–7729.0 | 90.3 | 24.23 | 17.27 | 39.9 | 9.1 |
| unix | Grouped | Raft | 526.5 | 1965.6 | 1343.8–12955.8 | 160.9 | 142.61 | 12.20 | 4.4 | 181.1 |
| unix | Grouped | Rocks | 518.5 | 4906.7 | 1106.2–6954.4 | 179.5 | 141.25 | 26.33 | 249.6 | 215.3 |

`encoded_b` 取 Raft 实际返回的批长度或 RocksDB 序列化批长。Raft 逐次试验校验返回字节之和等于日志长度增量。RocksDB 校验 `WalFileSynced` 增量恰为 256 且 `WalFileBytes` 增量等于批长之和。文件数据按预热后至计时结束的目录快照差值，`wal_growth_b` 只计 `.raftlog` 和 `.log`，`file_growth_b` 计所有常规文件长度，`allocated_growth_b` 计 `st_blocks × 512` 变化。另列结束时文件数和总文件长度，统计发生在进程终止前。

[usage/mod.rs](tests/usage/mod.rs) 使用 [getrusage](https://man7.org/linux/man-pages/man2/getrusage.2.html) 采集 CPU 和峰值 RSS，macOS 按字节，Linux 按 KiB 换算。`os_written_b` 为进程写入计数的差值，macOS 读取 [ri_diskio_byteswritten](https://github.com/apple-oss-distributions/xnu/blob/main/bsd/sys/resource.h)，Linux 读取 [/proc/self/io 的 write_bytes](https://man7.org/linux/man-pages/man5/proc_pid_io.5.html)。可能含元数据、后台写和文件系统计账差异。它与日志长度、已分配空间和设备实际写入量是四种不同口径。下面仅列 `unix` 诊断组，各比值分母为相同负载的逻辑字节。

| 负载 | 引擎 | 批编码 B | 日志增量 B | 已分配增量 B | 进程写入 B | 日志比 | 进程写入比 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Small | Raft | 331810 | 331810 | 331776 | 2940928 | 1.0126 | 8.9750 |
| Small | Rocks | 334336 | 336198 | 335872 | 2953216 | 1.0260 | 9.0125 |
| Grouped | Raft | 8991200 | 8991200 | 8990720 | 11583488 | 0.9982 | 1.2860 |
| Grouped | Rocks | 9019904 | 9023621 | 9023488 | 11640832 | 1.0018 | 1.2924 |

组合批中 Raft 的日志比略低于 1，可由显式逻辑键与内部索引编码差异解释。两个引擎的小批进程写入比都接近 9 倍，建议优先在同规格 Linux 独占卷验证组合批和排队延迟，另测长时稳定负载与恢复预算。仅凭这次短窗口不设置产品阈值。

## SlateDB 的独立背压实验

[pressure.rs](tests/pressure.rs) 使用 SlateDB 0.19.0 与两个独立、启用 fsync 的本地对象目录，分别承载主存储和自定义 WAL。先打开 writer，再用读写锁拦住 WAL 的单次 PUT，检查拦截目标在 `db/wal/`。关闭重试、压实、GC 和 DB 缓存，WAL 刷新间隔 10 ms，L0 阈值为预算的 3/4。每次 put 的值长 16 KiB。观察 [SlateDB 内部对 memtable 和 WAL 的合计估算](https://github.com/slatedb/slatedb/blob/53c649b24ee07ab9c5ef80aca482cc7909222285/slatedb/src/db.rs#L299-L389)，等背压计数实际增加，再验证下一次写入和第一条已接收记录的 `await_durable` 均未完成。释放闸门后验证顺序、持久确认、正常关闭重开和全部值。

| max_unflushed_bytes | 受阻前接收条数 | 接收值总量 | 内存估算 B | 进程累计峰值 B |
| ---: | ---: | ---: | ---: | ---: |
| 128 KiB | 4 | 64 KiB | 132,343 | 14,532,608 |
| 512 KiB | 16 | 256 KiB | 528,223 | 15,958,016 |

表为正式默认测试结果，额外 5 次复测的接收条数和内存估算一致。背压阈值可以被最后一次写入越过。测试限定接收量，要求出现背压且大预算档能接收更多记录。两档共用一个进程，第二档峰值包含前一档。它只描述当前输入下的受阻行为，不能当作进程内存硬上限。默认写入返回的 handle 仍待持久确认，实验不将其吞吐或时延与本地同步写比较。未接触 S3 和 TOS，也未覆盖对象存储的真实网络或故障语义。

## 本次取样信息

2027-01-01 UTC，macOS 27.0.1 (26A434)，Apple M4，10 核，16 GiB，`aarch64-apple-darwin`，Rust 1.101.0 (4fe83d837)，dev 测试配置，调试信息关闭。共享主机，三组开始时的 1 分钟负载分别为 19.50、9.40 和 9.01。未控制页缓存、背景 I/O 或 CPU 频率。`pilot` 运行于 10:41:23–10:41:39，随后仅对清单增加可切换的文件后端并给测试补平台输出。`std` 运行于 10:44:58–10:45:19，`unix` 运行于 10:45:19–10:45:30。口径未变，没有剔除异常轮次。正式默认组两项日志测试合计约 18 秒，SlateDB 约 0.42 秒。

本机测试复用同工具链、同 profile 和同版本绑定编译的 C++ 静态库，通过 `ROCKSDB_LIB_DIR` 和 `ROCKSDB_STATIC=1` 绑定。Rust 依赖和测试在独立目录构建。以下 SHA-256 供区分本地样本，二进制摘要仅标识本次产物。

| 输入或产物 | SHA-256 |
| --- | --- |
| Cargo.toml | `aa6453c0289b352d3b85572d5e3e727517f86113a52405564f3dcea788f9ae50` |
| Cargo.lock | `38ae104c6b5294dc77c1a2847fabf5915a15a64804479c67ab001c4a22e2436f` |
| tests/paired.rs | `946d7897e3ed014a35e67ad872bc9da7a92741db54dcb3e0c0b85f4dd784e0bc` |
| tests/pressure.rs | `896b956b1096982d53e52a47fdf8b8e983cb127b353d27c1905cc8865e6d33e5` |
| tests/usage/mod.rs | `d6de3275f2c06bbceaeae56be7d77277cd67c2d5f1cf933dfb822f834acbbecd` |
| librocksdb.a | `af283c7a2cb3e4975262d250b90d71b48cbd592c9f9128052577a02bbfaa31f8` |
| std paired | `12c4b26aa81e4bf145d34b067aa98186dfba8007d84567953912ea41b0e58317` |
| std pressure | `bb8b965ad6c31150f9b398ac2f5ccf5dc2f7a325d5047ce379a00335d4df0665` |
| unix paired | `5feeece65182cdd8cd679e99d33adf8af8bb52df55da995766bcb49bc8d1639c` |
| pilot Cargo.toml | `09c8abfeac5fcf0983e5493d76c474e4daff7773885235e12e4160a42db080cf` |
| pilot tests/paired.rs | `db8e8c57fdb76086f97c2daa81c31f8cb92188dd512e6b1d8feb4dfc7471a2d9` |
| pilot paired | `5113f4ab04c5b588b8445fe431a4fed4b1a7f1e39e71df7a7b87d9aacb77a610` |
| pilot pressure | `d22605ca3c60ec7c62ae1a554fc740cfb58d4be941c64c420eee281915f2d651` |

## 独立源码复测

在另一工作树从锁文件重新编译 RocksDB，清空外部静态库与头文件变量，按上文的两种文件系统特性分别运行。两个配置各 16 次终止及重开，含预热累计 43,520 条，校验器负对照和两档 SlateDB 背压各自通过。单独核对初测 48 行和本轮 32 行的轮次、成员、字节、分位数顺序及正资源计数。两份标准输出的 SHA-256 如下。

| 配置 | 组合批四轮 P50 的中位数，Raft / Rocks，微秒 | 报告摘要 |
|---|---:|---|
| std-fs | 5014.3 / 550.1 | `8dba7065050b861ba70c479287c3cf1be02b586ae4cdb6f6cf0717e032c2b4ff` |
| unix | 2664.3 / 2906.1 | `50efa2d2fc9601d315d8e4ce33dd0500065b4b8d2820a7e22ea1f06cfdb2c6fe` |

复测与其他本地编译任务并发，普通 fsync 下两组时延都明显变大。保留此结果用于校验行为和说明方差，独占卷性能仍待验证。协议适用范围见[T14 集成决定](../../docs/ahadb-v1/engine-gate.md)。
