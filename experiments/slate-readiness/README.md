# SlateDB 0.19.0 的写入、故障和接管实验

**建议保留为可重建索引的候选。** 对本次配置，拆出独立 WAL 能让已打开的实例在主存储离线时完成一次小写入。一旦需要刷新 manifest 或换进程打开 writer，主存储就会回到关键路径。仅凭 `with_wal_object_store` 或 `with_wal_writer` 两个扩展入口，无法证明满足 ahadb 的[热库写入要求](../../docs/ahadb-v1/hot-writes.md)。

这是 T12 的**独立集成实验**。输入为固定的键、值和序号。实验直接调用已发布的 SlateDB，没有实现 ahadb 的 SQL 执行、Raft、请求去重、提交或恢复逻辑。结果限于这组配置和故障点，不排除改动架构、替换底层存储或自定义 WAL 后重新验证。

## 复现

从仓库根目录执行。需要 Rust 1.101.0、rustfmt、Clippy 和支持文件及目录同步的 Unix 临时目录。首次取包使用 crates.io，依赖已缓存时也可给 `cargo` 子命令加 `--offline`。测试本身不访问云服务，不需要对象存储账号。

```sh
set -eu
cd experiments/slate-readiness
export CARGO_TARGET_DIR="$(mktemp -d)"
export CARGO_BUILD_JOBS=2 CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0
cargo +1.101.0 fmt --all -- --check
cargo +1.101.0 test --locked --tests -- --test-threads=1 --show-output
cargo +1.101.0 clippy --locked --all-targets -- -D warnings
```

预期 `readiness` 报告 7 项通过，0 失败、忽略和过滤。`restart::process_reopen_after_faults` 内部逐一执行 5 种子进程场景。通过后应看到五条 `recovered 13 and accepted 14`，并核对每条实际读回的 WAL 对象路径。工作区有独立的 [Cargo.toml](Cargo.toml) 和 [Cargo.lock](Cargo.lock)。直接依赖全部位于 `dev-dependencies`，关闭 SlateDB 的默认功能，本机解析的依赖树不含 AWS SDK、reqwest 和 Foyer。升级时重新检查功能和依赖树。

一次本地复测使用 macOS arm64、`rustc 1.101.0 (4fe83d837)`，依赖已缓存且断开 Cargo 网络访问。在空输出目录上，构建与 7 项测试合计约 67 秒，随后 Clippy 约 32 秒，输出目录约 488 MiB，复用本次编译结果再次运行约 2.4 秒。这是本地测试成本，不能作为数据库性能基准。

## 从写入到恢复

[集成测试](tests/readiness.rs)使用 `slatedb` 和 `slatedb-common` 0.19.0，源码对应 [53c649b2](https://github.com/slatedb/slatedb/tree/53c649b24ee07ab9c5ef80aca482cc7909222285)。[故障注入器](tests/gate/mod.rs)封装 `object_store` 0.14.3 的 [LocalFileSystem::with_fsync(true)](https://github.com/apache/arrow-rs-object-store/blob/f6b63d9be6524fdf5af0a7fd6142ea9318c16cd7/src/local.rs#L307-L325)。主存储和独立 WAL 使用不同临时目录。每个阶段分别记录读请求、被拒请求、写尝试与成功的 PUT。只有真实 `put_opts` 返回成功才计为发布。读失败覆盖 `get_opts`（含 HEAD）和 LIST，也可以仅拒绝前者。条件 PUT 可能出现多次尝试，不能以请求次数推导持久化次数。

| 验证点 | 观察结果与判定 |
|---|---|
| 外部序号 | [写入逻辑](https://github.com/slatedb/slatedb/blob/53c649b24ee07ab9c5ef80aca482cc7909222285/slatedb/src/batch_write.rs#L248-L262)接受 11、13 的正向跳号。用另一份值重复 13 或补交 12，均须返回 `Invalid`，错误中的当前值为 13，原值不变。正常关闭重开后再次验证，随后 14 成功，默认的 0 触发自动分配 15。再重开验证两份数据。 |
| 写句柄和可见性 | 暂停下一次 WAL PUT，拿到 [WriteHandle](https://github.com/slatedb/slatedb/blob/53c649b24ee07ab9c5ef80aca482cc7909222285/slatedb/src/db.rs#L2101-L2177) 后，默认读已见新值，`Remote` 读仍为空，`await_durable()` 仍待完成。放行同一请求后，WAL PUT 成功，持久化等待完成，`Remote` 读可见。 |
| 冷重开 | 已正常关闭的非空库，先拒绝所有读，确认在 manifest LIST 失败。再允许 LIST、拒绝 GET，确认失败路径为 manifest 文件。两次都要求 `Unavailable`、注入标记和零写尝试。恢复读取后重新打开，读回 13，再写 14。 |
| [独立 WAL 存储](https://github.com/slatedb/slatedb/blob/53c649b24ee07ab9c5ef80aca482cc7909222285/slatedb/src/db/builder.rs#L275-L291) | 热实例完成一次持久化写和读，独立 WAL 收到 PUT，主存储读写尝试均为零。恢复主存储以正常关闭，然后仅拒绝主存储 GET。冷重开在读取 manifest 时失败，未触达 WAL。解除故障后原值及序号仍在。 |
| 已打开实例主动刷新 | 同样拆出 WAL，正常刷新一次，再拒绝主存储 GET，显式调用 `refresh_manifest()`。返回 `Unavailable`，订阅状态进入 `CloseReason::Panic`，随后 PUT 被拒。这里的 [Panic 枚举映射](https://github.com/slatedb/slatedb/blob/53c649b24ee07ab9c5ef80aca482cc7909222285/slatedb/src/error.rs#L564-L570)不等于操作系统进程崩溃。解除故障并新建实例后可读写。 |
| [自定义 WAL 初始化](https://github.com/slatedb/slatedb/blob/53c649b24ee07ab9c5ef80aca482cc7909222285/slatedb/src/fence.rs#L84-L124) | 通过 `with_wal_writer` 挂入只记 epoch 并故意返回唯一错误的 `WriterInit`。阻断 GET 时回调计数为 0。恢复 GET 后成功发布新 manifest，回调在 epoch 2 执行一次，打开按预期失败。下次原生打开看到 epoch 3 和原始数据。这个探针只验证回调顺序。 |

顺序约束落在同一写实例的序号上。来自不同 Raft 组的局部 index 可能相同或倒退。即使接入派生索引，也需要定义统一投影顺序，持久记录每个来源的进度，验证重放与原决定一致。重复序号返回错误不会返回原请求结果。写句柄和默认可见性也不能直接充当 ahadb 的提交证明。

## 杀进程、保持故障，再恢复

[子进程测试](tests/restart/mod.rs)每次使用新目录。预热后写入 13 并等待 WAL 持久化，断言该阶段只成功发布了一个 WAL 对象。子进程告知父进程实际路径和已到达的故障点。父进程检查退出状态，并尝试在相同故障下打开 writer。恢复后用全新对象客户端验证收到对**那个 WAL 对象**的 GET、原值正确、拒绝重复 13、接受 14。

| 场景 | 结束子进程时观察到什么 | 仍有故障时重开 |
|---|---|---|
| None | 成功后直接 `process::exit(79)`，跳过正常关闭和析构 | 无故障对照，直接恢复 |
| Get | 序号 13 的写入期间已拒绝 GET，WAL PUT 成功，未发生读请求 | manifest GET 失败 |
| Put | 13 持久化后拒绝写操作，14 的 WAL PUT 失败，等待持久化返回注入错误 | manifest PUT 失败 |
| Offline | 13 持久化后拒绝读写，14 的 WAL PUT 失败 | manifest LIST 失败 |
| Stall | 13 持久化后将 14 的 WAL PUT 挂在底层调用之前，等待持久化超时，未成功发布 | 挂起 manifest PUT，打开超过观察窗口仍未完成 |

除 None 外，父进程收到场景标记后再杀掉子进程，Unix 上检查信号 9。收到标记只保证当时子进程还活着，遇终止错误时内部 writer 可能已经停止。每个用例和每种进程场景各有 15 秒截止时间，子进程操作最多 8 秒，关键等待最多 4 秒。只有 Stall 用例把**已观察到指定挂起点之后**的 40 毫秒超时作为预期行为。其余故障须返回指定错误且携带注入标记。所有写阻断都发生在底层操作前，不能外推到服务端已保存但响应丢失的情形。

## 交叉检查

在同一测试二进制上分别串行重复 12 次、7 线程重复 10 次，全部通过。另将测试源复制到临时目录，每次只改变以下一处，清理该实验的本地编译产物，重编并仅运行对应项。七组负对照均在目标断言失败，没有靠超时或编译错误判定。

| 单点改动 | 应被哪一项捕获 |
|---|---|
| 把过期请求改成自动分配序号 | 外部序号校验不能再收到预期的拒绝 |
| 让 GET 故障注入错误地只匹配 HEAD 字符串 | 冷 writer 意外打开 |
| 将 `Remote` 查询改用 `Memory` | 持久化前读到新值 |
| 把独立 WAL 重新指向离线的主存储 | 热写持久化失败 |
| 探针记录的 epoch 增加 1 | 与初始 epoch 的增量不符 |
| 子进程在成功写入的对象名后追加错误后缀 | 重开读集合找不到指定 WAL |
| 主动刷新前恢复主存储 | 刷新成功，缺少预期的注入错误 |

## 实验边界与后续验收

- 关闭重试、后台压缩、GC 和 DB 缓存，WAL 刷新间隔 20 毫秒，manifest 周期 600 秒。首轮直接从 `build()` 返回开始注入，两个热实例断言失败，记录到 6 次额外 manifest GET。按[上游的启动测试](https://github.com/slatedb/slatedb/blob/53c649b24ee07ab9c5ef80aca482cc7909222285/slatedb/src/fence.rs#L242-L265)等待两个刷新计数后，曾再出现 5 次 GET。显式关闭默认启用的 GC 后重测，仍保留零额外读的断言。计数器仅用来隔离启动活动。另有显式刷新用例专门覆盖读失败。
- 热写仅覆盖内存能容纳的单次小请求和独立 WAL 可用时的短窗口。长期运行、GC 和压缩竞争、内存与保留容量上界、冷页缺失、跨可用区多数派、真实云端故障以及物理断电均为 `NOT_RUN`。测试时的文件同步不能证明设备断电后的行为。
- 下轮应接入同一份批准决定，核对快照与重放结果，给出受限内存下的流控、恢复成本和延迟曲线。如需成为写入依赖，还要证明桶失联时可以隔离旧 writer、安全接管和校验元数据。现阶段可将重建放在主路径之外，保留上游接入选项。
