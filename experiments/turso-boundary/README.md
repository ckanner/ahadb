# Turso 0.8.4 事务与回放回归

将[历史外部实验](../../docs/ahadb-v1/lab.md)中的关键交错改成可重复执行的 Rust 集成测试。`ahadb-turso-boundary` 只有测试目标，依赖放在 `dev-dependencies`，不构建产品库或服务。每个用例在新的临时目录使用真实文件和原生 MVCC。只写合成数据，不访问桶。这里的成功不计入第一方生产文件的单元覆盖率。

## 在仓库根目录重跑

使用 Rust 1.101.0、系统 C/C++ 编译环境及 [turso_core 0.8.4](https://github.com/tursodatabase/turso/tree/72eafab83fee6ad5876657c5861b1fc9e5a39ec1/core)。该版本与[原始探针](../../docs/ahadb-v1/evidence.md)同源。锁文件固定 crate 校验和与传递依赖，不改现有服务的工具链。首次构建需访问 crates.io。复跑可以在 `clippy` 和 `test` 的 `--locked` 后加 `--offline`。

```sh
set -eu
export CARGO_BUILD_JOBS=2 CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0
manifest=experiments/turso-boundary/Cargo.toml
cargo +1.101.0 fmt --manifest-path "$manifest" --all -- --check
cargo +1.101.0 clippy --manifest-path "$manifest" --locked --all-targets -- -D warnings
cargo +1.101.0 test --manifest-path "$manifest" --locked --test boundary -- --test-threads=1
```

`--test-threads=1` 只让测试用例逐个运行，每个并发用例内部保留真实 OS 线程。每例有 45 秒总期限，事务队列和准备屏障每次等待最多 10 秒。负对照的 100 毫秒只在两个线程均已进入调度、首个真实事务完成 DML 后开始计时。通道断开、SQL 错误或线程失败均不能冒充超时。

## 六项检查

| 用例 | 判定 |
|---|---|
| `disjoint_writes…` | 同一库 16 个线程、16 条连接各自读取同一控制行，再写独立任务、SQL 随机值和 1 KiB 见证行。全部读到各自的私有修改，独立读者仍见原状态后才能一起提交。第二道屏障要求全部原线程到达 `serialize_row_version` 才能继续。逐帧校验偏移、CRC 链衔接、完成和推进次数、与真实文件一致的字节，允许组内共享同步。新文件仅凭基线和捕获日志恢复，核对每条原始 `RETURNING`、任务、见证与载荷 |
| `single_writer…` | 同一 DML 调度加互斥锁。第一笔未放行时，第二笔必须无法写完。两笔随后逐一回滚，库保持原状 |
| `real_anchor…` | 真实控制表读取后，在另一连接提交任务修改。原事务对任务表仍见旧值，尚未取快照的 `BEGIN DEFERRED` 连接和原事务结束后的新读均见新值。此项不推断其他版本获取快照的时机 |
| `two_claimants…` | 先固定竞争者快照，另一连接先完成认领。旧事务再写同键必须返回 `WriteWriteConflict`。拒绝宽泛匹配任意引擎错误，最终仅有赢家的任务和见证 |
| `result_without…` | 零行更新仍可取得随机查询结果，提交后再做一次真实写回滚。日志偏移不变，帧、完成、推进和同步计数均为零。随后正常提交必须在同一观察器中产生完整一帧 |
| `snapshot_foreign_key…` | 两连接开启并核对外键。插入子行与删除父行分别先行，再交叉提交。四种无护栏组合均复现孤儿行，两种共写父行的组合均只有一个赢家。关闭并重新打开后再次检查。这里固定已知缺陷，不能据此开放任意外键写入 |

[观察器](tests/observe/mod.rs)把写入交给真实 [`DurableStorage`](https://github.com/tursodatabase/turso/blob/72eafab83fee6ad5876657c5861b1fc9e5a39ec1/core/mvcc/persistent_storage/mod.rs#L25-L104)。行版本准备和帧序列化分开取证，后者只复制字节并转发回调，不在引擎持锁期间等待其他事务。组提交可能由别的线程代写，不能按回调顺序分配请求身份。

三个回放反例均须保留。错放日志会读到原始基线。少最后一个字节时，本版本仍能读出前 15 个完整事务。多一个有效提交时，之前的 16 组任务和回执仍可完全匹配，但控制行版本已经变化。上层必须独立验证授权的提交末端。

## 证据与限制

2027-01-01 UTC，macOS 27.0.1 arm64，Rust 1.101.0。首次运行 5/6。恢复样本使用无后缀的库文件，误将日志放在 `文件名-log`，而引擎默认按 [`with_extension("db-log")`](https://github.com/tursodatabase/turso/blob/72eafab83fee6ad5876657c5861b1fc9e5a39ec1/core/storage/journal_mode.rs#L59-L97) 定位。修复样本命名后保留此反例。首次 Clippy 拒绝冗余克隆，仓库包名检查发现缺少显式 `[dependencies]` 表，两项分别修改测试和清单后复验。

最终样本通过格式、Clippy、包名检查和 6/6 集成用例。固定同一测试二进制，外层分别用 1 和 6 个测试线程，各启动 20 个独立进程，每轮均通过 6/6，没有跳过的用例。以下为本机输入和产物的 SHA-256。不同构建路径和平台的产物需记录各自摘要。

```text
Cargo.toml fa5f3899c559ff210d8141d0b860b13631e745092ce141b01513789652752522
Cargo.lock 09eddee2fa3fbe2e4ec14c455893bf5ba5a71cd4bfee55fb841187e71d26d26a
tests/boundary.rs cafe66e33d848bd947857bcde5e9fe4790f3b1f12f82f05daef99cf8eb754d7a
tests/observe/mod.rs e96702b96dcbf8c8a780aa4ed76ff509c59e55a76afe2d2b971ea6f2906f4bf7
boundary-66afefef51dcf30c 618073707686ef6723048986b91d338edf47ead34a9c85ead8c5206205ee7572
```

未覆盖服务级多主机、64 进程、私有代在线切换、远端批准、回执查证、断电、跨区 Raft、对象存储和 Mesh 切换。这里的恢复使用同一测试进程内新的文件和引擎实例。已确认的是固定版本的一组行为，每次升级需复测，并评审已知缺陷是否变化。
