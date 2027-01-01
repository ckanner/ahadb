# ahadb-checkpoint

**给固定组的本地 Raft 日志增加一份可独立核对的进度见证。** 它装配 [ahadb-raft-io](../raft-io/README.md) 的真实日志卷。持久化顺序为本机日志、见证文件、见证目录。只有三处都成功返回，调用方才能把此次写入计作这个节点的本地持久化。

本包不运行 Raft、选主、复制、应用状态机或确认业务请求。进度中的 `last_index` 包含未提交尾部，`commit` 是本机持久化的 HardState 字段。没有记录应用进度。保留全部日志，允许按照底层约束替换尚未提交的冲突后缀，不支持裁剪、快照安装或组清单变更。

## 调用契约

[Volume](src/lib.rs) 复用底层 `Identity`、`Group`、`Progress`、`Entry`、`HardState`、`Error` 和 `Result` 类型。初始化和重开时由调用方从卷外提供 `(deployment, node, volume_incarnation)` 以及完整的 `(group, group_incarnation)` 清单。两类身份的所有分量均为非零 128 位整数。组数为 1 至 1,024，身份对去重，允许同一组号的不同世代。清单输入顺序不影响恢复。

| 操作 | 约束 |
| --- | --- |
| `Volume::create(root, identity, groups)` | 仅新建。目标必须不存在，父目录须已就绪。初始化失败后保留残留物，不在原路径重建 |
| `Volume::recover(root, identity, groups)` | 仅恢复。先核对外部身份、本地见证，再核对原生日志每组元数据、索引和全部条目摘要。任何差异都拒绝 |
| `Volume::recover_exact(root, identity, expected)` | `expected` 为卷外可信的 `&[(Group, Progress)]`。另要求见证进度逐项相等，连更长的日志也需人工或上层协调 |
| `persist(group, entries, hard)` | 同步写一个组的条目或 HardState 变化，返回该组的本机 `Progress`。空写、未知组、非法输入、替换已提交前缀由底层拒绝 |
| `entry(group, index)`、`progress(group)` | 读取本地条目或进度。读取时不推断提交、应用或调用者权限 |

**同盘回滚边界。** 如果日志和见证一同回滚到同一份合法旧镜像，仅用本地 `recover` 无法发现它。[单元测试](src/tests.rs)保留这个反例，并用更新的外部进度证明 `recover_exact` 会拒绝。部署方应在重新加入复制组、发出应答或提供读服务前完成独立校验与旧节点隔离。不能用这份见证本身生成“外部已知进度”。

## 文件、排他和同步顺序

卷使用稳定、私有的 UTF-8 绝对路径，运行期间禁止外部修改目录、切换挂载或绕过本包直接打开底层日志。运行在支持文件与目录同步、同目录原子替换和本地文件锁的 Unix 文件系统。需要可信父目录与上层独占卷分配。本包不负责防护恶意写者，也没有认证任意共享文件系统。

- [目录实现](src/directory.rs)在卷根目录文件描述符上持有 [File::try_lock](https://doc.rust-lang.org/1.101.0/std/fs/struct.File.html#method.try_lock) 独占锁。先加根锁再读见证和打开日志，释放时先关闭底层日志，最后释放根锁。锁冲突直接返回 I/O 错误。Unix 下使用 [flock](https://github.com/rust-lang/rust/blob/4fe83d837d4fb63f0c49e9bf5c74ea07cb8ced25/library/std/src/sys/fs/unix.rs#L1373-L1407)，属于[协作式本地锁](https://man7.org/linux/man-pages/man2/flock.2.html)。跨主机旧持有者必须另行隔离。
- 稳态根目录仅允许 `log/` 和 `checkpoint`。新目录权限至多 0700，新候选文件权限至多 0600。禁止末级软链接、见证硬链接、错误长度、额外条目或残留的 `pending`。恢复不会删除候选、补写见证、创建缺失日志或挑选某个“看起来较新”的版本。
- 每次写入先验证旧见证等于已接受的完整状态，随后调用底层 `Volume::persist`。成功后核对根目录布局，按新进度生成所有组的见证。在同目录独占创建 `pending`，写全后同步文件，执行 [rename](https://man7.org/linux/man-pages/man2/rename.2.html) 替换 `checkpoint`，最后[同步所在目录](https://man7.org/linux/man-pages/man2/fsync.2.html)。首次安装还同步根目录的父目录。
- 旧见证损坏、底层不确定 I/O、后续发布错误或同步回调异常都会封锁该实例的所有组。禁止绕过见证继续工作。重开时仅接受日志和见证完全一致的状态，重做见证文件、根目录及父目录的同步。若日志已前进而见证未跟上，拒绝重开。若改名已可见但最后一次目录同步结果未知，只有通过严格校验和所有恢复同步之后才能返回新句柄。无法从此推断此前调用者是否已收到应答。

## 见证格式 v1

[编码实现](src/witness.rs)使用定长大端字段。完整大小为 `108 + 104 × group_count` 字节，最多 106,604 字节。读入长度和组数只取决于调用方的受限清单。恢复仅从固定位置解析进度，重新使用传入身份构造规范字节，并逐字节比较整份文件。

| 顺序 | 字段 | 字节数 |
| --- | --- | ---: |
| 1 | ASCII `ahadb/checkpoint/v1` 和一个零字节 | 20 |
| 2 | deployment、node、volume_incarnation | 48 |
| 3 | group_count | 8 |
| 4 | 每组按完整身份排序，依次为 group、group_incarnation、term、vote、commit、last_index、last_term、32 字节日志链摘要 | 每组 104 |
| 5 | 以上全部字节的 SHA-256 | 32 |

摘要用于发现损坏。相同介质上的两份数据无法独立证明新鲜度。每次成功写都需要读取并重写整份见证，并且在内层日志同步之外再同步文件和目录。组数、并发与有限磁盘下的吞吐和恢复时延尚待单独实测。不能把纯 Raft Engine 的单批结果当成本包的性能。

## 验证

从仓库根目录执行。需要与底层相同的原生构建工具、Rust 1.101.0、nightly-2027-01-01、llvm-tools-preview 和 cargo-llvm-cov 0.9.4。若缺少门禁所需映射或任一文件的任一指标未达正分母 100%，不通过。

```sh
set -eu
cd crates/cloud
export CARGO_TARGET_DIR="$(mktemp -d)"
export CARGO_LLVM_COV_TARGET_DIR="$CARGO_TARGET_DIR/nightly"
export CARGO_BUILD_JOBS=2 CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0
cargo +1.101.0 fmt --all -- --check
cargo +1.101.0 clippy --locked -p ahadb-checkpoint --all-targets -- -D warnings
cargo +1.101.0 test --locked -p ahadb-checkpoint --lib -- --test-threads=1
cargo +nightly-2027-01-01 llvm-cov clean --workspace
cargo +nightly-2027-01-01 llvm-cov --workspace --lib --locked --branch --no-cfg-coverage --no-cfg-coverage-nightly --json --output-path "$CARGO_TARGET_DIR/unit.json" -- --test-threads=1
python3 ../../scripts/check_unit_coverage.py "$CARGO_TARGET_DIR/unit.json" --root . --policy coverage-policy.json
```

单元测试覆盖新建、锁冲突、1,024 个组、独立已知摘要、故障隔离、磁盘损坏、原子替换和各同步点的错误。曾复现末级软链接后附 `/` 或 `/.` 时系统跟随链接，现已先归一化末尾路径并保留回归测试。[独立进程验收](../../../experiments/checkpoint-restart/README.md)另行运行，不进入单元覆盖。
