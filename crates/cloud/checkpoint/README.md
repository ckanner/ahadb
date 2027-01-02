# ahadb-checkpoint

**给固定组的本地 Raft 日志增加一份可独立核对的进度见证。** 它装配 [ahadb-raft-io](../raft-io/README.md) 的真实日志卷。持久化顺序为本机日志、见证文件、见证目录。只有三处都成功返回，调用方才能把此次写入计作这个节点的本地持久化。

本包不运行 Raft、选主、复制、应用状态机或确认业务请求。进度中的 `last_index` 包含未提交尾部，`commit` 是本机持久化的 HardState 字段。应用进度由上层核对。v1 保留全部日志。v2 仅供经过认证的单组切点，保留应用快照及全部后缀。两者均允许按照底层约束替换尚未提交的冲突后缀，不支持在线成员变更。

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
- v1 稳态根目录仅允许 `log/` 和 `checkpoint`，v2 用单个换代目录代替 `log/`。新目录权限至多 0700，新候选文件权限至多 0600。禁止末级软链接、见证硬链接、错误长度、额外条目或残留的 `pending`。普通恢复不会删除候选、补写见证、创建缺失日志或自行选择版本。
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

## 单组换代和见证格式 v2

[共识驱动](../consensus/README.md)负责认证三个投票成员和切点，调用本包前应在卷外保留精确末端、前后两个切点及其证明。v2 的见证使用 `ahadb/checkpoint/v2` 加零字节，组数固定为一，在 SHA-256 之前加入 [128 字节 Anchor](../raft-io/README.md)，总长 340 字节。目录名为 `roll-` 后接切点索引的 16 个小写十六进制位，内部只有 `log/` 和 `image`。快照为上层提供的原始字节，至多 8 MiB。恢复时使用外部预期构造完整规范见证，目录和读取上限均不由卷内内容指定。

1. [切换源代码](src/roll.rs)先检查旧目录、见证和已有快照。独占创建新代，写快照、同步文件并建立日志。同步新代及根目录，严格重开新日志，逐字节验证进度和快照摘要。旧代仍然完整可用。
2. 同目录独占创建专用 `roll.pending`，写入并同步新见证。检查候选字节，原子替换 `checkpoint`，同步卷根，再次核验已选见证。切换期间不接受其他写入。
3. 关闭旧日志后才清理旧代并同步根目录。任何 I/O 失败或回调中断都会隔离当前句柄，禁止继续写入。切换需预留两代可同时存在的空间。

| 打开方式 | 允许的状态 |
| --- | --- |
| `recover`、`recover_exact` | 仅 v1 的完整稳态 |
| `recover_roll(..., Recovery::Strict)` | v2 稳态，独立进度、切点、快照和完整后缀全部相符 |
| `recover_roll(..., Recovery::Transition { previous })` | 由外部明确指定一次切换。前代为 v1 才可使用 `None`。本机见证只能精确等于该进度的前代或后代。先校验并重新同步唯一可达的见证及目录，然后仅清理这次切换中未被引用的已知代。只有前代仍可达时，才允许清理尚未发布的 `roll.pending` |

已选择的代有损坏时，不采用另一个完整目录。未识别的文件、链接、目录和普通写入留下的 `pending` 仍导致拒绝。断电后的介质行为与进程退出分别验收，详见[换代重启实验](../../../experiments/rolling-recovery/README.md)。[大快照换代实验](../../../experiments/checkpoint-pages/README.md)补充逐轮成本、并发开卷拒绝和发布前后强杀的恢复反例。分页复用未表现出稳定的时延收益，当前保持单文件布局。

## 后台预写与前台切换

[预写接口](src/prepared.rs)只适用于本机已有已提交切点的单组卷。调用者先完成固定成员的切点认证，并在卷外持久记录本次换代意图、前后切点和恢复所需的完整证明。普通追加期间还必须独立记录最新精确进度。预留本身不代表可恢复的提交或有效的业务 ACK。

1. 卷持有者调用 `prepare_roll(group, anchor, bytes)`。接收快照所有权，检查组、已提交范围、容量、任期与既有成员顺序，核对当前目录和旧见证，在既有命名规则下独占创建下一代空目录。每卷仅容许一份预留，现有同步换代和离线安装与它互斥。
2. 调度一个受限工作线程执行 `RollJob::run`。核对候选摘要、落盘完整镜像和只有切点的日志，同步并重新打开校验，交还 `PreparedRoll`。任务与令牌都可跨线程移动，不能克隆。即使原卷先关闭，根锁仍保持到最后一个任务或令牌释放。
3. 在此期间，普通更新仍写入旧活动代，只有该代持有最新投票、提交位置与未提交尾部。允许追加时，仅额外识别本次预留的目录。持有根和预留目录的打开句柄，核对设备号、inode、实际类型、文件名和单链接约束。预写可与追加重叠，不能打开第二个同卷写者。
4. 切换前调用者再次确认本组、证书和时间预算。前台调用 `publish_prepared`，以同一预留的内存身份拒绝跨卷令牌。重验原见证、原镜像、两份日志和本地切点，再由[日志层](../raft-io/README.md)补齐最新硬状态及全部后缀。关闭候选日志后，沿用同步换代的目录同步、完整镜像与日志重开、指针替换、发布后复核和旧代退休。前台仍有同步 I/O 和全量校验。
5. 任务失败或令牌被丢弃，普通调用拒绝就绪。只有在后台和令牌均已释放，且卷未因其他错误隔离时，才可用同一组和切点调用 `discard_prepared`。再次检查旧代、同步旧指针、核查预留内容，仅移除已知未发布目录。仍有持有者时返回 `Conflict`。调用方负责限定队列、空间与截止时间，超时应立即隔离并拒绝就绪，不能强行解除文件锁或删除目录。

进程退出、切换结果不明或清理失败时，先排除上一写者，再用原 `Recovery::Transition`、最新精确进度和卷外前后证书处理。即使只预留过空目录也遵守此约束。存在未识别文件、普通 `pending`、错代证明或已选中代损坏时仍然拒绝。预写没有增加磁盘格式、外部临时根或后台清理职责。[强杀与时延对照](../../../experiments/checkpoint-pages/README.md)验证本地卷边界。上层协调、远端归档和跨可用区恢复需要各自验收。

## 落后成员离线换代

本地压缩保持精确进度不变。对旧末端已落后整个切点的副本，`Replacement` 明确给出独立核验的前代切点、精确旧进度、新切点和发送主机任期。需要外部排除旧进程，并事先持久保管这份计划。[上层](../consensus/README.md)核对部署、组、三位成员的卷世代、至少两张同切点证明和消息来源。

- 要求新切点高于旧卷全部日志，含未提交尾部。切点条目的任期不能低于旧末条任期，发送主机的任期不能低于本机或新切点的任期。保留同任期已投出的票，只有跨入更高任期才清空旧票。
- `Volume::replace` 在旧卷和旧进度仍完全吻合时安装快照和无后缀的新代，沿用同一套文件同步、指针发布和旧代清理顺序。新进度的 commit 与末端均为受信切点。后续仍由正常日志复制补齐。
- 中断用 `recover_replacement`。要求当前见证与计划中指定的前代或后代精确相符，重新核验活动代后才可清理另一代。前代仍可达时不得报告安装成功。若此后已有新日志或任期进展，必须使用更新后的外部精确进度。不能通过扫描目录选择更新的数据或回退到历史代。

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
