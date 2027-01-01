# 复核旧 Raft 代码与三个上游版本

2027-01-01 UTC · [选型依据](components.md) · [目标驱动](quorum.md) · [设计评审](review.md) · [本轮验证清单](../evidence/ahadb-raft-replay-2027-01-01.json)

**范围。** 在仓库外从 [SCAP 旧主线 4cd99eb](https://github.com/ckanner/ahadb/tree/4cd99eb3ce404dfa26a8df2536d881f078c9c809) 提取受测代码。树 ID 为 `9e640fca0eeac3fee8dd6b613f5e70f3c64f2297`。这里测试的是旧 cell、旧 Raft 驱动和当时的 SQL 服务，未接入新的 Turso 执行器、共享 WAL 归档和热库承诺。未对当前 ahadb 做 Rust 依赖更新。

## PR 复核时的追加实测

[#11 审查](https://github.com/ckanner/ahadb/pull/11)指出，原演示命令用同一 Cargo 目标目录。那种运行不能证明跨版本构建隔离。保留原观测，补做一次独立复验。三个全新的应用导出目录各对应唯一的 `CARGO_TARGET_DIR`，每个目标在该版本构建前均不存在。分别验证实际加载的 raft 依赖、三个 lock、全部九个测试可执行文件的路径和摘要。仅共享工具链及依赖源缓存。

[追加证据](../evidence/ahadb-raft-isolated-2027-01-01.json)记录原始版本、TiKV 与 TiCSE 版本各 252 项单元、8 项集群和 8 项网络用例。三份按套件排序的用例名清单摘要相同。独立计数仍为每版 268 项。最早一次准备因系统 Bash 的空参数数组展开中断，未把该次算作测试结果。

最后恢复原版本目标目录，独立构建原版 release 服务和 Node SDK。新增一轮成员变更场景 8/8，用时 21.182 秒。历史失败保留，未据此判定稳定性或生产 SLO。新三副本驱动、Turso 及真实云各有单独的发布条件。

## 1. 哪些内容值得保留

| 可复用的旧位置 | 建议保留的检查 | 必须重审的差异 |
|---|---|---|
| [驱动](https://github.com/ckanner/ahadb/blob/4cd99eb3ce404dfa26a8df2536d881f078c9c809/crates/scap-raft-driver/src/lib.rs#L605-L690) | 同一事件循环串行处理、持久之后才发依赖消息、LightReady 与持久应用 | 日志条目改为新业务包，去掉整组镜像更新，补齐应用与 SQL 可见点 |
| [读屏障](https://github.com/ckanner/ahadb/blob/4cd99eb3ce404dfa26a8df2536d881f078c9c809/crates/scap-raft-driver/src/lib.rs#L522-L553) | leader、本任期已提交、内外两类队列限额、不可复用 ticket | 增加 scope、策略代、实际数据根与读者票据的一致快照绑定 |
| [成员测试](https://github.com/ckanner/ahadb/blob/4cd99eb3ce404dfa26a8df2536d881f078c9c809/crates/scap-raft-driver/src/tests/membership.rs) | 孤立、过早晋升、离开联合配置、成员移除与持久不确定 | 增加新盘身份、快照依赖、实际故障域、容量和滚动兼容 |
| [本地持久化](https://github.com/ckanner/ahadb/blob/4cd99eb3ce404dfa26a8df2536d881f078c9c809/crates/scap-raft-rocks/src/lib.rs#L242-L294) | 严格恢复、WriteBatch、WAL 与同步、错误后停用 | 新布局按组和键增量，实际物理用量纳入每卷分配器 |
| [确定投递的三进程测试](https://github.com/ckanner/ahadb/blob/4cd99eb3ce404dfa26a8df2536d881f078c9c809/experiments/raft-cluster/README.md) | 真实 RawNode、独立 RocksDB 目录、受控分区、旧读确认、损坏 WAL 和进程退出 | 父进程转发消息，使用合成应用，不能替代实际网络和业务 SQL |
| [三进程 mTLS](https://github.com/ckanner/ahadb/blob/4cd99eb3ce404dfa26a8df2536d881f078c9c809/experiments/raft-network/README.md) | 真实 TCP 和 mTLS、黑洞、重连、慢副本、快照与授权 | 同一主机内，不能验证真实跨 AZ 尾延迟、断电或云盘合同 |
| [成员变更实验](https://github.com/ckanner/ahadb/blob/4cd99eb3ce404dfa26a8df2536d881f078c9c809/experiments/membership-network/README.md) | 正式旧服务和 SDK、三 voter 加一 learner、旧盘和新盘重启 | 旧 SQLite 和旧 cell 的保留上限。需要在新的 WAL 和对象基线上重新验证 |

## 2. 对照怎样固定

macOS 27.0.1 arm64，Rust 1.90.0，Cargo 锁定，测试 profile 关闭调试信息与增量构建，原生编译使用本机 Command Line Tools 和 libclang。先以原锁文件跑历史提交。再取 [TiKV 锁定的 raft-rs](https://github.com/tikv/raft-rs/commit/975ce718a4116b43a9491d90292bb4183f1c65d4) 和 [TiCSE 锁定的 raft-rs](https://github.com/tikv/raft-rs/commit/0d01b20312f74889a5e44ad4180aade5da2f16fa)，在两份隔离副本中用 Cargo patch 让 `raft` 和 `raft-proto` 同时指向该提交导出的本地目录，按各自清单重新解析，冻结后测试。受测 SCAP 源码不改。三个版本各自组成集群。初次记录没有独立证明三组构建输出目录不同，不能单靠不同源码目录断言编译隔离。复核时须以单独输出目录重跑。

首次尝试用 Cargo `paths` 直接覆盖旧版源码，Cargo 提示依赖图已变化，离线缺 `rand 0.8.8`，命令退出 101。该次图解析不计测试通过。改用显式 patch 后，TiKV 对照没有变更原版本的普通依赖选择，TiCSE 对照解析为 `rand 0.8.8`，相应 `rand_chacha 0.3.1` 和 `rand_core 0.6.4`。这三个实验使用 SCAP 的 registry protobuf 和周边依赖，不能代表完整 TiKV 或 TiCSE 的构建。

### Cargo.lock 的 SHA-256

顺序为工作区、raft-cluster、raft-network。实际解析版本以锁文件为准。上游依赖的完整源码 ID 在[选型表](components.md)。


```text
early
01d6440ddf3bc0646422adc7a48f22af0d1d7036f629b8562ea60428d7d0c4f3
7e7e8f142c1636cd46742f210299cb1b9db85b190fcfb3160156a8837840c684
cd79025ebc1d4e16ef657b1215acbf33cbb28e2dd592925723222146b063710f
comparison-975ce718
257e9af4a84a6dee13706fed27ae8e8bd6300e43451280064e3aec8b68eb0387
4994b917771607668d3b97ecb4c5dede55c31aea2c51d904a875e51e99ac4bcf
685380f44f018baaedb5ad24eab32a39c69ccd08838194b9f1039d0baaa060e7
comparison-0d01b203
4812d57d7a81d5d4766e0766446a11f93ee5ccff44460143be6eef689faaaed9
54d72089888342930a1363fef1f5b066b5a0d10c66765195e3848f8641318c1c
c8c0101c99561c1213b7fd6c14513cec97ef6495d4111a6b103288ed67ba4b16
```

## 3. 本次观察

| 来源 | 7 个模块的单元用例 | 三进程受控投递 | 三进程真实 mTLS | 范围 |
|---|---:|---:|---:|---|
| 旧 SCAP 锁 `ad13f3d9` | 252 / 252 | 8 / 8 | 8 / 8 | 原锁文件。六个模块 233 项，另跑 RocksDB 19 项 |
| TiKV 取样 `975ce718` | 252 / 252 | 8 / 8 | 8 / 8 | 仅替换共识和 codec 源码，SCAP 测试不改 |
| TiCSE 取样 `0d01b203` | 252 / 252 | 8 / 8 | 8 / 8 | 同上，依赖图有变化。单元构建中 raft-proto 61 条、raft 3 条编译警告，包含生成代码的多余括号及生命周期标注 |

七个模块分别为 cell 78、driver 48、runtime 49、store 21、wire 21、transport 16、rocks 19。每组 268 个相同测试，三组不能统计为 804 个不同场景。三组均无忽略、筛掉或失败的测试。该表不含下一节独立四进程合同。原锁的单元测试按默认线程执行，对照单元测试用单一测试线程，三进程合同一律单一测试线程。没有把运行时间当性能结论。

**重要的取证缺陷。** 旧 [IPC 测试](https://github.com/ckanner/ahadb/blob/4cd99eb3ce404dfa26a8df2536d881f078c9c809/experiments/raft-cluster/tests/cluster.rs#L883-L890)和 [mTLS 测试](https://github.com/ckanner/ahadb/blob/4cd99eb3ce404dfa26a8df2536d881f078c9c809/experiments/raft-network/src/harness.rs#L599-L605)把 `ad13f3d` 写死在证据标题里。对照组的标题自然仍是旧值。未修改原实验。逐个核对实际的 Cargo 图、重新执行同配置 `test --no-run --message-format=json` 返回的 fresh 构建产物、两个库的源码路径及入口字节、运行日志对应的测试可执行文件、`--list` 清单与通过集合。三组共 48 个多进程证据文件都核对了结束标记。正式验证器须由构建清单生成实际版本，遇到不符拒绝签收。

按 `crate_name::test_name` 排序，每行 UTF-8 和一个 LF。三份用例清单的 SHA-256 都是 `95e4474a214471f15f7b7dbdc172ad171ef31df8dc9f302c7ddf9731fb285636`。按 `crate_name 空格 SHA-256(test_binary)` 同样排序换行，每组 9 个测试文件的清单摘要如下。摘要用于关联本地观测，不承诺跨路径或不同平台的二进制完全相同。

```text
ad13f3d9  90a4250f3491386836d173687c4a5138fa492e3c658ea595b807ff57c23e5604
975ce718  90f778349d678dcbce90dd79808a19e211f104f4dee94569ef4667725662c0f9
0d01b203  8a90963ad049077130464ee4846ead8b4c1e03a3a00f085f7e0eddd6f41efcb0
```

**如何选。** 三者在上述合同里未分出胜负。建议优先验证 `975ce718`，理由是与 TiKV 取样一致，和旧代码相比依赖变化小，还可以明确验证新任期的读等待策略。旧版 `ad13f3d9` 作为原行为对照。尚未测试混版本成员、数据库格式升级、生产存储性能、异步归档或地域级故障。

### 四进程成员变更单独看

只取原锁 `ad13f3d9`。旧正式 Release 服务的 SHA-256 为 `8c1cc5b29fe9e292870f8f6d80f270a938f6afc5c07c0a23c08611e7ff3aa9e7`，SDK 使用 Node 24.22.1 和 OpenSSL 3.6.3。三个原 voter 加一个候选，所有轮次使用新目录。启动 learner、拒绝过早晋升、快照追赶、联合配置中重启、旧成员返回和仅新成员持有确认记录的恢复都要接受测试。

**原始失败保留。** 第一轮前 7 项通过。第 8 项在 18,914 ms 记录失败。原脚本隔离 leader，要求少数派读失败和变更不能成功，解除隔离后等待就绪，再强读成员视图。[第 508 行](https://github.com/ckanner/ahadb/blob/4cd99eb3ce404dfa26a8df2536d881f078c9c809/experiments/membership-network/run.mjs#L498-L511)进入 [membership() 的第 265 行](https://github.com/ckanner/ahadb/blob/4cd99eb3ce404dfa26a8df2536d881f078c9c809/experiments/membership-network/run.mjs#L262-L269)，实际 409，预期 200，进程退出 1。未走到本轮最终独立核对，不能把它记作 8/8 或此次完整验证的零丢失。脚本没有输出这次 409 的业务错误码。不要把这次失败归因于 Raft 已确认记录丢失，也不能据此断定失败无害。

| 轮次 | 实验条件 | 第 8 项与全轮结果 |
|---|---|---|
| 原始 1 | 直接执行原脚本 | 409，完成 7 / 8 项 |
| 原始 2、3 | 原脚本、同一二进制、新目录 | 两轮均 8 / 8，完成最终原始行核对 |
| 诊断 1、2、3 | Node 进程外层观察 HTTP 返回时间、状态码和成员代，不改变请求与断言 | 三轮均 8 / 8 |
| 诊断 4 | 相同观察条件 | 再次 409，完成 7 / 8 项。实际响应码为 `NOT_LEADER` |
| 诊断 5、6 | 相同观察条件 | 两轮均 8 / 8 |

三轮直接执行中两轮通过，六轮带观测中五轮通过。9 轮中 7 轮通过全部合同，2 轮同一断言失败。各轮核对了同一 Release 的摘要，均使用原测试脚本，观测本身可能影响调度，不能据此估计生产故障概率。每个完整轮次的实际比对为 alpha 68 行、beta 67 行。两个失败轮的第 7 项也核对了这 135 行，第 8 项最终核对未完成。

**能确定的事实。** 诊断 4 在进程相对时间 13,513 ms 读到 term 4、leader 4，隔离中 15,524 ms 管理变更返回 `503 MEMBERSHIP_UNKNOWN`。解除隔离后，15,532 和 15,536 ms 观察到两次 ready 200。接下来 15,547 ms 的成员 GET 返回 `409 NOT_LEADER`，与首次失败相同的断言和调用位置。11 ms 是两次响应的观测间隔，不足以推导选举耗时或谁在何时接任。这足以否定“ready 成功就保证下一次权威读成功”。没有观察到少数派成功提交的证据。

**为什么会出现这种时序。** [readyz](https://github.com/ckanner/ahadb/blob/4cd99eb3ce404dfa26a8df2536d881f078c9c809/crates/scap-server/src/node.rs#L597-L604)只看停止标志和本地 ready。[SQL worker](https://github.com/ckanner/ahadb/blob/4cd99eb3ce404dfa26a8df2536d881f078c9c809/crates/scap-server/src/worker.rs#L201-L235)在自己的观察时机更新该标志。[脚本选取第一个 200 的节点](https://github.com/ckanner/ahadb/blob/4cd99eb3ce404dfa26a8df2536d881f078c9c809/experiments/membership-network/run.mjs#L222-L235)后再发另一次管理请求。真实成员读取走 [ReadIndex](https://github.com/ckanner/ahadb/blob/4cd99eb3ce404dfa26a8df2536d881f078c9c809/crates/scap-raft-runtime/src/lib.rs#L814-L826)，调用时[必须仍是可当选的 leader](https://github.com/ckanner/ahadb/blob/4cd99eb3ce404dfa26a8df2536d881f078c9c809/crates/scap-raft-driver/src/lib.rs#L838-L844)。[管理错误分类](https://github.com/ckanner/ahadb/blob/4cd99eb3ce404dfa26a8df2536d881f078c9c809/crates/scap-server/src/management.rs#L89-L103)和 [HTTP 映射](https://github.com/ckanner/ahadb/blob/4cd99eb3ce404dfa26a8df2536d881f078c9c809/crates/scap-server/src/management.rs#L405-L419)会将 NOT_LEADER 等状态映射为 409。因此 ready 和下一次权威读取中间有角色变化窗口。原始日志不足以单独还原首次 409 的确切内部时刻。

**待关闭的 M05。** 新实现将 ready 只作路由提示。保留“就绪观察到权威读之间主动触发换主”的定向故障测试。记录每次请求的旧新任期、读 context、应用水位、拒绝码及最终成员和 SQL 见证。只读恢复允许在原 deadline 内重新发现、重新取得新屏障，既不得复用旧屏障，也不得把第一次失败从可用性分母里删除。管理变更先查原操作是否已经生效，禁止自动重提。未修改旧程序或放宽旧测试。

## 4. 复现顺序

使用仓库外临时目录。固定 Cargo 与原生工具链，测试和正式构建分开。先用历史源码，重跑时每轮分配新的证据目录。三个候选分别使用全新的 target。只能复用核过的依赖缓存。每次重新比较要重新创建 work，并在原版 Release 构建前显式恢复原版目录。`LIBCLANG_PATH` 按机器上实际安装位置设置。执行四进程实验需 Node 24.22.1 和 OpenSSL，实验使用本机回环地址与临时数据。

```sh
set -eu
project=$(pwd -P)
work=$(mktemp -d)
mkdir "$work/early"
git archive 4cd99eb3ce404dfa26a8df2536d881f078c9c809 -- \
  Cargo.toml Cargo.lock rust-toolchain.toml crates sdk/node \
  experiments/raft-cluster experiments/raft-network experiments/membership-network \
  | tar -x -C "$work/early"
export CARGO_HOME="$work/cargo-cache" CARGO_TARGET_DIR="$work/target-original"
test ! -e "$CARGO_TARGET_DIR"
unset LLVM_PROFILE_FILE CARGO_LLVM_COV_TARGET_DIR RUSTFLAGS CARGO_ENCODED_RUSTFLAGS RUSTC_WRAPPER
export CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=4
cd "$work/early"
cargo +1.90.0 test --locked --lib -p scap-raft-store -p scap-raft-driver -p scap-cell -p scap-raft-wire -p scap-raft-transport -p scap-raft-runtime
cargo +1.90.0 test --manifest-path experiments/raft-cluster/Cargo.toml --locked -- --test-threads=1
cargo +1.90.0 test --manifest-path experiments/raft-network/Cargo.toml --locked -- --test-threads=1
cargo +1.90.0 test --locked --lib -p scap-raft-rocks
```

版本对照每次从原树单独导出，不在受测工作树执行 `cargo update`。以下为 Bash 形式。第一次准备时允许获取缺少的依赖，锁定后的测试使用离线模式。

```bash
git clone --bare https://github.com/tikv/raft-rs "$work/raft-rs.git"
for rev in 975ce718a4116b43a9491d90292bb4183f1c65d4 0d01b20312f74889a5e44ad4180aade5da2f16fa
do
  dir="$work/comparison-${rev:0:8}"
  export CARGO_TARGET_DIR="$work/target-${rev:0:8}"
  test ! -e "$CARGO_TARGET_DIR"
  mkdir -p "$dir/deps"
  git --git-dir="$work/raft-rs.git" archive "$rev" | tar -x -C "$dir/deps"
  git -C "$project" archive 4cd99eb3ce404dfa26a8df2536d881f078c9c809 -- \
    Cargo.toml Cargo.lock rust-toolchain.toml crates \
    experiments/raft-cluster experiments/raft-network | tar -x -C "$dir"
  cd "$dir"
  overrides=(--config "patch.'https://github.com/tikv/raft-rs'.raft.path='$dir/deps'"
             --config "patch.'https://github.com/tikv/raft-rs'.raft-proto.path='$dir/deps/proto'")
  for root in . experiments/raft-cluster experiments/raft-network
  do
    (cd "$root" && cargo +1.90.0 "${overrides[@]}" tree -p scap-raft-driver --depth 2)
  done
  cargo +1.90.0 "${overrides[@]}" test --locked --offline --lib \
    -p scap-raft-driver -p scap-raft-store -p scap-cell -p scap-raft-wire \
    -p scap-raft-transport -p scap-raft-runtime -p scap-raft-rocks -- --test-threads=1
  for suite in raft-cluster raft-network
  do
    cargo +1.90.0 "${overrides[@]}" test --locked --offline \
      --manifest-path "experiments/$suite/Cargo.toml" -- --test-threads=1
  done
done
```

四进程验证使用原始源码和版本，见[既有测试入口](https://github.com/ckanner/ahadb/blob/4cd99eb3ce404dfa26a8df2536d881f078c9c809/experiments/membership-network/run.mjs)。仅在专用临时目录内生成运行数据，不能将生成的私钥、凭据、数据库和进程日志写入仓库。

```sh
cd "$work/early"
export CARGO_TARGET_DIR="$work/target-original"
CARGO_BUILD_JOBS=3 cargo +1.90.0 build --release -p scap-server --locked
npm --prefix sdk/node ci --ignore-scripts --no-audit --no-fund
npm --prefix sdk/node run build
export SCAP_SERVER_BIN="$CARGO_TARGET_DIR/release/scap-server"
export SCAP_MEMBERSHIP_EVIDENCE_DIR="$work/membership-evidence"
mkdir -p "$work/scratch"
TMPDIR="$work/scratch" node experiments/membership-network/run.mjs
```

诊断轮同样使用独立的 `SCAP_MEMBERSHIP_EVIDENCE_DIR` 和 `TMPDIR`。从历史仓库的提取目录使用 `node --input-type=module` 执行下段。观察器只记录 ready 的成功时间、成员接口的方法、状态和响应中的有限字段，不输出令牌、请求内容或原始响应。它不会修改返回值、重试请求或调整超时。首次失败来自未装载观察器的原始轮次。

```js
import {performance} from 'node:perf_hooks'
const send = globalThis.fetch
globalThis.fetch = async function (...args) {
 const rep = await send(...args)
 const url = new URL(rep.url)
 if (url.pathname==="/readyz" && rep.status===200) {
   console.log("DIAG ready",Math.round(performance.now()),rep.status)
 }
 if (url.pathname==="/v1/admin/membership"){
   const meta = ["DIAG membership",Math.round(performance.now()),args[1]?.method,rep.status]
   rep.clone().json().then(x=>console.log(...meta,x.code??"-",x.membership?.term??x.term??"-",x.membership?.leader_id??x.leader_id??"-")).catch(()=>{})
 }
 return rep
}
await import("./experiments/membership-network/run.mjs")
```
