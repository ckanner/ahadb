# ahadb 更名与导入验证记录

2027-01-01 UTC · [代码 5ac52ab](https://github.com/ckanner/ahadb/commit/5ac52abd8a7ce56c121afb53f60f73eeeaaa11d4) · [原始导入](../upstream/README.md) · [设计](README.md) · [性能](performance.md)

以下命令和报告针对当时提交，保留原样。M1 起新增独立 Rust 工作区，当前候选请按[双报告流程](../engineering/cloud-coverage.md)采集及验收，禁止以原有单报告放行。

## 验证范围

本轮对现有对象协议改名，更新编译边界、服务/SDK 命令、验证工具调用和文档。没有把新事务内核、共享 Raft 日志、TOS 适配、独立注册中心或 Mesh 写入流量引入运行时。所有数据库和请求为合成数据。以下是本地结果，不继承历史 GitHub Actions 成绩，也不代表真实 AWS 或火山引擎验收。

| 取证点 | 内容 |
|---|---|
| 导入 | `ed4e40e961b4365eb92355ec2053c6402cc537f1`。80 个归档标签，314 个提交，78 个 PR head 全部核对 |
| 更名 Release | `5ac52abd8a7ce56c121afb53f60f73eeeaaa11d4`。从 Git bundle 独立克隆，使用仓库构建程序产生新目标目录并绑定源码、可执行文件及原生库 |
| 服务二进制 SHA-256 | `7277319432344ec907db7ee86661be71555640a8e81a9a4ec8b061fa8b3c4b16`。供本次关联用，编译路径和环境变化可能产生不同摘要 |
| 测试平台 | Debian 13 ARM64，隔离虚拟机，4 vCPU，5 GiB 内存，无宿主共享工作目录。Rust 1.90.0、nightly-2025-09-18、cargo-llvm-cov 0.6.21、LLVM 19 libclang、Python 3.13.5、coverage 7.10.6、Node 22.16.0、SeaweedFS 4.51 |
| 代码对应 | 先在独立暂存树进行 Rust 和 SDK 验证，再与 Release 提交逐个比较工作区清单、Cargo.lock、工具链和 `crates`、`contracts`、`sdk`、`scripts`、`experiments` 的 Git 对象 ID，均相同。后续报告和规划属于文档层 |

## 实际运行的检查

| 验证 | 结果 |
|---|---|
| 导入前 Rust stable | 1,020 项通过，范围为工作区 lib、bin 和全部 feature |
| 更名后 Rust stable | 同样 1,020 项通过。工作区与四个独立实验工程的 rustfmt、Clippy 严格警告均通过 |
| nightly 单元覆盖 | 1,020 项通过，85 个 Rust 生产文件逐文件 100%。合计 18,228 行、1,605 函数、27,692 regions、3,652 分支，均为原始计数，无集成 profile 补齐 |
| Node | SDK 单元 192、codec 13、真实 HTTP 14、控制器 HTTP/子进程 7，共 226。SDK 逐模块 V8、codec 覆盖门槛及固定 TypeScript 5.9.3 严格声明检查通过 |
| Python | 在 Release 提交遍历 34 个测试目录，共 1,431 项通过。包含 79 项仓库工具、32 项开发环境测试。工具 401 条语句及 184 分支、bootstrap 280 条语句及 36 分支全部覆盖 |
| 模型 | 原生组提交模型遍历 2,940 个调度。新文档的[离线反例](failure-model.md)单独执行，28 个多数派组合、16 组归档状态和 120 种操作顺序通过预期断言 |
| 历史研究整理 | 原复现手册的 19 个提取块均通过原始 SHA-256。未在本次重复执行旧的全部 Turso 和 PG 性能实验 |

## 使用真正的本地服务与独立审计

下表均启动正式二进制、真实 SDK 和本地 S3 兼容端点。独立验证器按原始事件、HTTP、对象字节和进程生命周期重新核对。负控只变更测试证据的独立副本，用来确认观察器会拒绝错误，不计为额外真实事务。

| 合同 | 关键结果 | 负控通过 |
|---|---|---:|
| [独立事务组提交](../../experiments/group-commit/README.md) | 28 笔已提交请求，删除本地缓存、换实例后原结果查回 28/28。覆盖首中末成员失败、重复、取消竞争、组 CAS 被拒和故意丢回复。82 个 HTTP，699 个业务对象请求 | 40 |
| [读连接池](../../experiments/read-pool/README.md) | 9 次成功查询，3 次原身份查证，5 份私有镜像，27 个 HTTP，181 个业务对象请求 | 19 |
| [动态节点](../../experiments/object-dynamic-fleet-runtime/README.md) | 4 个服务进程，1 个控制器，9 次 owner 变更，3 次冷查证，保留业务和控制各 1 个未知结果。使用受控登记表，独立分布式注册中心尚未实现 | 13 |
| [开环短负载](../../experiments/group-commit-load/README.md) | `short-v1`，640 笔到达，540 笔成功、100 笔原始拒绝。完整历史与原始对象核对通过。[测量摘要](../evidence/ahadb-object-short-2027-01-01.json) | 34 |
| [开环长曲线](../../experiments/group-commit-load/README.md) | `admission-curve-v1`，3,072 笔到达，3,057 笔成功、15 笔原始拒绝。完整历史与原始对象核对通过。[测量摘要](../evidence/ahadb-object-curve-2027-01-01.json) | 27 |

“测试通过”表示实验正确记录、核对并拒绝了不满足协议的历史。它不意味着所有到达都被接受，也不意味着性能达到生产 SLO。上表第一个合同仍是组内 SQL 串行。

## 从新仓库取回后的验证

从 GitHub 全新克隆 [10d7650](https://github.com/ckanner/ahadb/tree/10d765015d3f7d49b2e1a1a0c300c049d792c8f7)，检查 80 个标签及全部导入提交，重跑仓库工具检查。从两次实际负载的原始证据重新生成统计文件，两份都与仓库内样本逐字节相同。另建干净的 Release，完成真实 HTTP、断网、旧实例失权、删除计算缓存后的恢复及组提交检查。[双向接管与诊断复现](compatibility.md)给出完整的版本边界、构建身份和两种交叉验证。

## 首次异常与处理

1. 工作区改名增加了标识符长度，第一次格式检查报告需要换行和调整 import 顺序。用固定版本 rustfmt 格式化，重新检查工作区及各独立实验清单。
2. 第一轮 Linux Python 校验来自归档目录，内核资源实验要求真实 `git rev-parse HEAD`，该目录没有 Git 元数据。另一个开发环境故障用例在 ARM 上提前被 x86_64 平台检查拒绝，未进入目标写文件失败。分别改用带历史的独立克隆，并让该单元夹具和其他模拟安装用例一样声明目标平台，精确断言注入的错误。真实安装器仍只接受约定平台，拒绝非目标平台的测试保留。
3. macOS 上 11 处覆盖率夹具断言失败，同样会在原始 SCAP 检出中出现。临时根路径经符号链接解析后与未规范化的根不相等。环境测试在相同条件下另有 5 处失败。先用解析后的临时目录作对照，再让测试按真实入口规范化路径。默认环境复测 79 + 32 项通过。未调整覆盖率、资源或真实服务断言。
4. 归档的 `experiments/service-profile/instrumentation.patch` 绑定历史代码，在原始主线就不能原样应用。保留旧提交语境，未把它当成当前有效测量。当前短测无法分离所有服务端排队时间。`equal-seed-load` 本地需先预留 26 GiB，当前本地虚拟机未达到，未下调限额。
5. 首次手工计时投影使用 SDK 内部完成时间，独立对比与原始观察器分位数不一致。已用 `call_finished.monotonic_ns` 统一口径，见[提取程序](projection.md)。测试原始数据未改动。
6. 首次推送 `10d7650` 的 [group-width-load](https://github.com/ckanner/ahadb/actions/runs/53082228235/job/164374444074) 与 [equal-seed-load](https://github.com/ckanner/ahadb/actions/runs/53082228235/job/164374444678) 均在执行第一格负载前报 `frozen startup disk/inode reserve`。[原检查](../../experiments/equal-seed-load/run.py)要求证据目录所在卷至少有 26 GiB 和 220,000 个空闲 inode。首轮没有分别打印两项，不能仅凭错误区分是哪项不足。[GitHub 标准运行机规格](https://docs.github.com/en/actions/reference/runners/github-hosted-runners)列出的 14 GB 无法保证该余量。后续[工作流](../../.github/workflows/next-runtime.yml)只在这两项使用的 GitHub 托管临时虚拟机上记录实际余量，按需释放未用的预装 SDK。保留运行时独立检查、全部八格负载、观察器和阈值。自托管机与本地环境不执行清理。以相应提交的 Actions 结果为准。

## 复现入口

在支持的 Linux 私有目录、全新工作树和独立目标路径运行。使用固定工具和经校验的 `node`、`weed`。具体编译准备见[环境手册](../../dev/environment/README.md)与 [CI 运行合同](../../.github/workflows/next-runtime.yml)。服务的对象实验只对脚本在本地启动的子进程操作。每次选择全新的证据目录，避免混用先前结果。

```sh
set -eu
export PYTHONDONTWRITEBYTECODE=1
WORK="$(mktemp -d)"
cargo +1.90.0 fmt --all -- --check
cargo +1.90.0 clippy --workspace --all-targets --all-features --locked -- -D warnings
cargo +1.90.0 test --workspace --lib --bins --all-features --locked -- --test-threads=1
CARGO_TARGET_DIR="$WORK/coverage" cargo +nightly-2025-09-18 llvm-cov \
  --workspace --lib --bins --all-features --locked --branch \
  --no-cfg-coverage --no-cfg-coverage-nightly --json \
  --output-path "$WORK/unit.json" -- --test-threads=1
python3 -B scripts/check_unit_coverage.py "$WORK/unit.json"
for d in tests/tooling dev/environment experiments/*; do
  if [ -d "$d" ] && find "$d" -maxdepth 1 -name 'test_*.py' | grep -q .; then
    python3 -B -m unittest discover -s "$d" -p 'test_*.py'
  fi
done
npm --prefix sdk/node test
npm --prefix sdk/node-codec test
npm --prefix sdk/node run test:http
npm --prefix sdk/node run test:controller-http
python3 -B experiments/group-commit/model.py
python3 -B experiments/object-service/build.py \
  --target-dir "$WORK/release" --evidence "$WORK/build"
for job in group-commit read-pool object-dynamic-fleet-runtime short-v1 admission-curve-v1; do
  suite="$job"
  set -- --binary "$WORK/release/release/ahadb-server"
  case "$job" in
    object-dynamic-fleet-runtime) set -- --server "$WORK/release/release/ahadb-server" ;;
    short-v1|admission-curve-v1) suite=group-commit-load; set -- "$@" --profile "$job" ;;
  esac
  python3 -B "experiments/$suite/run.py" "$@" \
    --build-record "$WORK/build/build.json" --weed "$(command -v weed)" \
    --node "$(command -v node)" --evidence "$WORK/$job"
  python3 -B "experiments/$suite/oracle.py" "$WORK/$job" > "$WORK/$job.oracle.json"
  python3 -B "experiments/$suite/controls.py" "$WORK/$job" > "$WORK/$job.controls.json"
done
```

仓库只保留去除环境信息的样本摘要、程序、版本和校验值。原始跟踪、临时凭据、二进制、执行镜像和生成证书不提交。`NOT_RUN` 包括真实 AWS、真实 TOS、跨可用区共识、Turso Cloud、生产成本和 SLO、生产 Mesh 数据回放与切流。
