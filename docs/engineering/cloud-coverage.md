# 两个 Rust 工作区的单元覆盖验收

对象协议 A 和 cloud 各自固定 Cargo.lock、工具链和 LLVM 版本。[完整 CI](../../.github/workflows/quality.yml) 在同一份检出上分别执行单元测试，再按源码绝对路径核对两份 LLVM JSON。两个工作区都通过，才能声明该候选的 Rust 单元覆盖达标。

| 工作区 | fmt 与 Clippy | 覆盖用 Rust | cargo-llvm-cov | 相对仓库根的报告 |
| --- | --- | --- | --- | --- |
| 仓库根 | 1.90.0 | nightly-2025-09-18 | [0.6.21](https://docs.rs/crate/cargo-llvm-cov/0.6.21) | `target/coverage/unit.json` |
| `crates/cloud` | 1.101.0 | nightly-2027-01-01 | [0.9.4](https://docs.rs/crate/cargo-llvm-cov/0.9.4) | `target/coverage/cloud-unit.json` |

## 采集与核对

1. 完整 CI 先用 [source_manifest.py](../../scripts/source_manifest.py) 记录干净候选，采集后复核提交、树和逐文件摘要。两个工作区分别在仓库根 `target/` 下新建目录，隔离 Cargo 产物、覆盖工具、插桩二进制和 profile。每次采集前执行 `llvm-cov clean --workspace`。禁止把已有集成、恢复、压力或真实云测试的 profile 加进来。
2. 两次都只跑 `--workspace --lib --bins --all-features --locked --branch`，关闭覆盖专用 cfg。仓库根的 [检查器](../../scripts/check_unit_coverage.py) 枚举全仓生产 Rust 文件。位于 `crates/cloud/` 下的源码只能由 cloud 报告提供，其余只能由根报告提供。编译进单元目标的研究源码、错工作区、相对路径、重复文件、缺图及重复 JSON 字段都会失败。
3. 每个生产文件的 lines、functions、regions、branches 都必须满足整数 `covered == count > 0`。不接受四舍五入、跨文件平均、跨图相加或 `0/0`。新文件没有图时应查明构建与插桩边界，禁止移入实验目录或借用集成覆盖率。
4. [根策略](../../contracts/coverage-policy.json) 只登记原工作区的测试文件和研究目录。cloud 的单元测试只在 `crates/cloud/coverage-policy.json` 登记一次，路径相对该工作区，形如 `decision/src/tests.rs`。文件首行必须写 `#![cfg(test)]`，所属模块用 `mod tests;` 引入。cloud 策略必须是版本 1，四项指标齐备，层级为 `unit`，阈值为 100，研究目录列表为空。仓库根以外的 `target/` 不会自动豁免。
5. CI 保留两份原始报告及源码清单。JSON 本身无法证明是单元测试产生的，验收还须核查采集命令、工具版本与源码身份。跨机器下载的报告路径通常指向原执行器，不能按文件名后缀匹配到当前检出。

## 本地增量检查

在仓库根执行以下 Bash 命令可单独验证 cloud。使用新目录避免污染历史证据。若本机已有固定版工具，可复用已验证的二进制，但必须重新采集 profile。

```bash
set -euo pipefail
unset LLVM_PROFILE_FILE RUSTFLAGS CARGO_ENCODED_RUSTFLAGS RUSTC RUSTC_WRAPPER RUSTC_WORKSPACE_WRAPPER
mkdir -p target
run_dir=$(mktemp -d "$(pwd -P)/target/cloud-unit.XXXXXXXX")
(
  cd crates/cloud
  export CARGO_TARGET_DIR="$run_dir/build"
  export CARGO_LLVM_COV_TARGET_DIR="$run_dir/instrumented"
  rustup toolchain install 1.101.0 --profile minimal --component rustfmt,clippy
  rustup toolchain install nightly-2027-01-01 --profile minimal --component llvm-tools-preview
  cargo +1.101.0 install cargo-llvm-cov --version 0.9.4 --locked --root "$run_dir/tools"
  export PATH="$run_dir/tools/bin:$PATH"
  cargo +nightly-2027-01-01 llvm-cov --version | grep -Fx 'cargo-llvm-cov 0.9.4'
  cargo +1.101.0 fmt --all -- --check
  cargo +1.101.0 clippy --workspace --all-targets --all-features --locked -- -D warnings
  cargo +nightly-2027-01-01 llvm-cov clean --workspace
  cargo +nightly-2027-01-01 llvm-cov --workspace --lib --bins --all-features --locked --branch \
    --no-cfg-coverage --no-cfg-coverage-nightly --json \
    --output-path "$run_dir/cloud-unit.json" -- --test-threads=1
)
python3 -B scripts/check_unit_coverage.py "$run_dir/cloud-unit.json" \
  --root crates/cloud --policy crates/cloud/coverage-policy.json
```

此结果只涵盖 cloud。完整验收按 CI 在同一干净候选重新收集两个工作区，最后执行下列联合检查。修改检查器时另跑[对抗单测](../../tests/tooling/test_check_unit_coverage.py)和 tooling 全量覆盖。

```bash
python3 -B scripts/check_unit_coverage.py target/coverage/unit.json \
  --cloud-report target/coverage/cloud-unit.json
python3 -B -m unittest discover -s tests/tooling -p test_check_unit_coverage.py
```
