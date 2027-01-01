# 参与 ahadb

先读 [工程约束](AGENTS.md)、[项目目标](docs/ahadb-v1/README.md)、[里程碑](docs/ahadb-v1/roadmap.md)和[当前进度](docs/ahadb-v1/progress.md)。主文档用中文，协议字段用英文。项目沿用开源协作流程，仓库仍未授予通用分发许可。提交者须有权提供改动，第三方来源、许可和变更记录随代码保留。安全问题按 [SECURITY](SECURITY.md) 私下报告。

[双工作区覆盖流程](docs/engineering/cloud-coverage.md)规定了两个编译器、独立的 unit-only 报告和当前的联合验收命令。单独运行根工作区或 cloud 只能给出增量信息。下方 1.90.0 命令只针对现有对象实现。

## 提案与实现

1. 在阶段跟踪单中注明任务、问题、边界、复现、分支和路径。共识、数据格式、接口与兼容决策需写明备选、失败案例、回退、版本和推翻条件。
2. 从最新 main 新建独立工作树。并行任务分配不同路径。共享锁文件、格式、覆盖清单由整合者依次更新。禁止覆盖并发改动和强制重写他人的历史。
3. 用能失败的用例驱动实现。将时间、磁盘和网络置于小接口之后；生产行为只放 `crates`。公开契约改动配套文档、机器合同、迁移与回退。测试夹具不得偷偷承担产品逻辑。
4. 每个任务或完整阶段提交独立 PR，引用跟踪项和父 PR。分支叠放只作短期审查，最终合入目标为 main。PR 附影响清单、兼容性、初始失败、验证范围、环境、未运行项和操作风险。

## 运行检查

从仓库根目录执行。以下是原对象协议的开发检查，生产故障测试在 Linux 的 PR CI 验证。

```sh
cargo +1.90.0 fmt --all -- --check
cargo +1.90.0 clippy --workspace --all-targets --all-features --locked -- -D warnings
cargo +1.90.0 test --workspace --lib --bins --all-features --locked -- --test-threads=1
python3 -B -m unittest discover -s tests/tooling
python3 -B scripts/check_repo.py
git diff --check
```

新运行时使用[独立固定工具链](docs/ahadb-v1/versions.md)。[精确覆盖规范](docs/engineering/testability-and-coverage.md)要求每个第一方 Rust 生产文件行、函数、region、分支均为非零且完全覆盖。必须同时确认错误后无副作用、恢复行为与可观察结果。Python 工具和 Node SDK 保留各自完整计数。禁止排除困难路径、用集成数据补单元或共享变异编译物。参见[增量分流](docs/engineering/change-impact.md)与[完整验证](docs/engineering/validation.md)。

## 评审与合入

- 第一轮检查业务行为、权限边界、协议不变量、故障和迁移。第二轮针对最新候选独立重查变更、原问题编号、反例、覆盖分母和证据是否适用。代码继续变化时重复受影响的审查与测试。标明人工、自审或独立代理，不能把同一账号的评论记成外部批准。
- 每个未解决问题留在 PR 中，附最短复现和通过标准。未完成所需验证不合入。已有授权允许用精确候选的[完整本地证据](docs/engineering/local-validation.md)，不能把它描述为远端通过。分支保护始终保留。
- 合并时复核 head、base 与实际测试树并绑定预期 head。更新阶段跟踪和状态，保存失败和通过的运行地址。GitHub Actions 的合并树 SHA 与分支 SHA 分开记录。
- 合并不自动产生上线、切流或发布。发包前确认仓库分发权、继承代码与依赖的通知、可复现构建、依赖清单、签名、升级/回退和恢复演练。云费用、真实数据和生产变更按相应授权执行。
