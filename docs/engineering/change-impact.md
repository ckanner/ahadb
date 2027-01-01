# 增量验证的范围

[执行规则](../../AGENTS.md) · [完整覆盖](testability-and-coverage.md) · [精确候选](local-validation.md)

## M0 第一阶段

每次 PR 检出 GitHub 实际构造的合并树。将它同事件指定的 base SHA 比对。main 更新比较推送前后的树。手动执行不传入基线，做全量检查。比较使用 `git diff --no-renames --name-only -z`，覆盖重命名两端和删除。计算不依赖 GitHub 事件里的有限文件列表，具体限制见[官方触发器说明](https://docs.github.com/en/actions/reference/workflows-and-actions/workflow-syntax#git-diff-comparisons)。

- [分流器](../../scripts/ci_scope.py)只对明列的根说明、文档索引、首版设计 Markdown 和 ahadb 观测 JSON 使用轻量路径。它们不能作为程序的构建、配置或运行输入。新增这类依赖时先取消该文件的轻量资格。
- 同一份[可复用工作流](../../.github/workflows/change-scope.yml)给三套重型验证提供判断。只有分流成功且精确返回 `runtime=false` 时才跳过该套的数据库负载、故障和 Rust 作业。文档校验、工作流静态检查、Python 工具全量单元覆盖与两套 Node 验证仍运行。
- 任何生产代码、SDK、测试、工作流、工具、锁文件、覆盖策略或未知路径均跑原有运行时矩阵。缺少触发基线、全零基线、Git 比对失败、输出为空或不完整时也全跑。分流任务本身失败仍计为失败。操作员可分别手动执行 Quality、Control Plane、Next Runtime。
- 轻量 PR 的跳过项在记录里写 `SKIPPED_UNAFFECTED`，禁止宣称本候选重新取得全量 100%。若基线有未修复的相关失败、没有可信覆盖或合并树改变了受测输入，在合入前补跑受影响的完整检查。固定最终树、实际运行、原始失败与重试结果。

## 后续分区

对新旧两个独立 Cargo 工作区分别锁定依赖、工具链、单元源码清单和真实验收。每个生产文件恰属一个分区；新增或消失文件、构建脚本、特性、宏、锁、协议或工具链变化都要重算影响。共享输入全跑。没有证明独立前不跳过跨区检查。既有产物只可作为历史证据，不合并不同版本的 profraw。按模块重用时至少核对 Git 树、依赖闭包、编译器、系统库、目标三元组、特性、测试清单、收集器与覆盖策略，缺一项回到全量。每项重新测量的生产文件依旧要求四项整数分子等于正分母。

[回归夹具](../../tests/tooling/test_ci_scope.py)覆盖重命名、超过 300 条路径、新行与非 UTF-8、缺失基线和异常退出。审查者应将改动清单与实际跳过的作业对照，一旦有意外跳过不得合入。
