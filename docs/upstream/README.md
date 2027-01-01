# ahadb 的代码来源与命名迁移

2027-01-01 · [仓库首页](../../README.md) · [上游提交和 PR 清单](scap.json) · [原始 README](https://github.com/ckanner/scap/blob/ed4e40e961b4365eb92355ec2053c6402cc537f1/README.md)

## 代码来源

ahadb 在 [ckanner/scap](https://github.com/ckanner/scap) 的 `ed4e40e961b4365eb92355ec2053c6402cc537f1` 上继续开发。上游所有 Git 提交、作者、树和对象 ID 原样保留。清单包含 82 个具名分支在取样时的提交，以及 78 个 PR 的编号、状态、头部和基线。取样时已合并 45 个，关闭未合并 27 个，开放草稿 6 个。存档保存了当时 GitHub 提供的 PR 最终代码。GitHub 上的评审对话、检查记录及 PR 编号仍归属上游。已删除且不可达的旧提交不在归档范围。

| Git 引用 | 内容 |
|---|---|
| `upstream/scap/main` | 导入基线，包含原始目录和自述 |
| `upstream/scap/pr/1` 至 `upstream/scap/pr/78` | 每个 PR 的原始 head，含关闭未合并的实现 |
| `upstream/scap/evidence/deployment-recovery-e8cbc61` | 单独保留的部署恢复失败证据提交 |

以上 80 个轻量标签覆盖取样时的 314 个可达提交。所有原始分支名与 SHA 的映射保存在清单中。上游引用不随新开发移动。旧代码复现应在隔离目录检出相应标签，使用当时的命令、依赖和格式。上游仓库没有在该版本声明通用开源许可。迁移不授予新的第三方分发许可。

```sh
git fetch origin --tags
git show upstream/scap/main:README.md
git show --stat upstream/scap/pr/78
git diff --stat upstream/scap/pr/75...upstream/scap/pr/76
```

在完整克隆中可以离线核对归档。只取单一分支的浅克隆需要先获取标签和历史。

```sh
python3 - <<'PY'
import collections, json, subprocess
from pathlib import Path

def git(*args):
    return subprocess.check_output(["git", *args], text=True).strip()

record = json.loads(Path("docs/upstream/scap.json").read_text())
prs = record["pull_requests"]
assert sorted(p["number"] for p in prs) == list(range(1, 79))
assert collections.Counter("merged" if p["merged"] else p["state"] for p in prs) == {
    "merged": 45, "closed": 27, "open": 6}
assert sum(p["state"] == "open" and p["draft"] for p in prs) == 6
expected = {"main": record["main"], **record["extra_commit_tags"]}
expected.update({"pr/" + str(p["number"]): p["head_sha"] for p in prs})
prefix = "refs/tags/" + record["archive_tag_prefix"] + "/"
tags = git("for-each-ref", "--format=%(refname) %(objectname)", prefix)
assert dict(line.split() for line in tags.splitlines()) == {prefix+k:v for k,v in expected.items()}
reachable = set(git("rev-list", "--tags=upstream/scap/*").splitlines())
assert len(reachable) == 314
assert len(record["named_heads"]) == 82 and set(record["named_heads"].values()) <= reachable
assert all(p["base_sha"] in reachable for p in prs)
assert all(not p["merged"] or p["merge_commit_sha"] in reachable for p in prs)
print("Verified", len(expected), "tags,", len(reachable), "commits")
PY
```

## 未合入的工作

| 上游 PR | 主题 | 接入前需要重审 |
|---|---|---|
| [73](https://github.com/ckanner/scap/pull/73) | 请求观测和验收 | 覆盖新的执行、提交、归档三个阶段 |
| [74](https://github.com/ckanner/scap/pull/74) | 资源与恢复 | 日志滞留、重建内存及超限行为 |
| [75](https://github.com/ckanner/scap/pull/75) | 维护与回收 | 分支保护、恢复水位和迟到任务 |
| [76](https://github.com/ckanner/scap/pull/76) | 连续历史 | 依赖 75，核对时间点恢复与提交顺序 |
| [77](https://github.com/ckanner/scap/pull/77) | 读复用 | 新权限和当前已提交状态的校验 |
| [78](https://github.com/ckanner/scap/pull/78) | S3 认证与 SLO | 独立增加 TOS 和真实故障域测试 |

74、77、78 基于 73 的最终头，75 基于 73 的早期版本，76 叠加 75。不能按编号逐个合并。迁移某个功能时，以共同祖先核对语义，再适配现在的路径并重跑相应测试。

## 包和命令

| 旧名称 | ahadb 入口 |
|---|---|
| `scap-service` / `scapd` | [`ahadb-service`](../../crates/ahadb-service/README.md) / `ahadb-server` |
| `scap-object` | [`ahadb-object`](../../crates/ahadb-object/src/lib.rs) |
| `scap-object-store` | [`ahadb-object-store`](../../crates/ahadb-object-store/src/lib.rs) |
| `scap-object-sqlite` | [`ahadb-object-sqlite`](../../crates/ahadb-object-sqlite/src/lib.rs) |
| `scap-sql` | [`ahadb-sql`](../../crates/ahadb-sql/src/lib.rs) |
| `@scap/node` / `@scap/node-codec` | [`@ahadb/node`](../../sdk/node/README.md) / [`@ahadb/node-codec`](../../sdk/node-codec/README.md) |
| `scap-owner-controller` | `ahadb-owner-controller` |

Rust 中的路径引入名把连字符替换为下划线，如 `ahadb_object`。更新构建脚本、容器入口与进程监控中的二进制名称。Node 包仍是私有工作区源码，例子中的环境变量名由调用方配置。未发布到 npm 或 crates.io。独立实验二进制同步改名，`experiments/service-profile` 保留针对旧提交的插桩补丁和依赖名称。

**不改既有数据与协议字节。** 现行对象前缀 `scap-object/v1`、`scap-worker/v1`，`SCAPSQL1`、`SCAPRES1`、`SCAPOBJ2`，哈希域、请求身份、`x-scap-admission` 和 `x-scap-rejection` 仍用原值。变更这些标识需要版本协商和迁移验证。旧验证记录、测试桶、工具内部环境变量、GitHub 上游链接、原始探针及历史证据也允许出现旧名。更改包名本身不认证跨版本在线升级。
