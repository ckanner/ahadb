# SCAP 和 ahadb 的双向恢复检查

[更名和归档](../upstream/README.md) · [验证记录](verification.md) · [当前协议](commit-protocol.md)

**结论限于所列提交和用例。** 在本地 Linux ARM64、Node 22.16.0 和 SeaweedFS 4.51 上，旧服务写入后由新服务接管、反向接管均找回了原结果。确认过两种服务能识别同一组持久对象、请求身份、结果编码与取消记录。这不能保证任意历史版本可在线混部，也不覆盖新旧 SDK 的全部组合。未来更改协议或存储字节后需要新的版本协商与迁移验收。

## 两个正式构建

| 构建 | 提交 | 当次 Linux ARM64 可执行文件 SHA-256 |
|---|---|---|
| S　`scapd` | [SCAP 导入点](https://github.com/ckanner/ahadb/tree/ed4e40e961b4365eb92355ec2053c6402cc537f1) | `3b5b9fe5336fa9769d55be166a04fc953e78c1dc6c99faad8643d0ea5f9ece21` |
| F　`ahadb-server` | [从 GitHub 重新取得的方案提交](https://github.com/ckanner/ahadb/tree/10d765015d3f7d49b2e1a1a0c300c049d792c8f7) | `e0be514865dc0fc565e1157e59feacc36240d734af823a372a158046110d0606` |

F 单独使用[正式服务合同](../../experiments/object-service/README.md)和原始构建收据通过 105 次 HTTP 调用的独立审计。三个服务进程都绑定同一二进制。另跑[组提交](../../experiments/group-commit/README.md)，冷恢复查证 28/28，40 项错误证据被拒绝。构建路径和环境变化可影响二进制摘要，每次复现用当次构建收据核对。

## 交叉检查

两次均由 F 自带的 SDK 和控制程序发出请求。实例 5001 写入和处理重复请求，5002 接管并检查旧主体被拒绝。随后强制结束两个服务进程、删掉全部计算缓存、重启本地对象服务，再由 5003 在新目录恢复两个租户。

| 初始服务 → 接管 → 冷恢复 | 成功回包 | 另行查证丢失响应 | 业务行 | 原字节与回执不符 |
|---|---:|---:|---:|---:|
| S → F → F | 18，含 8 次重复 | 1 | 9 + 1 | 0 |
| F → S → S | 18，含 8 次重复 | 1 | 9 + 1 | 0 |

交叉检查使用独立诊断模式。正式的单版本构建审计要求每个子进程都执行同一文件，不能把混合进程组报成该门槛通过。诊断保留原始网络、请求、结果和恢复检查，另行核验两个版本的 Cargo 收据与原生归档、启动进程顺序、可执行文件位置和摘要。单版本验收项在混合检查中保持 `NOT_RUN`。

## 独立复算

在具备[验证环境](verification.md)的 Linux 上，使用一份带历史和全部归档标签的仓库。临时目录需要能编译两个 Release。仅运行在私有测试环境，控制器会终止它自己创建的进程并清理专用测试缓存。保留失败证据时，禁止公开临时目录中的令牌或数据库。

```sh
set -eu
umask 077
export PYTHONDONTWRITEBYTECODE=1
origin="$(git rev-parse --show-toplevel)"
work="$(mktemp -d)"
cd "$work"
git clone --no-local "$origin" baseline
git clone --no-local "$origin" published
git -C baseline checkout --detach upstream/scap/main
git -C published checkout --detach 10d765015d3f7d49b2e1a1a0c300c049d792c8f7
(cd baseline && python3 -B experiments/object-service/build.py \
  --target-dir "$work/releaseS" --evidence "$work/actualS/build")
(cd published && python3 -B experiments/object-service/build.py \
  --target-dir "$work/releaseF" --evidence "$work/actualF/build")
(cd published && python3 -B experiments/object-service/run.py \
  --server "$work/releaseF/release/ahadb-server" --weed "$(command -v weed)" \
  --build-record "$work/actualF/build/build.json" --evidence "$work/actualF/service")
```

将下列程序存为上述临时目录中的 `mixed-final.py`。在该目录分别运行 `python3 -B mixed-final.py SFF` 和 `python3 -B mixed-final.py FSS`。重新运行须使用新目录。两个版本的产品代码和验证器均不改写。

```python
from argparse import Namespace
from pathlib import Path
import importlib.util
import json
import shutil
import subprocess
import sys

if not __debug__:
    raise RuntimeError("Use an interpreter with assertions enabled")

root = Path.cwd()
versions = {
    "S": ("baseline", "scapd", "ed4e40e961b4365eb92355ec2053c6402cc537f1"),
    "F": ("published", "ahadb-server", "10d765015d3f7d49b2e1a1a0c300c049d792c8f7"),
}
sources = {k: root / folder / "experiments/object-service" for k, (folder, _, _) in versions.items()}
bins = {k: root / ("release" + k) / "release" / cmd for k, (_, cmd, _) in versions.items()}


def verify_both():
    records = {}
    for k, (folder, _, sha) in versions.items():
        def git(*args):
            return subprocess.check_output(["git", *args], cwd=root / folder, text=True).strip()
        assert git("rev-parse", "HEAD") == sha and not git("status", "--porcelain")
        # Each binary must pass its own revision's native archive and Cargo checks.
        verify = ("import build,sys,json; "
                  "print(json.dumps(build.verify(sys.argv[1],sys.argv[2])['binary']))")
        record = root / ("actual" + k) / "build/build.json"
        records[k] = json.loads(subprocess.check_output(
            [sys.executable, "-B", "-c", verify, str(record), str(bins[k])],
            cwd=sources[k], text=True))
    return records


order = sys.argv[1]
assert order in ("SFF", "FSS")
before = verify_both()
sys.path.insert(0, str(sources["F"]))
spec = importlib.util.spec_from_file_location("cross_probe", sources["F"] / "run.py")
probe = importlib.util.module_from_spec(spec)
spec.loader.exec_module(probe)
start = probe.Service


def use_version(requested, private, owner, *args, **kwargs):
    assert owner in (5001, 5002, 5003)
    return start(bins[order[owner - 5001]], private, owner, *args, **kwargs)


# Only select binaries in this disposable controller. No on-disk changes.
probe.Service = use_version
folder = root / ("check-" + order)
settings = Namespace(evidence=folder, server=bins[order[0]], node="node",
                     weed=Path(shutil.which("weed")), diagnostic=True, build_record=None)
if probe.main(settings) != 0:
    raise RuntimeError("Review the failed diagnostic in " + str(folder))
summary = json.loads((folder / "summary.json").read_text())
assert summary["status"] == "completed_diagnostic" and summary["formal_gate_status"] == "NOT_RUN"
assert summary["private_fixture_removed"] and not summary["cleanup_errors"]
assert before == verify_both()
events = map(json.loads, (folder / "process-ledger.jsonl").read_text().splitlines())
starts = [(r["owner_instance"], r["binary"]) for r in events if r["event"] == "service_started"]
assert starts == [(5001 + i, before[k]) for i, k in enumerate(order)]
assert len({binary["sha256"] for _, binary in starts}) == 2
audit = summary["audit"]
assert audit["successful_execute_responses"] == 18 and audit["unique_acknowledged_requests"] == 10
assert audit["phases"][-2]["old_writer_fenced"]
assert audit["phases"][-1]["uncertain_original_result_preserved"]
assert audit["mismatch_count"] == 0
print(order, before, audit["phases"][-1])
```
