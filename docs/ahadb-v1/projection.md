# 本地对象与客户端计时复核

[验证记录](verification.md) · [性能分析](performance.md) · [原始审计程序](../../experiments/group-commit-load/oracle.py)

先运行原始实验与审计。下方 Python 3 脚本读取 run 目录中的 `s3.jsonl`、`sdk.jsonl` 及对应的 oracle JSON。使用真实文件，不能把本文的摘要回填成原始证据。输入含本地测试身份及临时服务信息，按私有测试材料处理。输出只含计数、时间和源文件摘要。

```sh
# 在仓库根目录执行。RUN 指向 run 目录，ORACLE 指向该次审计 JSON。
sed -n '/^[`][`][`]python$/,/^[`][`][`]$/p' docs/ahadb-v1/projection.md | sed '1d;$d' | python3 -B - "$RUN" "$ORACLE"
```

**口径。** 计划到完成以 `call_finished.monotonic_ns` 为末端，和独立观察器的口径相同。`sdk_terminal_ns` 仅标记 SDK 内部动作完成，可能更早。初次提取用了后者，比较断言发现差异，改用观察器末端后全部分位数吻合。没有改变原始跟踪文件。`scheduled_start_lag_success_p99_ms` 只含最终成功 SQL 请求从计划时间到客户端实际发起的差。`s3_proxy_union_ms` 在代理自己的时钟域内合并同一轮同一阶段所有对象请求从进入代理到交付的重叠区间，包含状态请求。它不暴露服务内部排队或等价的跨 AZ 时延。

```python
import collections, hashlib, json, math, pathlib, sys

source, oracle = map(pathlib.Path, sys.argv[1:3])
stats = json.loads(oracle.read_bytes())
assert stats["status"] == "PASSED"
count, phases = {"short-v1": (640, ("low", "contended")),
                 "admission-curve-v1": (3072, ("low", "steady", "contended"))}[stats["profile"]]
assert stats["original_independent_transactions"] == count
def sha(p):
    return hashlib.sha256(p.read_bytes()).hexdigest()
def p99(values):
    return round(sorted(values)[math.ceil(0.99 * len(values)) - 1], 6)

out = dict(commit=stats["runtime_commit"], profile=stats["profile"], rows=[],
           oracle_sha256=sha(oracle), sources={})
for name in ("off-1", "on-1", "on-2", "off-2"):
    work = source / name
    record = stats["rounds"][name]
    out["sources"][name] = {f: sha(work / f) for f in ("s3.jsonl", "sdk.jsonl")}
    for phase in phases:
        summary = record["measurements"][phase]
        def events(file):
            with (work / file).open() as stream:
                for line in stream:
                    row = json.loads(line)
                    if row["phase"] == phase:
                        yield row
        pairs, methods = {}, collections.Counter()
        for row in events("s3.jsonl"):
            event = row["event"]
            if event in ("request", "delivered"):
                marks = pairs.setdefault(row["request_serial"], {})
                assert event not in marks
                marks[event] = int(row["monotonic_ns"])
                if event == "request":
                    methods[row["method"]] += 1
        assert len(pairs) == summary["s3"]["requests"]
        elapsed = last = 0
        lengths = []
        for start, end in sorted((m["request"], m["delivered"]) for m in pairs.values()):
            assert end >= start
            elapsed += max(0, end - max(start, last))
            last = max(last, end)
            lengths.append((end - start) / 1e6)
        calls = {}
        for row in events("sdk.jsonl"):
            key = row.get("id", "")
            if not key or "-control-" in key:
                continue
            op = calls.setdefault(key, {})
            assert row["event"] not in op
            op[row["event"]] = row
        success = [o for o in calls.values() if o["call_finished"]["ok"]]
        assert len(calls) == summary["offered_transactions"] and len(success) == summary["terminal_counts"]["success"]
        def latency(o, start_event, start_field):
            return (int(o["call_finished"]["monotonic_ns"]) - int(o[start_event][start_field])) / 1e6
        total = [latency(o, "call_started", "scheduled_ns") for o in success]
        assert abs(p99(total) - summary["scheduled_to_terminal_ms"]["success"]["p99"]) < 0.00001
        invoke = [latency(o, "call_started", "monotonic_ns") for o in success]
        assert abs(p99(invoke) - summary["invoke_to_terminal_ms"]["success"]["p99"]) < 0.00001
        lag = [(int(o["call_started"]["monotonic_ns"]) - int(o["call_started"]["scheduled_ns"])) / 1e6 for o in success]
        out["rows"].append(dict(run=name, phase=phase, submitted=len(calls), success=len(success),
            outcomes=summary["terminal_counts"], s3_methods=dict(methods),
            s3_proxy_union_ms=round(elapsed/1e6, 3), s3_proxy_single_p99_ms=p99(lengths),
            head_publishes=summary["s3"]["head_put_accepted"], group_histogram=summary["s3"]["groups"],
            drain_ms=round(1000 * summary["drained_seconds"], 3),
            scheduled_start_lag_success_p99_ms=p99(lag), scheduled_ack_success_p99_ms=p99(total),
            invoke_to_ack_success_p99_ms=summary["invoke_to_terminal_ms"]["success"]["p99"],
            successful_per_s_until_drained=round(summary["successful_transactions_per_second_until_drained"], 4)))
assert sum(r["submitted"] for r in out["rows"]) == count
print(json.dumps(out, indent=2, sort_keys=True))
```
