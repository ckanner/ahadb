# 提交决策的有界反例

[主方案](README.md) · [协议](commit-protocol.md) · [测试与证据范围](verification.md)

下面是可离线复算的思维实验。使用 Python 3.11 以上，开启默认断言，将代码块按原样送入 `python3 -B -`。不读写文件，不打开网络。执行结果为 `quorum checks 28 gapped sets 11 orders 120 orders with one winner 56`。

| 检查 | 枚举范围 | 推论与局限 |
|---|---|---|
| 副本交集 | 三副本，至少两个持久写入副本，丢零个或一个故障域，枚举仍可形成的所有读取多数派，共 28 种组合 | 读写多数派有交集。仅证明必要的集合属性，不能用任一副本直接读。没有证明实际磁盘持久性、任期、投票与选举安全 |
| 归档缺口 | 四个日志段各自可用或不可用，共 16 种集合，11 种存在高于连续前缀的孤立段 | 不能用最高对象序号推进已验证水位，必须核对连续前缀。实际还需验证摘要、依赖和提交状态 |
| 两个请求、取消、撤权和接管 | 两个请求都基于最初空槽位准备。枚举五个决定的 120 个顺序，56 种恰有一个成功，其他无成功 | 对每个顺序用独立的事件位置公式复核。去掉前置条件后两个旧候选都会成功。A 可用条件发布实现更保守的拒绝，B 需要状态机明确拒绝过期命令 |
| 归档前永久丢日志 | 桶里只有 41，两条历史在 ACK 42 后和未发生 42 时相同 | 纯异步归档不可能从完全相同的桶内容推断出缺失的增量和随机结果 |

这里预设已经有一个正确的决定顺序。取消只屏蔽 X，撤权针对两个候选，接管之后没有新世代重试。上面的结果不是吞吐、故障概率、真实数据库、云可用性或共识实现的证据。真实验收要加入进程、消息、硬盘、跨区故障和历史检查。

```python
from itertools import combinations, permutations, product

def subsets(s, minimum=0):
    return [set(c) for n in range(minimum, len(s) + 1)
            for c in combinations(sorted(s), n)]

nodes = {"A", "B", "C"}
quorums = subsets(nodes, 2)
checks = 0
for written in quorums:
    for lost in [set(), {"A"}, {"B"}, {"C"}]:
        for recovery in subsets(nodes - lost, 2):
            assert written & recovery
            checks += 1
assert checks == 28
assert not ({"A"} & {"B", "C"})             # only one persisted copy
assert not ({"A", "B"} - {"A", "B"})       # both copies permanently lost

# One missing byte range holds back all later segments, even when they exist.
gapped = 0
for masks in product((False, True), repeat=4):
    verified = {i for i, ok in enumerate(masks, 1) if ok}
    high = 0
    while high + 1 in verified:
        high += 1
    assert set(range(1, high + 1)) <= verified
    if max(verified, default=0) > high:
        gapped += 1
assert gapped == 11

# Two candidates were prepared before all five decisions at epoch 1,
# version 0, with the same free task slot. Cancel targets only candidate X.
def run(order, ignore_preconditions=False):
    epoch, version, granted, cancelled = 1, 0, True, False
    results, rejected_stale = {}, False
    for action in order:
        if action == "takeover":
            epoch += 1
        elif action == "revoke":
            granted = False
        elif action == "cancel":
            if "X" not in results:
                cancelled = True
        else:
            valid = (epoch == 1 and version == 0 and granted
                     and not (action == "X" and cancelled))
            if valid or ignore_preconditions:
                results[action] = version + 1
                version += 1
            else:
                rejected_stale = True
    return results, cancelled, rejected_stale

orders = list(permutations(("X", "Y", "takeover", "revoke", "cancel")))
success = 0
for order in orders:
    r, cancelled, rejected = run(order)
    assert len(r) <= 1 and not (cancelled and "X" in r)
    assert rejected
    barrier = min(order.index("takeover"), order.index("revoke"))
    eligible = [k for k in ("X", "Y") if order.index(k) < barrier and
                (k == "Y" or order.index(k) < order.index("cancel"))]
    expected = {min(eligible, key=order.index): 1} if eligible else {}
    assert r == expected
    for key in r:
        assert order.index(key) < min(order.index("takeover"), order.index("revoke"))
    success += bool(r)
    # A protocol that persists every candidate without version checks is unsafe.
    broken, _, _ = run(order, ignore_preconditions=True)
    assert len(broken) == 2
assert len(orders) == 120 and success == 56

# State 42 contains an unpredictable client result. The bucket cannot
# distinguish "no 42" from "42 acknowledged in a log, not yet archived".
bucket_history_a = (41,)
bucket_history_b = (41,)
durable_log_b = (42,)
assert bucket_history_a == bucket_history_b
assert (bucket_history_b + durable_log_b)[-1] == 42
assert bucket_history_b[-1] < 42
print("quorum checks", checks, "gapped sets", gapped,
      "orders", len(orders), "orders with one winner", success)
```
