# 可复算的协议评审模型

2027-01-01 UTC · [评审](review.md) · [提交与归档的前一组模型](failure-model.md) · [多数派](quorum.md) · [恢复](storage-lifecycle.md)

本页只检验**给定有限事件集内的顺序和不变量**。假定输入已经有合法的全序、卷同步成功后可恢复、调用者遵守身份前提。模型没有实现网络、Raft 协议、真实时间、SQL 引擎或对象存储。不能由这些断言推出工程实现正确或具备可用性。每项都含故意违反某个条件的对照。

在仓库根目录，使用开启断言的 Python 3 执行本页与上一个模型。脚本仅在内存中枚举，无需网络或账号。

```sh
python3 -B - <<'PY'
from pathlib import Path
import re
for name in ("failure-model.md", "protocol-models.md"):
    path = Path("docs/ahadb-v1") / name
    blocks = re.findall(r"^\x60{3}python\n(.*?)^\x60{3}", path.read_text(), re.M | re.S)
    if not __debug__ or len(blocks) != 1:
        raise SystemExit("expected normal mode and one Python block")
    exec(compile(blocks[0], str(path), "exec"), {})
PY
```

## 1. 检验对象

| 模型 | 不变量 | 故意做错 |
|---|---|---|
| 批次与重复 | P、Q 为同一个封组的两次到达。X、Y 分别取消成员 x、y，F 换主，R 撤权。只要首个到达前已失效，不得安装任一帧 | 过滤一个已取消成员并继续安装另一个，造成已封帧链被剪开 |
| 读屏障 | I 发起屏障，S 固定可读策略，E 为该批结束，R 完成撤权，B 是另一个请求到达。只允许屏障发起前已经到达的读复用 | 后来的读搭一张尚未返回的旧票，撤权之后仍读到内容 |
| 联合配置 | 替换一个成员时同时满足两边的多数派 | 只检查任一边。两个不相交集合都被允许决定 |
| 引用与回收 | 生成候选 M、实际认领 C、删除 D 和读者固定 P、释放 U。最终认领与新引用同序互斥 | 只看扫描时的保护集合 |
| 最后一份配额 | 两方各自预读，再向同一分配器领取。一个字节最多分配一次 | 两方各按自己读到的旧余量批准 |
| 归档与截断 | 已证实前缀、快照、修复和保护都覆盖才可释放 | 按最大成功段号判断 |
| 磁盘应用 | 断电重启时新的 applied 必须与业务状态和原回执一起出现 | 先单独落 applied，恢复跳过业务与回执 |
| 跨组迁移 | 源已冻结且目标具备唯一移交证明后才能激活 | 仅凭路由意图激活目标，两组重叠可写 |

## 2. 枚举与负对照

```python
from itertools import permutations, product

def respects(order, *chains):
    return all([order.index(x) for x in chain] == sorted(order.index(x) for x in chain)
               for chain in chains)

# P and Q carry identical immutable payloads and the same original root.
n = wins = partial = 0
for order in permutations("PQXYFR"):
    frozen = revoked = False
    ledger, installed = {}, []
    bad_subset = False
    for op in order:
        if op in "XY":
            ledger.setdefault(op.lower(), "cancelled")
        elif op == "F":
            frozen = True
        elif op == "R":
            revoked = True
        else:
            if not frozen and not revoked and not installed:
                remaining = set("xy") - ledger.keys()
                if len(remaining) == 1:
                    bad_subset = True
                if len(remaining) == 2:
                    ledger.update(x="r17", y="r29")
                    installed.append(("x", "y"))
        assert len(installed) <= 1
        if installed:
            assert ledger == {"x": "r17", "y": "r29"}
    # Independent oracle from the order, without using the state machine.
    expected = order[0] in "PQ"
    assert bool(installed) == expected
    if not expected:
        assert ledger == {"x": "cancelled", "y": "cancelled"}
    n += 1
    wins += expected
    partial += bad_subset
assert (n, wins) == (720, 240) and partial > 0
print("sealed", n, wins, partial)

n = unsafe = 0
for order in permutations("ISERB"):
    if not respects(order, "ISE") or order.index("B") > order.index("E"):
        continue
    # B can join only before issue. Otherwise B acquires a fresh barrier.
    captured_allowed = order.index("S") < order.index("R")
    joined = order.index("B") < order.index("I")
    revoked_before_B = order.index("R") < order.index("B")
    allowed = captured_allowed if joined else not revoked_before_B
    assert not (revoked_before_B and allowed)
    unsafe += revoked_before_B and captured_allowed
    n += 1
assert unsafe > 0
print("read", n, unsafe)

old, new = set("abc"), set("abd")
votes = [{k for k, yes in zip("abcd", mask) if yes}
         for mask in product((False, True), repeat=4)]
def both(v):
    return len(v & old) >= 2 and len(v & new) >= 2
joint = [v for v in votes if both(v)]
either = [v for v in votes if len(v & old) >= 2 or len(v & new) >= 2]
assert len(joint) == 6 and all(a & b for a in joint for b in joint)
assert all(a & b for a in joint for b in votes
           if len(b & old) >= 2 or len(b & new) >= 2)
assert set("ac") in either and set("bd") in either and not set("ac") & set("bd")
print("joint", len(votes), len(joint), len(either))

def pin_race(order, recheck):
    pinned = marked = claimed = deleted = False
    for op in order:
        if op == "M":
            marked = not pinned
        if op == "C":
            claimed = marked and (not pinned or not recheck)
        if op == "P":
            pinned = not (claimed or deleted)
        if op == "U":
            pinned = False
        if op == "D":
            deleted = claimed
        if pinned and deleted:
            return False
    return True
orders = [o for o in permutations("MCDPU") if respects(o, "MCD", "PU")]
assert all(pin_race(o, True) for o in orders)
broken = [o for o in orders if not pin_race(o, False)]
assert tuple("MPCDU") in broken
print("gc", len(orders), len(broken))

def grants(order, atomic):
    observed, granted = {}, set()
    for op in order:
        if op.islower():
            observed[op] = 1 - len(granted)
        elif (1 - len(granted) if atomic else observed[op.lower()]) > 0:
            granted.add(op)
    return len(granted)
orders = [o for o in permutations("aAbB") if respects(o, "aA", "bB")]
assert all(grants(o, True) == 1 for o in orders)
over = sum(grants(o, False) > 1 for o in orders)
assert over == 4
print("space", len(orders), over)

n = unsafe = 0
for mask in product((False, True), repeat=5):
    verified = {i for i, ok in enumerate(mask, 1) if ok}
    prefix = 0
    while prefix + 1 in verified:
        prefix += 1
    for snapshot, repair, pin in product(range(6), repeat=3):
        safe = min(prefix, snapshot, repair, pin)
        bad = min(max(verified, default=0), snapshot, repair, pin)
        assert set(range(1, safe + 1)) <= verified
        assert all(k <= snapshot and k <= repair and k <= pin for k in range(1, safe + 1))
        unsafe += not set(range(1, bad + 1)) <= verified
        n += 1
assert n == 6912 and unsafe > 0
print("truncate", n, unsafe)

def recover(writes, cut):
    # An initial row version 0, with a committed update to 1 waiting.
    disk = dict(applied=0, row=0, receipt=None)
    for batch in writes[:cut]:
        disk.update(batch)
    if disk["applied"] < 1:
        disk.update(applied=1, row=1, receipt="r17")
    return disk == dict(applied=1, row=1, receipt="r17")

good = [dict(applied=1, row=1, receipt="r17")]
bad = [dict(applied=1), dict(row=1), dict(receipt="r17")]
assert all(recover(good, c) for c in range(len(good) + 1))
failed = [c for c in range(len(bad) + 1) if not recover(bad, c)]
assert failed == [1, 2]
print("apply", len(good) + 1, len(bad) + 1, len(failed))

def transfer(order, require_freeze):
    # The new target and transfer identity are already uniquely reserved.
    source, copied, target = True, False, False
    for op in (*order, "F", "C", "A"):
        if op == "F":
            source = False
        if op == "C" and (not source or not require_freeze):
            copied = True
        if op == "A" and copied:
            target = True
        if source and target:
            return False
    return target and not source

orders = list(permutations("FCA"))
assert all(transfer(o, True) for o in orders)
failures = [o for o in orders if not transfer(o, False)]
assert failures == [tuple("CAF")]
print("move", len(orders), len(failures))
```

## 3. 本轮运行结果与解释

| 输出 | 解释 |
|---|---|
| `sealed 720 240 96` | 720 种全序，240 种完整成功，96 种能触发“剪掉一个已取消成员”的错误分支。正确模型没有半组结果 |
| `read 15 1` | 15 种满足因果的顺序，旧票复用能构造一次撤权后读。顺序为 I、S、R、B、E |
| `joint 16 6 10` | 16 种可用集合，6 种满足联合多数。只要任一边多数会放行 10 种，包含两个不相交集合 |
| `gc 10 1` | 10 种交错，扫描后取得新引用且删除时仍在使用的错误顺序为 M、P、C、D、U |
| `space 6 4` | 两次预读和两次发放的 6 个合法调度里，旧读数会让最后一份配额被发两次的有 4 个 |
| `truncate 6912 2412` | 32 组段集合乘 216 种快照、修复与保护上限。错误规则有 2,412 种会放行不连续截断 |
| `apply 2 4 2` | 原子批前后 2 个断电点可恢复。分开先写 applied 的 4 个断点中有 2 个永久跳过缺失内容 |
| `move 6 1` | 6 种顺序加同 ID 重试。先复制、激活，再冻结会产生双写窗口 |

**如何使用。** 将负对照映射到真实程序的暂停点，检查外部见证程序是否会拒绝错误历史。模型中状态转移是理想化的。例如 `apply` 只模拟一个可确定重放的更新，`joint` 只检验集合交集，`move` 假定唯一目标已预留，`read` 假定新屏障能取到当前授权。尚未检验时钟、驱动、磁盘是否兑现承诺、消息丢失、状态机分歧或真实库的执行器语义。实际工程门槛见[评审清单](review.md)。
