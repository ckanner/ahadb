# ahadb-cloud

仓库内 Python 客户端，支持 CPython 3.11 及以上，运行时只用标准库。以下示例要求 `clients/python/src` 在 `PYTHONPATH` 中，或已通过本地构建安装。包声明禁止上传。凭据与请求号由应用提供。

```python
from ahadb_cloud import Client, prepare


async def claim(host, port, principal, target, request, operation, token, journal):
    db = Client(host, port, principal, target)
    record = prepare(principal, target, request, task=1, expected=0, operation=operation)

    async def save(data):
        return await journal.insert_new(principal, target, request, data)

    reply = await db.transaction(record, token, save, timeout_ms=5000)
    if reply.code == "UNKNOWN":
        return await db.lookup(record, token)
    return reply
```

`save` 必须在全新记录已可靠持久化后才返回 `True`。记录、`raw` 和成功的 `result` 均为不可变 bytes。`cut` 保持字符串。查证和有序取消分别调用 `lookup(record, token)` 和 `cancel(record, token)`。任务取消会向调用方传播 `asyncio.CancelledError`，中途取消不能证明服务端未提交。详细身份、恢复、错误与持久化要求见[客户端合同](../README.md)。

每个 Client 归属一个事件循环，默认最多同时处理 8 个调用，`capacity` 可设 1 到 32。私有 CA 通过 `ca` 传入 PEM 文本。使用[标准库异步流](https://docs.python.org/3/library/asyncio-stream.html)和 [TLS 主机名校验](https://docs.python.org/3/library/ssl.html)，要求 ALPN 为 HTTP/1.1。使用[单调绝对期限](https://docs.python.org/3/library/asyncio-task.html#asyncio.timeout_at)覆盖持久化、连接、发送和读取。持久化回调必须支持取消并自行限制存储资源。

当前每条命令建立一次独立 TLS 连接，发送 `Connection: close`，只接受确定的 Content-Length 和响应结束。连接池复用和 HTTP/2 性能路径待验。这样可以直接数清每次网络尝试，避免库内重发。测试和覆盖命令见[客户端验证](../README.md)。

## 把事件、关系行和向量放在同一次写入

以下调用要求服务端已经装配项目授权，并支持[项目事务与公开读](../../crates/cloud/dispatch/README.md)。用与普通任务相同的主体、安装目标和认证令牌。示例中 `operation` 是跨尝试不变的业务号，`request` 是本次尝试的请求窗口和新请求号。

```python
import struct
from ahadb_cloud import prepare_event, put


async def remember(db, principal, target, request, operation, token, journal):
    vector = struct.pack("<f", 1.0) + bytes(6140)
    change = put("200", "201", "202", "任务摘要".encode(), vector, b"task.updated")
    data = prepare_event(principal, target, request, task=1, expected=0,
                         operation=operation, change=change)

    async def save(exact):
        return await journal.insert_new(principal, target, request, exact)

    reply = await db.transaction(data, token, save)
    if reply.code == "UNKNOWN":
        return await db.lookup(data, token)
    return reply
```

- `put_content(project, content, payload)` 生成不带向量的活跃内容。例如 `put_content("200", "会话内容".encode(), b"message.created")`。与 `put` 共享项目、内容和载荷限制。`decode_change` 返回原始 `content` 和 `payload`，`model`、`tag` 与 `embedding` 均为 `None`。用它替换向量记录后，行和事件仍可读，当前行退出向量检索。只有删除会让 `content` 变为 `None`。
- 使用前确认[目标组代已启用第三种变更](../../crates/cloud/dispatch/README.md)，升级所有读取方。旧客户端无法解码新事件，遇到未确认结果应保留原文和游标。不可自动跳过未知事件或换成带虚假向量的命令重发。
- `put(project, model, tag, content, embedding, payload)` 返回[规范 Change](../../crates/cloud/events/src/change.rs)。项目、模型、标签和业务号均为正 u128 十进制字符串。内容及事件负载各为 1 到 768 字节的不可变 `bytes`。向量必须是 512 或 1,536 个小端 f32 的原始字节，全部有限且范数非零。`remove(project, payload)` 返回删除记录，保留对项目的绑定。`decode_change(change)` 将原文解为 `Change`，删除项的 `model`、`tag`、`content`、`embedding` 均为 `None`。
- `prepare_event` 产出 `journal=2` 的本地记录，整体至多 17 KiB。二进制包含大端任务号、预期版本、业务号和原始 Change。指纹使用 ASCII `ahadb/claim/2`、一个 NUL 和完整二进制计算 SHA-256。JSON 正文仅有 `event_claim` 字段，其值为小写十六进制。主体、目标、请求、精确正文和指纹按原顺序写入 `data`。校验域改用 `ahadb/journal/2` 和一个 NUL。恢复时重建整份记录核对，禁止用摘要代替原文。本地记录含敏感业务内容，应用必须控制访问和持久性。
- 只有任务条件命中才产生事件。`COMMITTED` 也可能是未命中的原始随机回执。查证或有序取消时，客户端自动重携同一份 v2 原文，已提交结果须经服务端重新鉴权。普通 `prepare` 的 v1 记录、正文和 1,024 字节上限保持原样。其查证和取消默认仍为空体。旧快照无法证明原始类型时，仅在服务端支持原体查证的情况下，显式调用 `lookup(record, token, evidence=True)` 或 `cancel(record, token, evidence=True)`。没有自动重试或降级。

## 授权查询和事件续读

```python
from ahadb_cloud import decode_change, row, search, watch


async def inspect(db, token, next_request, vector, cursor=None):
    current = await db.query(next_request(), row("200", 1), token)
    if current.code == "READ" and current.value is not None:
        change = decode_change(current.value.change)
        assert change.project == "200"
    ranked = await db.query(next_request(), search("200", "201", vector, 8, tag="202"), token)
    page = await db.query(next_request(), watch("200", cursor), token)
    return current, ranked, page
```

`next_request()` 每次返回新的 `request_epoch/request_id`。三个调用分别取得独立读屏障，可能观察到不同的最新切点。`Client.query(request, query, token, timeout_ms=5000)` 只发送一次查询，无写入日志或自动重试。查询正文最多 12,408 字节。成功返回 `Result(code="READ", ...)`，`raw` 保留 JSON 原始字节，`result` 保留含 op 的查询二进制，`cut` 为当前屏障切点的十进制字符串，空库可为 `"0"`。查询结果最多 17 KiB。头部和原有回执仍限 16 KiB。

| 调用 | 成功时的 `value` |
|---|---|
| `row(project, task)` | `Record` 包含 `position`、任务号、版本、戳记、业务号及原始 `change`。未找到、不可见或已删除均返回 `None` |
| `search(project, model, embedding, k, tag=None)` | 不可变 `Hit` 元组。每项包含任务号、版本、戳记和有限的 f64 余弦分数。k 为 1 到 256。标签省略时不过滤。零命中为空元组 |
| `watch(project, cursor=None)` | `Page` 包含 `snapshot_cut`、已覆盖位置 `covered`、88 字节不透明 `cursor`、可选的单条 `event` 和 `end` 标记 |

数据切点、快照切点、戳记和业务号使用十进制字符串。位置为 `Position(cut, member, event)`。中间页沿用原来的冻结快照。结束页仍可能包含最后一条事件，处理完成后再持久化游标。再次提交结束页的游标才进入更新的快照。客户端核验页边界、顺序和进度，只有服务端能认证游标。消费端的去重和持久确认由应用负责，查询没有安装或交付本地 outbox 的权限。

项目授权缺失返回 `DENIED`。服务端不接受当前游标时返回 409 `CURSOR_INVALID`，参数或模型不匹配时返回 422 `QUERY_INVALID`。请求指纹不匹配时返回 409 `IDENTITY_MISMATCH`。格式、状态与正文矛盾、超限、网络失败或结果未证实都按 `UNKNOWN` 处理。只有明确得到 `READ` 才能把空结果当成有效回答。不要因错误自动清空游标或改写原记录。

从本目录运行 `python -B tests/check.py` 检查两个生产文件的独立单测覆盖率。[协议向量与负例](tests/test_events.py)不连接数据库。真实服务和跨进程互通另验。
