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
