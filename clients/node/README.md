# @ahadb/cloud

仓库内 ESM 客户端，要求 Node.js 22.16.0 或更高版本。使用[内置 HTTP/2 客户端](https://nodejs.org/api/http2.html)，包标为 private。每个客户端固定一个已认证主体和目标范围。应用负责认证与请求号分配。

以下函数从本包目录调用。`config` 包含 `host`、`port`、`principal` 和 `target`，私有 CA 可通过 `ca` 提供 PEM。应用的 `journal.insertNew` 只在成功完成全新、持久的条件插入后返回 `true`。规范字节与错误处置见[客户端合同](../README.md)。

```js
import { connect, prepare } from './src/client.js';

export async function claim(config, token, request, operation, journal) {
  const client = await connect(config);
  try {
    const { principal, target } = config;
    const record = prepare({ principal, target, request, task: 1, expected: 0, operation });
    const save = bytes => journal.insertNew(principal, target, request, bytes);
    const reply = await client.transaction(record, token, save, 5000);
    if (reply.code === 'UNKNOWN') return await client.lookup(record, token);
    return reply;
  } finally {
    client.close();
  }
}
```

生产调用可复用已建立的会话。首次连接等待 TLS 1.3、ALPN `h2` 和远端设置，建连超时默认 5 秒。每条命令另有总计时，包括持久化回调。默认单会话上限 32，按远端并发限制收紧。无席位或已开始排空时拒绝新请求。单流超时仅中止该流，未完成的持久化仍计入在途预算。GOAWAY 后旧会话停止接新命令。不能靠重新连接推断前次写入状态。

`transaction(record, token, persist, timeoutMs)`、`lookup(record, token, timeoutMs)` 和 `cancel(record, token, timeoutMs)` 均返回 Promise。记录、`raw` 和成功的 `result` 使用 Buffer。`cut` 保持字符串，避免超过安全整数。准备写入时 SDK 复制原始记录。应用应把交给持久化回调的字节视作只读，并自行限制存储调用耗时。

从仓库根运行 `node clients/node/test/coverage.js`。另按[互通测试说明](../README.md)运行真实 TLS 进程验收。
