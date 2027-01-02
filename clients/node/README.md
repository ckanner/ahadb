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

## 事件写入与项目读取

先在服务端启用项目权限和专用游标密钥。应用分配不重复的 `request` 和 `operation`，并提供受保护的持久化回调和已连接的 `client`。示例中的 `nextRequest` 每次生成同一请求世代内的新请求号。

```js
import { prepareEvent, put, row, search, watch } from './src/client.js';

export async function writeAndInspect(client, principal, target, token, nextRequest,
                                      operation, persist, embedding) {
  const change = put('200', '201', '202', Buffer.from('title'), embedding, Buffer.from('index'));
  const record = prepareEvent({ principal, target, request: nextRequest(), task: 1,
    expected: 0, operation, change });
  let reply = await client.transaction(record, token, persist);
  if (reply.code === 'UNKNOWN') reply = await client.lookup(record, token);
  if (reply.code !== 'COMMITTED' || reply.result[0] !== 1) return { reply };
  const current = await client.query(nextRequest(), row('200', 1), token);
  const hits = await client.query(nextRequest(), search('200', '201', embedding, 5, '202'), token);
  const page = await client.query(nextRequest(), watch('200'), token);
  return { reply, current, hits, page };
}
```

- `putContent(project, content, payload)` 生成不带向量的活跃内容。例如 `putContent('200', Buffer.from('会话内容'), Buffer.from('message.created'))`。`decodeChange` 还原原始内容与载荷，`model`、`tag` 和 `embedding` 均为 `null`。替换原向量行后仍可查行和续读，当前内容退出向量检索。只有删除会让 `content` 变为 `null`。
- 使用前确认[目标组代已启用第三种变更](../../crates/cloud/dispatch/README.md)，升级所有读取方。旧客户端无法解码新事件，未确认时应保留原文和游标。不可自动跳过未知事件或换成带虚假向量的命令重发。
- `content` 和 `payload` 是 1 到 768 字节的 Buffer。`embedding` 为 512 或 1,536 个小端 float32，不能含非有限值或全部为零。`remove(project, payload)` 生成墓碑。`decodeChange(bytes)` 校验并还原字段。`task` 范围 1 到 256，实际范围还受部署配置约束。
- `transaction` 返回 `COMMITTED` 时须检查 `result[0]` 区分任务命中和条件未命中。v2 的 `lookup` 与 `cancel` 自动携带事件原文。对需要原文的旧 v1 快照，确认服务端支持后可传第四个布尔参数 `true`，默认仍为空体。
- `query(request, bytes, token, timeoutMs = 5000)` 成功时返回 `code === 'READ'`、`cut`、`result` 和 `value`。示例中的三次读取各有独立读屏障。行结果为记录或 `null`，搜索结果为按分数降序、任务号升序排列的数组。省略 `tag` 表示任意标签，`k` 为 1 到 256。
- `watch(project, page.value.cursor)` 以 88 字节不透明游标继续读取。页包含 `snapshotCut`、`covered`、`cursor`、`event` 和 `end`。结束页仍可包含最后一个事件，处理后才持久化游标。跨项目、换授权代或密钥后遇到 `CURSOR_INVALID`，须重新建立读取位置并按事件身份去重。查询不写入本地写凭据，任何未确认结果都不触发自动重试。
