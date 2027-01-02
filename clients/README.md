# 云协议任务与事件客户端

[Python](python/README.md) 和 [Node.js](node/README.md) 共用同一套[字节向量](vectors.json)。它们面向 T32 的受控任务认领入口，沿用[服务身份和原结果合同](../docs/ahadb-v1/service.md)及[网络约束](../docs/ahadb-v1/network-io.md)。现有 [对象协议 A SDK](../sdk/node/README.md) 继续独立维护。两个新包均不发布，运行时只依赖标准库。已支持项目行、精确向量检索和 outbox 续页。暂不支持通用 SQL、服务器推送或自动选路。

## 一次写入与恢复

1. 认证器提供部署、租户、主体和目标范围。应用把认证后的 `deployment/tenant/subject` 绑定到正确的凭据和服务端点。三项是正 u128，属于本地记录。网关从每次请求的令牌重新验证真实身份。SDK 无法解读不透明令牌，调用方必须确保刷新前后属于同一主体。
2. 生成新的 `request_epoch/request_id` 和业务 `operation`。调用 `prepare` 得到可跨语言保存的精确字节。首次 `transaction` 要求持久化回调。按完整主体、目标、请求窗口和请求号原子地仅创建一次，确认记录可在进程退出后恢复，才返回布尔真。重复键、持久化失败、未知写入结果都不能放行。存储应受访问控制与完整性保护。SDK 不会代替应用验证底层落盘保证。
3. 每次调用最多发起一个 POST。入口超时参数使用剩余毫秒。客户端不自动重试、重定向、换身份、切协议或发起取消。客户端无名额或本地格式错误会在命令发出前拒绝。服务端状态只能从经过校验的响应确认。连接中断、超时、取消等待或无法证明终态时按未知处理。
4. 新进程按原始键取回同一记录并复核其中的业务身份。显式 `lookup` 使用原目标、请求和指纹。若仍未知且确需阻止迟到的写入，显式 `cancel`。收到取消确认前不能假定已取消。后续按[有序取消与退休语义](../docs/ahadb-v1/service.md)处置。既有记录绝不作为重新调用 `transaction` 的理由。

## v1 认领格式

客户端仅使用小写 ASCII DNS 名和独立端口号，要求 TLS 1.3、证书链、主机名和预期 ALPN。令牌为不含空格、逗号的可见 ASCII，最多 4,096 字节。单次超时为 1 到 2,147,483,647 毫秒。所有身份分量均为十进制正整数文本，无正号或前导零。

| 用途 | 线协议 |
|---|---|
| 认领 | `POST /v1/transaction`，精确 UTF-8 正文形如 `{"claim":{"task":1,"expected":0,"operation":"123"}}`。顺序固定，无空格或换行。`task` 为 1 至 256，`expected` 为 u32，`operation` 为正 u128 的字符串 |
| 查询原结果及取消 | `POST /v1/lookup`、`POST /v1/cancel`，默认正文为空。三种请求均设置 `Content-Length`、`Content-Type: application/json`、`Authorization: Bearer …` 及下列四个头 |
| `ahadb-target` | `database/branch/incarnation/generation`，均为正 u128 |
| `ahadb-request` | `request_epoch/request_id`，正 u64 和正 u128 |
| `ahadb-fingerprint` | 计算 SHA-256，依次输入 ASCII `ahadb/claim/1`、单个零字节、精确认领正文。发送 64 位小写十六进制 |
| `ahadb-timeout-ms` | 距离客户端单调时钟截止点的剩余整毫秒 |

本地记录上限 1,024 字节，按固定次序编码 `journal=1`、`data`、`checksum` 三个 JSON 字段。`data` 包含 `principal`、`target`、`request`、对象形态的 `body` 和 `fingerprint`。整体校验依次输入 ASCII `ahadb/journal/1`、单个零字节和 `data` 的精确 JSON，输出小写 SHA-256。它能发现请求号单独损坏，无法替代认证和可信存储。记录不含令牌、地址或期限。读取时重建整个记录并逐字节比较，拒绝错主体、错目标、重复键及格式变化。

## v2 事件与读取

- 对明确启用普通内容的库，`put_content(project, content, payload)` 或 `putContent(project, content, payload)` 保存一条非向量内容。两个字节字段各 1 至 768 B。读取的 `content` 保留原文，`model`、`tag`、`embedding` 为空。该写入完整替换原附件，会移除原向量结果。删除则 `content` 也为空。新类型需要升级所有读写端并显式启用，原项目权限仍须满足。
- `prepareEvent` 与 `prepare_event` 在 v1 的任务条件后附加规范事件二进制。凭据上限 17 KiB，整体校验域为 `ahadb/journal/2` 加单个零字节。指纹采用 `ahadb/claim/2` 加单个零字节和原始二进制。将同一 `event_claim` 包装保留给提交、查证和取消。凭据含业务数据，按数据库相同的权限和持久性保护。
- `POST /v1/query` 每次使用新的请求号。规范 `event_query` 字节的指纹、字段和游标契约见[服务端协议](../crates/cloud/dispatch/README.md)。成功为 `READ`，切点允许为零。只读错误另有 409 `CURSOR_INVALID` 和 422 `QUERY_INVALID`，不接受写专有的取消或退休结果。未知结果必须由调用方决定后续动作。

## 返回值

收到的有界正文保留为 `raw` 字节。头部无效、连接中断或超限时可能只保留空串或已接收的部分，严禁把片段当成结果。只接受无压缩、无尾字段的 `application/json`、`Cache-Control: no-store` 响应。头部和写响应正文分别限制为 16 KiB，读响应正文上限为 17 KiB，正文最多收取 1,024 块。

- 写入及查证的 HTTP 200 要求精确的 `{"cut":"1","ordinal":0,"result":"010001000000018000000000000000"}` 结构。`cut` 为正 u64 文本，`ordinal` 为 0 至 15。`result` 必须是[原始 Reply](../crates/cloud/owner/src/record.rs)的小写十六进制。首字节 1 后跟大端 u16 任务号、大端 u32 新版本、大端 i64 戳记，任务和版本必须匹配本次认领。首字节 0 后跟原始大端 i64 随机数，代表条件未命中。两种决定均返回 `COMMITTED` 和原始二进制结果，调用方须区分更新与未命中。
- 错误体只接受 `{"code":"…"}`。400、404、405、408、413、429、431 对应 `NOT_ADMITTED`，只描述本次入口拒绝。403 对应 `DENIED`。409 对应 `CANCELLED` 或 `IDENTITY_MISMATCH`。410 对应 `RETIRED`。504 对应 `UNKNOWN`。其他组合、歧义或损坏的结果均为 `UNKNOWN`。

## 验证

主验环境为 [Node 26.15.1 LTS](https://nodejs.org/dist/index.json) 和 [CPython 3.15.3](https://www.python.org/downloads/)。另验 22.16.0、22.24.0、24.24.0 及 Python 3.11、3.13。系统需有 OpenSSL 命令。以下命令从仓库根执行。

```sh
python3 -m venv .venv
.venv/bin/python -m pip install -r clients/python/requirements-test.txt
.venv/bin/python -B clients/python/tests/check.py
node clients/node/test/coverage.js
.venv/bin/python -B clients/interop/run.py
```

前两套测试只取内存单测的独立 profile。Python 使用 [coverage.py 7.18.1](https://pypi.org/project/coverage/7.18.1/) 逐文件核对语句、分支、函数和源码清单。Node 使用原生行、函数、分支阈值和[现有原始 V8 检查器](../sdk/node/test/check-coverage.mjs)核对每个执行区间。两种语言的覆盖指标和 Rust LLVM 的 region 定义不同。

[独立 TLS 验收](interop/observe.mjs)使用临时本机证书和随机回环端口，拉起八个独立客户端进程。首批 12 个请求全部到达后才逆序回复，核对 11 次 HTTPS/1.1 和三条 HTTP/2 连接上的 15 个流。验收逐次检查客户端发包前的完整文件、身份、指纹、原始结果、更新与未命中、重复创建失败、断线、拒绝重定向、超时后的查证和证书拒绝。Python 和 Node 在新进程里互读对方的记录。每个子进程上限 16 秒，观察器上限 50 秒，生成临时证书另限 15 秒。临时目录退出时清理。

观察器使用固定响应样本。实际数据库授权、已复制的写入、丢盘恢复、跨主机重启、性能和 Mesh 整体验收仍为 **NOT_RUN**。

## 实际节点与跨进程故障验收

在仓库根执行以下命令。使用 Rust 1.101.0、Python 3.15.3、Node 26.15.1 和 OpenSSL 3，Linux 或 macOS，需要可用的本地回环端口。验收脚本会生成临时证书、凭据、请求档案和三份独立数据卷，只操作本次启动的子进程。

```sh
cargo +1.101.0 build --locked --manifest-path crates/cloud/Cargo.toml --bin ahadb-node
python3 -B clients/interop/cluster.py crates/cloud/target/debug/ahadb-node
python3 -B clients/interop/rolling.py crates/cloud/target/debug/ahadb-node
python3 -B clients/interop/events.py crates/cloud/target/debug/ahadb-node
```

[验收驱动](interop/cluster.py)在同一台机器上发起真实的 HTTPS/1.1 和 HTTP/2 请求。TLS 中继只处理指定的一笔断连用例，向实际服务转发完整请求，收到成功原文后丢掉全部回包。其余请求直连三个[投票进程](../crates/cloud/node/README.md)。驱动预先掌握本地安装清单，通过只读探测寻找可处理请求的节点。生产客户端还需要可信路由发现，不能拿 `UNKNOWN` 当作可写凭证。

| 故障或并发 | 检验内容 |
|---|---|
| 同租户两种 SDK 同时发起 8 笔 | 任务 1 冲突，只有一个获胜。其余 6 笔均更新。校验全部日志字节，拒绝同号异文和无效凭证 |
| 另一租户复用业务标识、目标和请求号 | 读不到前一租户的原结果，可以独立认领另一任务 |
| 成功回复丢失后立即终止原主 | 新主通过两种 SDK 查到与中继捕获的原文逐字节相等的回执。基于新版本继续写，先取消的迟到请求不能生效 |
| 再终止一票 | 剩余票不能确认新写、强读或取消。关闭最后进程后保留三卷，以新启动代重启。核对两个租户的 11 份原结果、取消和一次新的成功写入 |
| 暂停两张票且保留连接 | 等两次内核 STOP 通知，再发一笔并要求收到服务端明确的 `UNKNOWN`。恢复后通过原身份取消或查得既有提交，第二次强读须与决定相同。未重发事务 |

测试固定 150 ms 逻辑时钟，10 次 tick 的最小选举间隔为 1.5 秒。一次完整响应仍限 5 秒。三份卷同机共享物理设备，延迟及选举时间不代表跨区性能。该用例与 [Turso 事务重叠](../experiments/owner-restart/tests/restart.rs)和对象归档分别验收。禁止用此处固定端点和静态授权推断生产路由、动态撤权、卷回滚保护或 15 分钟断桶已经就绪。

[独立进度验收](interop/rolling.py)运行同一节点程序的 `install` 与 `resume` 模式。只启动三票中的两票，把同一条记录以版本条件连续更新 256 次，核对两份独立进度已到达基线 225，终止全部服务后分别启动新进程。由 Node 分批核对 Python 先前取得的 256 份原始结果，再让 Python 将该行更新至版本 257。

## 项目事务在两个 SDK 之间恢复

[Python 驱动](interop/events.py)先只启动 1 和 3，确保负责人必须离开安装时的 2。获准的 200 可以查空行，未获准的 201 被拒绝。再加入 2，与独立 [Node 客户端](interop/events.mjs)同时提交四个任务。两端先同步保存原文，交叉核对每个字节、切点、成员位置、回执及 512 / 1,536 维两种模型的正负余弦顺序。

期间混入未命中更新、身份冲突、取消、跨租户游标和无权写。取出首页后删除一行，强杀全部三票，只重开原主以外的两台。Node 查证 Python 写入的原文和保存的游标，Python 接续 Node 的下一页。旧快照必须恰好四条，下一快照只见删除。重复提交沿用原件且不增加事件，普通 v1 仍不能覆盖墓碑。新主最后完成一次获准更新。

这项验收证明客户端请求并发、实际网络互通及故障恢复。同机测试不能测得跨区性能，单次同时派发也不能证明内核并行执行时间重叠。内核并行另有独立验收。

[同一次互通验收](interop/events.py)还会另建一个[版本 3 安装](../crates/cloud/provision/README.md)，让两个库各持有效项目授权，只为其中一个开通普通内容。Python 将带向量行换为普通内容，Node 读取并用不同原文再次写入。强杀两个在运行的节点后，强制另一个节点接管，核验两份原始回执、三个事件、最终行与空的向量结果。未开通的另一库对这类写入、查证、取消均返回 `NOT_ADMITTED`。开通库上的未授权项目返回 `DENIED`。
