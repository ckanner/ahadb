# ahadb 网关传输库

这是 [T30](../../../docs/ahadb-v1/roadmap.md) 的外部连接部分。[网络设计](../../../docs/ahadb-v1/network-io.md)和[服务合同](../../../docs/ahadb-v1/service.md)仍有未实现项。此库没有监听地址、默认凭据、SQL 执行器或提交权。调用方须提供证书配置、鉴权、执行和原结果查证。现有对象协议 A 的入口保持原样。

## 服务接线

1. 从受控证书和密钥创建仅启用 TLS 1.3 的 `rustls::ServerConfig`。实例化一次 `Gateway::new(Arc<Backend 实现>, config, limits)`，同节点端口和连接共享该实例。握手开启前覆盖 ALPN 顺序为 `h2`、`http/1.1` 并关闭早期数据。未协商、版本不符、协议不匹配都不进入业务。
2. 接收 TCP 后先调用 `reserve()`，没有名额就关闭连接。取得 `Connection` 后才为 `serve(socket)` 启动有监督的任务。外层还需限制等待 accept 的连接、来源速率、TLS 证书轮换、错误日志和系统缓冲。
3. 每个请求独立执行 `Backend::authorize`，传入 Bearer 令牌、目标、操作和单调截止时间。回调须可安全取消，失败或不能确认权限时拒绝。成功返回部署、租户、主体和类型化授权凭据。不能从连接历史或用户填写的租户头推断身份。
4. `Backend::dispatch` 只接收 `Command` 和本次凭据。命令携带 [Scope 与 Request](../decision/src/lib.rs)、精确正文、操作和截止时间。后端须按合同解析有类型 JSON，拒绝重复键和非法类型，重算指纹，校验当前授权、路由、写权和资源，按权威日志处理查证与取消。只有已证明的原结果才可返回成功字节。禁止阻塞 Tokio 执行线程或在回调外启动无预算的后台任务。
5. 节点摘流时调用 `begin_drain()`。停止接新连接并通知已建立连接排空。受理任务在首次调度前再次检查截止和摘流。已经派发的回调即使等待方断开也要完成或明确进入受控恢复。外层监督必须保留运行时，核对所有回调和持久状态。`in_flight()` 只观察事务与查证及取消预算，`queries_in_flight()` 单独统计查询。三项均归零仍不能证明所有命令已经终结。

## 实验线协议

接口还未经过 SDK 冻结。只接受 `POST /v1/transaction`、`POST /v1/lookup`、`POST /v1/cancel` 和 `POST /v1/query`。事务和查询携带非空 `application/json`。查证和取消可用原事务正文证明请求类型，此时必须携带 `Content-Type: application/json` 和逐字节准确的非零 `Content-Length`。旧版空正文仍允许进入后端，后端必须判断能否披露。拒绝查询串、正文编码、尾部字段、重复身份头和未知的 `ahadb-*` 头。所有操作都携带下列字段。

| 字段 | 值 |
|---|---|
| `Authorization` | `Bearer` 后跟一个空格和非空令牌 |
| `ahadb-target` | `database/branch/incarnation/generation`，四个正 u128 |
| `ahadb-request` | `request_epoch/request_id`，正 u64 与正 u128 |
| `ahadb-fingerprint` | 32 字节指纹的 64 位小写十六进制表示，查证和取消沿用原指纹 |
| `ahadb-timeout-ms` | 正 u32 毫秒，从入口接到完整 HTTP 头起算，与服务端上限取小值 |

数字只用十进制，不带正号或前导零。服务端不重试，不改写请求号和精确正文。成功为 200 和后端原始非空 JSON 结果。受理前拒绝为 400、404、405、408、413、429 或 431，携带 `NOT_ADMITTED`。该结论只覆盖本次请求。权限拒绝为 403 `DENIED`。后端可明确报告 409 `CANCELLED`、409 `IDENTITY_MISMATCH` 或 410 `RETIRED`。派发后超时、意外任务退出、空结果或超大结果返回 504 `UNKNOWN`。应用错误体有一个 `code` 字段。TLS、HTTP 帧或连接本身出错时可能没有应用响应，客户端必须把任何可能已发送的命令当成未知并沿用原身份查证。

[正式分派器](../dispatch/README.md)接受普通任务和附带向量、关系行及事件的两类事务。第二类正文仅允许 `{"event_claim":"<小写十六进制>"}`。查证和取消时携带同一份原文、同一身份和同一指纹。附带内容缺少项目授权，或用空正文索取需要原文的已提交回执，均拒绝披露。取消标记不会授予读取已提交回执的权限。参见[同连接交错和重开验收](../../../experiments/event-service/README.md)。

## 预算与边界

- TLS 握手和首个完整请求头各最多 5 秒。HTTP/1 还设置逐次读头期限。每连接最多 32 个 HTTP/2 活跃流，固定接收窗口为流 64 KiB、连接 1 MiB。解码头部预算 16 KiB，应用头最多 64 项。正文累计上限 64 KiB 和 1024 个 DATA 分块。事务和查证结果最多 16 KiB。查询正文最多 12,408 字节，结果最多 17 KiB。查询语义和格式见[公开读协议](../dispatch/README.md)。参数无效或缺少匹配模型返回 422 `QUERY_INVALID`。游标损坏、失效或错范围返回 409 `CURSOR_INVALID`。查询权限缺失仍返回 403 `DENIED`。
- `Limits` 必须显式提供连接、鉴权、事务和查证/取消名额，以及请求、空闲、连接寿命和排空的上限。事务、查证及取消、项目查询三个工作池按节点、租户和库分别扣费。查询池沿用 `transactions` 的容量配置，独立预留同样多的槽位。计算总预算时应同时计入这两份容量。同库分支共享上限。读正文前按整笔最大成本留位，过载立即拒绝。排队、公平份额、带宽令牌、按卷限流和 SQL 资源另由上层负责。
- 等待者超时或 RST 后，派发中的工作仍持有名额。成功回包以 `Bytes::from_owner` 持有名额，直到最后一份共享输出释放。协议栈、TLS、内核拷贝和 RSS 需要另算。空闲超时、绝对连接寿命、主动排空均触发有界关闭，单个流不能用同连接的其他流无限延长寿命。
- 依赖按 [Cargo.toml](Cargo.toml) 与 [Cargo.lock](../Cargo.lock) 固定。生产库要求调用方选 TLS provider。[rustls 0.23.49](https://docs.rs/rustls/0.23.49/rustls/) 已弃用隐式配置入口及 [ring 默认提供者](https://github.com/rustls/rustls/blob/b2228364e2f5165f81be82d9d1e8f871a22cf190/rustls/src/crypto/ring/mod.rs#L32-L33)。单测和回环使用 [aws-lc-rs 1.20.0](https://docs.rs/aws-lc-rs/1.20.0/aws_lc_rs/) 与内存证书。

从 `crates/cloud` 执行 `cargo +1.101.0 test --locked -p ahadb-gateway --lib` 和 `cargo +1.101.0 clippy --locked -p ahadb-gateway --all-targets -- -D warnings`。单测只用内存连接，独立的[真实 TCP 回环](../../../experiments/gateway-network/README.md)不计入单测覆盖率。内部 gRPC、跨机日志、代理重试、真实身份系统、SDK、故障接管和生产性能均未由此库验证。
