# ahadb-streams

[网络设计](../../../docs/ahadb-v1/network-io.md) · [多数派协议](../../../docs/ahadb-v1/quorum.md) · [公开接口](src/lib.rs) · [真实 TCP 验收](../../../experiments/streams-network/README.md)

这是协议 B 的节点间字节传输库。每个活跃节点对按需建立控制、日志复制、追赶三条独立连接。每条连接双向承载多个组。同组同向排队有序，跨连接允许乱序和丢失。**本地入队、收到字节或 gRPC 成功均不能用作 Raft 确认、提交进度或业务 ACK。**

## 接入

1. 受信任的成员清单提供 `Link { deployment, local, remote }`、该节点对允许的完整 `Group { group, group_incarnation }` 集合和 `Credentials`。身份是非零 128 位整数，两节点必须不同。允许 1 到 8 个唯一组与世代组合，包括同一组号的不同代。库统一排序、拒绝重复。上层负责只加入获准的世代。
2. 每个固定节点对创建一次 `Peer::new`，连接任务复用它的克隆。较小节点主动拨号，对每条活跃的 `Lane` 分别创建专用 TCP socket，交给 `Peer::connect(socket, lane, generation)`。较大节点用该节点对的 `Peer::accept(socket)` 接收。两端都要在启用时钟、网络驱动的 Tokio 运行时推进。每次尝试都要交出一条独占的新连接，不能把三条流接回同一个连接池。
3. `Session` 可以拆成独立收发任务。调用 `sender.try_send(group, payload)` 只尝试入队，成功返回本组传输序号。收到 `Full` 时本次未入队，序号不变。应用须自行限次调度或向驱动报告丢失，不持有组锁等待远端读取。
4. `receiver.recv().await` 交付 `Delivery`，携带本端验证的 `link, lane, generation, group, sequence` 及 `payload()` 字节。接入共识驱动时以 `link.remote` 作为来源，还必须核对内部消息的部署、组代、发送方、目标、消息类型和通道，拒绝网络传入本地事件。按组串行交付，及时释放该对象。接收端 `Full` 时不取下一帧，释放之前的交付后方可继续。
5. 丢弃发送端会让其出站流在排空后结束。接收端正常读完为 `Eof`，连接中断或底层 RPC 失败为 `Closed`。接收错误（`Full` 除外）或丢弃接收端都会终止该连接，后续使用已关闭的端点返回 `Closed`。对端可能已收到一部分消息。驱动根据自己的日志、回复和当前任期重新生成消息，本库不会重放队列或 SQL。

每个 `Peer` 的三个通道独立记录已占用的最大 `generation`。必须非零严格递增，失败的握手也可能占用号码。旧代返回 `Stale`，旧会话仍被持有时高代尝试返回 `Busy`。释放双方的收发端和所有 `Delivery`，待旧的传输任务退出，再用新 socket 和更高代连接。`occupancy(lane)` 只提供本机诊断快照。代号耗尽不能绕回。

这些记录仅在同一个 `Peer` 的生命周期内有效。重新构造实例、重启、换证或切换成员时，上层必须先隔离旧连接、旧任务及其已转交的消息，并管理跨重启的权威身份。监听与路由、拨号超时、全节点连接准入、空闲回收、命令超时、退避和重试上限由调用者管理。[节点适配器](../peer/README.md)使用本库分别承载 Raft 报文与有界追赶流。

## 身份与协议

[认证层](src/security.rs)只接受 TLS 1.3 和 ALPN `h2`。每端提供 DER 格式的直接签发 CA、本节点叶证书及私钥、远端叶证书。双方验证证书链并精确比对远端叶证书，拒绝把同一叶证书分给两端。客户端额外验证服务端 DNS SAN，由服务端的 `Link::server_name()` 生成，格式为 `n{local:032x}.d{deployment:032x}.ahadb.internal`。受信任的配置负责保证每个身份与叶证书唯一对应。禁用客户端会话恢复、服务端 TLS 1.3 票据和双端 0-RTT。

[RPC 层](src/rpc.rs)在每条连接上仅接收一次 `POST /ahadb.v1.Peer/Exchange`，要求 `:authority` 等于目标 DNS 名，`Content-Type` 为 `application/grpc`。使用 [tonic 发送流](https://docs.rs/tonic/0.14.11/tonic/client/struct.Grpc.html#method.streaming)和[接收流](https://docs.rs/tonic/0.14.11/tonic/server/struct.Grpc.html#method.streaming)。接口等价于以下声明，直接使用 [prost 的 BytesValue 实现](https://github.com/tokio-rs/prost/blob/894f4a7f9c41f1afb8455fb6e521c067815f608d/prost/src/types.rs#L401-L441)，无需生成 Rust 文件。

```proto
syntax = "proto3";
package ahadb.v1;
import "google/protobuf/wrappers.proto";
service Peer {
  rpc Exchange(stream google.protobuf.BytesValue) returns (stream google.protobuf.BytesValue);
}
```

[信封](src/wire.rs)位于 `BytesValue.value` 内。整数用大端序，固定前缀 59 字节。

| 顺序 | 字段与宽度 | 校验 |
|---|---|---|
| 1 | `version, kind, lane` 各 1 B | `Peer::new` 固定为 1，`Peer::new_rolling` 固定为 2。OPEN 为 1，DATA 为 2。控制、复制、追赶依次为 1、2、3 |
| 2 | `generation` 8 B | 连接代，与当前通道一致 |
| 3 | `deployment, from, to` 各 16 B | 与认证后的部署及两个方向的节点身份精确匹配 |
| OPEN 后缀 | 每项 `group, group_incarnation` 各 16 B | 双方首帧分别携带完整有序清单，逐字节核对后本端才返回会话 |
| DATA 后缀 | 一组身份 32 B、`sequence` 8 B、非空负载 | 组必须获准。序号按连接代、通道、方向和组代独立从 1 连续递增，缺口或重复均终止该连接 |

两个版本共用既有的 RPC 路径，版本字节覆盖 OPEN 与 DATA。两端在接入前精确匹配版本，不会静默降级。v2 供[可单独重启的节点](../peer/src/startup.rs)使用，应用须预留首条负载以核对持久分配的启动代、固定卷和每组物理基线。裸字节库不验证这条业务负载。

## 资源边界

接收方每个 `Peer` 允许最多 4 个并发握手，主动方每条通道只允许一个占用者。从接管已连接 socket 开始，TLS、HTTP/2、RPC 和 OPEN 共享 5 秒期限。

[发送队列](src/queue.rs)按方向、通道、组代独立预留帧数和字节数，成功后才复制负载。每帧计入 99 B 的 DATA 头与至多 4 B 的 Protobuf 包装。出队交给编码器时释放额度。每轮每个就绪组取一帧，组内 FIFO。此处按帧轮转，不保证按字节平分带宽。

| 通道 | 单条最大负载 | 每组帧数上限 | 每组队列字节上限 |
|---|---:|---:|---:|
| Control | 16 KiB | 16 | 64 KiB |
| Replication | 2 MiB − 103 B | 4 | 2 MiB |
| CatchUp | 256 KiB | 4 | 1,048,988 B |

8 个组同时开满三条通道时，单个节点对单向发送队列合计最多计费 25,693,408 B。每通道接收前先占用 4 个解码槽之一，持有交付期间仍占槽。慢消费者能挡住同一条连接上的其他组，控制连接有独立的收发任务、队列和窗口。该逻辑只解决通道隔离，仍需节点级 CPU、内存、网卡与租户公平调度。

双端每条 Protobuf 消息上限 2 MiB，不启用压缩。gRPC 另有 5 B 前缀。[HTTP/2 流控](https://www.rfc-editor.org/rfc/rfc9113.html#section-5.2)固定流窗口 2 MiB、连接窗口 4 MiB，关闭自适应。帧和头列表分别限制为 16 KiB，发送缓冲参数 256 KiB，服务端并发流为 1。窗口能随增量读取归还，最大消息可以跨窗口传输。[gRPC 流控](https://grpc.io/docs/guides/flow-control/)不能限制上层已接收后复制出去的数据。以上数值也未计编码器、分配器容量、HTTP/2、TLS、内核 socket 和调用者的额外占用，不能推算进程 RSS 或业务在途总量。

## 依赖和验证

2027-01-01 UTC 按[官方索引与设计取样](../../../docs/ahadb-v1/network-io.md)复核。[直接依赖](Cargo.toml)和[解析锁](../Cargo.lock)固定 Tokio 1.55.1、tonic 与 tonic-prost 0.14.11、prost 0.14.6、Hyper 1.13.1、hyper-util 0.1.23、h2 0.4.21、rustls 0.23.49、tokio-rustls 0.26.6。rustls 0.24.0-dev.4 仍是预览。当前 [rustls 对 ring 的说明](https://github.com/rustls/rustls/blob/b2228364e2f5165f81be82d9d1e8f871a22cf190/rustls/src/crypto/ring/mod.rs#L25-L45)促使本库明确选择 AWS-LC。

与设计初稿的 `Endpoint::connect` 有一处差异。[tonic transport 的特性](https://github.com/hyperium/tonic/blob/d993440cf0f035a86931e6f7dfaae35fbfe2eaa3/tonic/Cargo.toml#L87)及[默认协议版本](https://github.com/hyperium/tonic/blob/d993440cf0f035a86931e6f7dfaae35fbfe2eaa3/tonic/src/transport/server/service/tls.rs#L60)未直接表达本库所需的固定 TLS 版本和证书绑定。这里用 Tokio + rustls 显式握手，由 Hyper 独占单连接，tonic 处理双向 gRPC 消息和状态，避免连接池复用或隐式重连。

在仓库根目录运行单测和真实连接验收，两者分开统计。

```sh
cargo +1.101.0 test --manifest-path crates/cloud/Cargo.toml --locked -p ahadb-streams --lib
cargo +1.101.0 test --manifest-path experiments/streams-network/Cargo.toml --locked --test network -- --show-output
```

[单测](src/tests.rs)使用内存双工流和临时证书，覆盖信封、身份、握手超时、队列边界、轮转、异常 RPC 和关闭路径。严格单元覆盖按云工作区[策略](../coverage-policy.json)独立计算。真实 socket 的范围和限制见[网络验收](../../../experiments/streams-network/README.md)。
