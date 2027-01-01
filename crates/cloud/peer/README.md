# ahadb-peer

[节点协议](../../../docs/ahadb-v1/quorum.md) · [底层双向流](../streams/README.md) · [公开 API](src/lib.rs) · [真实三副本验收](../../../experiments/peer-network/README.md)

`Network` 给一个固定投票节点管理两位已登记对端。它在 Tokio 上维护 TCP、TLS 1.3 双向认证和 gRPC 长连接，把[事务节点](../transaction/src/driver.rs)生成的 `Envelope` 送到指定对端，把经核对的来源和原消息交给同步事件循环。**本地入队、连接建立和收到报文都不能证明提交。** 只有正式驱动能推进持久日志、应用业务决定或发出读屏障。

## 初始化与接入

1. 可信安装方提供本地 `Identity`、1 到 8 项唯一的 `Binding { group, seed }` 及两个 `Remote`。节点号固定为 1、2、3。每一项绑定完整组号、组世代和物理基线对应的安装摘要。对端叶证书分别固定，不能复用为另一位对端或本机凭证。每个证书的签发、私钥隔离、节点身份登记和撤销都由外部管理。
2. 每一对使用独立配置。较小节点用 `Endpoint::Dial(SocketAddr)`，较大节点为这位对端传入专用 `Endpoint::Listen(tokio::net::TcpListener)`。不同的对端不能共用这个监听器。双方约定同一个非零 32 位 `epoch`。每对节点分开维护控制和复制两条物理连接，每条都双向多路复用全部绑定。
3. 在启用网络和计时器的 Tokio 运行时内调用 `Network::start(identity, &bindings, peers)`。它先检查两份配置，再派发连接任务。成功只表示任务启动。允许将句柄交给标准线程，运行时必须继续推进。销毁句柄将请求终止连接任务。更换配置、节点进程或世代记录时，必须隔离旧实例及其事件，更新两端可信 epoch。进程内计数器不提供跨重启隔离。
4. 只把本地 `Output::packets` 交给 `try_send(&envelope)`。返回值仅描述入队。传输过载、失联或旧代时允许丢包，由正常 Raft 时钟和消息推进后续复制。配置或报文错误须上报，不能改身份重试。驱动不依赖连接任务替它推进 Tick。
5. 单一消费者调用 `try_recv()`，依据完整组世代路由，再调用 `Node::receive(from, envelope)`。不能使用消息体的 `from` 替代已认证来源。不要持有报文跨越进程重建或配置更换。无可用报文时，用 `notifier()` 返回的 [Notify](https://github.com/tokio-rs/tokio/blob/72d242f2e21b021a3a2abeac0d60b11acc009e1d/tokio/src/sync/notify.rs#L29-L48) 同时等待网络、本地命令和时钟。唤醒会合并，等待前要读到 `None`。若本轮配额用尽，处理其他工作后应主动继续读。

## 协议与失效边界

[编码](src/wire.rs)使用 8 字节 `AHADBP01`、32 字节安装摘要和 raft-proto 原生 Protobuf 消息。部署、对端、组和组世代取自已认证的流。解析前先检查完整长度与安装摘要，解析后按[共识校验](../consensus/src/policy.rs)再次检查来源、目标、消息类型、条目范围和上限。错误帧会关闭本条连接。这里只接受可信成员产生的合法协议消息，不提供拜占庭容错。

| 物理连接 | 允许消息 | 单帧有效载荷 | 每组收件箱 |
| --- | --- | --- | --- |
| Control | 心跳、投票、预投票及对应回复，包括心跳带的读请求上下文 | 16 KiB，含 40 B 头 | 16 帧且至多 64 KiB |
| Replication | Append 与 AppendResponse | Raft 消息至多 768 KiB，另加 40 B 头 | 4 帧且至多 2 MiB |

当前驱动不支持快照、动态成员和独立追赶块，`CatchUp` 连接不会启用。落后节点通过普通日志复制追平。应用不能假设控制与复制通道间有固定到达顺序。

- [收件箱](src/channel.rs)先在对端和通道间轮转，再在组间轮转。组内按到达次序出队。满时丢弃该组的新帧并累计 `dropped`，保持其余组和控制通道可调度。发送使用底层流独立的每组字节与帧数额度。组数满配时，单节点新增收件箱的载荷额度为 2 × 8 × (64 KiB + 2 MiB) = 33 MiB。该值不含解码后对象、底层发送队列、在途帧、TLS、内核缓冲和调用者自留数据。
- [连接任务](src/io.rs)开启 TCP_NODELAY。每个监听器同时最多处理 6 个任务，包含两条已接入连接和至多 4 个握手名额。连接等待 3 秒，底层握手 5 秒，收帧空闲超过 60 秒则释放并重拨。失败重拨从 25 毫秒起指数退避，封顶 1 秒。对于已接入会话，下次重拨恢复为 25 毫秒。相同对端的控制与复制任务彼此独立。
- 连接代号高 32 位为约定的安装 epoch，低 32 位为各通道递增的拨号次数。零值、错误 epoch、倒退或重复代号均不得接入，耗尽后停止。编码和入队之间、解码和交付之间再次核对当前代号。连接关闭时丢弃其未交付收件箱，绝不把旧队列重放到新连接。
- `reset(peer)` 用于回收现有会话，允许重新拨号，不能撤销已交付的报文或替代负责人隔离。`generation` 只报告本地会话，`dropped` 只统计收件箱拒收与被清退的队列，不能推断网络全程丢包量或任何 Raft 水位。

## 依赖与验证

[依赖清单](Cargo.toml)和[工作区锁](../Cargo.lock)固定版本。2027-01-01 UTC 从官方索引核对 [Tokio 1.55.1](https://index.crates.io/to/ki/tokio)、[tokio-stream 0.1.19](https://index.crates.io/to/ki/tokio-stream) 与 [futures-util 0.3.34](https://index.crates.io/fu/tu/futures-util)。[监听流](https://docs.rs/tokio-stream/0.1.19/tokio_stream/wrappers/struct.TcpListenerStream.html)配合[有界并发](https://github.com/rust-lang/futures-rs/blob/705e6b5c0f06535b1aac1cb1989a172b3d45be8c/futures-util/src/stream/stream/mod.rs#L1100-L1160)管理握手。消息沿用 [raft-rs 固定修订](https://github.com/tikv/raft-rs/blob/975ce718a4116b43a9491d90292bb4183f1c65d4/proto/proto/eraftpb.proto) 和 Protobuf 2.28.0。

从仓库根目录执行 `cargo +1.101.0 test --locked --manifest-path crates/cloud/Cargo.toml -p ahadb-peer --lib`。单测用内存双工流处理 mTLS 与 gRPC，裸 TCP 用于套接字选项和失败连接。真实三副本测试、完整工作区单元覆盖和跨可用区故障验收分开记录。
