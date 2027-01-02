# ahadb-peer

[节点协议](../../../docs/ahadb-v1/quorum.md) · [底层双向流](../streams/README.md) · [公开 API](src/lib.rs) · [真实三副本验收](../../../experiments/peer-network/README.md)

`Network` 给一个固定投票节点管理两位已登记对端。它在 Tokio 上维护 TCP、TLS 1.3 双向认证和 gRPC 长连接，把[事务节点](../transaction/src/driver.rs)生成的 `Envelope` 送到指定对端，把经核对的来源和原消息交给同步事件循环。**本地入队、连接建立和收到报文都不能证明提交。** 只有正式驱动能推进持久日志、应用业务决定或发出读屏障。

接入[日志轮换](../rotation/README.md)时使用 v2。`supports_rotation` 核对安装绑定。`try_recv_proof` 仅适合专门接收证明的宿主，每次至多消费一条追赶事件，其他传送类型会被丢弃。需要同时安装镜像的驱动应从 `try_recv_transfer` 统一分派，不能让两个消费者竞争同一队列。

## 兼容模式 v1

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
| CatchUp（v2 或 v3） | 成员证明、快照清单、单片请求、快照块及安装收据 | 256 KiB | 4 帧且至多 1,048,988 B |

v1 不启用追赶流。应用不能假设控制、复制和追赶通道间有固定到达顺序。

- [收件箱](src/channel.rs)先在对端和通道间轮转，再在组间轮转。组内按到达次序出队。满时丢弃该组的新帧并累计 `dropped`，保持其余组和控制通道可调度。发送使用底层流独立的每组字节与帧数额度。组数满配时，v1 单节点收件箱的载荷额度为 2 × 8 × (64 KiB + 2 MiB) = 33 MiB。v2 和 v3 的追赶流各另加至多 16 × 1,048,988 B。该值不含解码后对象、底层发送队列、在途帧、TLS、内核缓冲和调用者自留数据。
- [连接任务](src/io.rs)开启 TCP_NODELAY。每个监听器同时至多处理 v1 的 6 个任务或 v2 和 v3 的 7 个任务，底层并发握手名额均为 4。连接等待 3 秒，底层握手 5 秒，收帧空闲超过 60 秒则释放并重拨。失败重拨从 25 毫秒起指数退避，封顶 1 秒。对于已接入会话，下次重拨恢复为 25 毫秒。相同对端的控制与复制任务彼此独立。
- 连接代号高 32 位在 v1 为约定的安装 epoch，在 v2 和 v3 为拨号方的启动代，低 32 位为各通道递增的拨号次数。零值、错误 epoch、倒退或重复代号均不得接入，耗尽后停止。编码和入队之间、解码和交付之间再次核对当前代号。连接关闭时丢弃其未交付收件箱，绝不把旧队列重放到新连接。
- `reset(peer)` 用于回收现有会话，允许重新拨号，不能撤销已交付的报文或替代负责人隔离。`generation` 只报告本地会话，`dropped` 只统计收件箱拒收与被清退的队列，不能推断网络全程丢包量或任何 Raft 水位。

## 允许单节点重启的 v2

每个成员以 `Network::start_rolling(identity, bindings, peers, Roster { members, launch })` 接入。三个固定成员的完整身份按节点编号排列，包含离线成员原卷世代。每对节点增加独立的 CatchUp 双向连接。底层 [OPEN 版本](../streams/src/wire.rs) 必须全部为 2，混用会拒绝连接。部署变更需协调停写、排空、重新分配启动代并切换所有成员。当前没有在线协议协商或动态换员。

- `launch` 是本机由外部持久分配的非零 32 位启动代，每次重建网络时严格增加。重新启动 Raft 同样须提供新的 boot。`Remote.epoch` 在 v2 表示安装方提供的对端启动代下限。禁止把新启动代从可能已回滚的数据卷或普通消息推断出来。单台重启时，另两台保持原进程和彼此会话。
- 每条物理连接完成 mTLS 与精确 OPEN 后，在按组身份排序的首组发送独立[启动帧](src/startup.rs)。内容为 4 字节大端启动代、8 字节 `AHADBPH2`、按节点号排列的三个 16 字节卷世代，以及按组顺序排列的安装摘要，每项 32 字节。双方须在追加的 3 秒握手期限内匹配身份、整份安装清单和拨号启动代。
- 同一对端的三条通道共享启动代。较新启动代通过认证后，在同一把锁下撤销全部旧通道和收件箱，再安装新通道。解码与入队之间再次检查当前会话。较旧启动代不能被接纳。相同启动代的重拨仍需更大的单通道拨号次数。计数器耗尽即停止。
- `remote_launch` 返回已接受的上界或初始下限。全节点重启前需要独立保留不可回退的授权边界，外部仍须排除旧进程、保护私钥并拒绝已撤销的证书。自动换代只在固定安装、凭证未变和上述约束下成立。进程本地缓存不提供灾难恢复证明。

## v2 两票证明与快照流

[编解码](src/codec.rs)只从已认证的会话和所在组派生身份及组代。数值按大端编码。每个消息包含一个类型字节，清单字段共 116 B，依次为 boot、请求序号、主任期、切点索引、切点任期、两项 SHA-256 和总长度。boot 为 16 B，长度为 4 B，摘要各 32 B，其余整数各 8 B。

| 类型 | 内容 | 方向 |
| --- | --- | --- |
| 1 | 本机切点证明，索引、任期、日志摘要和镜像摘要 | 签发者直接发给目标 |
| 2 | 清单 | 主机发给落后成员 |
| 3 | 清单、4 B 偏移 | 接收者请求一片 |
| 4 | 清单、4 B 偏移、32 B 校验和、最多 128 KiB 数据 | 主机回复该片 |
| 5 | 清单、本机精确进度 | 安装者回复主机 |

1. 只把本机 `Node::prove` 的结果交给 `try_send_proof(to, proof)`。在各自节点用独立安装名册及至少两名成员直接发来的同切点证明构造 `Certificate`，本机可使用自己的证明。不得代替另一位成员转签。
2. 同步事件循环从 `try_recv` 和 `try_recv_transfer` 分别轮转取件，两者使用同一 `notifier`。追赶流的 `Arrival.session` 绑定本机、认证来源、两侧启动代和物理会话。处理前检查 `transfer_active`，只使用 `session.source()` 作为实际来源。
3. 主机按 `Node::snapshot_requests` 取一项在途请求，用 `open_snapshot` 生成发送句柄。`try_send_snapshot(&sender)` 仅发送清单并返回会话。发送者须保存原请求、会话和句柄，拒绝不同会话或票据的拉取及回执。客户端请求和普通 Raft 消息都不能启动安装。
4. 接收方依照[离线安装约束](../consensus/README.md)独立核验并持久保管旧进度、前后证明和计划。停止原节点并独占卷后用 `try_pull(session, ticket, offset)` 请求下一片。每次只放行一片，发送方以 `try_send_fragment(session, &sender, ticket, offset)` 回复。每片交给 `Installer::push` 后方可申请下一片。零长度时直接尝试整体核验。单镜像最多 8 MiB，部署端还需限制同时保留的发送句柄和未完成的安装数。
5. 完整重建并确认持久化后才可 `try_send_receipt(session, receipt)`。主机以 `Node::snapshot_accepted` 交还给共识驱动。若连接、队列或超时导致失败，丢弃该次未交付内容，处理 `snapshot_failed` 或等待驱动超时后用新请求重试。已发布但收据丢失时，先按原计划对账并以 `confirm_snapshot` 核实，不能重新覆盖已更新的卷。

完整调用示例见[真实三进程测试](../../../experiments/transfer-network/tests/support/worker.rs)。手动调度、故障与适用范围见[验收说明](../../../experiments/transfer-network/README.md)。该网络层不负责决定切点、持久保管外部计划、自动轮换、收回过期存储或判定客户端结果。

## v3 固定签名成员

`Network::start_attested(identity, bindings, peers, roster, approved)` 在每条物理连接上检查同一份[配置批准值](../rotation/attestation.md)。底层 OPEN 沿用版本 2。启动帧使用 `AHADBPH3`，紧跟 32 字节 `approved`，其余字段和排布与 v2 相同。启动代、流控、收件箱、连接复位及旧代检查继续生效。混用模式或批准值不同会拒绝握手。移除签名无法得到 v2 会话。

| 类型 | 长度 | 内容 |
| --- | ---: | --- |
| 6 | 145 B | 类型字节、本机切点证明的 80 B 字段、本人 Ed25519 签名 64 B |
| 7 | 309 B | 类型字节、116 B 传送清单、依节点编号 1 至 3 排列的三个 64 B 签名槽，缺席槽全零 |

类型 6、7 替换 1、2，类型 3–5 仍走同一追赶会话。编码和解码均拒绝跨模式的证明与清单。对外使用 `try_send_endorsed`、`try_send_certified`、`try_recv_delivery`。旧 `try_recv_transfer` 在 v3 直接返回空且不消费帧。每条消息仍只认证直接发送方。转交的历史签名必须由[存储线程](../host/README.md)按批准清单和对应组复验。传送清单中的本次 boot、任期和请求序号由当次会话及共识驱动检查，旧签名不能授权新任期。

## 依赖与验证

[依赖清单](Cargo.toml)和[工作区锁](../Cargo.lock)固定版本。2027-01-01 UTC 从官方索引核对 [Tokio 1.55.1](https://index.crates.io/to/ki/tokio)、[tokio-stream 0.1.19](https://index.crates.io/to/ki/tokio-stream) 与 [futures-util 0.3.34](https://index.crates.io/fu/tu/futures-util)。[监听流](https://docs.rs/tokio-stream/0.1.19/tokio_stream/wrappers/struct.TcpListenerStream.html)配合[有界并发](https://github.com/rust-lang/futures-rs/blob/705e6b5c0f06535b1aac1cb1989a172b3d45be8c/futures-util/src/stream/stream/mod.rs#L1100-L1160)管理握手。消息沿用 [raft-rs 固定修订](https://github.com/tikv/raft-rs/blob/975ce718a4116b43a9491d90292bb4183f1c65d4/proto/proto/eraftpb.proto) 和 Protobuf 2.28.0。

从仓库根目录执行 `cargo +1.101.0 test --locked --manifest-path crates/cloud/Cargo.toml -p ahadb-peer --lib`。单测用内存双工流处理 mTLS 与 gRPC，裸 TCP 用于套接字选项和失败连接。真实三副本测试、完整工作区单元覆盖和跨可用区故障验收分开记录。
