# 多路复用、网络与磁盘 I/O

2027-01-01 UTC · [组件选择](components.md) · [事务协议](service.md) · [多数派与恢复](quorum.md) · [性能口径](performance.md)

**首版选择。** 网关用 Rust、Tokio、Hyper 和 Axum，客户端优先协商 HTTP/2，保留 HTTP/1.1。内部用 tonic 的 gRPC 双向流，选举与心跳、日志复制、快照各有独立的物理连接和预算。日志节点以 TiKV Raft Engine 的非空同步批为首选验证对象。SQL、日志落盘、归档分开调度。一次 ACK 必须能在接管后按原请求查证。

[现有服务](../../crates/ahadb-service/src/transport.rs)通过有界 HTTP/1 连接处理协议 A，[当前清单](../../crates/ahadb-service/Cargo.toml)没有打开 HTTP/2 服务特性。下文描述产品路线 A 上的**提交协议 B**。[外部网关](../../crates/cloud/gateway/README.md)和[内部通道](../../crates/cloud/streams/README.md)已分别用真实本机 TCP、TLS 与限流故障验证。完整事务链、多主机与两云验收均为 **NOT_RUN**。不改变对象协议 A 的 HEAD 或 ACK 规则。

## 1. 版本与集成顺序

表中左列版本取自本次设计起点的 [Cargo.lock](https://github.com/ckanner/ahadb/blob/10d765015d3f7d49b2e1a1a0c300c049d792c8f7/Cargo.lock)。右列是查询 [crates.io 官方索引](https://doc.rust-lang.org/cargo/reference/registry-index.html) 时未撤回的最高正式版。预览、实验选项与历史基线分开。锁定前须重新解析特性和目标平台，不能把取样号直接当成构建结论。

| 边界 | 现有锁 | 首轮候选及官方依据 |
|---|---|---|
| 异步运行时、字节缓冲 | 1.50.0、1.12.1 | [tokio 1.55.1](https://index.crates.io/to/ki/tokio)、[bytes 1.12.2](https://index.crates.io/by/te/bytes) |
| 路由、服务中间件 | 0.8.8、0.5.3 | [axum 0.8.9](https://index.crates.io/ax/um/axum)、[tower 0.5.3](https://index.crates.io/to/we/tower) |
| HTTP 连接与流 | 1.12.0、0.1.21、0.4.20 | [hyper 1.13.1](https://index.crates.io/hy/pe/hyper)、[hyper-util 0.1.23](https://index.crates.io/hy/pe/hyper-util)、[h2 0.4.21](https://index.crates.io/2/h2)。h2 由上层引入 |
| 内部 RPC | 当前工作区无。旧原型为 tonic 0.14.6 和 prost 0.14.3 | [tonic](https://index.crates.io/to/ni/tonic)、[tonic-prost](https://index.crates.io/to/ni/tonic-prost)、[tonic-prost-build](https://index.crates.io/to/ni/tonic-prost-build) 均为 0.14.11，[prost 0.14.6](https://index.crates.io/pr/os/prost) |
| TLS | 0.23.46、0.26.4 | [rustls 0.23.49](https://index.crates.io/ru/st/rustls)、[tokio-rustls 0.26.6](https://index.crates.io/to/ki/tokio-rustls)。rustls 0.24.0-dev.4 是预览 |
| 归档 HTTP、对象适配 | 0.13.2、0.14.2 | [reqwest 0.13.6](https://index.crates.io/re/qw/reqwest)、[object_store 0.14.3](https://index.crates.io/ob/je/object_store) |
| 独立实验 | 未接入 | [quinn 0.11.12](https://index.crates.io/qu/in/quinn)、[h3 0.0.9](https://index.crates.io/2/h3)、[tokio-uring 0.5.0](https://index.crates.io/to/ki/tokio-uring)。取到正式版本不代表 API 已稳定或具备生产资格 |

本轮还按索引的 `cksum` 校验了 tokio、tonic、hyper、rustls、reqwest、object_store 六个候选的发布包，在内存中检查了对应清单或源码。后续 PR 固定目标、编译器、特性、锁文件、生成器、二进制和测试向量。Rust 发布包在 `https://static.crates.io/crates/{name}/{name}-{version}.crate`，例如 [tonic 0.14.11 源码包](https://static.crates.io/crates/tonic/tonic-0.14.11.crate)。

1. **先解依赖。** tonic 0.14.11 的传输特性要求 hyper `^1.13.1`，现有服务精确固定 `=1.12.0`。[Cargo 解析规则](https://doc.rust-lang.org/cargo/reference/resolver.html)下，同一工作区须协调这些约束。reqwest 0.13.6 也依赖 hyper-util `^0.1.23`。object_store 0.14.3 要求 Rust 1.95，超出[历史 1.90.0 工具链](../../rust-toolchain.toml)。先用隔离锁文件评估新版，再一起更新受影响的依赖、CI、覆盖工具和开发镜像。验证迁移前继续保留原版的可复现构建。
2. **控制特性。** 只引入直接使用的 API。网关显式开 HTTP/1、HTTP/2、Tokio。内部关闭 tonic 默认特性。由 rustls 明确选择 AWS-LC 和 TLS 1.3，逐端验证证书。外部网关的配置由调用方提供。保留[原对象适配](../../crates/ahadb-object-store/Cargo.toml)的独立依赖树。逐目标运行 `cargo tree --locked -e features` 和 `cargo tree --locked -d`，检查 TLS provider、协议版本及底层连接池，不能只看最外层 crate。内部 mTLS 只开放已验的 TLS 1.3 配置，禁止 0-RTT 业务写。参见 [RFC 8446 §8](https://www.rfc-editor.org/rfc/rfc8446.html#section-8)。
3. **分开编解码。** tonic-prost 负责外层 RPC，Raft 负载保留版本化 `bytes`，交给唯一共识 codec 解码。[raft-proto 的 prost-codec](https://github.com/tikv/raft-rs/blob/975ce718a4116b43a9491d90292bb4183f1c65d4/proto/Cargo.toml#L15-L28)使用 0.11 系列，无法直接当作 prost 0.14 消息。先验证原生 protobuf-codec、线格式向量及版本拒绝。业务指纹不依赖 Protobuf 字段序列化顺序。

## 2. 接入与跨语言行为

### 2.1 公开接口

HTTPS 经 ALPN 协商 `h2` 或 `http/1.1`。网关入口使用 Hyper 管理连接、Axum 管理路由，Tower 的并发与截止时间中间件仅占总预算的一部分。认证前限制 TCP/TLS 握手、连接数、头部解码字节、并发流、空闲与读头时间。连接复用时每个流重新验证身份与权限，禁止用同一连接的上一个租户作为默认值。代理终止 TLS 时对每一跳分别记录实际协议与重试策略。

| 调用 | 协议与资源约束 |
|---|---|
| 事务、认领、查证、取消 | 一个操作一个独立请求。外层用带类型 JSON，整笔 SQL 数组在一个事务内提交。保留逐笔指纹、期限、原结果。禁止入口把多次 HTTP 写当作一个数据库事务 |
| 查询、向量 | 有界分页，一次强读验证授权、切点和快照。下一页校验令牌的主体、过滤、策略和保留期。限时释放固定快照，禁止慢读者无限钉住历史 |
| watch | 候选为 Fetch 可读的 UTF-8 NDJSON 响应流，逐行限制上限。读取按字节增量解码，处理任意分块、半个多字节字符、断行和截断。整条事件验证并由消费方持久处理后才推进游标。代理禁止缓冲整段流，超时后以已保存游标恢复 |
| 管理作业 | 快照、分支、恢复走单独并发预算。提交返回作业身份，完成状态按原 ID 查询，不把断连当撤销 |

请求保留[服务合同](service.md)的 i64、浮点位模式、精确 UTF-8 和 BLOB 编码。不同传输均用同一套规范字节向量，包括重复键、负零、越界、空结果、相同列名和未排序行。限制头部、压缩前后正文与输出。起步禁用事务和 Raft 消息压缩，避免把解压占用遗漏在额度之外。

### T30 已实现范围

[网关实测](../../experiments/gateway-network/README.md)覆盖 HTTP/2 多流与重置、HTTP/1.1 逐请求身份、限额与排空。单连接最多 32 条活跃流。受理的工作与等待结果的客户端分离。派发后断连仍保留配额，无法证明结果时返回 UNKNOWN。TLS 入口只接受明确协商的协议。SQL 和授权由调用方提供。

[内部连接实测](../../experiments/streams-network/README.md)使用三条物理连接。按对端、组、通道和方向分别限额。控制、复制、追赶的帧上限分别为 16 KiB、2 MiB 减去外层预算、256 KiB。该层只传输经校验的信封。对端认证不能代替 Raft 当前任期、成员与数据代际检查。快照拼接、业务权限和落盘证明另验。

### 2.2 SDK 选择

[现有实现与互通验收](../../clients/README.md)的两个运行时均只使用标准库。[CI](../../.github/workflows/clients.yml)固定四套解释器组合和 Python 单测工具的 Linux 发行包哈希。版本与平台取自 [CPython 的 Actions 发行清单](https://github.com/actions/python-versions/blob/main/versions-manifest.json)、[Node 发行清单](https://github.com/actions/node-versions/blob/main/versions-manifest.json)与 [coverage.py 官方文件](https://pypi.org/project/coverage/7.18.1/#files)。工作流固定 [setup-python 7.1.0](https://github.com/actions/setup-python/releases/tag/v7.1.0) 和 [setup-node 7.2.0](https://github.com/actions/setup-node/releases/tag/v7.2.0) 到完整提交。

- **Node / Mesh** 首验 [Node 26.15.1 LTS](https://nodejs.org/dist/index.json)，回归 24.24.0 和 22.24.0，另保留[现有 SDK](../../sdk/node/package.json)的 22.16.0 最低版本合同。生产路线不选 [27 Alpha](https://nodejs.org/en/about/previous-releases)。首选内置 [node:http2](https://nodejs.org/api/http2.html)，显式管理会话、远端并发上限、背压、GOAWAY 和重连。在业务请求发送前完成协议选择。HTTP/1.1 用有界 keep-alive 池，禁止写发出后再因协商失败重发。
- **Python** 验证 [CPython 3.15.3](https://www.python.org/downloads/) 与 Mesh 实际运行版本。首选 [httpx 0.29.0](https://pypi.org/project/httpx/0.29.0/) 的 `httpx[http2]`、[httpcore 1.0.9](https://pypi.org/project/httpcore/1.0.9/) 和 [h2 4.4.1](https://pypi.org/project/h2/4.4.1/)。[显式启用 HTTP/2](https://www.python-httpx.org/http2/)并核对实际响应版本。进程内复用有界 Client / AsyncClient，分别设置池等待、连接、写、读及总 deadline。写请求用一次性、可计数的发送路径。即使关闭连接重试，[httpcore 的 HTTP/2 处理](https://github.com/encode/httpcore/blob/1.0.9/httpcore/_async/http2.py#L349-L355)仍可能把特定 GOAWAY 转成 [连接池重新分配](https://github.com/encode/httpcore/blob/1.0.9/httpcore/_async/connection_pool.py#L238-L247)。需用观察器核验请求发出次数，不能只测 SDK 调用次数。若无法阻止自动重发，写端改用受控的单尝试 transport。
- **浏览器** 用 [Fetch 流](https://developer.mozilla.org/en-US/docs/Web/API/Response/body)，浏览器决定底层连接。首批通过受信任的应用后端保存身份和查证结果，禁止把长期数据库密钥发给前端。直接浏览器写须另证实可恢复的尝试存储、权限和重放边界。无法证明时只开放读和订阅。

### 2.3 断线与期限

首次发送前持久保存不可变请求和身份。代理、SDK 与服务网格均禁用业务写的透明重试、并行竞速和重定向。HTTP/2 的 stream ID、gRPC 的 status、TCP 的 ACK 及 TLS 会话均不具备业务查证能力。[GOAWAY](https://www.rfc-editor.org/rfc/rfc9113.html#section-6.8)后停止新开流，排空或中止旧流。只要可能已经发出，丢尾部、RST_STREAM、超时、角色变化都先返回 `UNKNOWN` 并按原身份查证。只能通过有序 `cancel` 关闭未决尝试，不能靠丢弃 Future 回滚事务。

单次操作从入口开始扣除排队、连接、TLS、网络、执行和回包时间。每一跳传递剩余期限，本地以单调时钟计时并收紧上限。[Endpoint::timeout](https://docs.rs/tonic/latest/tonic/transport/struct.Endpoint.html#method.timeout)没有把期限自动传给对端，单次 RPC 另用 `Request::set_timeout`。长连接为每条命令传有界剩余预算，不能让单条命令超时终止整个共享流。超时后工作仍在继续时，内存、盘和队列预留随工作保留至实际终结。只读重试使用新权限与新 ReadIndex 屏障，在原期限内限次退避。

## 3. 内部 RPC 与共享流

[Raft 适配器](../../crates/cloud/peer/README.md)在每对已认证的固定成员之间管理控制和复制两条双向流。三节点共六条物理连接，多个组按组代和安装摘要复用。快照的第三条通道由底层提供，尚未接入实际快照安装。每次替换连接须使用受信的更高代。发送队列或接收队列超限可丢弃帧，由 Raft 的时钟和后续协议消息补齐，禁止在业务层重发原事务。发送端返回成功只代表进入本地队列。

[三副本验收](../../experiments/peer-network/README.md)在同一进程通过独立 TCP 通道运行两个事务组。每次都要看到重连、两个选主结果、隔离、分票、接管和连续新读。分票期间两个候选人都不能交付强读。重建连接时先清退旧代未交付消息，拒绝凭消息体声明来源。

[HTTP/2](https://www.rfc-editor.org/rfc/rfc9113.html#section-5.2)提供流级和连接级流控，仍共享底层 TCP。T30 每个通道先建立独立 TCP 和 mTLS 握手，再由 Hyper 独占连接，使用 tonic 编解码双向 gRPC 消息，在测试中按两端 socket 和连接代核实物理隔离。[tonic::Channel 的 clone](https://docs.rs/tonic/latest/tonic/transport/struct.Channel.html)复用同一个后台连接和缓冲。要核对代理到后端一跳，防止代理重新合并。按节点对共享连接，多个 Raft 组按组代路由。仅在有活跃需求时建立，禁止按逻辑数据库或租户建立常驻连接。

| 路径 | 物理隔离和流型 | 接收与完成条件 |
|---|---|---|
| 网关到计算、计算到日志 | 事务使用有界 unary RPC，查证、取消、ReadIndex 有预留连接和容量。仅显式目标节点可接收有主路由的调用 | 验证身份、scope、调用代和完整命令。提案发送成功后仍需匹配实际决定，按 [ACK 顺序](quorum.md) 等持久多数派、状态机批准与 SQL 视图收养 |
| 节点控制 | 每个活跃对端独立控制连接，长期双向流，心跳、投票、ReadIndex 上下文有保留份额 | 只转发已由驱动放行的消息。先核实集群、角色、组代、发送方与接收方，再按组串行投递。拒绝网络伪装的本地事件 |
| 增量复制 | 另建长期双向流。按目的节点、组和字节有界轮转，限制单个大组连续发送的批数 | 保存单流发送顺序，跨流允许乱序与丢失。Raft 驱动根据实际响应更新进度，发送队列不直接修改 match index |
| 快照与追赶 | 独立限流连接，按块传输，确认传输 ID、块号、长度、校验及最终清单 | 收端先验证并持久化完整快照，按驱动协议交付。发送方根据实际结果报告快照状态，传输成功不能替代接收方的应用进度 |
| S3 / TOS 后台归档 | 独立客户端、连接、线程、磁盘与重试份额。按对象服务和区域分别预算 | 保留[对象客户端禁止隐式重试和跳转](../../crates/ahadb-object-store/src/listing_guard.rs)的边界。仅后台作业按不可变身份、条件创建和回读证明恢复。前台不等桶 |

每条 Raft 信封携带 `wire_version, cluster_id, group_id, group_incarnation, from, to, lane, connection_generation, sequence, payload`。发送者必须与 mTLS 身份及允许的组成员对应。限定类型、长度、版本及目标，本地选举、不可达和快照状态等本地事件不走网络。连接序号只供传输诊断。跨流次序由 Raft 规则和状态机判定，不能按全连接最大序号丢弃其他组的合法消息。断连后清理旧队列、释放额度并通过 [report_unreachable / report_snapshot](https://github.com/tikv/raft-rs/blob/975ce718a4116b43a9491d90292bb4183f1c65d4/src/raw_node.rs#L734-L755) 反馈给所属驱动。重连由驱动根据当前进度重新发送协议消息，不重放业务 SQL。

[gRPC 双向流](https://grpc.io/docs/guides/flow-control/)的收发任务独立推进。不能让发送者持有组锁、读票据或入站 credit 等待远端读，也不能把全部接收任务堵在回复队列上。接收端先保留有界解码空间，再逐条读取。饱和时停止拉取对应数据流或显式报告失败，选举与控制连接仍能推进。双向流建立后不能依靠负载均衡器移动流，路由或成员变化由校验后的目标切换、排空和新连接完成。

## 4. 预算与多租户公平

首轮只把下表当作可复算的起测参数，不对用户发布为配额。所有限制同时成立。测试跨越每一条边界的前一字节、边界和后一字节。

| 层 | 起测参数与上限关系 |
|---|---|
| 入口 | 每连接 32 个并发请求流，解码后头部 16 KiB，正文 64 KiB，事务原结果 16 KiB。并发流不能越过节点、租户、库和输出的独立预算 |
| HTTP/2 | 入口流接收窗口 64 KiB，连接窗口 1 MiB。复制流 2 MiB，连接窗口 4 MiB，双端显式配置。关闭自适应窗口作固定对照。窗口控制在途 DATA，另计头、TLS、内核队列与解码内存 |
| 复制 | 业务命令至多 1 MiB。起步 [max_size_per_msg](https://github.com/tikv/raft-rs/blob/975ce718a4116b43a9491d90292bb4183f1c65d4/src/config.rs#L48-L59) 设为 1,152 KiB，`max_inflight_msgs` 为 4。普通复制信封编码后至多 2 MiB，双端显式限制收发消息。必须用最大合法条目和控制元数据试出上界，不能靠软阈值截断或永久阻塞一条可提交命令 |
| 快照 | 起测块 256 KiB，每个快照最多 4 块在途，另计头和清单。按节点总流数、临时文件与保留历史共同限流 |
| 断连 | 传输通道 `buffer_size`、单流消息、连接内并发流、阻塞任务、发送队列、排空期限和重连尝试均有界。空闲连接必须归还预算 |

**核算示例。** 32 个请求各可有 64 KiB 正文，单连接已接收的完整正文就可能占 2 MiB。即使连接接收窗口为 1 MiB，应用读取并释放窗口后，已解码的前一批仍可驻留。在 128 条这样的连接上，仅这项理论峰值就有 256 MiB。入口在收取正文前先预留，按实际释放回收，慢回包也按字节计费。配置校验按节点总内存反算上限，绝不能把 `streams × window` 当成本进程 RSS 保证。

- 准入按固定顺序检查进程、节点池、租户、库、卷和对端。非阻塞尝试，一项失败即退还本次临时预留，或在**已有预算**的公平队列等待。先收包再无界创建等待任务会使上限失效。认证前另有小池，避免匿名流占满已授权额度。
- 按租户加权赤字轮转（DRR），租户内按库和类别轮转。每轮增加有上限的额度，最大余额至少允许一个最大合法包。以预计字节、CPU、持久写成本计费，完成后校正。长时间休眠不能无限囤积额度。把单次最大请求和长流切片都做成可调度单位。一个租户开多库、换连接或重试仍共享上限。
- 单独为控制、复制、接管、查证、取消、热库保证份额和归档保留容量，过载先停额外用量。对端流控只表达接收能力，不签发提交预算。[Tokio Semaphore](https://docs.rs/tokio/latest/tokio/sync/struct.Semaphore.html)的大额排头请求可挡住后续小额请求，不能用一个全局 `acquire_many` 代替调度器。
- [Hyper HTTP/2 Builder](https://docs.rs/hyper/latest/hyper/server/conn/http2/struct.Builder.html) 与 [tonic Server](https://docs.rs/tonic/latest/tonic/transport/server/struct.Server.html)显式设定窗口、请求头大小、reset stream 及并发流上限。开自适应窗口后静态窗口不能继续作为硬上限。所有协议错误与拒绝须在覆盖率中可见。

## 5. 磁盘与执行隔离

Tokio 多线程运行时驱动 socket、计时与轻量路由。SQL 并发执行用有界专用 worker，计算密集的向量与压缩独立限额。每个 Raft 组只有一个驱动推进 RawNode，等待当前 Ready 持久化时只能排队，不阻塞其他组。跨组日志批由每卷有界写入队列汇合，最先触发字节、数量、最早 deadline 或等待上界就提交。起步比较不额外等待与最多等待 100 / 250 微秒。跨组共享一次落盘不赋予跨组原子事务。

常规文件操作用专用阻塞线程，先测预分配、合批与同步屏障。[Tokio 文件 API](https://docs.rs/tokio/latest/tokio/fs/)通常借用阻塞池，已经开始的 [spawn_blocking](https://docs.rs/tokio/latest/tokio/task/fn.spawn_blocking.html) 无法靠 abort 停止。请求超时后继续跟踪实际持有量。安装快照时验证临时文件、持久化文件、同文件系统切换、同步涉及的父目录，再持久化安装指针并验证恢复。[fsync(2)](https://man7.org/linux/man-pages/man2/fsync.2.html)说明文件同步本身不能保证目录项持久。

### Raft Engine 的两个 0.4.2 行为不同

| 源码 | 已核对的差异 | 验收约束 |
|---|---|---|
| TiKV 锁定样本 `55bccdea` | [Engine::sync](https://github.com/tikv/raft-engine/blob/55bccdea42718ab2b4f90cdd9068da53b6bf4c39/src/engine.rs#L234-L238)传入[空批](https://github.com/tikv/raft-engine/blob/55bccdea42718ab2b4f90cdd9068da53b6bf4c39/src/log_batch.rs#L604-L620)，[write 的空批分支](https://github.com/tikv/raft-engine/blob/55bccdea42718ab2b4f90cdd9068da53b6bf4c39/src/engine.rs#L139-L145)直接成功返回 | `write(false)` 后调用 `sync()` 不能作为该版本的落盘屏障。保留此版本作负对照 |
| 修复样本 `e7a2224b` | [空批显式处理同步](https://github.com/tikv/raft-engine/blob/e7a2224be8a097a28280d19fe4b2ba1f0f7193e9/src/engine.rs#L140-L159)，[sync 直接调用底层](https://github.com/tikv/raft-engine/blob/e7a2224be8a097a28280d19fe4b2ba1f0f7193e9/src/engine.rs#L251-L258) | 首选验证此 revision。正常落盘仍只放行完整、非空的 `write(batch, true)`，并检查返回值、本批身份和持久前缀 |

两个样本的非空批同步错误都可能进入 `expect`，见[修复版本写入路径](https://github.com/tikv/raft-engine/blob/e7a2224be8a097a28280d19fe4b2ba1f0f7193e9/src/engine.rs#L174-L197)。不能只处理返回的错误。首版把该卷的日志执行放在可整体停止的进程，发生 panic、不可判定的 I/O、进程失联时撤销该实例所有组的服务能力，禁止旧任务继续确认。恢复从已验证持久前缀重建。现场分别记录同步调用、真实成功、出错、进程退出和独立电源故障，重开能读回不等于掉电安全。

如果应用账本使用另一个 KV 引擎，先持久化可重放日志，随后将应用结果与 applied 一起持久化。两份目录之间没有原子提交保证。日志裁剪前必须覆盖受保护快照、结果保留与已验证归档。任何 I/O 加速都不可放宽[恢复与裁剪规则](storage-lifecycle.md)。

## 6. 验证与改选

| 试验 | 正例、故障与必须失败的对照 |
|---|---|
| 多路复用 | 同一连接混合租户、1 / 8 / 32 并发流，与同资源 HTTP/1.1 池对照。慢读 watch、窗口归零、半关闭、GOAWAY、连接排空、代理重连。故意把三个 Channel 换成同一连接的 clone，观察器须发现物理连接复用 |
| 事务安全 | 下发一半、提案发出后超时、决定完成后回包丢失、响应截断、重复游标、旧权限流、换主后旧读票。记录实际业务发送次数、每个决定和原结果。故意开透明写重试，必须检出 |
| 多租户 | 固定总预算，单租户开大量库和流，叠加大写、向量、追赶和归档。记录最差租户的有效进度、控制流排队、丢心跳、拒绝分类、RSS、FD 和内核缓冲。无界缓冲、错误归还预留应被反例测试拒绝 |
| 持久性 | 实际网络三进程，组数 1 / 64 / 1,024。持久化前后强制退出，注入同步错误、盘满、慢盘、实例替换。逐文件系统计数、核对独立见证。两家云分别跑真实卷、丢 AZ 和[断桶接管](hot-writes.md) |
| 迁移和回滚 | 旧新版本交叉读取、未知字段拒绝、证书轮换、DNS 与路由变更、代理重启、失效节点返回。新格式启用前验证所有投票、接管与恢复节点可读。保留旧协议合同及原失败记录 |

**何时引入其他技术。** 先量分阶段等待时间，采用[同一 Mesh 负载和分位数口径](performance.md)。[QUIC 独立流](https://www.rfc-editor.org/rfc/rfc9000.html#section-2)可减轻 TCP 丢包造成的跨流等待，仍共享拥塞和连接信用。仅当分连接后的 HTTP/2 在真实 RTT 和丢包档仍受该瓶颈限制，才独立比较 Quinn。浏览器 HTTP/3 与内部原生 QUIC 分别测，不能把更换传输当作直接复用 tonic。测两云 UDP 可达、代理、CPU、证书与降级前的发送边界。

仅当卷的提交与完成开销成为瓶颈，再比较 Linux [tokio-uring](https://docs.rs/tokio-uring/latest/tokio_uring/) 独立线程和原有阻塞路径，记录内核、容器限制、文件系统、缓冲区生命周期、取消及同步顺序。上游需要 Linux 5.10+，使用单线程运行时，不能通过给 Tokio 开一个选项就假定 Raft Engine 的内部文件操作自动改变。先测可控的快照路径。未验证的平台在接流前选择基线，运行中出现不明写入结果不得改道重发。

**通过条件。** 所有路径先通过逐文件单元四项精确 100%、协议负对照和适用的实际故障合同。对实现、工具链、锁或连接配置变化重跑受影响链路。性能按原计划到达计数，排队、失败、未知、延后成功分别记录，不能把拒绝更多算成加速。优先达成 C1 热写 P99 ≤ 50 ms、P99.9 ≤ 150 ms，热强读 P99 ≤ 20 ms。更换基础传输或 I/O 前预登记对照、随机交错和置信区间。建议主要受限档的尾延迟或单位成本至少改善 20%，并且其他关键档的正确性、可用性和资源目标均达标。20% 是候选替换门槛，当前没有达标实测。

## 存储线程的运行边界

[当前实现](../../crates/cloud/host/README.md)把消息处理与 SQL 提案限制在同一轮的预算内。传输只用有界队列，应用结果另等读屏障。相互隔离的库池须分别配置线程与卷，当前没有慢盘下的租户隔离数据。
