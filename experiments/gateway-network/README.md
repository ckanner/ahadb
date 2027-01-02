# 真实 TLS 回环验收

本实验只装配[生产网关](../../crates/cloud/gateway/README.md)和记录回调。每个场景在 `127.0.0.1` 随机端口建立一条 TCP 连接，核对两端地址后关闭监听，使用进程内临时证书验证 TLS 1.3 和 ALPN。记录器核对身份、指纹、请求和原始字节，用信号量控制回调完成时间。返回的 `observed` 仅表示回调已观察到输入。实验不提供数据库提交、授权撤销传播或恢复证明。

从本目录执行。Rust 1.101.0，需 C/C++ 构建工具和 CMake。保持目标目录在仓库外，防止生成的第三方源码被工具误认为项目源文件。

```sh
export CARGO_TARGET_DIR="$(mktemp -d)" CARGO_BUILD_JOBS=2
export CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0
cargo +1.101.0 fmt --all -- --check
cargo +1.101.0 fetch --locked
cargo +1.101.0 clippy --frozen --all-targets -- -D warnings
cargo +1.101.0 test --frozen --tests -- --test-threads=1 --show-output
```

每例上限 15 秒。必须六例全过，无忽略、跳过或过滤。

| 场景 | 验证 |
|---|---|
| HTTP/2 复用 | 同一连接依次发送 1、8、32 个混合租户请求。每批所有回调均已进入且仍被阻塞后才释放。逆序读取并核对全部 41 个唯一流和各自结果 |
| HTTP/1.1 长连接 | 同一请求号依次使用两个合法主体，中间插入无效凭据。独立鉴权，只有两次正确的后端调用 |
| 流重置 | `RST_STREAM` 后，已派发回调继续占用预算。额外事务收到 429，查证与取消按原身份单独到达。记录器无法证明数据库终态，明确返回未知 |
| 双侧超时 | 只发请求头不发正文得到未受理。真实分块超过 64 KiB 拒绝。回调已到达后超时得到未知，直到该回调结束才释放名额 |
| 零接收窗口 | 输出仍在等待时不退还名额。流重置后同连接可重新受理，再次完整验证 |
| 排空 | 已派发请求仍能返回真实回调字节。拒绝新连接，客户端观察到 GOAWAY 后无法再开新流 |

## 排空和关闭

HTTP/2 使用 [h2 0.4.21](https://docs.rs/h2/0.4.21/h2/client/) 直接控制窗口和 reset。[协议允许分两步发送 GOAWAY](https://www.rfc-editor.org/rfc/rfc9113.html#section-6.8)。[h2 发送端](https://github.com/hyperium/h2/blob/ea0a5d529280a74f133f9b2ab7ca689f2e378820/src/proto/connection.rs#L687-L709)会在两次通知之间等待 PING 回执。[TLS 写侧关闭](https://www.rfc-editor.org/rfc/rfc8446.html#section-6.1)也可能仍有数据要发。任意一端的驱动先退出并销毁整个套接字，都可能使另一端的最终写失败。[Linux TCP](https://github.com/torvalds/linux/blob/v6.12/net/ipv4/tcp.c#L2882-L2927)在关闭时发现未读数据可主动复位连接。

[回环夹具](tests/support/close.rs)原样交付每次 TCP 读写、刷新和写关闭的结果。写关闭成功后才允许将原套接字保留到双方协议驱动退出。夹具不消费尾部数据，不延迟写关闭，也不重试。通过仍须核对全部预期响应、网关和客户端两侧的成功返回，并检查两个套接字均已成功关闭写半端。此处不证明对端应用已处理关闭通知。网关的错误分类保持原样。

排空用例另建两条独立连接执行负对照，仍与成功路径共用 15 秒上限。

- TLS 已完成，双方已交换 HTTP/2 前言及设置。客户端仅关闭 TCP 写半端，省略 TLS 关闭通知。[所锁 h2 版本](https://github.com/hyperium/h2/blob/ea0a5d529280a74f133f9b2ab7ca689f2e378820/src/proto/connection.rs#L549-L561)在空发送队列遇到 `UnexpectedEof` 可返回成功而跳过自身写关闭。测试要求此时双侧关闭检查失败。
- 请求已派发且回调被阻塞。客户端发送长度错误的 PING，必须得到网关 `Err(Http)`，请求不能取到响应。预算必须保持到原回调完成。这与业务取消分开判定。
