# 三副本多路复用与断链换主

本测试把[复制网络](../../crates/cloud/peer/README.md)直接接到[正式事务驱动](../../crates/cloud/transaction/src/driver.rs)。一个测试进程内有三个固定投票节点和两个相同组号、不同组世代的复制组，使用六个独立持久卷。每个组只生成一次精确物理基线。所有跨节点消息都经真实 loopback TCP、双向认证的 TLS 1.3 和 gRPC 双向流传输。投票、SQL 变更、查证、应用和读屏障均由正式代码执行。

## 执行

需要 Linux 或 macOS、loopback TCP、本地可同步文件系统、C/C++ 工具链和 Rust 1.101.0。临时 CA、密钥、叶证书均在进程内产生，不连接云服务或外部数据库。从仓库根目录执行。

```sh
set -eu
cd experiments/peer-network
export CARGO_TARGET_DIR="$(mktemp -d)"
export CARGO_BUILD_JOBS=2 CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0
cargo +1.101.0 fmt --all -- --check
cargo +1.101.0 fetch --locked
cargo +1.101.0 clippy --frozen --all-targets -- -D warnings
cargo +1.101.0 test --frozen --tests --no-fail-fast -- --test-threads=1 --show-output
```

预期 `elections_read_barriers_and_reconnect` 一项通过，无失败、忽略或过滤。以下标记各出现一次且顺序一致。整个场景共用同一份真实历史，不计入正式库单元覆盖。

| 标记 | 场景与判定 |
| --- | --- |
| `PEER,reconnect` | 三对节点建立六条独立双向流。单线程测试在首次让出控制权前重复提交一份真实预投票包，填满组队列后下一帧必须拒绝。接收方收到通知但尚未交付时 reset，旧帧清退数必须为正。两通道以更高代号连回，旧队列不能重现 |
| `PEER,multiplex` | A 组选 1，B 组选 3。两组用相同主体、请求号和业务引用执行不同任务，分别获得自己的原结果。行版本、行戳和 cut 都要与各自原回执对应 |
| `PEER,partition` | 切断 1 到 2、3 两对 TCP 连接并持续拒绝重拨。1 即使本地仍显示 ready，也只能接纳孤立提案，读屏障无法完成。2、3 之间保持双向流，B 继续读取原结果 |
| `PEER,split_vote` | 2、3 同时竞选 A 组，验证同一任期各持一票、都不是主、都拒绝强读。继续驱动 2 的真实随机选举时钟，必须在后续任期取得多数 |
| `PEER,takeover` | 旧索引被覆盖，旧请求仍未知。新主可查回此前的精确回执，但取得执行权前不能改行。新主自己提交 Fence 和 Activate，按旧行版本完成 CAS。2、3 间的连接代号不变 |
| `PEER,strong_reads` | 恢复对 1 的两路转发，检查重拨、落后日志追平和旧主拒写。两个组分别连续 16 轮查回执、查行，共 64 次新的多数派读屏障。每次核对节点、组、ReadId、回执原字节和行戳 |

## 故障方法与限制

[透明转发器](tests/support/mod.rs)只复制加密字节。切断时先结束已有连接，再拒绝后续连接，直到显式恢复。[父测试](tests/network.rs)仍把每份出站报文交给正式通道，隔离链路必须明确报告不可用。调度器从接入端获取已验证的对端身份，不构造任何 Raft 响应。每段进度等待 12 秒，主场景 90 秒，外层 CI 另设作业时限。

早期重复测试第 9 轮在分区后超时。当时给 3 推进固定十个 tick，同时让 2 主动竞选，之后只等网络。原始失败未记录投票明细。受控复现让两个候选人同时发起预投票，观察到任期 2 各投自己、均未当选。现将分票设为必经断言，继续向一个候选人提供正式驱动需要的时钟，不改变 Raft 超时、投票条件和验收期限。

本实验是单进程内的多副本协议集成，不提供生产事件循环。它不能证明跨主机吞吐、跨可用区可用性、进程重启或断电恢复。进程丢失和原结果恢复另见[三进程事务验收](../transaction-restart/README.md)。
