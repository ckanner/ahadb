# 独立签发与落后投票机补齐

[验收脚本](../../clients/interop/attested.py)启动三个真正的 [ahadb-node](../../crates/cloud/node/README.md) 进程。每台使用独立启动配置、私钥、数据目录和精确进度。在本机回环走 mTLS、HTTPS 和客户端 SDK。脚本只安排进程、故障和外部核验，不替代数据库作任何提交或补装决定。

## 本地运行

使用 [客户端 CI](../../.github/workflows/clients.yml) 的 service 环境。需要 Rust 1.101.0、Python 3.11 以上、Node.js 和提供 EC 证书工具的 OpenSSL 3。以下命令在仓库根执行，验收不使用覆盖率构建产物。临时目录仅存合成测试数据，退出自动清除。

```sh
set -eu
unset LLVM_PROFILE_FILE RUSTFLAGS CARGO_ENCODED_RUSTFLAGS
export CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 CARGO_PROFILE_DEV_DEBUG=0 CXXFLAGS=-g0
export CARGO_TARGET_DIR="$PWD/target/node-attested"
cargo +1.101.0 build --locked --manifest-path crates/cloud/Cargo.toml --bin ahadb-node
python3 -B clients/interop/attested.py "$CARGO_TARGET_DIR/debug/ahadb-node"
```

必须保留 Python 断言。混合策略负例的协程时限为 45 秒，追赶验收为 480 秒，选主、稳定性观察和子进程结束分别有独立期限。每个场景创建全新的安装。成功要求零退出以及以下四行全部出现。

```text
ATTESTED mixed_voters=3 attempts=12 denied=12 received=0 commits=0
ATTESTED rejected=4 wrong_approval=1 wrong_signer=1 wrong_revision=1 damaged_proof=1
ATTESTED voters=3 offline_signer=1 floor=225 donor_signatures=2 installed_signatures=3
ATTESTED repaired_leader=1 originals=262 last_version=263 graceful=2
```

## 验证范围

先单独启动三台共用原始安装包和 TLS 签发端的节点。前两台分别批准配置代 7 和 8，第三台仅启用原有无签名的独立进度模式。确认三台均对真实 HTTPS 请求响应，发出 12 次不同写入，逐笔要求明确拒绝。每台正常停止时必须报告至少 40 次 tick、有过出站调度尝试且没有接收任何 Raft 包。两组共六份独立进度还须确认最后索引与提交索引都为零。仅等待超时、只有两台启动或客户端得到未知结果均不得通过。

再使用另一套三节点安装验证批准、故障及恢复。

1. 安装端只生成一个带两个组的版本 3 安装包。用 [Node.js 原生 Ed25519](../../clients/interop/attested.mjs) 创建三把独立合成密钥。Python 自行按[固定材料](../../crates/cloud/rotation/attestation.md)计算配置批准值。首装私钥权限为 `0600`，重开用 `0400`。错误的批准值必须在两个根目录产生数据前失败。
2. 三个进程接受第一笔事务，等待两个组都到达稳定进度。向一张从票发送 SIGKILL，在线两票继续完成 260 笔顺序更新，确认旧票已落后超过 256 个槽。确认两机在切点 225 有一致的镜像、签发人和日志证明，再停止两机。外部独立读取已持久化的进度和镜像，逐一验算摘要、缺席槽及签名，改变声明字节时每一份签名都必须失效。
3. 用另一台机器的私钥重开、用新的完整独立批准值重开旧卷都须失败。仅对隔离副本翻转离线签发人的一位签名字节，重算最外层校验和，使用与正常恢复相同的目录重开也必须失败。受保护的原进度不受修改。所有错误必须匹配预期类别且不输出配置或密钥内容。
4. 以新启动代只重开原主和落后票，另一签发人始终离线。验证本任期选举、切点和后缀安装、同任期投票保留、另两票的原签名和接收机本地新签名。确认新任期已提交，提交第 262 笔后再次 SIGKILL 两机。
5. 只重开补齐的票与之前离线的签发人。只有前者持有最新后缀，必须由它成功接管。Node.js 客户端以新会话查证全部 262 份由 Python 客户端保存的原始响应，逐字节一致后再提交并查证第 263 笔。两个进程均须正常退出。

本实验在已确认的稳定边界杀进程。切换期间的中断由[底层实验](../rejoin-network/README.md)另验。它未模拟硬件断电、生产密钥分发、跨区故障或进度与数据同时回滚。同一用户下的临时目录不提供生产租户隔离。
