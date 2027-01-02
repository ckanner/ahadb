# v3 签名切点

A 和 B 已经核验同一已提交前缀，C 仍缺少这一代日志。若 B 离线，A 可以把 B 当时签下的前缀证明交给 C。C 按独立批准的成员表复验两份签名，核对当前 A 的身份、切点和整图，再决定是否安装。

这里约定 [Rotation 的持久格式](src/custody.rs)。签名只证明该成员曾核验一份已提交的前缀。它无法证明签发人仍在线、发送方已当选或某次客户请求可以确认。接入方还须核验当前 mTLS 会话、领导任期和 Raft 实际请求。

## 安装与批准

1. 可信安装端独立分配不可回退的配置代、部署号、按 1、2、3 排列的投票人及其卷世代、已批准安装包的原始 SHA-256 和三份独立 Ed25519 公钥。每人另持一把专用私钥。禁止复用 TLS 叶密钥、CA 或客户端凭据。外部签发端负责核实密钥持有和身份对应关系。
2. 签发端用 [Enrollment::digest](src/attestation.rs) 计算批准值。每次启动从独立可信来源取得该值，再调用 `Enrollment::unlock(approved, local, pkcs8)`。节点重算并比对清单，核验本机部署、节点、卷世代及 Ed25519 PKCS#8 DER 对应的公钥。禁止从刚读到的未受信配置自动推断批准值。调用者负责保护并及时清除传入的私钥缓冲。
3. 选择 `Workspace::attested(root, signer)` 或 `Workspace::attested_external(signer, authority)`。后者需要独立的 `Authority<AttestedSeal>`。两者均启用追赶，可叠加 `with_preparation`。同一安装的多组可共享 `Attestor`，每组仍有独立进度、基线和签名材料。网络须核验 `signer.binding()` 以及逐组精确基线。
4. 配置代、密钥清单及批准值在安装期内固定。成员变更、换钥及撤销需要先隔离旧进程，再独立批准和受控迁移。禁止原位覆盖。若完整旧卷、进度、配置和隔离权威一起回滚，仅凭旧签名无法发现回滚。

使用已锁定的 [aws-lc-rs 1.20.0](https://github.com/aws/aws-lc-rs/blob/e322e42f8a70793b80699be5cfba8addb5ab66f1/aws-lc-rs/src/ed25519.rs) 的 `Ed25519KeyPair::from_pkcs8`、`try_sign` 和同版 [UnparsedPublicKey::verify](https://github.com/aws/aws-lc-rs/blob/e322e42f8a70793b80699be5cfba8addb5ab66f1/aws-lc-rs/src/signature.rs#L740)。采用普通 Ed25519。调用者没有对任意材料签名的接口。

## 材料和顺序

整数为无符号大端。下表的域标识为 ASCII 字节，以单字节零终止。每份摘要和公钥均为原始 32 字节。签名固定 64 字节。

| 用途 | 按顺序连接的字段 |
| --- | --- |
| 配置批准值 | 对 `ahadb/snapshot/keys/3\0`、`revision:u128`、`bundle`、`deployment:u128` 和三组按序排列的 `node:u128`、`volume_incarnation:u128`、`public_key` 计算 SHA-256 |
| 投票材料 | `ahadb/snapshot/vote/3\0`、配置批准值、`group:u128`、`group_incarnation:u128`、签发人 `node:u128`、本组安装摘要 `seed`、`index:u64`、切点 `term:u64`、日志链 `digest`、整图 `state` |
| 本机进度配置摘要 | 对 `ahadb/rotation/profile/3\0`、配置批准值和[原模式本机进度配置摘要](src/record.rs) 计算 SHA-256。抽取内层记录也不能跨模式复用 |

只有本机对已应用日志完成独立投影复核，或对实际安装的新代完成恢复复验后，才会产生本机签名。切点仍按绝对日志位置 `1 + 112 × k` 编号。签名不含易失的传输会话、启动代及传送序号。它们必须由当前授权会话和每次传送票据另行核验。

## 原子见证

一次持久 CAS 覆盖全部 770 字节。区间采用前闭后开。

| 字节 | 内容 |
| --- | --- |
| 0–8 | `AHADBRT3` |
| 8–40 | 配置批准值 |
| 40–354 | 原 314 字节布局和内层校验，换用 v3 本机进度配置摘要 |
| 354–546 | 已发布切点的三个签名槽 |
| 546–738 | 在途意图切点的三个签名槽 |
| 738–770 | 前 738 字节的 SHA-256 |

每套签名按投票人顺序占三个 64 字节槽。缺席槽必须为全零。启动时先核对独立批准值、格式、完整记录、签发人掩码和每个已用槽，再依切换记录核对卷。写入时先持久化带签名的意图，再切换卷，最后持久化完成记录。接收方完成安装时还需加入本机签名。任何失败都停止，不能发收据。重启只承认精确的旧侧或新侧。

## 调度和验证

`poll_attested` 返回本机证明和签名。接收直接投票时核验会话来源后使用 `receive_attested`。[调度器](../host/src/rejoin.rs)先验证[传输](../peer/README.md)模式和批准值。接到合法 Raft 请求后用 `open_attested_snapshot` 同时导出受证书保护的镜像和签名。`offer_signatures` 只读取已发布切点的签名，无法授权发送。接收者用 `verify_offer` 检查并取得仅适用于该次票据和本机配置的 `Permit`。安装新镜像还要求接收方以外的两个不同签发人，包含当前发送方。下载结束必须重查原会话和任期，再用 `install_attested` 切换。已安装的切点只能用 `confirm_attested` 核验并补发新请求的收据，禁止重发旧会话凭证。

在 `crates/cloud` 执行 `cargo +1.101.0 test --locked --lib -p ahadb-rotation -- --test-threads=1`。单元测试使用临时独立密钥和真实本机卷，覆盖固定批准值向量、身份和世代错配、缺签、错签、持久记录逐字节损坏、签名操作失败、意图两侧恢复和拒绝降级。生产密钥管理、跨可用区和物理断电另验。
