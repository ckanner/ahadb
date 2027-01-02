# ahadb-node

一个进程拥有本机的 Raft 投票卷、Turso 事务投影、内部双向 TLS 和外部 HTTPS。运行在 Linux 或 macOS，目标是先验证固定三票安装。一个部署可装多个租户和数据库。对外使用[类型化命令](../transaction/README.md)和[流式入口](../gateway/README.md)，不提供裸 SQLite 文件共享、任意 SQL 或 PG 协议。

## 初始安装

在仓库根目录构建。命令里的文件都应位于仓库外。安装端和节点须使用相同版本。

```sh
cargo +1.101.0 build --locked --manifest-path crates/cloud/Cargo.toml --bin ahadb-node
crates/cloud/target/debug/ahadb-node prepare "$SPEC" "$BUNDLE"
crates/cloud/target/debug/ahadb-node serve "$CONFIG_DIR" "$VOLUME_DIR"
```

1. 安装端按[规格](../provision/README.md)执行一次 `prepare`，以 `0600` 仅新建文件。文件和父目录同步后输出 `AHADB_BUNDLE` 加 SHA-256。失败可能留下不完整的新文件，不可直接用作基线。
2. 把同一文件的逐字节副本分别挂载为 `bundle.json`。由可信控制端独立分发已批准的摘要、三卷名单、凭证域与启动代。每次启动使用只读且不可变的独立配置挂载。`VOLUME_DIR` 是各节点独有的可写绝对路径，父目录已准备好，不能与配置目录混用。
3. 各节点执行 `serve`。监听不代表可写，领导者经过隔离与激活且多数派可用才可写入。客户端遇到不确定结果要持原身份查证。`SIGTERM` 或 `SIGINT` 停止存储循环、失效授权并排空网关。`AHADB_STOP` 只报告本进程计数。

## 每次启动的配置

`boot.json` 示意为节点 2。示例摘要需由真实审批值替换。两个对端地址按其节点号升序，较小一方向较大一方发起连接。节点 2 为 1 监听第一个地址，拨号到 3 的第二个地址。当前地址为 IP 和端口。客户端证书名称须匹配客户端实际访问的主机。

```json
{
  "format": "ahadb.boot.1",
  "bundle_sha256": "<approved sha256>",
  "node": 2,
  "boot": 902,
  "volumes": [101, 102, 103],
  "launches": [7, 18, 5],
  "mode": "create",
  "tick_ms": 50,
  "client": "127.0.0.1:8422",
  "peers": ["127.0.0.1:8512", "127.0.0.1:8523"]
}
```

| 文件 | 内容 |
|---|---|
| `boot.json` | 最高 64 KiB，拒绝重复字段、未知字段与零世代。`volumes` 是三份持久卷的不同身份，`launches` 是本机本次启动代和两个对端分别允许的最低启动代。`boot` 是从未复用的本次读屏障身份 |
| `bundle.json`、`grants.json` | [安装包、凭证映射](../provision/README.md)，上限分别为 8 MiB 与 2 MiB |
| `client.der`、`client.key` | HTTPS 服务端叶证书与 PKCS#8 私钥，二进制 DER。客户端验证证书链，逐请求提交 Bearer 凭证 |
| `authority.der` | 专用节点 CA，签发三个内部叶证书 |
| `peer-1.der`、`peer-2.der`、`peer-3.der`、`peer.key` | 完整投票名单各自不同的内部叶证书，以及唯一的本机内部 PKCS#8 私钥。[内部名称](../streams/src/security.rs)按节点与部署编号构造。每份 DER 文件上限 64 KiB |

`create` 只用于全新配置。已有目录、部分启动后失败和破损卷都不得自动重建。`fenced` 只在外部已隔离旧进程、确认整卷没有回滚、提高本机启动代与申请全新 `boot` 后使用。`fenced` 不能单独鉴别完整旧卷回滚。这组字符串模式仍受[原窗口](../consensus/README.md)限制。生产切换未准入。

## 使用独立进度持续换代

独立部署可以在 `boot.json` 的同一个 `mode` 字段选用对象形式。运行命令不变。

| 阶段 | mode 值 | 外部条件 |
|---|---|---|
| 首次安装 | `{"install":"/mnt/isolated/authority"}` | 两个已存在的空目录。数据根为命令参数，进度父目录取自安装配置。都必须是受信的私有绝对路径，解析后互不嵌套 |
| 重新打开 | `{"resume":"/mnt/isolated/authority"}` | 外部隔离前一进程，签发新的 boot 和启动代，挂载原来的两份持久状态 |

进度父目录按组和世代保存独立的 [314 字节进度记录](../rotation/README.md)。数据根以 `rolling-v1` 子目录隔开。配置不会把请求中输入的路径传给文件系统。新的 `create` 和 `install` 都要求独享的空数据根，因而应在可能预存文件的挂载点下预先准备一个空目录。`fenced` 不打开新布局，即使从未到达首个换代切点。`resume` 不会因进度缺失、损坏或对不上投票成员而创建新库。禁止从现存数据卷自行补写进度。

两台持续在线的投票节点核对切点，节点换代时先保存意图。进程在任意 I/O 间隙退出可导致数据与进度不一致，此时必须隔离受影响的票并进行外部修复。独立目录不保证硬件故障域隔离。控制面仍须防止两个持久域一起回滚，并限制同一投票身份只有一个活进程。归档、在线补装远落后的副本、动态成员和租户容量扩展单独验收。

## 运行边界

[TLS 1.3 配置](https://docs.rs/rustls/0.23.49/rustls/server/struct.ServerConfig.html)关闭早期数据与会话票据。外部连接同时支持 HTTP/2 与 HTTP/1.1。当前 256 条连接、128 个认证槽、每连接最多 32 条 HTTP/2 流，事务和查证各有独立限额。请求期限 5 秒，空闲 30 秒、最长连接 300 秒、排空 5 秒。参数需依据客户端并发与节点容量再调优。启动端使用 [Tokio Unix 信号](https://docs.rs/tokio/1.55.1/tokio/signal/unix/fn.signal.html)，[单元用例](src/tests.rs)只向测试进程自身发送两个用户信号。

## 开启事件、向量和 outbox

[版本 2 清单](../provision/README.md)要求每张票挂载同一份只读 `cursor.key`，原始 32 字节，无换行。部署方须用安全随机源生成专用密钥，拒绝与 TLS、投票或客户端令牌复用。服务在建立监听和初始化卷之前检查精确长度、非零值和已批准的摘要。密钥只供游标签发和验证，不作为数据库身份，不写入投票卷。缺少密钥、文件长度不符和摘要不匹配都会中止启动。版本 1 不读取此文件。对外请求见[客户端合同](../../../clients/README.md)。

## 在新库上启用普通内容

[安装版本 3](../provision/README.md)沿用版本 2 的游标密钥检查，按数据库控制无向量内容。升级并核对所有成员和消费端能力后，在空目录准备新组，审批同一份安装文件。保留原库直到检查切点、逐笔结果、游标和回切能力。重开时只能沿用已批准的策略和目录。空日志也不例外。禁止混用旧二进制或把新策略直接挂到旧卷。当前节点不提供在线格式切换或自动数据搬迁。
