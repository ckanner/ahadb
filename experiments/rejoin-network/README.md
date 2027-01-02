# 超窗跟随者重启和接管

固定三个独立进程，每个进程持有自己的真实数据卷、独立进度目录和多线程网络运行时。单独的存储线程运行 [Host::run](../../crates/cloud/host/src/lib.rs)，经三条回环 mTLS 通道传送 Raft 消息、切点投票和分片。控制管道负责首次物理基线、测试证书、请求和观测。临时私钥不进入命令行或输出。

各服务使用正式 [Replica](../../crates/cloud/replica/README.md)、[Rotation](../../crates/cloud/rotation/README.md)、目录、Router 与 SQL 投影。每次发起更新或查询都经真实后端鉴权、投递和查证。初始目录事实及一次换主由本地受控夹具按已核对的授权状态注入。

## 运行

在本目录依次执行。三个命令轮流让每个节点离线，各自建立新集群。

```sh
cargo +1.101.0 test --locked -- --test-threads=1 --nocapture
AHADB_REJOIN_OFFLINE=1 AHADB_REJOIN_PROFILE=multipart cargo +1.101.0 test --locked -- --test-threads=1 --nocapture
AHADB_REJOIN_OFFLINE=2 AHADB_REJOIN_PUBLICATION=prepare cargo +1.101.0 test --locked -- --test-threads=1 --nocapture
```

默认离线成员为 3。默认每回合发起 1 笔更新，多分片档每回合并发发起 16 笔互不相同的任务更新。实际是否同批由正式调度器决定。多分片档还要求真实切点镜像严格大于 128 KiB。`prepare` 开启可选后台预写，仍受 45 秒准备时限和独立进度约束。

## v2 双直连证明的必验顺序

1. 完成真实选举，核对当前 SQL 所有者，再提交第一回合。等待三台机器在认证切点和完整后缀上一致，杀死指定进程。剩余两台继续真实更新 260 回合，新提交位置须超过离线节点最后位置 256 槽以上。
2. 分配新 boot 与网络启动代，按独立精确进度重开原盘。控制器在接收方已持久发布远端安装意图、尚未进入切换时暂停该存储线程。原两票必须继续成功提交至少 3 个日志位置。断言被暂停方的独立见证修订号未变化，再对该进程发 SIGKILL。
3. 再次重启，必须核实旧侧并取得新的直连授权。此次将接收方暂停在卷已切换且完整核验、最终见证 CAS 尚未完成的位置。再要求原两票成功提交并再次 SIGKILL 接收方。
4. 重启复验新侧切点，核对同任期投票未变化和意图已清除。等待三份实际后缀及日志摘要一致。停掉另一位投票人，仅靠原主与修复票继续写入，产生新决定后让所有进程退出。
5. 仅重开修复票和缺少最后决定的伙伴。必须由修复票重新当选，完成所有权隔离和激活后，以新读屏障逐一核对全部原始结果。默认 268 份，多分片档 4,288 份。重提第一笔须返回原字节，之后还需新写和查证成功。

## v3 一名签发人离线

使用[签名切点](../../crates/cloud/rotation/attestation.md)时，控制器为每台机器独立生成临时 Ed25519 凭据，按初始安装清单固定公钥和批准值。每个进程仅通过自己的控制管道收到本机私钥，网络凭据与签名凭据分开。默认命令仍只跑 v2。以下四个命令分别运行签名双中断、后台预写、多分片和无中断安装。

```sh
AHADB_REJOIN_ATTESTED=1 cargo +1.101.0 test --locked -- --test-threads=1 --nocapture
AHADB_REJOIN_ATTESTED=1 AHADB_REJOIN_OFFLINE=2 AHADB_REJOIN_PUBLICATION=prepare cargo +1.101.0 test --locked -- --test-threads=1 --nocapture
AHADB_REJOIN_ATTESTED=1 AHADB_REJOIN_OFFLINE=1 AHADB_REJOIN_PROFILE=multipart cargo +1.101.0 test --locked -- --test-threads=1 --nocapture
AHADB_REJOIN_ATTESTED=resume cargo +1.101.0 test --locked -- --test-threads=1 --nocapture
```

1. 与 v2 第一步相同。记完整主机为 A、伙伴为 B、超窗旧票为 C。A 和 B 完成已提交前缀的认证换代后强杀二者。此时所有存储进程均已退出。
2. 只重开 A 和 C，B 继续离线。选举 A。两次分别停在 C 已写意图但未切卷、已切卷但未发布最终进度的位置。C 已持久投票给 A，原日志末端不变。A 已追加新任期空日志，提交点不得上升，也不能发布 SQL 所有权。每次均强杀 A 和 C，再用独立进度和更高启动代重开。`resume` 跳过这两次强杀，直接从超窗旧票恢复。
3. 发布后的恢复必须保持原任期和投票，仅推进到获准切点。A 与 C 重新选举，补齐后缀并通过当前读屏障后才可恢复前台写入。额外执行六次更新以对齐 v2 的断点期间工作量，再写一批并杀死双方。
4. 与 v2 最后一步相同。B 此时才重新上线，仅 C 和 B 选举。由 C 接管，逐项查证、重提原请求，再写入新请求。

## 验收范围

故障夹具只在正式本地见证后端的 CAS 边界暂停，实际落盘、读回、恢复及选主均由生产代码执行。每次控制管道响应最多等 45 秒，每个阶段最多等 65 秒，受控暂停最多 120 秒，总调度上限 45 分钟。所有进度样本仅供断言，重启必须重新核对独立记录和真实卷。

本实验覆盖本地进程强杀、同机磁盘、回环网络和真实事务后端。未覆盖真实断电、丢失独立进度目录或整卷、跨可用区、公开 HTTP 客户端、生产控制面和对象存储。输出的运行时间包含故障等待、控制管道、重开和完整查证，不能用于客户端延迟承诺。

PR CI 设置 `AHADB_REJOIN_ATTESTED=all`、`AHADB_REJOIN_OFFLINE=1`、`AHADB_REJOIN_PROFILE=multipart`，依次跑三套独立集群。前两轮均为多分片，第一轮要求两方在线，第二轮停掉其中一位见证者。第三轮固定为 2 号票落后、1 号票离线，改用单笔宽度，核验没有本机安装意图时的恢复。每一轮在落后票成为新主以后重读原件并完成新事务，报告分别保留 4,288、4,288、268 条原始回执的核验结果。
