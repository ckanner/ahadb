# TiCSE 源码评估与 ahadb 的复用边界

[ahadb 技术方案](README.md) · [提交协议 A 与 B](commit-protocol.md) · [性能](performance.md)

**首版采用多数派持久日志和异步归档。** 保留下面的 TiCSE 源码评审与直接对象提交方案 A 的对照。ahadb 选定的[提交协议 B](hot-writes.md)将多个库复用到一个日志组，首版无需把单库切成多个 Region，也不直接引入 TiCSE。 固定版本与复用代码见[组件表](components.md)。

## 1. 两套系统都使用对象存储，断电恢复点在哪里

核对 [pingcap/ticse，cloud-engine，dec6b305](https://github.com/pingcap/ticse/blob/dec6b305a90295375cd18fa7bbf7a48511a99ea6/README.md) 与 [ckanner/scap，main，ed4e40e9](https://github.com/ckanner/scap/blob/ed4e40e961b4365eb92355ec2053c6402cc537f1/AGENTS.md)。这是源码和架构评审，未部署 TiDB X，未测 TiCSE 吞吐。

| 问题 | TiCSE / TiDB X | ahadb 对象协议 A |
|---|---|---|
| SQL 与事务从哪里来 | [本地最小部署](https://github.com/pingcap/ticse/blob/dec6b305a90295375cd18fa7bbf7a48511a99ea6/doc/deploy.md#L1-L31)配套 TiDB、PD、CSE 和对象存储。CSE 接受 TiKV 体系请求。事务协调、时间戳和路由分别有依赖 | 当前 A 采用原生 SQLite 每库顺序执行。多个请求可共用一次对象发布。B 的[并行执行器](transactions.md)另行验证 |
| 如何建立顺序 | [架构说明](https://github.com/pingcap/ticse/blob/dec6b305a90295375cd18fa7bbf7a48511a99ea6/doc/architecture/overview.md#L29-L79)由 rfstore 维护 Region 内 Raft 顺序，rfengine 持久化日志，kvengine 确定性应用 | 仅已验证的原始 HEAD 和原 ETag 可以发布。修改相同 HEAD 的接管、权限、取消和新数据有共同顺序 |
| 什么时候可承诺持久 | [TiDB X 官方架构](https://docs.pingcap.com/tidbcloud/tidb-x-architecture/)说明日志先落本地磁盘，后台上传 WAL 到对象存储。[RfEngine 设计](https://github.com/pingcap/ticse/blob/dec6b305a90295375cd18fa7bbf7a48511a99ea6/doc/features/rfengine_design.md#L1-L23)要求日志持久化到多数派。多 Region 事务仍有自己的提交协议 | [SCAP 约束](https://github.com/ckanner/scap/blob/ed4e40e961b4365eb92355ec2053c6402cc537f1/README.md#L135-L148)要求不可变依赖落远端、回读通过、原 HEAD 条件发布、执行引擎完成受检收养，然后才能 ACK |
| 如果成功后立刻清空全部计算盘 | 对需要后台上传的尾段，不能单凭当时的桶内容推导可恢复。应按它的副本、备份和恢复协议处理 | 清空所有本地目录是必须通过的验收场景。对象存储保留全部被确认的结果和数据，超过声明的结果保留期按退休语义处理 |

可以沿 [本地 WAL 写入](https://github.com/pingcap/ticse/blob/dec6b305a90295375cd18fa7bbf7a48511a99ea6/components/rfengine/src/engine.rs#L428-L465)、[上传工作线程](https://github.com/pingcap/ticse/blob/dec6b305a90295375cd18fa7bbf7a48511a99ea6/components/rfengine/src/dfs_worker.rs#L318-L347)和[后台上传完成处理](https://github.com/pingcap/ticse/blob/dec6b305a90295375cd18fa7bbf7a48511a99ea6/components/rfengine/src/dfs_worker.rs#L709-L754)追踪这条差异。云端持久副本与每笔事务同步等待的条件需要分别审查。

## 2. 能不能直接拆一个 Rust crate

读取固定版本的 Cargo.toml，递归解析普通 `[dependencies]` 和 workspace 继承的本地 path。第一列含可选直接依赖，第二列含入口自身，排除 dev、build 和目标平台专有依赖。它衡量源代码耦合，没有执行完整的 Cargo 特性解析。

| 候选 | 直接依赖条目 | 可达仓内包 | 主要耦合 |
|---|---:|---:|---|
| [kvengine](https://github.com/pingcap/ticse/blob/dec6b305a90295375cd18fa7bbf7a48511a99ea6/components/kvengine/Cargo.toml) | 105 | 35 | 分片、事务时间戳、状态机、表文件、元数据 |
| [rfengine](https://github.com/pingcap/ticse/blob/dec6b305a90295375cd18fa7bbf7a48511a99ea6/components/rfengine/Cargo.toml) | 41 | 36 | Raft 日志、分块、快照与持久副本 |
| [rfstore](https://github.com/pingcap/ticse/blob/dec6b305a90295375cd18fa7bbf7a48511a99ea6/components/rfstore/Cargo.toml) | 74 | 51 | 多副本、Region 迁移与应用 |
| [cloud_worker](https://github.com/pingcap/ticse/blob/dec6b305a90295375cd18fa7bbf7a48511a99ea6/components/cloud_worker/Cargo.toml) | 65 | 73 | 后台工作流及 TiKV 协议 |
| [cloud_server](https://github.com/pingcap/ticse/blob/dec6b305a90295375cd18fa7bbf7a48511a99ea6/components/cloud_server/Cargo.toml) | 102 | 64 | 服务进程、路由、PD 和各类运行时 |

更直接的证据来自 [Dfs 接口](https://github.com/pingcap/ticse/blob/dec6b305a90295375cd18fa7bbf7a48511a99ea6/components/kvengine/src/dfs/mod.rs#L191-L245)。这里的普通 `get_object` 返回字节，`put_object` 的参数没有原 HEAD 的 ETag。查看 [S3 实现](https://github.com/pingcap/ticse/blob/dec6b305a90295375cd18fa7bbf7a48511a99ea6/components/kvengine/src/dfs/s3.rs#L2441-L2464)也无法直接获得 SCAP 要求的读改写合同。分片上传记录里的 ETag 另有用途。没有理由为了这一层替换现有对象客户端。

TiCSE 仓库声明 [Apache-2.0](https://github.com/pingcap/ticse/blob/dec6b305a90295375cd18fa7bbf7a48511a99ea6/LICENSE)，kvengine 标记为 `publish = false`。它使用 [nightly-2026-01-30](https://github.com/pingcap/ticse/blob/dec6b305a90295375cd18fa7bbf7a48511a99ea6/rust-toolchain.toml)，SCAP 固定 [Rust 1.90.0](https://github.com/ckanner/scap/blob/ed4e40e961b4365eb92355ec2053c6402cc537f1/rust-toolchain.toml)。后续若复用代码要单独检查依赖、声明、许可证和工具链。SCAP 自身的外部分发许可仍需仓库所有者明确，见 [SCAP README](https://github.com/ckanner/scap/blob/ed4e40e961b4365eb92355ec2053c6402cc537f1/README.md#L240)。这次没有移植源码。

## 3. 六个值得落实到 ahadb 的设计

| 来源和机制 | ahadb 中的候选做法 | 必做反例 |
|---|---|---|
| [分片变更集检查](https://github.com/pingcap/ticse/blob/dec6b305a90295375cd18fa7bbf7a48511a99ea6/components/kvengine/src/apply.rs#L497-L535)和[冲突压实产物处理](https://github.com/pingcap/ticse/blob/dec6b305a90295375cd18fa7bbf7a48511a99ea6/components/kvengine/src/apply.rs#L739-L797) | 后台任务只生成不可变产物和 `{scope, source_root, source_serial, generation, outputs, hashes}`。A 验证原始 HEAD。B 向组内提交带前态的安装命令。前台负责事务与确认，压实、分支复制、索引和离线校验用独立预算 | 给压实进程一份旧基线，随后让用户写入或接管。迟到的产物不得覆盖新根，未引用对象交给回收协议 |
| [文件化事务](https://github.com/pingcap/ticse/blob/dec6b305a90295375cd18fa7bbf7a48511a99ea6/doc/features/txn_file.md#L1-L39)与[构造代码](https://github.com/pingcap/ticse/blob/dec6b305a90295375cd18fa7bbf7a48511a99ea6/components/cloud_worker/src/txn_chunk.rs#L189-L245) | 小事务把已验证的日志帧、身份、原结果和索引放进同一有上限的包。普通热事务的增量和原结果全部内联。超大依赖若单独开放，先预算、构造、落盘、回读和保护，再用清单引用。发布前复查总额。无需引入 TiDB 的跨 Region 2PC | 第三块损坏、结果超过限额、临时存储不足。即使前两块已上传也不能确认 |
| [有界公平队列](https://github.com/pingcap/ticse/blob/dec6b305a90295375cd18fa7bbf7a48511a99ea6/doc/features/large-scale-keyspace-fairness.md#L7-L54)与[路由](https://github.com/pingcap/ticse/blob/dec6b305a90295375cd18fa7bbf7a48511a99ea6/components/tikv_util/src/yatp_pool/active_keyspace.rs#L271-L304) | 少数持续繁忙租户有独立队列，长尾租户稳定散列到有限组。按真实 CPU、缓存、远程字节和在途量做第二层租户硬限制。写、强读、冷启动、管理和后台均留能力 | 一个高流量租户开一万库，或两个租户落同组。检查单租户峰值、尾租户等待和取消延迟。共享组内部没有天然的逐租户保证 |
| [冷区唤醒调度](https://github.com/pingcap/ticse/blob/dec6b305a90295375cd18fa7bbf7a48511a99ea6/doc/features/cold-region-on-demand-raft.md#L195-L208)与[分段读取](https://github.com/pingcap/ticse/blob/dec6b305a90295375cd18fa7bbf7a48511a99ea6/components/kvengine/src/ia/ia_file.rs#L612-L662) | 热库保持已验证的私有缓存，冷库释放线程、句柄和内存。同一 Scope、代际和根的并发唤醒共享一次恢复。按块校验并限速预取，首版仍检查完整根。新读逐次确认当前授权。A 验证 HEAD，B 用同组安全读屏障并绑定已应用快照 | 一千个等待者同时唤醒一库，随后撤权或更换 owner。只合并可复用的数据读取，不能共享授权结果 |
| [在线分支状态](https://github.com/pingcap/ticse/blob/dec6b305a90295375cd18fa7bbf7a48511a99ea6/doc/features/online_snapshot_branch.md#L3-L15)、[派生索引](https://github.com/pingcap/ticse/blob/dec6b305a90295375cd18fa7bbf7a48511a99ea6/doc/features/online_snapshot_branch.md#L265-L278)和[生命周期](https://github.com/pingcap/ticse/blob/dec6b305a90295375cd18fa7bbf7a48511a99ea6/doc/features/online_snapshot_branch.md#L420-L456) | 从完整提交切点固定快照，保留历史数据和物理对象，固定相同版本的 schema、排序规则与向量参数。无法证明派生索引同版本就清空重建。分支有新身份、新请求空间、新权限 | 分支途中删除源、GC、撤销、重建索引、重启。保留期限不能先于最后依赖释放。TiCSE 文档自身也列出未完成的上线验证 |
| [刷盘故障点](https://github.com/pingcap/ticse/blob/dec6b305a90295375cd18fa7bbf7a48511a99ea6/components/kvengine/src/flush.rs#L153-L177)与[组件职责](https://github.com/pingcap/ticse/blob/dec6b305a90295375cd18fa7bbf7a48511a99ea6/components/kvengine/MAINTAINER_GUIDE.md#L68-L89) | 诊断事件覆盖排队、执行、验证、打包、多数派提交、状态机批准、收养、回执和清理。暂停后杀进程，独立工具用归档与日志尾核对历史 | A 在 CAS 已转发后，B 在日志已经提交、计算尚未回执时杀掉进程。新节点须查出原结果或通过原身份关闭悬案，不能重跑含随机值的 SQL |

## 4. 发生哪些变化才值得转向 TiCSE

如果热点长期集中在单库，单机 CPU 或内存成为已证实的上限，且业务确实要求跨分片事务，先比较整套分布式 SQL 与自研分片协调的成本。跨机并行写同库还需处理全局唯一约束、二级索引、跨分片事务、恢复切点和网络分区。只换 WAL 组件解决不了这些问题。

ahadb 已选择多数派日志。普通热事务的前台对象调用为零，ACK 依赖有序提交、状态机批准和计算收养。若要进一步引入 TiCSE，先用同一 Mesh 事务比较全链路延迟、分片并行收益、恢复复杂度与最低常驻成本。不能仅凭 TiKV 和 ahadb 都使用 `raft-rs` 就推断它们具有相同的存储格式、事务语义或性能。
