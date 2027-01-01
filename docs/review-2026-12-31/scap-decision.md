# ahadb 的第一版能否直接从 SCAP 开始

2026-12-31 · 历史决策稿，首版同库并行写已明确为必选项，见 [ahadb v1 新提案](../ahadb-v1/README.md) · [本机与 CI 证据](scap-verification.md) · [SQLite 方案](sqlite-on-s3.md) · [Mesh 主库约束](mesh-decision.md) · [最初评审](README.md)

**建议把 ahadb 定位为 Agent 工作区的分布式云数据库，优先在 SCAP 主线上验证产品。** 在同一组织有权继续开发的前提下，维护一套存储内核。ahadb 可以负责面向应用的 API、租户管理、路由、工作区、分支、计量和部署。安排独立实验评估库内并行写事务。在选定更换执行引擎之前，保留 SCAP 的事务与故障语义作为验收基线。

用户已经确定 Agent 云数据库优先，目标包括多租户、多进程共享同库、AWS 和火山引擎，长期希望替代 Mesh 数据库。仍要一起决定的是同库写入需要并行到哪一层，以及为迁移 Mesh 愿意改多少应用代码。

**建议先用 Mesh 里的一个具体场景定位产品。** 一个团队在同一项目里同时运行多个 Agent。它们分头搜集素材，争领有限的执行名额，共享已提交的向量记忆，中断后知道哪一步已经完成。让团队按工作区授权、暂停、复制和回收这一组数据。Turso 已经把[低成本、按需创建大量数据库](https://turso.tech/blog/a-database-per-agent-how-turso-and-neon-give-different-answers)作为产品能力。ahadb 值得先验证的差异，是让多个有独立身份的 Agent 在同一库内安全协作、查证结果，并能落在 AWS 或火山引擎。这个方向仍需实际用户和成本数据验证。

## 1. 多个进程同时写，分三层验收

| 用户可观察的行为 | SCAP 主线 | 建议 |
|---|---|---|
| 多个 Agent 进程同时通过网络提交，同一工作区不丢写，冲突有明确结果 | 本次在一个 Linux 虚拟机上，每组 16 个独立 Node 进程，分别测共用身份和 16 个不同身份。合计 12 组调用时间重叠，192 笔原始并发写入全部确认 | 首版必须交付。跨主机客户端、热点压力、云端接管还需验收 |
| 同一库中两个写事务能同时处在执行阶段，改不同行能分别成功 | 当前每库单写入队列，SQL 串行。组提交可以减少发布次数。Turso 新引擎在本机两个连接上通过了不同记录重叠写入的对照 | 若这是上线条件，现有 SCAP 单独不能满足。把多版本并发控制（MVCC）与远端持久化的组合验证提到原型阶段 |
| 两个计算节点都可为同一库独立决定提交，分区期间仍可各自报成功 | SCAP 会拒绝非持有者。跨节点各写相同的主文件也不符合 [SQLite WAL 的使用条件](https://sqlite.org/wal.html) | 暂不承诺。先确定是否允许分区时拒绝写、如何处理冲突和唯一性，以及何时才可向外部工具确认结果 |

多台应用机连接同一服务，属于第一层。若希望多台数据库服务器都执行同一库的事务，并在联网时共同决定提交顺序，还要单独验证跨机冲突检测和故障恢复。第三层额外要求网络分区期间各自可写，唯一约束和不重复认领任务会变得更难保证。现阶段只推荐前两层进入验证。

推荐的共享单位是 **工作区**。同组 Agent 共享工作区和任务记录，各有独立身份。需要试验时，从一个版本分出隔离副本。跨租户的身份、配额、计费与必须同事务完成的全局约束，应先留在一个有明确事务边界的共享库里。

```text
多个 Agent 进程，分布在不同应用主机
      │  各自身份、参数、业务操作 ID
      ▼
接入服务 ─ 鉴权、寻址、限额、重试查证
      ├── 工作区 A → 节点 1 写入队列 + 受控读连接
      ├── 工作区 B → 节点 2 写入队列 + 受控读连接
      └── 工作区 C → 节点 1 写入队列 + 受控读连接
                            │
                新数据块、原始结果、请求身份
                            ▼
         所属地域的 AWS S3 或火山 TOS，条件发布每个库的 HEAD
```

这是目标图。现有 [SDK](https://github.com/ckanner/scap/blob/ed4e40e961b4365eb92355ec2053c6402cc537f1/sdk/node/README.md#L226-L272) 按可信端点列表查询当前写入实例。[控制器](https://github.com/ckanner/scap/blob/ed4e40e961b4365eb92355ec2053c6402cc537f1/README.md#L75-L81)已支持受信节点列表的版本更新和有限调度。面向用户的统一入口、故障后客户端自动刷新、弹性扩缩容和计量仍需交付。各库分配到不同节点可以横向扩展，单个热点库的写入上限仍要实测。

## 2. SCAP 已经覆盖了哪些难点

本次基线为 [`ckanner/scap` 主线 `ed4e40e`](https://github.com/ckanner/scap/commit/ed4e40e961b4365eb92355ec2053c6402cc537f1)。目前主线基于 [PR #16 的对象存储方案](https://github.com/ckanner/scap/pull/16)重建。旧 Raft 与 RocksDB 代码只在历史中。与[上一轮 SQLite 讨论](sqlite-on-s3.md)相比，最重要的新信息是现成代码已经实现并验证了多步提交和恢复路径。

| 能力 | 可继续使用 | 还要补齐 |
|---|---|---|
| 数据与提交 | [固定的 libSQL 内核](https://github.com/ckanner/scap/blob/ed4e40e961b4365eb92355ec2053c6402cc537f1/crates/scap-object-sqlite/Cargo.toml#L7-L12)采用私有本地执行文件。[普通写入在 SQLite 最终提交前拦截页变更](https://github.com/ckanner/scap/blob/ed4e40e961b4365eb92355ec2053c6402cc537f1/crates/scap-object-sqlite/src/gate.rs#L196-L214)。128 KiB 数据块、树、原结果和请求记录由同一个 HEAD 发布 | 新内核必须重新证明提交顺序和可恢复性。重写 SQL 文本作日志会遇到随机值、触发器和返回值不一致 |
| 写入权与接管 | [读 HEAD 及 ETag](https://github.com/ckanner/scap/blob/ed4e40e961b4365eb92355ec2053c6402cc537f1/crates/scap-object/src/lib.rs#L255-L268)、[校验实例并切换代次](https://github.com/ckanner/scap/blob/ed4e40e961b4365eb92355ec2053c6402cc537f1/crates/scap-object/src/lib.rs#L309-L343)。旧实例的迟到发布不能盖过新实例。本机故障试验得到 `FENCED`、412 和 `CONFLICT` | 显式接管与自动切换的可用性分开验收。节点就绪、库已激活、入口已切换是三个状态 |
| 多租户 | [请求认证、队列、读池和空闲回收](https://github.com/ckanner/scap/blob/ed4e40e961b4365eb92355ec2053c6402cc537f1/crates/scap-service/README.md#L184-L222)，库级读、写、管理授权。未授权身份、跨租户请求、只读身份写入均被拒绝 | 连接身份签发和撤销、配额计量、跨租户资源隔离、审计、异常租户限流。库级 ACL 不能代替业务行级授权 |
| 请求幂等 | [SDK](https://github.com/ckanner/scap/blob/ed4e40e961b4365eb92355ec2053c6402cc537f1/sdk/node/README.md#L33-L90)可保存请求、查询结果、显式取消。不确定时沿原请求身份查证。重复成功请求能取回随机返回值的原字节 | 每库每请求世代的 ID 由所有主体共享。建议网关按业务操作 ID 持久化分配及映射，按租户、库代次、主体、内容校验。保留期结束后不能靠换 ID 自动重做 |
| 快照和分支 | [保留根与独立恢复](https://github.com/ckanner/scap/blob/ed4e40e961b4365eb92355ec2053c6402cc537f1/crates/scap-service/docs/restore.md)。新库不继承源 ACL、写者或请求历史。删除源数据后仍可独立恢复 | 当前完整复制并重封装对象。要做到即时分支，还需跨库共享不可变块、权限和密钥边界、引用保护与垃圾回收联合设计。跨用户交接继续脱敏 |
| 计算与成本 | [本地执行文件可以丢弃](https://github.com/ckanner/scap/blob/ed4e40e961b4365eb92355ec2053c6402cc537f1/README.md#L148-L165)，空闲时可回收执行线程。强读重新校验远端状态 | 冷恢复要下载完整数据库并核查保留结果，缺按需读取。每次强读都访问对象存储。默认 10 GiB 是配额，不能推导冷启动时间或租户密度 |
| 客户端 | Node SDK、[认证 HTTP `POST /v1`](https://github.com/ckanner/scap/blob/ed4e40e961b4365eb92355ec2053c6402cc537f1/crates/scap-service/README.md#L130-L182)、参数与原子 SQL 批次 | 尚未提供透明的 `better-sqlite3`、Python `sqlite3`、`@libsql/client` 或 PG Wire 替换。首版建议保留原生 SCAP 请求身份，对应用另做简洁 SDK |

## 3. 怎样把同库并发做成产品能力

1. **应用进程并发提交。** 服务端按库排序。Agent 等待模型或外部工具时释放事务。加计数用 `UPDATE … SET n=n+1`。基于旧状态做决定时携带业务版本和条件更新，检查 `RETURNING`。后续 SQL 依赖前一步成功时，需在同一事务内用约束、条件或服务端操作保证，不能假设命中零行会自动回滚整个批次。
2. **先减少提交等待。** 16 个独立主体各提交一笔，本机有 192 次 GET、96 次 PUT，另加核验查询的一次 GET。单个主体把同样 32 条语句放进一笔事务，只有 12 次 GET、6 次 PUT，另加核验查询。可合并同一业务操作内的语句，跨用户不能这样处理。独立事务组提交[只合并连续同身份的请求](https://github.com/ckanner/scap/blob/ed4e40e961b4365eb92355ec2053c6402cc537f1/crates/scap-service/src/scheduler/group.rs#L24-L52)，多身份性能需要另测。不能让所有 Agent 共用管理员令牌来换吞吐。 在[小库延迟试验](scap-verification.md#L38-L60)里，给每个对象请求加 5 ms 等待时，一笔两条 SQL 的写入中位耗时由 20.45 ms 变为 175.53 ms。优先量清远程访问和排队各耗时多少。
3. **同时做一个较小的 MVCC 实验。** [Turso 新引擎](https://turso.tech/blog/concurrent-writes-in-practice)支持 `BEGIN CONCURRENT`。本机两个连接能先各改一行，再依次完成提交。对同一行的竞争出现了明确写冲突。[0.8.4 手册](https://github.com/tursodatabase/turso/blob/v0.8.4/docs/manual.md)把多进程 WAL 单列为实验能力。SCAP 用的是 libSQL 分支，换成 Turso 新引擎会改变 WAL 和提交路径。要证明两笔事务能在任一笔提交前都完成更新，成功版本与远端发布顺序一致，冲突方不会泄漏结果。继续测唯一约束、写偏差、DDL、权限变更、接管和断电恢复。
4. **按证据选择引擎。** 如果大部分时间消耗在远程存储，先优化不影响正确性的重复读取、并行上传独立对象和同业务批次。若业务必须支持重叠写事务，或同一个热库的 SQL 执行排队占主要耗时，才把通过故障验收的 MVCC 路径纳入发布。即使引擎允许并行写入，多个节点对数据库最新版本的决定仍须协调。

**为什么这会改变 Mesh 迁移。** 同一个项目有两条可领取的任务，只剩一个名额。用 Turso 0.8.4 做最小对照，即使把 `COUNT` 条件写到 `UPDATE` 内，两个写事务各自更新不同行时，20 轮都领取了两条。引入同一条配额记录并重试冲突后，上限 1 和 2 各 10 轮均符合预期。在原版 SQLite 上，先读、再独立提交也会超额，把条件放入写事务才守住上限。[80 轮结果](scap-verification.md#L88)说明必须按业务约束设计并发控制。这里没有运行原始 Mesh 任务代码，也未经过 SCAP。

## 4. 如何逐步替代 Mesh

| 顺序 | 业务范围 | 切换前需要证明 |
|---|---|---|
| 1 | 新的 Agent 工作区，共享记忆、小任务、隔离试验数据 | 开库与授权、跨进程读写、相同任务只有一个胜者、重复请求不多执行、全丢缓存可恢复。先验证新数据，保留既有 Mesh 作为基线 |
| 2 | Mesh 已有的会话 SQLite 账本 | 封装 同步读取端口（`../mesh/agent-component/turn/session-port.ts#L84-L101`）和提交边界（`../mesh/mesh-scale/session/journal.ts#L155-L221`），迁移配置及表结构检查。对比具体业务结果、日志序号、工具调用可见性与故障重放。现有 PG 持有者检查仍要衔接，不能让 PG 与 SCAP 分别确认同一会话写入 |
| 3 | 团队或项目的业务数据，向量检索、筛选与权限 | 以实际事务边界划库，建立异步客户端或服务端操作。用真实数据规模测带过滤的精确 Top-K、向量与关系行共同回滚、恢复和快照。之后评估近似索引维护成本 |
| 4 | 共享调度、身份、计费及剩余 PG 主库 | 对照[原始 PG 合同](mesh-evidence.md)。把行锁抢任务、advisory lock、通知、事务重试、在线迁移与特殊索引改写为可验收的操作。保留跨库唯一性、配额及资金约束的归属。须有数据校验和回退演练，再决定切换 |

会话实验只覆盖三次写入、两张表的读取和全新库初始化。原启动流程依赖 7 次 `PRAGMA`，逐一发送都被拒绝。排除这些调用后，固定全新库路径对应的 38 条初始化 SQL 和 3 个业务批次在真实服务中通过。旧版本升级的列检查、同步 API、PG 与对象快照的切换、完整 11 表应用回放还要分别验证。

**向量有一条较短的路。** 本次从 SCAP release 实际链接的 libSQL 归档直接执行 `vector_distance_cos`，512、1536 维均通过合成小样本。经 SCAP 发同名函数得到 `ENGINE`。[SQL 授权器](https://github.com/ckanner/scap/blob/ed4e40e961b4365eb92355ec2053c6402cc537f1/crates/scap-object-sqlite/src/sql.rs#L105-L221)没有开放该函数。优先在明确类型、维数、近零值、内存与时间上限后开放精确距离，验证恢复和隔离，再评估索引。当前证据无法推出 PG 的 pgvector 迁移和索引行为兼容。

## 5. 两云与启动顺序

- **两云同属第一轮验收。** 首版按每个工作区归属一个地域部署。AWS 用 S3 Standard 通用桶，火山引擎用 TOS 标准存储多 AZ。首版不另建 Raft 日志集群，确认后能否在单区域故障边界内恢复，依赖完整对象发布协议和实测结果。对象存储不可用时，新强读和新写不能靠旧缓存报成功。已发出但结果未知的提交必须用原请求查证。两条线分别验收条件创建、原 ETag 替换、读回校验、响应丢失、隔离旧写者、全量恢复、删除与回收。详见[两云故障清单](mesh-decision.md#L64-L89)。
- **TOS 有具体代码差距。** [SCAP S3 客户端](https://github.com/ckanner/scap/blob/ed4e40e961b4365eb92355ec2053c6402cc537f1/crates/scap-object-store/src/lib.rs#L134-L150)固定 `with_virtual_hosted_style_request(false)`。火山 [S3 兼容入口](https://docs.volcengine.com/docs/torch-object-storage/compatibility-with-the-amazon-s-3-protocol?lang=zh)要求虚拟主机寻址。先使寻址方式可配，并验证签名、桶域名、ETag、列举、删除。TOS [原生 PutObject](https://docs.volcengine.com/docs/torch-object-storage/put-object?lang=zh)列出条件头，兼容入口须重验。AWS 按[条件写合同](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html)实测。禁止退回无条件覆盖。
- **先完成一次真实业务闭环。** 两个 Agent 并发认领同一任务，一个成功。提交后模拟回包丢失和旧实例复活，通过原请求取回结果。把所有计算节点关掉，从空缓存恢复，再按标签查到同一条向量记忆。记录每步的成功率、p95/p99、首读等待、请求数与成本。团队给出上线预算后再做容量承诺。
- **仓库边界。** [SCAP README](https://github.com/ckanner/scap/blob/ed4e40e961b4365eb92355ec2053c6402cc537f1/README.md#L240)说明许可证仍待维护者决定。若两者由同一团队维护，优先在原仓推进内核，让 ahadb 成为产品入口。跨主体复制、对外分发或改许可证前先明确授权，可参考 [GitHub 仓库许可说明](https://docs.github.com/en/repositories/managing-your-repositorys-settings-and-features/customizing-your-repository/licensing-a-repository)。

## 6. 对原两份 RFC 的影响

若选择这条路线，两份 Draft 建议留作 PG 方向的历史对照，另定 SQLite 产品合同。以下变更尚未写回 RFC。

| 决策 | 保留的目标 | 需要调整的设计 |
|---|---|---|
| [架构与分层](../rfc-0001-architecture.md#L10-L136) | Rust、按数据库扩展、可丢弃计算节点、多租户 | 用 SQLite 方言、服务端执行和显式事务批次替代首版 PG Wire、SlateDB、独立 SQL 执行器与行级 KV 编码。计算可以使用私有临时盘。不能宣传活跃库完全不使用磁盘 |
| [事务与向量](../rfc-0001-architecture.md#L166-L229) | 已确认数据可恢复，关系行与向量一起写入和回滚 | 普通事务与独立事务组提交分别定义本地可见时点。确认前须远端接受 HEAD 并完成本地发布或收养。载荷上传成功还不够。[SCAP 已有的错误与查证约定](https://github.com/ckanner/scap/blob/ed4e40e961b4365eb92355ec2053c6402cc537f1/crates/scap-service/README.md#L176-L182)应进入 SDK 合同 |
| [跨云与阶段计划](../rfc-0001-architecture.md#L230-L290) | 断网与故障模拟、双云部署、快照和隔离 | 两个目标后端各跑一套验证。首版从保留版本创建独立副本，明确等待时间。按需加载、零拷贝分支、连续历史和跨地域容灾各自验收 |
| [接口与验收](../rfc-0002-module-interfaces.md#L144-L251) | 稳定类型、错误分类、可测试的时间与故障边界 | 第一批接口定义工作区、独立身份、读、事务批次、原请求查证、撤权、恢复和配额。[验收脚本](../rfc-0002-module-interfaces.md#L590)改成多进程 Agent 业务场景，PG 驱动留在迁移基准中 |

**一个容易漏掉的 Agent 场景。** 任务执行到一半，模型在几个小时后恢复。SCAP [默认每个请求世代最多 4,096 条、256 MiB 原结果，保留当前及两个已关闭世代](https://github.com/ckanner/scap/blob/ed4e40e961b4365eb92355ec2053c6402cc537f1/README.md#L150-L165)。[查证状态](https://github.com/ckanner/scap/blob/ed4e40e961b4365eb92355ec2053c6402cc537f1/sdk/node/README.md#L583-L587)不保证保留固定天数。若任务需要跨天恢复，在同一笔业务事务里保留操作 ID、任务版本、执行结果或待投递事件。投递端使用外部服务认可的幂等键或主动对账。仅凭数据库的一次提交，无法消除外部调用成功后进程崩溃导致的重复投递。

**首版验收用两个 Agent 的一次任务竞争。** 两个进程都先读到版本 7 的待办任务。A、B 分别提交带旧版本和待办状态条件的更新。只有一个请求的 `RETURNING` 带回新版本，另一个收到零行并重新取任务。若还要同时写待发送事件，插入语句必须依赖本次胜者的操作 ID，并对该 ID 施加唯一约束。业务方应把胜负判断放在服务端受控的操作里，只有能信任其执行任意 SQL 的主体才获得数据库写权限。测完这一步，再测两人各写不同任务时的等待时间。这两个用例可以分别决定正确性和引擎并行度。

**资料纠偏。** [SCAP SDK 文档](https://github.com/ckanner/scap/blob/ed4e40e961b4365eb92355ec2053c6402cc537f1/sdk/node/README.md#L98)的快照段落仍写着独立恢复属于后续阶段。主线[恢复接口](https://github.com/ckanner/scap/blob/ed4e40e961b4365eb92355ec2053c6402cc537f1/crates/scap-service/docs/restore.md)和本次 7 个运行场景均显示 S2 已可操作。直接使用仓库时还应区分[旧接管和持久计划](https://github.com/ckanner/scap/blob/ed4e40e961b4365eb92355ec2053c6402cc537f1/README.md#L171)，不要把旧接口的演示写成所有版本的操作手册。

**当前建议进入产品原型验证。** 建议首版允许多个应用进程并发提交，库内按一个有权实例发布，库间分布式扩展。同步验证并行事务原型。如果必须让不同进程直接打开同一个可写文件，或多个节点在断网时各自独立确认写入，就需单独选型，现有主线没有交付这类保证。原始两份 RFC 仍是历史设计，是否重写、仓库如何命名以及何时迁库留待本次讨论。
