# 共享日志、状态机与高可用协议

2027-01-01 UTC · [总方案](README.md) · [组件](components.md) · [执行器](transactions.md) · [归档恢复](storage-lifecycle.md) · [热库合同](hot-writes.md)

**目标协议和逐步验证。** 这里细化[提交协议第 5 节](commit-protocol.md)的提交协议 B。当前 A 仍按原合同工作。以下字段和伪代码用于确定语义与评审故障顺序，本地 T20–T21 已有候选实现，尚无对外发布的磁盘格式或运行中的 B 服务。

### T20 当前证据

[本机日志卷](../../crates/cloud/raft-io/README.md)为每个物理组保留已提交前缀和未提交尾部。只允许从未提交位置替换冲突后缀，条目与进度写入同一非空同步批。[检查点见证](../../crates/cloud/checkpoint/README.md)在其后同步独立文件，原子改名，再同步目录。见证出现不一致就隔离卷。元数据、卷及组的身份均来自外部分配器。此处的见证是本机进度，不等同对象归档切点。

- [日志恢复](../../experiments/raft-io-restart/README.md)和[见证恢复](../../experiments/checkpoint-restart/README.md)分别通过真实进程终止与重开。独立可信期望可识别整份卷回滚，本地两份数据同时回滚时仅靠自己无法识别。不得把打开成功视为旧节点已隔离。
- 首轮保留全部历史，最多 1,024 个实际日志组。写路径有额外文件及目录同步，暂未证明性能或长期成本。设备掉电、外部隔离、跨区多数派和业务授权分别验收。没有利用对象服务 A 的 HEAD 替代此协议。

### T21 当前证据

[固定三投票副本](../../crates/cloud/consensus/README.md)按组串行驱动 Ready 和 LightReady。一次事件中的响应在本地持久、连续应用和读状态检查全部成功后才交付传输。强读关联一次性的启动标识、序号和任期，验证 Safe ReadIndex 和实际应用位置。失去多数派时本地看到的 leader 或 ready 均不足以确认成功。网络驱动须把已认证的对端身份与包体分开传入。

[三进程回环](../../experiments/consensus-network/README.md)覆盖第一次选举、无多数派、被暂停的旧主、延迟响应、提交前杀死跟随者、整组重启和丢失卷。此处不支持动态成员、快照或日志截断。执行器与权限的提交链另由 T22 验证。

### T22 当前证据

[事务适配器](../../crates/cloud/transaction/README.md)把同组的安装摘要、逻辑前态、成员身份、物理偏移、增量及原始回复绑定到单条命令。三个副本从同一份已核对镜像开始。只有当前已授权的执行负责人可在本任期就绪时准备事务。每次答复经当前权限和一次性读屏障复核。若账本已经批准但物理应用失败，隔离并按已提交前缀恢复。禁止从本机终态推断客户端已收到响应。

[三进程实验](../../experiments/transaction-restart/README.md)中一次失联的旧主提案被覆盖，另一次未提交的尾记录在全组重启后获得批准。网络观察在两种情况下都不足以判定终态。此处一个日志组只服务一个库，未验证动态成员和长期运行。

## 1. 谁决定什么

| 实体 | 决定范围 | 不能做的事 |
|---|---|---|
| 区域目录组 | 唯一名字与不可复用身份的映射、期望放置、分配额度、迁移意图、管理进度 | 不得单独授权任意节点写某库，不靠 DNS 迁移 |
| 数据日志组 | 所属库的有序命令、当前负责人、授权、请求终态、逻辑根、归档证据、保护与生命周期 | 不运行用户 SQL，不在 apply 中查桶、等待 KMS 或调用外部服务 |
| SQL 负责人 | 一个库一个有效 owner，多线程执行，生成已验证候选，提供已批准的快照 | 不凭本地 COMMIT、租约、时钟或 leader 身份直接回执 |
| 投票副本 | 每组 3 个，分布在同地域不同 AZ。每个有独立盘。一个物理节点可以承载多个组 | 不把同机多个进程计作独立故障域。磁盘更新失败的节点不能确认复制 |
| 归档与恢复进程 | 验证已决定前缀，准备分段、检查点、复制、重放与校验报告 | 不向组外宣布新的提交末端，禁止靠最大对象编号恢复最新库 |

假设投票者和受信服务按协议工作，覆盖进程终止、网络分区、消息延迟重复、节点失效、单 AZ 永久丢失和可检测的损坏。持久卷必须履行成功同步写的合同。多个卷同时谎报持久、任意恶意副本、共同软件缺陷和整地域永久损失需另设防线。任何损坏都不允许靠少数派自行重建一个可写集群。

### 作用域、命令与顺序

```text
Scope      = (deployment, tenant, database, branch, incarnation, data_generation)
Location   = (group_id, group_incarnation, placement_epoch)
Authority  = (owner_id, owner_epoch, acl_version, policy_epoch, schema_version)
LogPos     = (group_id, group_incarnation, index, term)
DataCut    = (scope, published_cut, recovery_root)
EventPos   = (scope, published_cut, member_ordinal, event_ordinal)
RequestKey = (scope, subject, request_epoch, request_id)
```

- `scope` 标识数据身份，重建同名库、恢复为新库和新分支分配新身份。物理基线轮转、接管和同库跨组搬迁保留该逻辑身份。`placement_epoch` 解决跨组迟到，`owner_epoch` 解决计算换主，Raft term 解决日志 leader 更换，业务 fence 解决会话持有人更换。四者分别递增，不能互相代替。
- 在同一组代内以连续 index 排序，term 用于核对历史。每库的 `published_cut` 仅在整组业务包获准时加一，包括确需保留结果的空增量。取消、权限、无操作、拒绝和维护也推进日志应用进度，未必产生数据切点。对外游标不显示跨租户的物理序号。
- `request_id` 加作用域、主体和请求代定位一次尝试。请求指纹绑定类型化业务输入，属于同一键的内容校验。业务 `operation_id` 是另一个去重维度，跨尝试仍稳定。查证、退休、业务动作和控制命令的寿命不同。
- 身份、序号和代均不回绕。不认识的关键版本、必需字段、超界长度、重复键和非法枚举不允许默默跳过。已提交字节无法解析属于副本故障，隔离并恢复，不能编造业务拒绝继续推进。

## 2. 一笔命令何时成功

```mermaid
sequenceDiagram
  participant C as Agent
  participant W as SQL 负责人
  participant L as 日志 leader
  participant V as 另两个投票副本
  participant B as 归档池
  C->>W: 带身份的有界事务
  W->>W: 快照与预留，并发执行，封组
  W->>L: SubmitGroup，含实际增量与原结果
  L->>L: 持久化本地 Ready
  L->>V: 复制日志
  V-->>L: 持久写入后才回复
  L->>L: Raft 推进 commit，确定应用并持久化
  alt 获准
    L-->>W: 命令摘要、已批准切点和回执
    W->>W: 核对并发布完整应用视图
    W-->>C: 原结果和版本
  else 前态、授权或身份失效
    L-->>W: 拒绝及可查证状态
    W->>W: 隔离并丢弃候选
    W-->>C: 终态或待查证
  end
  B->>L: 独立读取已决定前缀
  B->>B: 条件创建与完整核验
  B->>L: 带前态的归档证明
```

图示采用保守的落盘后发送，后台活动可与任意前台步骤重叠。**逻辑决定**由已提交前缀唯一确定。leader 必须把它应用出来才能判断这条命令是否获准。正常配置三投票者中至少两个持久副本，遵循[Raft 当前任期规则](https://raft.github.io/raft.pdf)。联合配置分别满足两边的多数派。`commit_index >= proposal_index` 仍须核对实际条目的任期、命令摘要、成员和状态机结果，旧提案可能已被同位置的新条目覆盖。

**对外成功条件**同时包括有效的持久多数派提交、确定性批准、应用账本持久化、计算端已收养正确切点、当前主体有权接收结果。回包途中断连是结果未知。失去多数派不能发起新的成功决定或新强读。已批准决定不能因计算节点不可用而撤销。

## 3. 每组驱动和持久化

第一轮沿用[旧串行驱动的验证顺序](https://github.com/ckanner/ahadb/blob/4cd99eb3ce404dfa26a8df2536d881f078c9c809/crates/scap-raft-driver/src/lib.rs#L605-L690)。每组一个事件循环独占 RawNode，独立组可并行，慢组的同步 I/O 交给有界磁盘线程。等待完成的同组不得并发推进 RawNode。选举时钟、心跳、快照、复制与业务队列分开计费。有界队列满要显式拒绝、报告网络失败或让上游背压，不能伪造传输成功。

### 持久存储布局

每个卷由一个分配器管理。每个数据库目录实例只由一个本地进程打开。以 `group_incarnation` 分隔键，按固定宽度编码序号并校验范围。磁盘写入成功含原生持久化完成。日志节点首选[修复后 Raft Engine](versions.md)的非空同步 LogBatch。下表是逻辑键族，只有日志与有界元数据适合直接放入 Raft Engine。大回执、权限、配额和数据根用受保护的状态机快照与确定性尾段重建。若用单 RocksDB 对照，可用原子 WriteBatch。跨目录按先日志、后状态与 applied、再安全裁剪的顺序分别持久，不推定跨引擎原子。

| 键族 | 内容 | 原子边界 |
|---|---|---|
| `node / group` | 集群和副本身份、格式、初始化标记、安装代、被移除墓碑 | 新盘显式引导。无法证明身份和安装代就拒绝加入 |
| `raft / entry / index` | term、类型、命令完整字节与校验，末端及截断点的 index / term | 同一批覆盖未提交冲突尾、追加新条目和相关 HardState，绝不覆盖已提交前缀 |
| `raft / hard` | term、vote、commit 与日志边界 | 发出依赖这些状态的消息前持久。任何 commit 均不能指向缺失条目或未安装快照 |
| `apply / meta` | applied、当前 ConfState、状态版本、归档和保留进度 | 同批写入本轮所有受影响键，不能先写 applied |
| `db / scope` | 当前负责人、ACL、schema、基线、切点、根、可恢复尾部索引、保护引用、预算 | 同一决定的元数据、账本和变更索引原子写入。重放无需访问对象存储 |
| `receipt / op / control` | 请求终态、指纹、原结果或被保护的完整位置、业务去重、管理回执、退休边界 | 即使物理日志回收后，存活请求仍有可验证原结果。热库保留本地查证能力 |
| `install / snapshot` | 快照清单、校验、安装代、配置及已生效指针 | 先持久化完整依赖，再原子切换指针。半成品不能参与启动 |

### Ready 顺序

依据 [Ready 的约束](https://github.com/tikv/raft-rs/blob/975ce718a4116b43a9491d90292bb4183f1c65d4/src/raw_node.rs#L479-L487)、[两类消息](https://github.com/tikv/raft-rs/blob/975ce718a4116b43a9491d90292bb4183f1c65d4/src/raw_node.rs#L180-L231)和 [advance_append 的实现](https://github.com/tikv/raft-rs/blob/975ce718a4116b43a9491d90292bb4183f1c65d4/src/raw_node.rs#L654-L720)。首版按如下保守顺序做故障验证。

1. 恢复已持久的身份、HardState、ConfState、快照 index / term、连续条目、applied 和状态机，再构造 RawNode。核实 `snapshot_index <= applied <= hard.commit <= durable_last`，其中 `durable_last` 包含有效快照覆盖点。缺失、倒退或未知格式先隔离。未完成安装按持久指针选取上一份完整状态或继续受控安装。别把最长尾部当已提交。
2. 调用 `has_ready / ready`。保存普通消息、持久后消息、ReadState、已提交条目、快照和必要的元数据。直到对应 Ready 交还，不调用能修改该实例的 `step / propose / campaign / tick`。排队但不阻塞其他组。
3. 完整验证待装快照，持久化所需的快照、冲突尾修正、条目和 HardState。开启 WAL 与同步屏障，检查原生写入结果和文件系统错误。首轮包括仅变化 commit 的路径也持久化。无持久变化的心跳不额外写空批。底层接口返回不明时立即停用该实例，不原地重试并发消息。
4. 保守版在第 3 步完成后才放行普通消息和 `persisted_messages`。调用 `advance_append(ready)`，接收 **LightReady**。若它带来更高 commit，先纳入下一个同步批，收集新消息和新提交条目。不能只处理第一次 Ready，也不能用 `advance()` 提前宣布应用完成。
5. 将两处已提交条目按连续 index 应用，包含空条目、拒绝、配置变化。在同一个原子批保存业务变化、请求与管理回执、ConfState、applied 以及需要推进的持久 commit。配置变化调用库的 [apply_conf_change](https://github.com/tikv/raft-rs/blob/975ce718a4116b43a9491d90292bb4183f1c65d4/src/raw_node.rs#L403-L408)，写失败必须停止并从持久状态重开。apply 若分批，每批仅声明实际完成的前缀，不能越过空洞。
6. 确认第 5 步已持久才调用 `advance_apply_to(last_applied)`。释放相应 LightReady 消息，处理已达水位的读和等待者。若已换主或 proposal 身份不符，先查证。循环清空可处理 Ready。报告不可达与快照传输完成或失败，发送队列不代表对端已落盘。
7. 首轮不启用 `advance_append_async`、未持久先应用、lease read 或跨组异步依赖。后续只在保留持久顺序、故障样本和端到端可比性的前提下，分别测合法消息提前并行、跨组 WriteBatch 和流水线。同步落盘两阶段的实际开销须单独报告。

[配置](https://github.com/tikv/raft-rs/blob/975ce718a4116b43a9491d90292bb4183f1c65d4/src/config.rs#L80-L141)显式设置 `pre_vote=true`、`check_quorum=true`、`ReadOnlyOption::Safe`、`max_apply_unpersisted_log_limit=0`。设置非无限的未提交字节、消息大小、流控窗口、ReadIndex 等待空间和每轮应用预算，确保合法最大命令可被接收和推进。心跳、随机选举区间通过实测跨 AZ RTT、盘尾延迟、runtime 停顿和误选举率选取。一个起测点是 100 ms tick、1 tick 心跳、10 tick 基础选举超时，不能把这个值当成 1 秒接管保证。

### 崩溃后先证明什么

| 最后可见动作 | 恢复时的判断 |
|---|---|
| 仅收到客户端提案或发出 RPC | 没有成功依据，先查证。未提交尾可能被覆盖 |
| 某副本已持久新条目，尚未同步提交进度 | 重建日志交由共识确认前缀，不将本地长度当 commit |
| commit 已持久，应用未完 | 从 durable applied 下一条重放。应用记录和结果原子持久，重复启动不能二次计费 |
| 应用成功，未通知 SQL 或通知丢失 | 原请求和增量已在有效历史，重建或补应用。新计算节点核对后才能给出原结果 |
| 快照写了一半或配置刚变 | 按已安装代和持久配置恢复。联合状态不得自选一边，未生效快照不能使日志被截断 |
| 文件不同步、写盘出错或验证不清 | 副本停止投票和提供读取服务，由其余有效副本按协议修复。无法形成多数派就停写 |

## 4. 确定性状态机

复制层负责把同一命令送给所有副本。应用层只读已提交状态与命令中的规范字节。认证入口证明调用者身份并绑定请求，数据组复核当前策略代、主体权限和写权。执行器是受信的 SQL 正确性边界。日志组验证来源、包结构、摘要、条件和已登记业务护栏，**无法仅凭帧哈希证明 SQL 或行级约束正确**。因此未支持约束必须由执行器和服务入口共同拒绝。

```text
apply(SubmitGroup g, state s):
  require well_formed(g), known_format(g), complete_payload(g)
  if !current_scope_location_owner(s,g) or !active(s): reject
  if !current_policy_schema_base_profile(s,g): reject
  if !unique_members_and_operations(g) or !complete_frame_mapping(g): reject
  for m in g.members:
      if !authorized_now(s,m) or !open_request_window(s,m): reject
      if has_terminal_or_mismatched_identity(s,m): reject
      if conflicts_with_business_key_or_guard(s,g,m): reject
  if !within_replicated_limits(s,g) or !valid_chain(s,g): reject
  cut = checked_increment(s.published_cut)
  return atomic_install(cut, root, delta_index, receipts, ops, events, usage)
```

`require` 涉及已提交记录无法解析或完整性破坏时停机修复。可识别但语义过时的命令用确定的拒绝原因推进应用进度。`reject` 不改变业务根，不覆盖既有请求终态。重复提案通过原身份查证，不能因 index 增长产生新回执。已封组内同时包含已有结果和新尝试时整包拒绝，不允许移除旧成员后拼接日志。按原授权逐个分类，仍无终态的尝试需显式关闭后才能宣布终止。

校验的预算分两层。每台机器在写盘前负责本地物理安全，执行器在开始前预留最坏费用。副本 apply 只判断已复制的额度、逻辑大小、分配代和命令上限，不能用当前可用磁盘字节作业务判定。否则同一 index 会被不同副本应用成不同结果。[物理预留细则](hot-writes.md)还覆盖同卷多组和新 leader 对账。

### 有序控制操作

| 命令 | 验证与原子效果 |
|---|---|
| `FenceOwner / ActivateOwner` | 以当前放置和 owner 代为前提。先抬代并冻结写入，接管者验证切点、授权和依赖后再激活。激活期间的控制变更需重新核对 |
| `ChangeACL / SetPolicy / Disable` | 更新权限与世代。抢在旧命令前落地即阻止旧命令。旧请求内容不能由刚被撤权的主体取回 |
| `Cancel / CloseAttempt` | 已有终态时返回该终态允许披露的部分。否则原子安装永久有效到退休边界的屏障，拒绝迟到旧请求 |
| `RetireWindow / AdvanceControl` | 验证窗口关闭条件、审计和保留期限。推进不可回退的下界再回收单条回执。过期控制身份不能重做 |
| `ArchiveVerified / InstallBase / Pin / Release / ClaimGC` | 检查之前的归档水位、历史根、保护集合及版本。后台完成时间不决定顺序 |
| `FreezeMove / Import / Activate / Drop` | 严格匹配迁移 ID、源目标、代和完整包，永久拒绝已交出写权的旧路由。删除先写墓碑 |

**管理操作单独设窗。** 以 `(scope 或 group, admin_epoch, revision, op_id, fingerprint)` 做幂等。每个管理域严格递增 revision，旧代不可复用。进行中的操作保留状态和回复，确认结束且满足审计保留后压成单调退休下界。禁止 FIFO 删除仍可重试的身份。长迁移、成员变更和 GC 保护未解开前不得退休其证明。普通管理队列、修复、取消和选举各有独立预留。复现[旧原型整组 4,096 条上限](components.md)并连续跨过多轮，检查单租户无法耗尽其他库的恢复通道。

## 5. 强读不能只等一个数字

1. 新请求到达，解析当前身份和 scope。可以收拢一批**已经到达**的读，再向当前组发一次 `ReadIndex`。屏障发出后才到达的读不能搭这趟车。每批都有不可复用的非空 context，含组代、进程代、请求序号和任期关联信息。
   - `/readyz` 只用于选择尝试节点，返回后角色仍可变化。[旧版实测](raft-replay.md)中曾在后续成员 GET 收到 409。只读路径收到明确的失权或路由失效时，在原 deadline 内重新发现并发起新屏障，新 context 不可沿用旧票。超时对外明确不可用，原始尝试保留在测量中。写和配置变更必须先按原身份查证。
2. 一律使用 Safe 读。确认新 leader 已提交本任期条目。调用 [read_index](https://github.com/tikv/raft-rs/blob/975ce718a4116b43a9491d90292bb4183f1c65d4/src/raw_node.rs#L769-L780) 后还需取得匹配的读水位。处理[刚当选时可能丢弃或暂存](https://github.com/tikv/raft-rs/blob/975ce718a4116b43a9491d90292bb4183f1c65d4/src/raft.rs#L2229-L2297)的请求。超时、未知上下文、换主、队列满和取消都不能发出有效票据。需要重试时生成新屏障。
3. 收到匹配的 `ReadState(index, context)` 后等日志状态机 `applied >= index`。在状态机的一致视图上取实际已应用位置、当前库身份、ACL、根、业务切点和允许的读者。若用更新状态，所有字段必须来自同一或可证明兼容的新视图。只读本地 `published_cut` 会错过不增加数据切点的撤权。
4. SQL 节点验证当前路由与票据，在同一发布闸门固定目标快照，等待其达到确定的库内根以及客户端的 `min_cut`。不能让较新 SQL 视图搭配旧策略。目标视图已释放时重取新屏障，不能退回旧根。查证和 watch 同样检查授权。无结果与无权限分开处理。
5. 一次有界读取以屏障后选定的一致视图为准。读和撤权重叠时允许在线性化点决定先后。撤权已完成之后发起的请求必须拒绝。持续流分批复核，撤权时关闭剩余输出，已返回的数据无法追回。需更严格的“撤权响应后不再出任何旧字节”时必须加入流排空屏障。
6. 没有多数派时不能以缓存 leader、最新路由、本地时间或 `min_cut` 继续新强读。强读针对已发布视图的先后关系，不等于所有并发读写事务均可串行化。

## 6. 维护与故障接管

### 计算节点故障

`Active(e) → Fenced(e+1) → Restoring → Active(e+1)`。探活或租期仅触发尝试，由数据组比较并推进所有权。失效 owner 的旧写、租约续期和派发凭证不能在新 fence 之后获得成功。先确定所有已批准决定，使用热备或完整恢复链补到相应末端。校验业务 fence、ACL、请求、游标、向量和 outbox 后再激活。若旧 owner 已提交但回复在路上，查证原结果。换 owner 不会重设业务幂等窗口。

### 投票成员替换

- 从健康三票 `{a,b,c}` 换出 `c`，先以新 ID 和新卷加入 learner `d`。只允许一项在途配置变化，检查当前配置、目标故障域、可用性和容量。同步经验证快照、日志和状态，必须追齐预定切点并持续跟上前台速度。
- 通过受支持的 `ConfChangeV2` 进入联合配置，旧集合 `{a,b,c}`、新集合 `{a,b,d}` 各要求两票。`{a,c}` 只有旧多数，`{b,d}` 只有新多数，都不能独自决定。待联合状态持久、双方健康后提交退出联合配置，再移除旧身份。记录联合重启、换 leader、旧盘重连和快照包含 ConfState 的情况。
- 复制成员的传输身份、集群根、配置和目标 ID 必须相符。丢盘的节点不能沿用已有 ID 作为全新投票者重新加入。不能把路由改动当成员变更。少数派模式下禁止强行缩容、把过期副本自举成原集群。确需灾备时走[新身份恢复](storage-lifecycle.md)。

### 数据库跨组搬迁

首版允许有计划的停写。工作区迁移与 Raft 成员替换是两条流程。源组和目标组各自有多数派，互不共享物理 index。

| 步骤 | 已持久证据 | 失败后的安全动作 |
|---|---|---|
| Prepare | 目录登记唯一 move ID、源与目标组代、下一 placement epoch，目标占位不可写，纳入授权变更集合 | 源组尚未冻结时可有序撤销，先使目标占位无法激活 |
| Freeze | 源提交不可逆写权交出记录，绑定目标、代、最终根、请求窗口、控制进度、权限与保护 | 旧组拒绝业务、取消及一切会改变迁移内容的旧命令。读和查证转入受控模式，不能因超时自行解冻 |
| Copy | 固定受保护基线和连续尾，连同活跃请求、终态、业务去重、游标、保护、密钥和策略完整验证。传输按块可重入 | 重试同一迁移，不开放任何新写。桶不可达时暂停依赖桶的复制 |
| Import | 目标从受信组服务强读核实已提交的源记录与唯一授权。带版本的接入凭据绑定源、目标、迁移、摘要、代，禁止任意客户端伪造 | 外部验证在提案前完成。目标状态机只验确定的授权凭据、当前目录约束与本地状态。证据不足时继续不可写 |
| Activate | 目标已应用、当前策略屏障已追齐，原子激活新放置代和新 owner。目录最后切路由 | 若已激活而切路由失败，旧入口拒绝或重定向，目标可接受合法新代。恢复按 move ID 查两边的已提交事实 |
| Retire | 目标已承接所有保留责任，来源证明和必要墓碑保留，源端才释放复制保护 | 需要回迁也走新代。不能重新启用原路由和旧盘 |

源冻结之后的撤权先阻止受影响的访问，再同步到待激活目标。任何生效中的全局禁用或策略变更仍须满足[授权合同](service.md)，不能用导入的旧 ACL 复活账号。首版若无法实现该跨组证据链，就只开放单组内的负责人接管和经验证的成员替换，禁止自动跨组负载搬迁。

**必须验证**同一 index 被覆盖、持久后消息提前、遗漏 LightReady、应用后宕机、延迟 ReadIndex、换主后旧票据、联合状态丢盘、热备落后、半迁移及全组无多数派。详见[设计评审](review.md)。当前这些新协议的实机验证均为 **NOT_RUN**。
