# Mesh 的落点与迁移条件

[ahadb 方案](README.md) · [提交协议](commit-protocol.md) · [原型实验](evidence.md) · [PG 评审](../review-2026-12-31/mesh-decision.md) · [PG 对照实验](../review-2026-12-31/mesh-evidence.md)

**目标是逐步替换 Mesh 的数据库。第一条真实业务线建议选工作区内的 Agent 协作与会话事件，先让现有系统和 ahadb 产生可核对的结果。** 当前主库仍承担 PG 的强语义。替换完成要以业务行为、回放和回切演练签字。改连接串无法迁移这些约定。

取样本地 `../mesh` 的 `4336f2e989b30bd3e3e1d0b2685871b42ae273ce`。本地记录的 `origin/main` 是 `065b9ccd7ffa177a70dd0ca6053cc62f136006f1`，领先 192 个提交。比对 `mesh-scale/`、`agent-component/turn/{session-port,agent-inbox,session-read-model}.ts`、`modules/mesh-bgm-library/` 和 `shared/dbclients/` 无差异。未将其外推为所有业务模块或线上版本相同。实验只用本地合成数据。

## 1. 第一个端到端验收场景

三个独立进程共享一个工作区库。A、B 同时更新不同任务、写入事件和记忆，C 读已发布版本。再让 A、B 竞争同一个任务或同一个名额，主动中断一个请求，接管执行节点。最终能证明以下结果。

1. 第一组两笔事务在提交前均有独立写入，两个有效结果均可恢复。C 只能看到完整发布前或发布后的快照。
2. 第二组只有一个任务取得唯一名额。失败方得到可解释冲突或无候选结果。胜者的操作记录、任务版本、配额、outbox 和向量处于同一次提交。
3. 工具调用以业务操作 ID 为幂等键，工具不可用时任务可暂停。丢回包后旧请求可查证，重启的 Agent 不重复收费或派发。
4. 旧主复活后无法写入或续租。清空计算盘，使用对象存储重建，业务记录、原结果和过滤后的向量排名一致。恢复后从已消费游标连续收取事件。
5. 从完成版本创建独立分支。子库可修改记录，父库保持原状态，源端回收不能让子库丢数据。子库沙盒没有真实的外部派发权。

## 2. 适配会话 SQLite 的实测差距

从 SessionSqliteFile（`../mesh/mesh-scale/session/session-store.ts#L1094-L1108`） 的真实新库路径提取 SQL 和绑定参数。复核 0.8.4 的 Node 连接，使用显式 MVCC 和 FULL。仅在独立实验中改写语句。Mesh 工作树未修改。

| 实验阶段 | 实际结果 | 进入迁移的要求 |
|---|---|---|
| 默认初始化 | 启动序列下标 41 的 `WITHOUT ROWID` 被拒绝 | 转换委派关系表（`../mesh/mesh-scale/session/session-store.ts#L528-L533`）及派发记录表（`../mesh/mesh-scale/session/session-store.ts#L581-L586`） |
| 打开实验开关 | 下标 42 的子索引仍不支持 | 普通 rowid 表保留所有键、非空要求和二级索引。不能依赖物理 rowid 的排序与旧版相同 |
| 仅去掉两处 WITHOUT ROWID | 第一次普通文本消息触发 `malformed JSON` | 部分索引（`../mesh/mesh-scale/session/session-store.ts#L492-L496`）需要让 JSON 函数的输入本身有条件保护，不能指望其他 WHERE 项先过滤 |
| 诊断性去掉特定部分索引 | 37 条初始化语句、5 条表结构查询和 6 条绑定写入通过 | 仅用于定位，不能作为交付版本 |
| 条件保护并保留索引 | 38 条初始化语句、5 条表结构查询和 6 条绑定写入通过。3 笔批次重开后核对消息 2 行、日志 3 行 | 另外两条配置 PRAGMA 由实验显式设置。旧库升级、同步调用、全表回放和服务授权仍需单独通过 |

拟议的局部改写先把不符合消息类型的输入置成 SQL NULL。相同表达式同时用于部分索引和读取谓词。对于理应携带 JSON 却格式错误的用户记录，需明确拒绝或隔离，不用默认空对象吞掉异常。

```sql
json_extract(
  CASE WHEN message_type = 'record' AND role = 'user' THEN content END,
  '$.metadata.mesh.origin'
)
```

从 AgentInbox.pending（`../mesh/agent-component/turn/agent-inbox.ts#L321-L334`） 和会话读模型（`../mesh/agent-component/turn/session-read-model.ts#L438-L445`）直接提取两条 SELECT。对 9 条合成记录和 3 次消费状态更新，对比原生 SQLite 和候选引擎。覆盖普通文本、非用户记录、不同线程、已消费、消费撤销、相同位置及时间的稳定主键排序。在初态、更新后、重开后三个阶段，两条查询的原版与改写版共 12 项投影都相同。原查询走较宽的 `message_record_user_thread_position` 并排序，改写后使用 `message_record_step_inbox`。小样本的计划差异不能折算成提速倍数。

## 3. 不能原样搬过去的日志游标

Mesh 的本地日志（`../mesh/mesh-scale/session/session-store.ts#L387-L393`）使用自增主键。现流程通过提交屏障（`../mesh/mesh-scale/session/journal.ts#L148-L219`）与 owner、fence 约束完成 PG 持久化，恢复查询（`../mesh/mesh-scale/session/journal.ts#L419-L454`）按序号向后取。让该路径直接接收 MVCC 乱序提交，会出现下面的最小反例。

| 时序 | A | B | 消费者 |
|---|---|---|---|
| 1 | 分配 seq=1，写消息，未提交 | 分配 seq=2，写消息，未提交 | 看不到两笔 |
| 2 | 等待 | 提交 | 只见 2，推进游标至 2 |
| 3 | 提交 | 已完成 | 全表有 1、2，按 `seq > 2` 得到空集 |

采用真实两条绑定写入，保留并修正索引的版本中，反序提交 **5/5 漏掉 1**，正序对照 **5/5 正确**。诊断性去索引的版本得到同样结果。该实验构造的是移除原屏障后的风险，没有证明生产 Mesh 正在漏消息。

**替换设计。** 保留原业务操作 ID 和业务排序字段，新增不可回退的发布游标 `(scope_incarnation, published_cut, member_ordinal, event_ordinal)`。发布者按已校验顺序把事件映射与根一起发布。消费到组内中途也能续读，只有前缀已全部处理才前推水位。没有事件的事务和已终止失败成员必须有明确的跳过规则。分页时固定顶端切点，按游标去重。快照保留其覆盖水位，恢复后先重放快照之后的已提交事件，再开始监听。历史已过期或代际不合时重取快照。通知只能提醒补查，不能凭一次通知推进持久游标。

## 4. PG 主库的分解和保护

| 现有行为 | ahadb 需要提供的等价行为与迁移限制 |
|---|---|
| 任务争抢（`../mesh/mesh-scale/durable/engine.ts#L624-L704`）、咨询锁、跳过锁定任务和业务并发上限 | 受控 `claim` 在同库内完成任务版本比较、名额占用、操作身份与 outbox。固定名额可用唯一槽位，动态名额写共享保护行。没选到任务须整笔回滚或明确释放，不能泄漏名额。候选、成功或拒绝、死亡接管、释放和过期重取都要验证 |
| 会话续租与 fencing（`../mesh/mesh-scale/session/lease.ts#L88-L176`） | 会话业务 fence 和数据库 owner epoch 分开检查。旧执行者已经拿到的业务令牌不能因换库或重连复活。租约依赖可信服务时间，过期命令在提交前重新校验 |
| 团队操作（`../mesh/modules/mesh-team/open-team.ts#L59`）、身份恢复（`../mesh/modules/identity-access/mfa-recovery.ts#L28`）、连接事务和可串行化路径 | 分析所有跨行、跨工作区条件。保留单一权威数据库，直到通过更强隔离或受控约束等价性验证。不能把 PG 可串行化操作降到普通快照隔离 |
| 实时通知（`../mesh/modules/mesh-project-live-sync/listener.ts#L1-L13`）、发布（`../mesh/modules/mesh-project-live-sync/publish.ts#L167-L176`）、会话锁（`../mesh/mesh-scale/session/advisory-lock.ts#L66-L91`） | outbox、可续读游标、去重、断线补查和明确所有权。重启后复现同样的顺序与最终状态，避免依赖某次通知必达 |
| BGM 1536 维检索（`../mesh/modules/mesh-bgm-library/search.ts#L139-L188`）、HNSW 索引（`../mesh/scripts/bgm-library/embedding-index.ts#L22-L42`）、网盘模糊查找（`../mesh/modules/mesh-drive/entity-indexes.ts#L22-L46`） | 精确过滤和距离排序先做真值对照。固定语料、稀有标签及候选数 200，测检索结果、近似召回、索引新鲜度和延迟。中文模糊匹配、GIN、pg_trgm 与 PG 会话参数另行迁移 |
| 同库约定（`../mesh/mesh-scale/host/resolve-host-env.ts#L8-L14`）、运行时目录检查（`../mesh/mesh-scale/schema/schema-fingerprint-runtime.ts#L248-L339`）、迁移包（`../mesh/scripts/ci/pr-migration-package.ts#L8-L14`） | 现业务和运行时假定同一主库。先在应用层引入明确的存储边界、版本化迁移和启动约束。跨工作区必须原子完成的事实保持同库，不能靠两次独立提交冒充原子性 |

两个事务都读到名额尚空，再分头写不同任务，快照隔离会允许两笔成功。此前[两个时序共 20/20 超额](../review-2026-12-31/scap-verification.md#L88-L105)，共享配额记录能让其中一笔冲突。本轮[父子关系反例](evidence.md)说明同类风险也适用于约束检查。为每种跨行规则列出共同冲突点、绕过入口和失败后的可观察状态。

## 5. 迁移、切流和回退

1. **旁路。** 先做全新的独立工作区或隔离副本。已有 Mesh 继续由原路径决定结果。单向导出已提交变更，以去重 ID 重放至 ahadb。影子环境禁止发消息、扣费和调用外部工具。不能在两个库分别接收用户写入。
2. **核对。** 按相同持久切点校验所有会话账本、日志水位、幂等记录、任务限额、向量、外部事件和旧版本迁移。用真实服务 API 重跑相应 Mesh 测试。以前的[205 项 PG 测试](../review-2026-12-31/mesh-evidence.md)是旧环境证据，没有迁移为 ahadb 通过项。
3. **小范围交接。** 选一个可独立切分的工作区，冻结旧写者、排空未决结果、固定最终快照与水位。校验最后一段增量并提升业务 fence，条件更新路由，只放开一个写入口。先验证中断恢复、任务接管和用户读写，再扩大范围。
4. **回退。** 首笔 ahadb 独有写入之前可以解除旧库冻结并回切。之后必须停新写，按已核验的反向转换同步至旧库，检查去重、外部事件和水位，再次增加 fence 才可切回。无法证明无损回退时停止扩量，保留两边证据并前向恢复。
5. **主库退出。** 只有所有模块的查询与迁移、身份权限、跨事务不变量、通知、备份/PITR、双云容量及灾难恢复均通过，并完成真实回切演练，才讨论下线 PG。此前 ahadb 的工作区产品可以独立推进。
