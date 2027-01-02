# Mesh 首个工作区的迁移与回切演练

[Mesh 验收条件](mesh.md) · [里程碑 T60–T63](roadmap.md) · [运行命令和 TAP 判据](../../experiments/mesh-migration/README.md)

**当前结论。** 合成工作区 `alpha` 从私有 PG 迁到 Turso 文件，写入新任务后再回到 PG。六个切点的原结果、授权、任务限额、消息、事件、消费状态和向量逐项相符。独立测试也走通了目标首笔用户写之前的回切。**只能据此进入服务级差分测试。** 没有连接真实 Mesh、使用业务数据、切换路由或部署云服务。T60 的完整适配、T61 的真实数据对账、T62 的预生产演练和 T63 均未完成。

## 一、T60 的入口台账

初版调研只读本机 Mesh Git 对象。取样工作树 HEAD 为 `4336f2e989b30bd3e3e1d0b2685871b42ae273ce`，当时本机跟踪的 `origin/main` 为 `dfa725188651eb7032c58c4d5f6729171741e53a`，后者多 373 个提交。下表路径以 Mesh 仓库根目录为准，行号取后一棵树。两个引用均不能代表已部署版本。

| 入口及定义 | 真实约束与本次代入 | 切换前仍须验证 |
|---|---|---|
| `shared/dbclients/PostgreSQL.ts:528–555,626–707,764–852` | 现有池、扩展、事务、重试、保存点和独立会话各有入口。夹具用 `pg` 专用连接，业务写取 READ COMMITTED，导出单独固定只读快照 | 逐条识别隔离级别、失败重试和专用连接。连接池、所有写入口、后台任务和迁移脚本必须能共同停写 |
| `mesh-scale/session/session-store.ts:18–30,260–393,479–498`、`mesh-scale/session/journal.ts:148–218,258,375`、`mesh-scale/session/lease.ts:88–175` | 现有会话包含 11 张本地 SQLite 账表、journal 和 PG 栅栏。实验将少量会话事实预置于 PG，区分业务 fence、授权代和数据库写者代 | 回放真实本地未上传日志、快照裁剪、进程重启与旧 owner。其余账表、时钟、续租和拒绝后的会话放弃保持原路径 |
| `agent-component/turn/agent-inbox.ts:315–334` | 文本与记录混排，多行位置和时间相同。按线程、来源、消费标记过滤，再按位置、时间、ID 排序 | 原应用生产者、通知合并、补查、重连和大消息 |
| `modules/mesh-agent/workspace-binding-authorization.ts:28–54` | 当前项目、工作区与调用者联查。读者可以看收件箱，不能认领。撤权后带旧游标也读不到事件。另一个工作区保留同项目名和同名用户作对照 | 项目暂不存在时的工作区授权分支、组织继承、登录身份、真实密钥和跨域授权 |
| `mesh-scale/durable/agent-chat-admission-gate.ts:181–263`、`mesh-scale/durable/engine.ts:586–704,859,1297–1382`、`mesh-scale/durable/durable-schema.ts:171–198` | 认领须检查准入、可见时间、尝试号、串行键和并发限额。PG 两连接先跳过锁定候选，再竞争咨询锁。Turso 两连接先更新不同任务，再竞争同一个名额 | 多名额与多资源、动态配额、过期接管、重试退避和多工作区关闸 |
| `mesh-scale/durable/durable-schema.ts:193–241`、`mesh-scale/durable/lifecycle-outbox.ts:201–216,351–386,632` | 按操作和步骤识别原结果。事件同时保存操作序号及发布顺序。消费端在本地独立 SQLite 文件中按域和去重键记账 | 真实工具的幂等契约、投递租约、超时预算与不能幂等的外部效果 |
| `modules/mesh-project-live-sync/side-effects.ts:447–482` | 两棵树间该模块有变化。按新树加入 `project.plan` 的项目、文件、发起人类型与跳号 revision 提示 | 补查完整实体、撤销与重做、空提示和超限。提示本身不足以还原任意历史差分 |
| `modules/mesh-bgm-library/definitions.ts:38–40,199–203`、`modules/mesh-bgm-library/search.ts:149–188` | 借用 BGM 的 1536 维和余弦语义构造合成记忆表，检查模型、工作区、撤权、墓碑、同分排序 | BGM 原业务表、pgvector、HNSW、候选 200、稀有标签、召回与长尾延迟 |

初版路径差分中 `mesh-scale/session`、`mesh-scale/durable`、上述 inbox 和授权文件、BGM 模块、`shared/dbclients` 相同。计划通知模块有改动。可在有权限的本地检出中复核，运行合成测试无需 Mesh 仓库。

```sh
git -C ../mesh rev-list --left-right --count 4336f2e9...dfa72518
git -C ../mesh diff --name-status 4336f2e9..dfa72518 -- \
  mesh-scale/session mesh-scale/durable agent-component/turn/agent-inbox.ts \
  modules/mesh-agent/workspace-binding-authorization.ts modules/mesh-bgm-library \
  modules/mesh-project-live-sync shared/dbclients
```

2027-01-02 UTC 更新核对。本地跟踪的 `origin/main` 已前进到 `2ce73df7f76ed1daff8fa78ea319b2a533e9b50a`，比工作树多 743 个提交。相较初版的 `dfa72518`，上面的路径集中有七个文件变化，包含 durable 指标和 live-sync 的访问、连接、通知与票据处理。会话、收件箱、工作区授权、背景音乐和数据库客户端的上述路径未变。新增的匿名分享只读视图依赖链接有效性，不能用静态项目授权等价替代。此处保留初次取样行号，新增边界须纳入授权验收。

## 二、T61 的对账边界

[十张夹具表](../../experiments/mesh-migration/fixture.mjs)只投影固定业务事实。它们共用一次提交中的 `changes` 和 `progress`，不需要监听通知。每次只复制该切点的变更后行，删除用墓碑。例子没有物理删行、任意 DDL、真实 PG 逻辑复制或跨库原子事务。

| 切点 | 发生的事 | 域内总行数 | 回执合计 | 转移方向 |
|---|---|---:|---:|---|
| 1 | PG 的 REPEATABLE READ 快照先固定水位，等切点 2 提交后才导出 | 14 | 0 | 全量至 Turso |
| 2 | PG 两个候选争一个名额，只有 t1 成功。写消息、两条事件、原始结果、outbox 和向量 | 20 | 7 | 增量至 Turso |
| 3 | 关闭认领，排空 t1、回收名额、消费消息、撤销 bob、删除向量 v1，fence 到 12 | 22 | 7 | 追平后提升 Turso |
| 4 | Turso 新写 t2，t3 先因名额冲突失败，再因关闸后的共同写入冲突失败 | 28 | 14 | 反向至冻结 PG |
| 5 | 排空 t2，记下消费与完成事件，fence 到 13 | 30 | 14 | 反向追平后提升 PG |
| 6 | PG 在新代提交恢复事件，fence 到 14。冻结 Turso 仍停留在 5 | 31 | 14 | 禁止回灌旧代 |

**复制检查。** [夹具](../../experiments/mesh-migration/frames.mjs)按固定表序、主键、列序、类型、版本和作用域读取全量，逐步校验切点、父摘要、整库摘要和实际变更行。摘要覆盖格式标签、工作区、切点和规范投影。重复交付只能确认相同的当前帧。错域、越序、回退、换主键、篡改结果、错维、非有限分量或同切点异体均须失败。反向遇到已归属 `beta` 的键时，整笔回滚并复核外域数据。

**独立真值。** [判定代码](../../experiments/mesh-migration/oracle.mjs)另写六个前缀的期望值。原始字节取自认领当时独立保存的随机响应。文本按原字符串、JSON 按结构、向量按 1536 个小端 binary32 分量核对，含负数及最后一维的舍入样本。PG 以 `real[]` 逐维求范数，Turso 用 `vector_distance_cos`，排序和同分 ID 必须一致，分值误差小于 `1e-6`。两个方向都核对旧游标后的组内后缀和当前权限。两端即使同时伪造授权并重算摘要，或只污染被后续切点覆盖的旧任务行，仍须阻止提升。每次全表重算只用于小型对照。

## 三、T62 的停写与回切

1. **先停准入。** PG 用两种事务锁和 `pg_locks` 观测真实等待。Turso 用共同更新的名额行与门状态行构造冲突。角色顺序为 PG 写者 1、无普通写者、Turso 写者 2、无普通写者、PG 写者 3。关闸后只按本轮票据完成已接任务。
2. **排空。** [独立消费账本](../../experiments/mesh-migration/sink.mjs)先落盘，故意不确认。源端仍不可冻结。重开账本，重投同键同内容只产生一条记录，同键异体拒绝。完成两次交接后共两条效果。任务状态未知、遗留名额、投递状态未知或消费凭据缺失都阻止冻结。
3. **中断续传。** 切点 2 的复制子进程分别在 COMMIT 前后以 `SIGKILL` 退出。重开只能看到完整的 1 或 2，后者重投不得改进度。反向在写完数据、更新水位前注入错误，PG 应完整留在 3。
4. **核验并提升。** 源已冻结、最终切点和摘要匹配、两端历史及业务真值完全一致才能提交目标门状态。重放与提升写同一行。让旧复制者刚读完门状态就从另一连接完成提升，PG 旧更新必须影响零行，Turso 必须报告写冲突。该交错在首笔目标写之前的回切中双向执行。
5. **写后回切。** 切点 4 和 5 必须逐笔反向写回。缺少任一切点时两边都禁止普通写。新代 PG 复核旧回执、业务去重、事件水位、权限和外域后才推进到 6。演练为单进程调度的数据库事务，不提供真实分布式路由或凭证撤销保证。

## 四、本机证据和未过门槛

2027-01-01，macOS arm64，Turso 0.8.4，`pg` 8.23.1。Node 24.22.1、26.15.0 与 PostgreSQL 18.7、19.0 交叉成四组，每组 3 轮，每轮 5 项通过，零取消、跳过、待办。累计 60 项执行和 24 次受控复制进程退出。机器与负载不固定，这些结果不能推算生产吞吐或回切时间。

- 初版独立真值把已消费消息写错列，修正后显式覆盖切点 3 的 22 行、181 个字段值。复核又发现仅靠读取复制角色不足以抵抗并发提升。增加共同写入点后，实测 Turso 0.8.4 写冲突已自动终止事务，重复 ROLLBACK 会把冲突掩盖成无活动事务。只对该精确冲突保留原错。
- 临时副本做了 20 项行为变异。第一轮去掉工作区联查仍能通过，原因是旧样本在开放写入时缺少仅属外域的调用者。补入 `beta` 独有写者并在正确 fence 下尝试认领。另将复制竞争和崩溃变异收窄到指定交错，避免更早报错掩盖判据。修订后工作区、授权、时钟、回执、游标、模型、向量、唯一约束、消费端、晚到复制、排空、增量、历史、崩溃点和主键等 20 项变异均被发现。变异副本已清除，常规测试保留反例。
- 本机源码清单 SHA-256 为 `8056e16f4b85f7f3d820f9c3c48dee276c69c23842c817bca950067ac897dd75`。在实验目录用下列顺序重算。原生文件指纹只标识本机样品，不约束其他平台构建。

```sh
shasum -a 256 .npmrc package-lock.json package.json *.mjs \
  ../mesh-pg-reference/fixture.mjs ../mesh-pg-reference/cluster.mjs \
  ../mesh-acceptance/fixture.mjs | shasum -a 256
```

| 本机构件 | SHA-256 |
|---|---|
| Turso darwin-arm64 原生绑定 | `262ffe6e4fd0dcb5aef9d5098bd93f09ab4e2ddab34ee9551bfd7b2e0488b916` |
| Node 24.22.1 | `6f32069480ec14d52b6d7b1f3c7124cfbbc46203abf5ddf5c65b127435f3f329` |
| Node 26.15.0 | `01664f317e265db40aafb46abcc7c3800fda6f315a07349219d9041da0722e8b` |
| postgres 18.7 | `390a6beba40b21f6f1fdb9bb0da1c3f8198a9e854fc97763320aaa0ef0f30269` |
| postgres 19.0 | `ee2deb4981c19cd1747c61a60a4221f0951fe879f72fbdacdd603bc95c46b3f9` |

**NOT_RUN** 仍包括 Mesh 应用原入口、真实会话文件和生产数据、ahadb 服务调用、跨机多数派、AWS 与火山云、密钥轮换、生产写者穷举、真实外部效果、全量数据恢复和回切时限。下一次验收需固定部署提交和迁移清单，替换测试连接为服务入口，在每条原路径上重新演练。生产切换另行确认。
