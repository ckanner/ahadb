# Mesh 单风格候选检索的迁移与回切边界

[工作区替换条件](mesh.md) · [里程碑](roadmap.md) · [运行步骤](../../experiments/mesh-events/README.md)

这份 T60、T61、T62 与 T70 的局部验收只回答一个问题。把已建好索引的少量条目投到一个私有项目后，修改标签或下架条目，读者能否复核当前行、候选次序和此前的事件，并将新写入的结果带回旧库？

Mesh 的 BGM 目录面向平台共享。当前 ahadb 记录只能由获授权的原主体在原项目内读取。[实验](../../experiments/mesh-events/rehearsal.py)采用隔离的单主体元数据副本。不能据此将共享目录切到 ahadb，也没有迁移任何音频、真实标注或用户记录。

## 核对的业务源码

本地 `../mesh` 的 HEAD 为 `4336f2e989b30bd3e3e1d0b2685871b42ae273ce`，本机已有的 `origin/main` 指向 `793346fd2c1dcebe898038079ece79c4a243bc48`，领先 481 个提交。两树间 `modules/mesh-bgm-library/`、`scripts/bgm-library/embedding-index.ts`、`contracts/api/endpoints/bgm-library.ts` 和 `modules/shared/property-types/vector.ts` 内容相同。对比[原审查](mesh.md)的 `dfa72518`，本机跟踪引用又前进了 108 个提交。列出的会话、授权、实时同步和 BGM 入口保持不变，`mesh-scale/durable/` 只有 `prom-metrics.ts` 变化。跟踪引用不能证明线上正在运行哪个版本。

| Mesh 源码路径 | 实际语义 | 这次如何验证 |
|---|---|---|
| `modules/mesh-bgm-library/definitions.ts:38–87,199–205,277–317` | `trackId` 唯一。`SetBgmLibraryTrackEmbedding` 让未索引或已激活条目变成 active，并更新标注、检索文本和 1,536 维向量。已退休条目不可重写 | 从已激活条目开始。每次变更对应一个条件任务版本、一条变更和一条事件。下架写墓碑，旧 PG 保留原字段和向量。PG 夹具拒绝重新激活，ahadb 没有强制执行 Mesh 的永久下架规则 |
| `modules/mesh-bgm-library/annotation.ts:51–66`、`search.ts:51–118` | 列表风格取自 `annotation.genre`，旧 `style` 列不能用作检索条件。名称与来源标题是独立字段 | 合成标注、名称、标题、时长和对象键按字段核对。四种风格用固定标签表映射。同一写入携带标注与标签。SDK 只保证字节有效，生产适配器还要验证标注结构并拒绝标签不一致 |
| `modules/mesh-bgm-library/search.ts:139–188` | 指定风格时先筛 active 与匹配风格，再对物化候选按余弦距离精确排序，最多取 200 条 | 用真实 `vector(1536)` 和 `<=>` 算距离。单风格走 `WITH matching AS MATERIALIZED`，无匹配返回空集。再测只取第一项，防止全局截断后再过滤 |
| `scripts/bgm-library/embedding-index.ts:22–42`、`modules/mesh-bgm-library/rank.ts:35–61` | 无风格限制时使用 HNSW 并在同连接事务内设置 `hnsw.ef_search`。取候选后另按时长、阈值与同标题折叠筛选 | 全集只用精确排序作对照。未验证 ANN、真正 200 条边界、多个风格的并集、页面补全或后续业务筛选 |

以上路径相对 Mesh 仓库。可用以下命令在具备访问权限的检出中独立复核。

```bash
git -C ../mesh rev-list --left-right --count 4336f2e9...793346fd
git -C ../mesh diff --name-status 4336f2e9..793346fd -- modules/mesh-bgm-library \
  scripts/bgm-library/embedding-index.ts contracts/api/endpoints/bgm-library.ts \
  modules/shared/property-types/vector.ts
git -C ../mesh diff --name-status dfa72518..793346fd -- mesh-scale/session mesh-scale/durable \
  modules/mesh-agent/workspace-binding-authorization.ts modules/mesh-project-live-sync \
  modules/mesh-bgm-library agent-component/turn/agent-inbox.ts shared/dbclients
```

## 两边比较的单位

- [五条合成条目](../../experiments/mesh-events/facts.py)把 `track-1` 到 `track-5` 一一绑定到任务 1 至 5。单一主体 `1/2/3`，目标 `4/5/6/7`，项目 `200`，模型 `201`。每个业务序号有独立请求号和稳定的正 u128 操作号。`n` 是测试构造的提交前缀，不替代 PG 的 WAL 位置或 ahadb 的提交切点。
- [Postgres 侧](../../experiments/mesh-events/postgres.py)从 [pgvector 的 vector_send](https://github.com/pgvector/pgvector/blob/v1.0.0/src/vector.c#L391-L410) 读取维数、保留位和大端 binary32 分量，逐个转成小端，对原始 6,144 字节逐字节比较。两条探针只在第 1,536 个分量上不同。前缀 5 的 ambient 结果必须从 `1,2,4` 变成 `2,1,4`。读出第一个分量或截短向量都会被发现。
- 用 [SDK](../../clients/python/README.md) 打包元数据和变更凭据。内容和事件各自至多 768 字节。检索按四种单风格、全体和末维探针比对任务、版本、原始随机戳及分值。排序由独立固定表判定，分数还要与解析公式和 PG 各自相差不超过 `1e-6`。每批强读均要求切点与当时最后一笔写入一致。样本没有同分，Mesh 原 SQL 没有承诺同分次序。
- 展示可见行和历史是两条路径。墓碑令当前查询返回空，但历史页仍须有该次下架，且能够绑定到原始回执的切点、组内序号和随机戳。空结果、权限拒绝、未知模型和非法游标分别核对。项目外查询和错误令牌均不得返回业务数据。

## 单写者与回切反例

| 前缀 | 写者与输入 | 必须能观察到的结果 |
|---|---|---|
| 5 | PG 先提交 5 条，影子项目逐条导入已提交历史 | 打开首个事件页，记下冻结上界。ambient 首条为 1，全集首条为 3 |
| 6、7 | PG 将任务 4 改为 pop，再下架任务 2。关闸后拒绝旧写者 | 旧分页先读完 2 至 5，重复同一游标应读回同一页，再取到 6、7。此时 ambient 仅余任务 1 |
| 8 | 向 ahadb 单独写入，任务 3 改为 ambient。测试观察者见证回执，调用端只保存发送前的原文。强杀三个进程，只重开前任所有者以外的两个副本 | 只查证原请求，要求取回相同字节。旧游标跨重启有效。这里模拟未保存响应，未声称网络实际丢包 |
| 9 | ahadb 下架任务 1。全部原件查证、续读至末页，正常退出其余两个进程 | ambient 仅余 3。重新打开 SQLite 证据表，按实际交付的变更反推 8、9 两笔，不允许改用预设条目补缺 |
| 7 → 9 | PG 仍关闸。先补旧回执，再顺序反写 8、9 | 跳到 9、缩短第 8 笔游标、只到 8 时提升、保持数量却改变原件均须被拒绝。事务中写完业务行再触发凭据约束失败，PG 的行、历史和水位必须一起留在 7 |
| 10 | 校验已接收的 9 组原件后条件提升 PG 写入代，任务 5 改为 ambient | 过期写者、重复反灌和恢复已退休条目均被拒绝。新代可写且保留历史凭据，ambient 次序为 3、5 |

[夹具](../../experiments/mesh-events/schema.sql)让每次业务写都更新同一门状态行。提升时按序比较原请求、响应、事件和游标的摘要，并另行回读完整字节。整个演练只有一个受控调度者，回切前所有服务进程已退出。它没有解决多主机的权限撤销及写入排空。在 PG 中保存的 ahadb 回执与令牌仅供查验，无法凭这些字节独立验证签名或对外提供跨引擎续读。

## 其他迁移门槛

| Mesh 入口 | 仍然缺少的等价性证明 |
|---|---|
| `mesh-scale/durable/engine.ts:623–704`、`agent-chat-admission-gate.ts:249–263` | 同事务 `FOR SHARE`、`FOR UPDATE SKIP LOCKED`、数据库时间判定、`ser:` 和 `con:` 两类咨询锁。单任务条件更新不能表达整个候选队列、并发名额或恢复准入 |
| `mesh-scale/session/{lease,advisory-lock,journal}.ts`、`session-store.ts:255–259,387–393,490–496,528–586,651–760,1249–1264` | 会话租约和所有权、数据库时钟、跨连接锁、日志提交屏障、SQLite WAL、AUTOINCREMENT、恢复时校准 sqlite_sequence、多表 ON CONFLICT 更新、JSON 条件索引及 WITHOUT ROWID 升级。测试用的 SQLite 只记录观察结果 |
| `modules/mesh-agent/workspace-binding-authorization.ts:32–53`、`modules/mesh-project-live-sync/{listener,publish}.ts` | 工作区和项目联合授权、项目尚未创建时的判定、成员共享与即时撤权。PG 通知只是提示，漏消息后要补读实体。当前每个变更只能携带一条事件，不能直接代替 `project.plan` 等跨主题补查 |
| `shared/dbclients/PostgreSQL.ts:765–846` | 事务回调用同一租借连接，嵌套调用复用事务。只有开始提交前首次丢连接且请求未中止时才重新租借并再试，还提供保存点。ahadb 请求一旦有可能发出就须先查证原文，不能让 HTTP 客户端自动重试整笔操作 |
| `modules/mesh-drive/entity-indexes.ts:30–46` | 文件名、全文和描述的 `LIKE %term%` 使用 GIN trigram 索引。风格标签和向量检索无法代替子串语义、排序与查询计划 |
| `modules/mesh-drive/definitions.ts:947–948`、`modules/mesh-team/open-team.ts:59–106`、`modules/identity-access/mfa-recovery.ts:28` | 网盘同一节点的两组 512 维数据、同一事务创建团队及授予权限、恢复码 SERIALIZABLE 消费。现阶段这些事务域继续留在原库 |

## 换主为何必须进入回切演练

首轮服务装配偶尔通过，也出现过首笔写入就被拒绝的结果。独立只读探针在同一空库重现了差异。安装时所有者配置为 2，实际由 2 当选时，普通查证返回 `UNKNOWN`，项目 200 的读行和续读正常，项目 201 被拒绝。停掉 2，剩下两台选出 1 后，普通查证仍返回 `UNKNOWN`，项目 200 的两种读却都变成 `DENIED`。进一步用带真实数据的脚本强制从 2 切换到 3，业务前缀 8 的原文查证也从 `COMMITTED` 变成 `DENIED`。

原因是主机的安装策略将当前权威完整地与初始权威比较。换主会推进所有权世代，已由受信目录确认的合法新所有者因而丢失项目权限。需要同时保留两项条件。目录按固定成员和已提交头校验所有者及其世代的连续性，项目授权仍绑定原组、作用域、ACL、策略和其余不变字段。测试固定让旧主保持离线，并在新主重查原始凭据、旧游标和越权反例，不能由同一台再次当选而绕过这一条件。

## 执行与限制

2027-01-01 在 macOS arm64 运行。使用 [pgvector 1.0.0](https://github.com/pgvector/pgvector/tree/v1.0.0)、SQLite 3.55.0、Python SDK `a03fdb57117d75f87f3aaf64876e59bbbf7176ef` 和修正后的服务装配 `944f7db1d4f59551dd6144645fb7bb87356db511`。六种组合分别运行 PG 独立模式和服务模式，每次新建私有实例。下表给出各次服务运行实际选出的所有者。编号是本次观察结果，验收只要求发生切换。

| Python | PG 18.7 | PG 19.0 |
|---|---|---|
| 3.11.18 | 2 → 3 | 1 → 2 |
| 3.13.18 | 1 → 3 | 1 → 2 |
| 3.15.3 | 2 → 3 | 1 → 3 |

六次服务模式均通过。每次用 3 个本机进程、3 个独立临时卷，强杀全部副本后只重开 2 个。原始回执、事件和旧游标通过查验，反向恢复两笔后放行 PG 的第一笔新写。测试用同一宿主机，不能据此推算跨可用区或真实业务性能。

另在临时副本注入 12 个单独错误，全部由对应断言检出。PG 侧覆盖丢风格过滤、丢 active 条件、末维截断、跳过写入代和跳过前缀校验。服务演练覆盖漏标签、从第一页重读、查错原件、提升只验数量、短游标被接受、忽略实际事件改用预设条目，以及丢失原始随机戳。缺少扩展、关闭断言或传错参数均按失败处理。向运行中的 PG 测试脚本发出 SIGTERM 后，进程以 143 结束并清理了私有实例。

本次证据用 SHA-256 标识下列样品。`cluster_fixture.py` 来自事件授权装配，支持 `events=True` 的测试入口是完整演练的依赖。构建产物和运行数据未入库。

| 取样内容 | SHA-256 |
|---|---|
| 初次失权的 ahadb-node | `64b926092e513e83167342643341bac5e744b58a238039234c0d475cc57cba19` |
| 修正权限连续性后的 ahadb-node | `af70f0dd16144b49b8c0e8820cf09ee7c777dbe45325e13fa747da97d053368a` |
| 启动脚本 `clients/interop/cluster_fixture.py` | `54b5bcbec1307eb536c6bd65529d3bc1b2929eca5a5cdf64767242a47b0d3f27` |
| PG 18.7 的 vector.dylib | `8050b7367169db79d9dcbe83d902f1309a31269672ebec6d94706e62583296ce` |
| PG 19.0 的 vector.dylib | `54faee0e8136646eb8a92b5e459a49ff1924bbadbece07762334f4299f18cada` |
| 下列命令生成的验收脚本清单 | `1ddbb09620abbd4271a0d08b346116011f727797f499774711cba989481c1c4d` |

```sh
export LC_ALL=C
shasum -a 256 experiments/mesh-events/*.py experiments/mesh-events/schema.sql \
  clients/python/src/*.py clients/interop/cluster.py | shasum -a 256
```

`NOT_RUN` 还包括 Mesh 原入口、真实工作区及数据、向量模型生成、共享权限和多主体撤权、线上 CDC、独立密钥轮换、切流时限、云端故障恢复及 AWS 和火山引擎部署。本次结果不能作为 M6 或 M7 整体验收。
