# equal-seed-v1

新夹具接续 [生命周期设计](../../docs/architecture/admission-lifecycle-diagnostics.md)。
旧 `short-v1`、`admission-curve-v1` 的文件和输入未修改。这个目录不实现数据库算法，
只装配正式 release 服务、正式 Node SDK、真实本地 S3 兼容 backend 和独立原字节审计。

实现与真实验证状态以[验证台账](../../docs/engineering/admission-lifecycle-validation-2026-11-22.md)
为准。单元中的合成 snapshot仅用于检查 parser/不变量，绝不写入 actual 原始证据或冒充
产品导出。夹具源码在首次证据前冻结，后续结果写入独立台账，不修改本合同解释结果。

## 固定输入

每个 `12/s`、`32/s` 速率分别按 off/on/on/off 启动四个全新后端、服务、库和本地 cache。
每 cell 原 DDL 后以 `4/s` 发 256 个独立 INSERT，64 秒、全部原始 ACK、drain；测量
32 秒，8 个 4 秒窗口。seed 四次 status，load 八次 status。总测量 5632 INSERT，
seed 2048 INSERT；最大每库 1280 行、1281 execute 身份。random witness 分别核验，
不要求对象 hash 相同；schema、页数、request/data 树层级和原结果保留规模必须相同。

所有生产 intake/queue/output/cache/transport/group 限制与原业务期限保持不变。
唯一处理变量是 group 开关。两边均启用同版 lifecycle profile 和独立随机诊断凭证。
每身份最多一次 original SQL POST；核验仅 lookup/UNKNOWN cancel/lookup，绝不重放 SQL。

两套矩阵共用[到达时钟](../object-overload/arrival_clock.mjs)。每个绝对目标到达后
无条件让出一次事件循环，包括已经过期的目标。旧循环在目标过期时只延续 Promise
微任务，连续追赶会延后就绪的 I/O 和计时器。新时钟不查容量、不等回复、不移动
后续目标，也不能保证清空 I/O。实际迟到仍全量计时，超过 1000 ms 仍失败。
原始反例和验证边界见[同库组宽试验](../group-width-load/README.md#连续逾期到达与未决分母)。

## 有界观察

全部数字由 `spec.py` 固定：每 cell raw 2 GiB、S3 60000 attempts/240000 rows/384 MiB、
SDK 22000 rows/32 MiB、原诊断最多16 GET/1 MiB、采样15000 ticks/合计64 MiB。
采样投影 `resources.jsonl` 与角色原文 `envelope.jsonl` 共用64 MiB预算。
SDK、raw、S3 trace 和样本在写前检查额度；不截断后声称完整。阶段/全矩阵时限触顶失败，
不改计划重跑。独立审计每 cell90秒，全矩阵额外120秒；不能完成就不报告 PASSED。

服务、Node、四个 backend 进程均通过原 launcher 传入拥有的 `/proc/self` 目录 fd，
不通过宿主 PID 猜测进程。observer 读取自己的 proc fd。角色接受上限按设计固定，
**backend 四个进程合计**。100 ms目标间隔、实际扫描时间/间隔、FD/task原数组、原始
stat/status、wait4终态RSS与CPU都保留。采样可能遗漏间隔内 overshoot，不宣称内核硬限。

退出时若原status缺少必需指标或值为0，或拥有的proc子路径返回ENOENT，只在同一个
原proc fd上进行最多8次stat确认，首读立即、后续间隔至少1 ms。接受的确认必须在该
process sample开始后10 ms内观察到同pid/start_ticks的真实Z；调度或读取超时、8次后仍
存活、身份改变、权限及其他I/O/格式错误均失败。不会用稍后wait4退出替代此刻的Z证明，
也不将缺指标填0。原stat、失败status、操作、每次重读原文和时刻都保留；oracle独立
解析status缺项/零值并核对数量、时序与终态。成功样本计入原采样总预算；失败探针写入
`owned_exit_probe_failed`事件，受原event总预算约束，普通异常堆栈仍维持16 KiB内。

### 原始 POST 的失败取证

[传输观察器](transport.mjs)在每个 Node 阶段订阅 [Undici 6.21.2 的诊断事件](https://github.com/nodejs/undici/blob/v6.21.2/docs/docs/api/DiagnosticsChannel.md)。
只在原有 `http_error` 行中补充字段。它不发第二次请求，不调用 socket 操作，不把
凭据、业务内容、错误文本或堆栈写入诊断。异常名、错误码和直接原因码复用
[固定允许清单](../object-service/client_transport.mjs)。字段仍计入每格 SDK 行数和字节总额。

- `transport.version=1` 的 `stage` 区分 `fetch`、`body`、`record` 和 `rebuild`，
  分别对应等待回复头、读取正文、保存原证据、重建 SDK 消费的 Response。
- `ordinal` 是本阶段从 1 开始的原 POST 次序。先用异步上下文关联创建事件，再按
  request 对象核对后续事件。按实际 socket 对象取上一次发送的序号 `previous`。
  `send_ns`、`previous_end_ns` 和 `end_ns` 是本进程观察发送头及正文结束的单调时间。
  未观察到就留空。连接关联或事件处理异常时记录 `incomplete`。
- `created`、`sent`、`headers`、`body_complete` 均只表示看见对应客户端事件。
  尚未观察到某个事件不能说明网络端没有发生相应操作。`request_code` 仅记录诊断
  通道允许的错误码。任何字段都不能证明服务端已获取 intake 配额、拒绝或提交。

缺原始回复仍保留 SDK 的实际终态。包含此类请求的 load 继续由
[`expected_cohort`](oracle.py) 以 `cohort-acquire-unresolved` 拒绝，即使随后查到
终态也不能反推原 acquire。新旧两版失败证据分别按各自冻结源码复核。

[受控测试](test_transport.mjs)在回环连接上分别让旧连接在复用时断开、让服务端
完整读入请求后断开、在收到回复头后截断正文。前两种断链在客户端都能观察到
`TypeError` 和 SDK `UNKNOWN`。另有专用连接对照、并发关联、写证据失败和异常脱敏测试。
测试监听器不执行 SQL。可运行 `node --test experiments/equal-seed-load/test_transport.mjs`。

### 四个后端进程的受控停止

[原始失败](https://github.com/ckanner/ahadb/actions/runs/53122363436/job/164500465480)出现在
`rate-12-cap4-2`，业务进程已正常退出，代理已关闭。随后主动终止四个 SeaweedFS 进程，
恰逢第 1316 次采样。filer 的原始 status 已缺 VmRSS 和 VmHWM，同身份的六次复查仍为 R，
第七次复查前超过 10 ms。四份 wait4 虽然最终都报告 -9，这一格仍是失败，未通过审计。

新取证格式 `backend_shutdown_started.version=1` 只用于完整验证后的主动收尾。

1. 先结束周期采样并等正在执行的那次返回。保留其原始时间和结果，避免排队中的旧采样
   与最后一条记录倒序。已经发生的观察错误仍然阻断验收。
2. 在监测器原有的可重入锁内记录开始，执行最后一次完整采样，要求四个 backend 都在场且
   有真实指标。同样计入 15000 次和合计 64 MiB 上限。随后记录目标 PID、发出 SIGKILL，
   对每个原有子进程取 wait4，再记录结束。每个 signal 必须发送成功，状态必须为 -9，
   终态 maxrss 必须为正且在上限内。最后一次采样失败也要清理，不能靠回收结果补证。
3. [独立审计](oracle.py)用原始身份、采样序号、信号边界和全部终态记录复核顺序。
   从开始标记到结束标记新增 1 秒验收上限，包含最后一次完整采样。超过即失败。
   每个后端原有 8 秒回收时限和整格时限不变。1 秒是接受证据的上限，系统调用阻塞时
   仍要完成清理。服务和其他非受控退出沿用原来的 8 次和 10 ms 确认规则。

上限参考[此前通过的八格](https://github.com/ckanner/ahadb/actions/runs/53121248140/job/164496783506)
与失败作业已执行的三格。原 `backend_final_allocation` 到 `backend_stopped` 用时
23.506–89.873 ms，每格末两次完整记录中的最长采样为 48.991 ms。两项最大值相加仍小于
140 ms，另留调度余量。这是选取测试上限的依据，不保证所有主机都能在 1 秒内完成。

旧档案须用对应冻结源码及依赖的原审计器读取。现行审计器要求匹配当前 fixture 的来源
摘要与版本 1 的完整证据。缺标记、版本未知或已记录失败均不得回退到旧规则。
[合成用例](test_contract.py)覆盖采样重叠、记录篡改、已退出、超时、配额不足与原失败保留。

### 文件系统与取样开销

每 cell 开始对已封存 evidence 前缀记录完整统计；100 ms只扫描当前cell与private目录，
将封存前缀计入24 GiB/200000 inode总额度。cell边界与末尾重新扫描整个矩阵。
这样避免随着已完成cell文件增长而反复扫描旧目录；实际scan span仍完整记录。
运行始终保留2 GiB空闲；启动要求26 GiB和220000可用inode。全矩阵同时只有一个backend。

动态目录扫描中，已枚举的子目录在打开前消失记入原始 `races`，已经观察到的占用仍计入
该样本。扫描根须在开始、结束及处理子目录消失时保持相同dev/ino和目录类型；根缺失、
替换、权限和其他I/O错误仍失败。扫描不是原子快照。观察器失败记录操作、路径、阶段、
样本号和异常堆栈；每异常保留最后12帧，各字段按JSON转义后字节裁剪，总记录小于16 KiB，
截断明确标记。记录仍受原event总预算约束，记录失败不能抹去原观察器错误。

baseline在seed完全drain之后；end在load全部原响应drain之后、settlement之前。
每边界最多8次原诊断GET；不reset，也不因观测改变原SDK结果。只有valid=true且所有lane/
group active=0才能做完整差分。原acquire拒绝不算lease；成功acquire后发生的后续gate拒绝
仍计入。无法从原HTTP证明acquire的transport-only结果使精确cohort不可用。

parser核对计数、桶、组尺寸、时间范围和单调差分；所有释放的total_hold必须完成。
原SDK和HTTP成功的execute/status还要求八个interval都有完整样本，不能把缺hook变成
not_reached并仅凭守恒通过。真正错误路径的不完整样本保留，不平均、相加或用p99相减。

## 来源与执行

**先提交冻结的spec和fixture，再执行真实矩阵**；runner拒绝未跟踪或相对HEAD有修改的
fixture文件。它在启动/结束核对fixture、release build/source archive、正式SDK和工具
摘要，保留原始失败。不提交raw日志、数据库、cache、服务token或S3凭据。

```bash
python -m unittest discover -s experiments/equal-seed-load -p 'test_*.py' -v
python experiments/equal-seed-load/run.py \
  --binary /absolute/release/ahadb-server --build-record /absolute/build/build-receipt.json \
  --node /absolute/node-v22.16.0/bin/node --weed /absolute/weed \
  --evidence /absolute/new-exclusive-evidence-directory
python experiments/equal-seed-load/controls.py /absolute/evidence-directory
```

`shared.py`只在初始化时解析旧实验工具的sibling imports，不改旧文件或运行中的算法。
`oracle.py`不导入runner或生产模块。它保留旧原始HTTP/S3、原HEAD ETag、不可变闭包、
原结果/witness、最终SQLite integrity证明，并另查seed几何、resource envelope与cohort。
定向controls只修改内存中的审计投影，不再次启动SQL或覆盖原始记录。
`controls.py`执行一次完整8cell正审计，然后在额外120秒总期限内验证局部投影反例，输出
`audit`与`controls`两个部分；每例必须命中指定拒绝规则，timeout或任意其他异常不能
充当反例通过。`oracle.py`亦可单独运行。派生报告放在矩阵根或外部，不追加到已封存cell。

## 报告与限制

首要指标是原ACK数/成功率和固定32秒内ACK数，同时给完整drain分母；成功、拒绝、其他
结果的latency分开。成本按seed/load+drain/settlement分账，包括所有S3失败尝试、双向
body bytes、CPU/资源、全部不可变对象、最终live closure及orphan；按offered与原ACK
分别归一。GC关闭，不能宣称无限运行或只用HEAD PUT数代表成本。

证据通过不要求group获胜。若讨论改善，两个固定配对均须保持ACK与窗口内ACK不降，
成功p99/control p99/S3 requests per ACK/双向body bytes per ACK均不增加超过5%，
且原ACK或S3 requests per ACK至少改善5%。不满足就明确未达到预登记改善条件。

128pages/4chunks是更严格的本机接受额度，超出失败；不是所有SQLite输入的数学上界。
本轮是相同起点的有限增长对照，不是steady state、AWS Standard、跨AZ或生产SLO证明。
原字节capture/fsync、proxy、诊断和采样会增加观察开销；两边采用相同规则不等于零开销。

## SDK 退出与最后一次观察

[分组宽度复测](https://github.com/ckanner/ahadb/actions/runs/53126860559/job/164514987517)
在 `rate-32-cap4-1` 的 seed 阶段，第 189 个采样读取 Node 的 stat、status 后打开 fd
目录收到 EACCES。此轮保持失败。进程退出期间有这种可能，Linux 在
[释放地址空间](https://github.com/torvalds/linux/blob/v6.8/kernel/exit.c#L806-L837)
与发布退出通知之间会经历多步收尾，[proc 目录的所有者](https://github.com/torvalds/linux/blob/v6.8/fs/proc/base.c#L1707-L1756)
也可能变化。该机制解释一个可能的竞争窗口。没有使用事后的正常退出推断当时错误可忽略。

1. 仅运行器显式启用 `--owned-exit`。所有 SDK 调用、HTTP 排空和 `phase_finished` 完成后，
   [探针](probe.mjs)注册一次 [beforeExit](https://nodejs.org/docs/latest-v22.x/api/process.html#event-beforeexit)。
   写一条受原 stdout 字节预算约束的同步标记，包含阶段、PID、退出码及单调时钟，再自行 SIGSTOP。
2. 父进程用 [waitid](https://docs.python.org/3/library/os.html#os.waitid) 的 WNOWAIT 查看已拥有的子进程，
   只接受指定 PID 和 SIGSTOP。原锁内再次核验标记、阶段和身份，执行完整采样，要求 Node 为 T
   且资源指标、fd、线程齐备。该采样同样计入原总条数、字节及资源上限。周期采样在获得同一把锁后记开始时间。
3. 在锁内记录放行、向原 PID 发送 SIGCONT、用原 wait4 收齐自然退出。自记录停止到回收不超过
   1 秒，同时不得超过阶段或单格期限。提前退出、缺标记、错身份、任意权限失败、信号发送失败、
   等待超时或观察不全都失败。旧的异常终止清理路径仍负责回收在途进程。
4. [独立核验](oracle.py)重新读取原 stdout、SDK 记录、事件、完整资源采样和内核终态，
   核对 PID、阶段、次序、预算、唯一回收和真实峰值，拒绝插入或替换观察。
   [合同测试](test_contract.py)包含真实 Linux 子进程和时序、权限、缺失及替换反例。
