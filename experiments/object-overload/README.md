# 开环过载、租户进展与显式 SQL batch

本实验执行 [PLAN.md](PLAN.md) 的固定工作负载。四库、两租户、一个正式 worker；
32/s 热点写入、4/s 另一租户强读、2/s control，持续 30 秒。每个计划到达都在
发出前保存；原 SQL 不重试。客户端过载、迟到到达、服务拒绝、UNKNOWN 和传输错误
分别计入完整分母。当前基础配置不启用并行读池。

另有 64 个单语句独立事务与 8 个八语句事务的等量数据对照。两个阶段都写入同样
64 行，并保存每条语句的随机原结果；报告明确区分事务/s 和逻辑操作/s。这使用
已有 `prepare([...statements], identity)` / `execute`，不宣称服务器 group commit。

到达时钟保留原始绝对时间，每次期限检查返回前固定让出一次事件循环 turn。
该动作不读取 active、不等待空位或 SDK 完成，也不平移后续计划；它让已经过期的
连续到达之间仍有处理就绪 I/O 的机会。一次 turn 不代表固定耗时，也不保证清空
全部 I/O。真实 64 个调用未完成时仍立即记录 generator_rejected，原 1 秒 lag、
30 秒窗口、1140 分母和全部失败判据不变。确定性回归同时保留旧微任务追赶反例和
71 个到达、64 个真实阻塞调用仍拒绝 7 个的证明。历史失败与修订来源见
[生命周期验证台账](../../docs/engineering/admission-lifecycle-validation-2026-11-22.md)。

## 过载阶段的证据写入与实际调度

[Linux 首次失败](https://github.com/ckanner/ahadb/actions/runs/53158151104/job/164703348138)
使用 checkout `8ad4c6ab166bd4b69d3e8bb8b0dc0a46755d36bb`。
[原始归档](https://github.com/ckanner/ahadb/actions/runs/53158151104/artifacts/18430266525)
ZIP SHA-256 为 `e974db0a5e13fe69bcce1fce46c84ed6a61972479d4c6d47c98830d152ae04f9`。
全部 1,140 次到达都有原 POST，生成器最高已占用 8 槽，35 次 `call_started` 超过
1 秒。首个为 hot-557 的 1,008.212 ms，最大为 hot-575 的 1,284.132 ms。原 oracle
拒绝 `offered-rate-not-reached`，原件必须在原 checkout 审计。六个窗口都有三条
lane 取得进展，仍保留整次失败。

旧探针在事件循环中逐行同步刷盘，且与 S3 观察器争用同一原件锁。仅
`call_offered` 到 `call_started` 间就出现 186.606 ms 间隔，`call_started`
到 `http_request` 最长 521.016 ms。S3 与资源采样也出现交叠空档，原件无逐个
系统调用计时，无法将每次停顿唯一归因于磁盘或锁。

新探针保留原输入的同步准备和所有非过载阶段的同步写入。仅过载期间，
[异步证据写入器](overload_journal.mjs) 在一批落盘期间接收下一批，上一批结束即
刷写，始终按顺序处理。锁轮询让出事件循环，原件锁内先持久化累计预算，再独占
创建并同步每个新内容，全部操作完成后才解锁。随后逐文件追加并同步该批账本。
待写原始字节另外受 128 MiB 上限约束。写入失败将使后续屏障失败，无法通过正常
排空。发出请求前须等到该请求及之前的到达与开始记录全部落盘，响应持久化后才
交给 SDK，已提交原结果和回执持久化后才记录调用结束。等待期间始终占用调用槽。

除原开始时刻之外，oracle 还根据终态中的 `dispatched_ns` 检查进入实际
`fetch` 的时刻同样距原计划至多 1 秒。该时刻位于请求证据刷盘之后，不等同于
数据包离开网卡的时刻。缺失、错序或超时均失败。测试覆盖持锁时完整生成并按 64
槽拒绝、证据写入失败、真实 SDK 与本机 HTTP 的提交字节、解码失败、拒绝和断线。
这些回归只验证探针。完整 Linux 服务、S3 归档与负控必须用新 checkout 独立重跑。

## 执行

需要正式 release `ahadb-server` 及完整构建 receipt、Node 22.16.0、SeaweedFS 4.51。
运行前提交并冻结夹具及正式产品来源；与其他测试、编译和后端负载协调安静窗口。

```sh
python -m unittest discover -s experiments/object-overload -p test_contract.py
node --test experiments/object-overload/test_schedule.mjs
node --check experiments/object-overload/probe.mjs

python experiments/object-overload/run.py \
  --source-root /absolute/frozen-product-checkout \
  --server /absolute/release/ahadb-server \
  --build-record /absolute/service-build/build.json \
  --weed /absolute/weed \
  --evidence /absolute/evidence/object-overload-attempt-1

python experiments/object-overload/oracle.py /absolute/evidence/object-overload-attempt-1
python experiments/object-overload/controls.py /absolute/evidence/object-overload-attempt-1 \
  --output /absolute/evidence/object-overload-attempt-1-controls
```

`--source-root` 固定正式产品，夹具使用自身 checkout。归档分别绑定正式构建输入、
本目录、原 byte collector / proc sampler / launcher / independent wire reader。
审计在原夹具 checkout 执行。新目录不在现行 `object-service/build.py` 的构建输入
集合；原 Rust/SDK 等正式输入发生变化时必须新构建，不能复用旧 receipt。

runner 只产生 `OBSERVED_NOT_AUDITED`。独立 oracle、18 个负控、修改 summary 的
正控以及最后的原件复核全部完成，才能将此固定合同标为通过。所有失败目录保留，
不调大 deadline、不少发请求、不删除慢样本、不修改原始 receipt。

## 读数

- `open_loop`：完整 1,140 次计划到达、实际生成与 fetch 启动延迟、六个 5 秒窗口的各 lane 进展。
  本窗到达的成功须在本窗结束前完成；排空后的成功不能填补停滞窗口。
- `measured.single/batch`：同逻辑数据的独立事务数、逻辑操作数、原始延迟和 S3 工作量。
  固定先 single 后 batch 的一次对照不提供稳定提速比例或统计置信区间。
- `measured.overload`：全部原状态、包括排空的实际总时间、服务调用延迟及从计划
  到达算起的延迟。服务拒绝保留在总分母；原 UNKNOWN 不因后来查到 committed 改写。
- `results`：全部原身份最终 committed / cancelled，原 receipt / 随机结果和全部行。
- `publication_closures`：完整 HEAD 条件版本链、不可变依赖完整回读早于发布、原结果
  与每次 committed 回复之间的关系。
- `resources`：owned daemon 的原始 proc 采样、实际采样间隔、wait4 生命周期峰值、
  缓存/后端分开计量，以及正常停止与私有目录回收的原始身份。

完整 S3 观察器的文件同步和连接关闭开销仍存在。本机结果不能外推成真实 AWS TPS、
无代理 SLO 或任意负载下的公平性；RSS 采样也不是硬上限。动态 fleet、冷启动风暴、
持续 GC、lazy VFS 和并行读池由各自的新合同验证。
