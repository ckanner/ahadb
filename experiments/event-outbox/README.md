# 事件与持久消费的独立验收

[测试入口](tests/physical.rs)只构造合成输入、组合已发布的库接口和检查观察值。实际任务条件更新由 [owner](../../crates/cloud/owner/src/lib.rs) 调用 Turso 0.8.4 完成。账本、向量、游标和消费端使用 [events](../../crates/cloud/events/README.md) 和 [decision](../../crates/cloud/decision/src/lib.rs)。这个夹具由本地驱动器指定决定，不含真实共识、外部服务和用户数据。

在本目录的 Linux 或 macOS 环境运行。Rust 1.101.0，独立锁文件，单进程依次执行三项。首次构建之后可将 `--locked` 换成 `--frozen` 复跑。

```sh
export CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0
cargo +1.101.0 clippy --locked --all-targets -- -D warnings
cargo +1.101.0 test --locked --tests -- --test-threads=1 --show-output
```

| 测试 | 必须成立的观察 |
| --- | --- |
| `physical_cuts_keep_vectors_events_and_original_results_together` | 13 组，每组 16 个连接逆序更新 208 条任务。再提交删除与落选，合计 14 个切点、210 个原结果、207 条可见事件。校验 SQL 版本、随机值、原向量、末分量、同组分页、跨切点追赶、撤权及冷重建。 |
| `rejected_groups_never_publish_their_real_sql_rows_or_events` | 先实际执行私有 SQL，再分别改变附加字节、复用操作 ID、取消最后一员。拒绝后不发布任何成员。改动已决定物理帧必须阻止恢复。 |
| `inbox_lost_ack` | 私有目录内传送精确已批准批次，子进程同步第一条后停在测试屏障。父进程确认排他锁，向自己的子进程发送 SIGKILL 并回收。等待屏障最多 30 秒。丢 ACK 后原页重发文件逐字节不变，新增切点后按原游标读满 3 条，验证旧文件回退和撤权。 |

向量对照取自 [Mesh 的精确排序需求](../../docs/ahadb-v1/mesh.md)。固定 1536 维语料，第一个分量为任务号减 100，最后一个为 11，中间全零。查询取第一单位轴，独立期望分数为 `x / hypot(x, 11)`，绝对误差小于 `1e-14`。检查前 200 项、稀有标签、另一个项目和另一个主体的高分诱饵以及删除后立即重排。所有观察直接断言，任一失败、跳过或子进程未按期终止均不通过。

本地三项不计入单元覆盖。跨机共识、业务共享授权、多事件、真正 pgvector、工具收费、对象存储恢复与真实 Mesh 迁移的结论仍为 `NOT_RUN`。
