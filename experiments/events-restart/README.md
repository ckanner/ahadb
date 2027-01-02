# 事件日志与三进程恢复

单机启动三个独立进程。每个进程拥有自己的 TiKV Raft Engine 卷、私有 Turso 临时目录和启动标识。[故障控制器](tests/support/cluster.rs)通过私有 Unix 套接字转交真实 protobuf 消息、隔离节点并回收进程。选举、提交、应用、授权、读屏障和重开只使用[正式 Node](../../crates/cloud/transaction/README.md)。同一持久消费目录由当前获准的负责人顺序打开。

在本目录用 Rust 1.101.0、Linux 或 macOS 运行。需具备仓库指定的原生依赖构建环境。

```sh
export CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 CXXFLAGS=-g0
cargo +1.101.0 clippy --locked --all-targets -- -D warnings
cargo +1.101.0 test --locked --tests -- --test-threads=1 --show-output
```

[唯一测试](tests/restart.rs)必须通过，不得跳过。按顺序出现下面四条观察标记。控制器为场景预留 120 秒，启动及单次套接字读写上限 25 秒，帧和待转发字节上限各 8 MiB。接收端显式恢复阻塞模式，避免部分系统继承监听套接字的非阻塞设置。

| 观察标记 | 已检查的条件 |
| --- | --- |
| `EVENTS,minority_silent` | 旧版 SQL 提交后停止一个副本。两票批准同一组的三个更新和一个落选，包含两个主体。核对 1536 维向量、原始 stamp、私有可见性和第一条投递。只剩一票时新派发未得到读屏障，收件文件逐字节不变。 |
| `EVENTS,exact_replay` | 在三进程都已被 SIGKILL 后，只恢复旧多数派的一员及缺席副本。通过真实选举和追赶核对已提交完整头、向量排序和四份原回复。新主完成授权切换前不得派发。 |
| `EVENTS,resume_after_handoff` | 新主再提交一次写入。按原游标先收完旧快照，再读取新切点。用最初安装凭据模拟第一次消费确认丢失，接收方仅再接受两个唯一操作。旧主恢复后全部日志达到相同位置与摘要。 |
| `EVENTS,all_restart_and_revoke` | 再次杀死三个进程，清除临时 SQL 文件，仅凭原基线、准确进度和各自日志恢复。换主后空轮询不重复处理。撤权阻止行、查证和派发，其他主体仍可重新订阅，旧授权游标失效。 |

本实验还没有跨主机网络、异地卷切换和外部幂等服务。通过只证明这个受控历史。更大语料及消费端自身在同步后退出由[独立实验](../event-outbox/README.md)验证，均不计入单测覆盖。
