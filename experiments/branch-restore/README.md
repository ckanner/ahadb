# T41 · 源库推进、分支独立与备份恢复

[验证夹具](tests/restore.rs)链接 [ahadb-retention](../../crates/cloud/retention/README.md)、[ahadb-archive](../../crates/cloud/archive/README.md) 和 Turso 0.8.4。它在本地临时目录创建主域、备份域及恢复后的新域。数据均为合成输入，身份映射、批准来源和目录串行顺序由测试驱动给定。

## 从仓库根目录复跑

```bash
set -euo pipefail
unset LLVM_PROFILE_FILE RUSTFLAGS CARGO_ENCODED_RUSTFLAGS
export CARGO_BUILD_JOBS=1 CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0
CARGO_TARGET_DIR="$(pwd -P)/target/branch-restore"
export CARGO_TARGET_DIR
manifest=experiments/branch-restore/Cargo.toml
cargo +1.101.0 fmt --manifest-path "$manifest" --all -- --check
cargo +1.101.0 clippy --manifest-path "$manifest" --all-targets --all-features --locked -- -D warnings
cargo +1.101.0 test --manifest-path "$manifest" --locked --test restore -- --test-threads=1
```

需要支持同目录硬链接的临时文件系统。夹具用临时文件加排他硬链接模拟条件创建，每次打开 SQL 数据都使用新目录和真实逻辑日志文件。没有连接云或生产实例。单元覆盖必须另行采集。

## 断言边界

1. 用真实 MVCC 创建一条带索引任务和四张私有状态表。批准一次更新，保留 SQL 返回的行版本、随机数和真实日志增量。每次重新打开都检查引擎消费末端、索引、当前行及四类私有状态。
2. 对同一切点启动两个线程，分别复制分支及备份。两个线程都在第一次精确 GET 处阻塞。此时源库再批准一次真实更新。确认历史根仍受保护才放行，分支与备份必须重建冻结时的行值。
3. 让新租用和已准备的认领在两个线程上争用同一目录。允许任意合法先后，不能两者均成功。后代仍使用全部前缀，旧根的可回收对象数必须为零。
4. 分支确认独立后在分支上追加事务，业务版本从 1 变为 11。原库为 2。原库退役并认领后，夹具仅删除测试临时目录中获准的六个键。再次打开分支仍为 11，原 outbox、回执、成员权限与游标均为空。
5. 丢弃活动目录和旧内存目录，只凭单独保留的备份定位信息、备份库与本地适配器核验原切点。业务行、四张私有状态表必须完整保留。再恢复到新世代沙箱。移除备份目录后，旧备份打开失败，独立沙箱仍可读且没有旧派发状态。单备份引导的目录依然禁止 GC。

实测证明固定夹具下的物理独立性和状态机互斥。该实验不能证明多站点持久性、真实访问密钥的独立性、任意 SQL 模式的隔离、线上高可用或 Mesh 生产迁移。
