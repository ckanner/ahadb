# T40 · 丢弃计算目录后的归档恢复

[测试入口](tests/recovery.rs)仅装配 [ahadb-archive](../../crates/cloud/archive/README.md) 与 [ahadb-owner](../../crates/cloud/owner/src/lib.rs)。这是合成请求、固定两行任务表和模拟已决定前缀。每个子进程有自己的临时目录与 45 秒期限，进程正常退出后删除计算目录。父进程检查独立完成标记，避免过滤器没有选中测试仍返回成功。

## 从仓库根目录复跑

```bash
set -euo pipefail
unset AHADB_ARCHIVE_RECOVERY_CHILD AHADB_ARCHIVE_RECOVERY_DIRECTORY
unset LLVM_PROFILE_FILE RUSTFLAGS CARGO_ENCODED_RUSTFLAGS
export CARGO_BUILD_JOBS=1 CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0
CARGO_TARGET_DIR="$(pwd -P)/target/archive-recovery"
export CARGO_TARGET_DIR
manifest=experiments/archive-recovery/Cargo.toml
cargo +1.101.0 fmt --manifest-path "$manifest" --all -- --check
cargo +1.101.0 clippy --manifest-path "$manifest" --all-targets --all-features --locked -- -D warnings
cargo +1.101.0 test --manifest-path "$manifest" --locked --test recovery -- --test-threads=1
```

Linux 或 macOS 需要本地临时文件系统支持同目录硬链接。该目录仅存合成测试数据。适配器先写临时文件并同步，再用硬链接排他创建，读取按指定键且限制长度。没有连接云账号。父进程故意破坏自己创建的临时对象，生产接口没有覆盖和删除方法。

## 逐项核对

1. 发布进程在位置 40 制作镜像，41–43 和 44–47 各形成一个段。三个批准组各有两个真实并行任务，第二组全为零帧。其余位置覆盖拒绝、配置、控制和归档进度。保留 SQL 原结果、真实日志增量与提交后投影。
2. 用握手阻塞后台第一次段上传。前台继续完成另外两个真实 SQL 组，确认归档水位尚未变化才放行。丢失两次条件创建的成功响应并重试两个完整段，最终只创建六个对象，另四次命中已有身份。
3. 后台在实际回读数据上逐组核对成员请求、回复、日志偏移、承诺及最终投影，重新调用 `Owner::recover`。验证所需的请求序列、至多一个非空帧及控制命令由固定夹具给定。此夹具不能解码任意业务命令。
4. 父进程只保留对象、模拟组的切点与独立摘要、故障定位键及核对用的原始观测值。恢复进程仅从对象和已固定切点取业务数据。删除末段、截断、等长破坏、旧检查点替换分别由四个新进程验证失败，末段受损时仍能按独立旧引用恢复明确的历史切点。
5. 恢复完整对象后，在第六个子进程中重建位置 43 的历史切点和位置 47 的最新归档，再补齐 48、49 两条可信控制尾部。父进程将两个切点的所有原始结果、行版本和 SQL 随机值分别与发布进程的实际输出按字节核对。

这是进程退出、文件装配和故障注入。没有测试真实云、多数派、任意断电、共享组回收或生产流量。专属工作线程的阻塞实验不能替代 [T42](../../docs/ahadb-v1/roadmap.md) 的长时间断桶和跨区接管。单元覆盖另行采集，禁止混入本实验的 profile。
