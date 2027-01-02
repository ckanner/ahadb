# 会话协作、投递与断点回切验收

一位工作区主体的两个运行进程，在同一个会话版本上争用两条待处理消息。测试先用 SQLite 独立计算两种合法结果，再向实际 ahadb 进程提交。PG 持有会话迁移前的日志和整个演练的投递授权。详细行为、限制与证据见[会话验收](../../docs/ahadb-v1/mesh-session-live.md)。

## 运行

使用和[向量对照](../mesh-events/README.md)相同的 Python、OpenSSL、独立 PostgreSQL 18/19 构建及支持普通内容和项目授权的 ahadb-node。这里复用该目录的[私有 PG 启动脚本](../mesh-events/postgres.py)，所以 PG 构建同样需要 pgvector 1.0.0。本实验不测向量准确性。

从仓库根目录，以普通 Unix 用户执行。`PG_BIN` 指向绝对路径，`AHADB_NODE` 指向待验收的可执行文件。完整模式使用[三副本夹具](../../clients/interop/cluster_fixture.py)的 `events=True, content=True`，在安装清单 `format=3` 中显式开启第一个测试库的普通内容。缺少支持时应失败。两种模式都只使用新建的私有测试目录，不接受现有数据库连接串。

```bash
python3 -B experiments/mesh-session-live/run.py pg "$PG_BIN"
python3 -B experiments/mesh-session-live/run.py service "$PG_BIN" "$AHADB_NODE"
```

- `pg` 运行两个 PG 连接的队列锁验证、SQLite 和 PG 的日志确认屏障、进程中断及两位可能胜者对应的合法状态的 SQL 计算。不会启动 ahadb，输出 `NOT_RUN` 项。
- `service` 重做上述准备，另开 3 个本地副本与 2 个独立 Python 客户端。要求只有一位胜者，另一位得到有原始回执的条件未命中。实际读回 8 个会话版本和 9 个请求的原始结果。每条变更必须是[普通内容](../../crates/cloud/events/README.md)，没有模型、标签或向量。服务端在重启前后都须拒绝对未注册模型的查询。回切前停止所有服务进程，在 PG 恢复写入后再由空白 SQLite 文件重建。
- 指定 `python -O`、缺少依赖、任何凭据或投影不一致都会失败。PG 命令有 20 秒超时，锁和本地子进程有独立时限，完整模式的异步服务阶段限 150 秒。若 CI 另设进程总时限，建议至少 240 秒并先发 SIGTERM 以便清理。没有自动重试业务写。

## 代码范围

| 文件 | 观察内容 |
|---|---|
| [scenario.py](scenario.py) | 固定合成输入、各步明确的期望行及唯一的附件构造入口 |
| [session.py](session.py) | SQLite JSON、排序、使用者条件、回退、事务与本地日志 |
| [source.py](source.py) | PG 的事件领取、会话写入许可、日志和条件交接 |
| [local.py](local.py) | 先执行两种 SQL 结果，复核 PG 确认及中断 |
| [worker.py](worker.py) | 待标记日志的写入进程、并发请求进程及独立幂等接收端 |
| [service.py](service.py) | HTTPS 发起、读屏障、原文查证、游标与原始字节 |
| [run.py](run.py) | 固定实验时序、换主与逆向恢复 |

脚本只装配正式 SDK 和数据库，测试中的表、角色、条件提升与消费者都不充当线上服务。不读 Mesh 检出、业务凭据、生产会话或真实工具结果。
