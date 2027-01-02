# 在线停写与反向交接验收

[工作区实验](../mesh-workspace/README.md)要求先停掉所有目标进程。本实验进一步要求在 ahadb 仍然提供强读、另一租户仍能写入时，把指定库的写权安全交还给临时 PostgreSQL。

## 准备

使用普通 Unix 用户、Python 3.11 或以上、OpenSSL 3、PostgreSQL 18 或 19 和 pgvector 1.0.0。安装步骤见[独立 PostgreSQL 夹具](../mesh-events/README.md)。pgvector 是共享夹具的依赖，这里只传普通内容。服务验证需要支持安装清单 `format=3` 的 ahadb-node 和支持 `content=True` 的[测试夹具](../../clients/interop/cluster_fixture.py)。

脚本只接受本机可执行文件和 PostgreSQL 的绝对安装目录。数据库、证书、身份与业务记录均在私有临时目录中创建。PG 仅监听独立 Unix 套接字。SDK 和投票节点间的连接仅走本机回环地址，管理命令只走本地私有套接字。不要提供业务令牌、已有数据库或套接字路径。

## 运行

从仓库根目录运行。例中的 `PG_BIN` 是包含 `postgres`、`initdb`、`pg_isready`、`psql` 的目录。新程序以 `AHADB_NODE` 指定，旧程序仅供最后一项对照。

```bash
python3 -B experiments/mesh-stop/run.py pg "$PG_BIN"
python3 -B experiments/mesh-stop/run.py isolation "$AHADB_NODE"
python3 -B experiments/mesh-stop/run.py service "$PG_BIN" "$AHADB_NODE"
for order in both-first write-first cancel-first stop-first
do
  python3 -B experiments/mesh-stop/run.py service "$PG_BIN" "$AHADB_NODE" --schedule "$order" || exit 1
done
python3 -B experiments/mesh-stop/run.py legacy "$OLD_AHADB_NODE"
```

| 入口 | 成功条件 |
|---|---|
| `pg` | 临时源库冻结，SQLite 独立生成两套前缀，缺少停写凭据时拒绝导入。服务路径标记为 `NOT_RUN` |
| [isolation](isolation.py) | 普通模式和受控模式互相拒绝旧盘，改回正确模式能恢复。两个异模式节点在观察期内没有组成可写多数派，增加同模式节点后能写入和停写 |
| [service](online.py) | 默认让更新、取消和停写并发。四种可选顺序覆盖停写前先完成两者、仅更新、仅取消、均未完成。均要求真实多数派、换主、逐条查证、在线回切和原主回归，最终输出 `STOP PASS` |
| [legacy](legacy.py) | 旧程序须支持普通内容且尚不支持 `serve-controlled`。三个进程明确拒绝新命令。同一配置与数据路径改用 `serve` 后能正常读写 |

未收到判定、意外错误或对照不一致均使对应命令失败。不要用 `legacy` 的成功替代 `service`。调度参数控制谁先完成，无法把默认并发强制成某种结果。

脚本拒绝关闭 Python 断言。单次[控制调用](control.py)最长 15 秒，旧版读写、模式隔离以及完整服务的异步阶段分别限 60、150、180 秒。建议 CI 每条命令保留 300 秒，超时先发 SIGTERM 以便清理。临时脚本通过 `exec` 启动真实节点，每次启动使用新的套接字名。

[停写边界和实测证据](../../docs/ahadb-v1/mesh-stop.md)列出已覆盖和仍未覆盖的迁移条件。
