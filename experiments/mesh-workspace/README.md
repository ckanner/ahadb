# 工作区权限与并发停写对照

本实验给[会话演练](../mesh-session-live/README.md)补上两类证据。第一类区分项目写入许可、会话作者、组织只读成员和分享凭证。第二类用三个及以上独立 PostgreSQL 连接直接观察锁等待，核对停写、失败回滚、反向导入和再次取得写权。

## 运行

使用普通 Unix 用户、Python 3.11 及以上版本，安装依赖的步骤参见[独立 PostgreSQL 与 OpenSSL](../mesh-events/README.md)。这里沿用[私有 PG 夹具](../mesh-events/postgres.py)，需要 PostgreSQL 18 或 19 及 pgvector 1.0.0。权限与停写测试不使用向量运算。完整私有模式还需要支持清单 `format=3` 的 ahadb-node 和[测试夹具](../../clients/interop/cluster_fixture.py)。

从仓库根目录运行。指定绝对的可执行文件目录，不接收数据库地址。

```bash
python3 -B experiments/mesh-workspace/run.py pg "$PG_BIN"
python3 -B experiments/mesh-workspace/run.py private "$PG_BIN" "$AHADB_NODE"
```

- `pg` 运行 30 组权限场景，在撤销前后分别对照独立预期、PG 和 SQLite。它还会构造一次会越过停写边界的反例，核验四组实际行锁交错，用本机 SQLite 的四对事件和内容演练回灌。
- `private` 添加两个租户、三个本地投票进程和实际 HTTPS 请求。回灌材料换为四份真实请求和原始应答。两个租户复用项目、任务和请求号以检查串读。程序会强杀三个进程，离线更换凭证，只恢复原主以外的两台。回切前所有进程都要退出。
- `GAP` 是已经观察到的服务行为差异。项目成员看不到需要共享的组织会话，来源用户也无法按作者读取。`WORKSPACE GUARDED PASS` 只覆盖选定模式的已实现检查。出现未预期的暴露、少了应有的拒绝、锁等待未发生、前缀或原始字节对不上均失败。未跑的范围另列 `NOT_RUN`。

临时 PG 只绑定私有 Unix socket。测试节点只使用新建目录和 loopback，证书与令牌当次生成。禁止关闭 Python 断言。PG 命令最长 20 秒，观察锁等待限 3 秒，异步服务阶段限 120 秒。外层若限时，建议至少 240 秒并先发 SIGTERM 以便清理。

## 检查位置

- [合成事实](facts.sql)、[项目和会话权限查询](permissions.sql)、[SQLite 判定及手写预期](rights.py)。
- [独立反例与交接状态](fence.sql)、[并发执行及回切](handoff.py)、[固定样本和 SQLite 重开](journal.py)。
- [私有服务对照](voters.py)和[执行入口](run.py)。所有角色、会话、凭证与转换规则均限本实验。

[完整证据与缺口](../../docs/ahadb-v1/mesh-workspace.md)列出业务路径、切点语义及没有覆盖的迁移条件。
