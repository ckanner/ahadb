# 项目内候选检索与反向补齐

在临时 PostgreSQL 中装载 5 条合成元数据，逐条回读 1,536 维向量和原始字段。完整模式还会调用[正式 Python SDK](../../clients/python/README.md)，使用 TLS 访问三个本地 ahadb 进程，核对两次检索改写、两次下架、游标和原始回执，再反向补齐 PG。业务输入与限制见[验收说明](../../docs/ahadb-v1/mesh-events.md)。不需要 Mesh 检出、账号、对象存储或媒体文件。

## 环境

- 使用普通 Unix 用户、Python 3.11 或更新版本、带 STRICT 表支持的 SQLite 及 OpenSSL 命令行。Python 仅用标准库和仓库内 SDK。不允许 `python -O`。
- `PG_BIN` 是单独构建的 PostgreSQL 18 或 19 的绝对 `bin` 目录，需包含 `postgres`、`initdb`、`pg_isready` 和 `psql`。[现有 PG 构建步骤](../../.github/workflows/cloud-native.yml)固定 18.7 和 19.0，使用专用前缀。不要指向正在提供服务的安装。
- 该安装必须已经具备 [pgvector 1.0.0](https://github.com/pgvector/pgvector/tree/v1.0.0)。在新建的试验库执行 [CREATE EXTENSION](https://www.postgresql.org/docs/19/sql-createextension.html)，无法用替身代替该扩展。安装缺失、版本不符、SQL 错误或服务不支持项目查询都会使对应命令失败。
- 完整模式使用具备事件授权的 [Cluster](../../clients/interop/cluster_fixture.py) 和同一候选的 `ahadb-node`。运行时只生成临时证书、授权和副本目录。

例如，在 Linux CI 刚刚编译好的独立 `$RUNNER_TEMP/pg` 内安装扩展。先校验压缩包，再调用该构建的 `pg_config`，不写宿主 PG 目录。官方标签 `v1.0.0` 对应 `5ffa949c3f286ec8fe3b37ec4c17dd24d2522afc`。

```bash
set -euo pipefail
export PG_BIN="$RUNNER_TEMP/pg/bin"
test "$("$PG_BIN/pg_config" --pkglibdir)" = "$RUNNER_TEMP/pg/lib/postgresql"
test "$("$PG_BIN/pg_config" --sharedir)" = "$RUNNER_TEMP/pg/share/postgresql"
src="$(mktemp -d "$RUNNER_TEMP/mesh-vector.XXXXXXXX")"
curl -fsSL --proto '=https' --retry 2 --max-time 90 \
  https://codeload.github.com/pgvector/pgvector/tar.gz/refs/tags/v1.0.0 -o "$src/vector.tgz"
echo "4c51677b5620bce4544f06b34e354805ce05662be58927ae6119ce54c4d15952  $src/vector.tgz" | sha256sum --check --strict
tar -xzf "$src/vector.tgz" -C "$src"
make -C "$src/pgvector-1.0.0" -j2 PG_CONFIG="$PG_BIN/pg_config"
make -C "$src/pgvector-1.0.0" install PG_CONFIG="$PG_BIN/pg_config"
```

## 从仓库根目录运行

```bash
python3 -B experiments/mesh-events/run.py pg "$PG_BIN"
python3 -B experiments/mesh-events/run.py service "$PG_BIN" "$AHADB_NODE"
```

`pg` 只检查 PG 与 SDK 编码，明确输出 `NOT_RUN service, restart, reverse`。`service` 重新建库并执行完整流程，任何路径缺失都不能退回 PG 单测。两者均不会读取外部连接串。独立 PG 使用 `/tmp` 下新建的私有目录、唯一 Unix socket，关闭 TCP。启动后检查目录、主版本和补丁版本、连接方式、`fsync` 和同步提交。每个 PG 命令最多 20 秒，SQL 执行最多 8 秒，服务演练另有 150 秒异步超时。失败时回收已启动的子进程，存在活动 PG 标记时拒绝删除数据目录。

[输入](facts.py)固定业务预期与顺序。[SQL](schema.sql)只服务于这组单写者测试。[PG 夹具](postgres.py)验证二进制向量、事务回滚与写入世代。[跨端观察](rehearsal.py)每次重开独立 SQLite 证据表，发送前保存请求，取回真实事件后保存 Change、续读令牌和回执。实验不实现生产 CDC、权限系统、协调器或路由切换。
