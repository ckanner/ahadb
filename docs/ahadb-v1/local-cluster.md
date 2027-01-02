# 用隔离的 kind 集群验证三个投票节点

这是 [M5/T50](roadmap.md) 的单机安装与重启测试。运行的服务是 [ahadb-node](../../crates/cloud/node/README.md)，每个进程同时运行投票、事务投影、内部复制和 HTTPS。数据来自[现有多进程客户端夹具](../../clients/interop/cluster_fixture.py)的两个合成租户。测试不读取 Mesh 数据，不需要对象存储。

**候选验收状态**　离线策略、临时证书与清单结构已在本机检查。镜像构建、kind 启动、实际 PVC 复用和客户端恢复在此候选上为 `NOT_RUN`。以[专用工作流](../../.github/workflows/local-cluster.yml)在对应提交的实测结果更新状态。现有宿主 Docker 或 Kubernetes 上下文不参与验收。

## 两种运行方式

只检验脚本和策略时，使用 Python 3.11 或更新版本和本地 OpenSSL。下列 17 项测试不访问 Docker、Kubernetes 或外部地址。临时 CA 和证书由 OpenSSL 生成。测试控制路径使用替身，不能作为数据库进程已运行的证明。

```sh
python3 -I -B deploy/local/test_local.py -v
```

完整实验优先运行 PR CI。也可以准备**专用、可销毁的 Linux amd64 虚拟机**，安装 Docker Engine、Rustup、OpenSSL、curl、Python 及 Rust/C++ 构建依赖。宿主必须允许当前用户访问本机 Docker Unix 套接字。不要在共享宿主或已有开发集群的机器上执行。工作目录从仓库根开始。

```sh
export CARGO_TARGET_DIR="$PWD/target/local-node"
export CARGO_BUILD_JOBS=2 CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0 CXXFLAGS=-g0
rustup toolchain install 1.101.0 --profile minimal
cargo +1.101.0 fetch --locked --manifest-path crates/cloud/Cargo.toml
cargo +1.101.0 build --frozen --manifest-path crates/cloud/Cargo.toml --bin ahadb-node
python3 -I -B -u deploy/local/ephemeral.py --disposable-linux-vm \
  "$CARGO_TARGET_DIR/debug/ahadb-node"
```

[启动器](../../deploy/local/ephemeral.py)拒绝已有容器、既有 kind 网络及重复镜像名。它为本轮创建私有目录与随机集群名，清空进程环境，独立设置 `HOME`、`KUBECONFIG`、`DOCKER_CONFIG` 和本机 Unix 套接字。kind 创建与删除显式指定同一份新配置。kubectl 首先只解析该文件。控制面容器必须属于本轮集群，唯一上下文的服务地址必须等于新容器在 `127.0.0.1` 上公布的随机端口，凭据须全部内嵌。拒绝多个上下文、凭据插件、证书文件引用和代理。后续集群操作均固定该路径和上下文。

## 工具与镜像

| 输入 | 固定依据 |
| --- | --- |
| CI | 一台 [GitHub 托管](https://docs.github.com/en/actions/reference/workflows-and-actions/variables)的 `ubuntu-24.04` 临时 runner。[checkout 7.0.1](https://github.com/actions/checkout/releases/tag/v7.0.1) 和 [setup-python 7.1.0](https://github.com/actions/setup-python/releases/tag/v7.1.0) 按完整提交固定。最小只读仓库权限，禁止保留 checkout 凭据，不提供云密钥、镜像仓库凭据或 OIDC 签发权限 |
| 集群 | [kind 0.33.0](https://github.com/kubernetes-sigs/kind/releases/tag/v0.33.0) 与该版本公布的 `kindest/node:v1.36.4` 摘要，取[双云共同目标](kubernetes.md)的 1.36 次版本。节点镜像在[资源定义](../../deploy/local/resources.py)内固定。工作流同时核对集群和用户端版本 |
| 工具 | [kind 官方 Linux 二进制](https://github.com/kubernetes-sigs/kind/releases/expanded_assets/v0.33.0)与 [kubectl v1.36.8 校验值](https://dl.k8s.io/release/v1.36.8/bin/linux/amd64/kubectl.sha256)于 2027-01-01 复核。下载后核对预置 SHA-256，再授予执行权限。宿主 Docker Engine 版本随托管镜像变化，单独记录 |
| 数据库镜像 | [Rust 1.101.0 工作区锁](../../crates/cloud/Cargo.lock)编译唯一二进制。[Dockerfile](../../deploy/local/Dockerfile) 使用 [Ubuntu 24.04 官方镜像摘要](https://hub.docker.com/v2/repositories/library/ubuntu/tags/24.04)。上下文只含 Dockerfile 与该二进制。核对宿主和镜像内的 SHA-256 后通过 [kind load](https://kind.sigs.k8s.io/docs/user/quick-start/) 本地导入。测试标签随机，Pod 禁用拉取，不推送镜像 |

## 身份、存储和流量

- [kind 配置](https://kind.sigs.k8s.io/docs/user/configuration/)包含一个控制面与三个 worker。每个 worker 有独立的投票号及模拟可用区标签。每票用独立的 [local PV](https://kubernetes.io/docs/concepts/storage/volumes/#local)、静态绑定的 RWO PVC、节点亲和及 `Retain`。目录创建在新 worker 内，数据放在卷下的 `ahadb` 子目录。每次启动和停止都核对 PV、PVC 的 UID 与绑定关系。首次要求目录为空，重新打开要求原数据仍在。1 GiB 是卷声明值，未对宿主文件系统施加强制配额。
- 同一受信二进制执行一次 `prepare`。三个 Pod 取得完全一致的安装字节和批准摘要。每次启动新建独立[不可变 Secret](https://kubernetes.io/docs/concepts/configuration/secret/)，通过标准输入创建，挂载只读。私有 CA 签发密钥与 Bearer 明文留在控制端。每个 Pod 只得到本机内部私钥、三份内部叶证书、节点 CA 公共证书、HTTPS 证书与私钥、授权摘要和配置文件。
- 内部服务只提供 1 → 2、1 → 3、2 → 3 三条 mTLS 通路。低号节点拨号，高号节点监听。固定数字地址由本轮 ClusterIP 生成，证书 SAN 沿用[节点和部署身份](../../crates/cloud/streams/src/security.rs)。[网络策略](https://kubernetes.io/docs/concepts/services-networking/network-policies/)声明只允许指定源、目的和复制端口。此处未用未授权流量实测 CNI 拦截。Pod 无服务账户令牌，非 root、无额外能力、只读根文件系统。无 Ingress、NodePort、宿主网络或 Docker 套接字挂载。
- 客户端端口只监听 Pod 内 `127.0.0.1:8422`。外部验证使用每个 Pod 独立的 [port-forward](https://kubernetes.io/docs/reference/kubectl/generated/kubectl_port-forward/) 和临时回环端口。客户端按 `localhost` 验证 HTTPS 证书，执行 TLS 1.3 请求。仅复制服务启用 `publishNotReadyAddresses`，以便选举前建立连接。测试故意不写入[客户端就绪条件](https://kubernetes.io/docs/concepts/workloads/pods/pod-lifecycle/#pod-readiness)。`Running` 与 `ContainersReady` 只允许开始直接探测，任何 Pod 误报 `Ready` 均导致测试失败。
- Pod 采用 `restartPolicy: Never`。删除前核对 Pod UID，按正常宽限期等待 Pod 消失，再检查 worker 容器运行时已停止原容器。随后才可在同一卷上用 `fenced` 重开。先为同时启动的所有节点递增各自启动代，再为每个节点发放全新 `boot` 与完整启动向量。控制端失去状态后直接废弃实验。这里不提供生产防回滚证明或无人值守重启。

## 可判定的通过条件

[实验](../../deploy/local/exercise.py)在实际创建前执行服务端严格 dry-run。复用[客户端查证和持久请求](../../clients/interop/cluster.py)。负责人发现只轮询查证接口。新写必须有实际更新的结果，并用原身份、原请求和字节完全相同的响应复验。超时、拒绝、未命中及写入结果不明确均不能计为成功。禁止换请求身份补写。

| 工作流标记 | 必须先完成的证据 |
| --- | --- |
| `KIND_BOOT` | 三票三卷。两个租户用相同请求号在各自的库独立写入，分别得到可区分的原始结果 |
| `KIND_LOSS` | 删除第一租户当前负责人。仅余两票，按原身份查证首笔，再以版本 1 为条件写入同一任务 |
| `KIND_REJOIN` | 恢复第一票，随后停止另一票。新的两票多数派必须包含刚恢复的投票节点。核对前两笔后按版本 2 再写 |
| `KIND_RESTART` | 补回第二票，停掉全部三票后重开原卷。核对两个租户全部四份既有回执，按版本 3 再写并查证。全程恰有八个不同 Pod UID |
| `KIND_CLEAN` | 关闭客户端转发，删除本轮 kind 集群、实验镜像标签、临时密钥和配置。失败也进入清理逻辑。任务被强制终止时由一次性虚拟机销毁剩余资源 |

本实验通过后只支持固定三票与有限日志的安装、正常停止和重开结论。它未覆盖多角色 Helm Chart、Operator 自动换代、断电或磁盘失联、滚动升级、密钥轮换、真实 CSI 隔离与同步落盘、跨 AZ 接管、断桶持续写入和 Mesh 切换。线上验收仍按 [Kubernetes 故障矩阵](kubernetes.md)与[热写要求](hot-writes.md)执行。

重开卷之前，集群清单与 worker 的运行时观察必须同时通过。按 [crictl 的完整 ID 输出](https://github.com/kubernetes-sigs/cri-tools/blob/v1.36.0/cmd/crictl/container.go)核对容器，只接受带 containerd 前缀的完整标识。仅有 Pod 名称、截断标识或 API 对象消失不能授权卷重用。
