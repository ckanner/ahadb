# ahadb 三可用区 Helm 合同

[T50](../docs/ahadb-v1/roadmap.md) 的静态部分。这里只验证资源定义和未来服务的接口要求。当前仓库没有支持下列命令的多角色发行镜像、首次引导器或卷隔离证明签发器。**禁止上线**。本模板在 kind、EKS、VKE 的部署及业务切换均为 **NOT_RUN**。[独立的临时集群](../docs/ahadb-v1/local-cluster.md)用单一投票节点镜像测卷重开，不能替代本模板验收。现有对象协议 A 继续按原合同执行。

[PR 检查](../.github/workflows/helm.yml)只下载固定版本的公开工具、schema 和 Python wheel。渲染使用本地文件，不访问 Kubernetes API。EKS 采用[标准 EBS CSI 驱动](https://docs.aws.amazon.com/eks/latest/userguide/ebs-csi.html)。EKS Auto Mode 采用另一驱动标识，当前模板不支持。

## 离线复验

从仓库根目录执行。支持 CPython 3.11–3.14、Linux glibc amd64 或 arm64、macOS arm64。前两条命令下载公开依赖到被忽略的 `deploy/.test-tools/vendor`。最后一条可以断网运行，子进程使用一次性 HOME、空 kubeconfig 和显式本地 schema 路径。

```sh
python3 -B deploy/tests/tools.py
python3 -m pip install --target deploy/.test-tools/vendor/deps --disable-pip-version-check \
  --no-cache-dir --only-binary=:all: --require-hashes --index-url https://pypi.org/simple \
  -r deploy/tests/requirements.txt
PYTHONPATH="$PWD/deploy/.test-tools/vendor/deps" python3 -B deploy/tests/verify.py
```

- [工具锁](tests/toolchain.json) 固定 [Helm 4.3.3](https://github.com/helm/helm/releases/tag/v4.3.3) 和 [kubeconform 0.8.0](https://github.com/yannh/kubeconform/releases/tag/v0.8.0) 的归档、解包后二进制摘要，以及[第三方从 Kubernetes OpenAPI 生成的严格 schema](https://github.com/yannh/kubernetes-json-schema/tree/d1c4696e4196b30341bd6831f1eaead0585ce936) 的提交和逐文件摘要。校验缺失、哈希错误、工具超时或跳过资源都失败。更新前重新核验官方发布和[支持矩阵](https://helm.sh/docs/topics/version_skew/)。
- [EKS](profiles/eks.yaml) 覆盖 1.36.8 和 1.37.4，[VKE](profiles/vke.yaml) 覆盖 1.36.8。每种组合使用固定合成输入和默认预算，再覆盖身份、外部命名空间、日志预算和卷大小。每轮执行 `helm lint --strict`、`helm template --dry-run=client`、`kubeconform -strict` 和[独立策略检查](tests/policy.py)，输出完整渲染流的 SHA-256。合成镜像只在测试进程内提供，使用不可解析的 `registry.invalid`，不下载或运行。
- 共检查 6 次渲染，每次 33 份资源。另比对 3 次只换镜像摘要的升级渲染，拒绝 3 次未知 Kubernetes 字段、37 组非法输入和 62 个渲染后变异。负例覆盖错区和错驱动、卷共享与删除、取消外部隔离证明、卷访问模式混用、主机隔离、越权、放宽网络、探针混用、跳过排空和限额缺失。每个变异须命中指定约束。实际 API 默认值、准入、调度、挂载和运行语义须另验。

## 模板边界和外部前提

[Chart](ahadb/Chart.yaml) 及任一云配置单独都无法渲染可安装版本。不存在默认镜像、示例证书或自动初始化。未来集成方须提供以下输入，并由发布系统批准真实摘要、来源、签名、版本兼容和回退点。摘要格式本身无法证明这些条件。

| 输入 | 约束 |
|---|---|
| `image` | 含注册表域名、仓库路径和非零 `@sha256` 摘要。拒绝浮动标签 |
| `deploymentID` | 在目标集群内唯一且不可复用。StorageClass 是集群级资源。释放命名空间不会释放 PV 和底层盘 |
| `identityPrefix`、`attachmentPrefix` | 两个不同前缀，分别引用外部管理的身份 Secret 和日志卷接管证明 Secret。Chart 不创建、导出或以参数传入凭据 |
| `clients`、`operators`、`storageProxy` | 与 release 分居四个专用命名空间，禁止默认和系统命名空间。外部管理员控制命名空间、允许的 Pod 标签、证书和准入 |
| 云配置 | 仅选一份。三 AZ 均须实地核实可用机型、卷、加密和网络。VKE 另指定实际云盘项目 `diskProject`。两个云不共用身份、日志历史或投票组 |
| 资源预算 | [默认值](ahadb/values.yaml) 供起测。每角色分别设 CPU、内存、临时盘请求和上限，临时盘含工作区外 256 MiB 余量。日志盘初始 128 GiB。上线容量由回放、积压、热备接管及驱逐实测决定 |

release 名使用 2–24 位小写 DNS 标签。固定名称、命名空间、成员槽位、地域、区、卷类和容量。修改这些字段可能替换资源或遇到不可变字段，须走独立迁移。Helm 脱机渲染无法核对现存对象。不得跳过 schema、强制替换、自动缩票、自动挂载未知卷或删除保留盘。

### 调度与持久存储

- 日志和计算各有三个单副本 StatefulSet，按区固定、同角色按主机互斥。日志节点只用本区独占的 `store` PVC。计算主备使用不同主机上的私有 `emptyDir`，不共享 SQLite 文件或日志盘。计算 Pod 丢失后重建本地镜像，跨区热备必须在故障前已就绪。
- 网关、管理和归档各三个副本，硬性按区与主机分散。滚动时须为每组多一个副本预留宿主资源，容量或区不足时允许阻塞。缺区不得承诺新三 AZ 放置。
- Linux 节点须有区域和区标签，使用 [NodeRestriction 保护的节点标签](https://kubernetes.io/docs/concepts/scheduling-eviction/assign-pod-node/)。`ahadb.io.node-restriction.kubernetes.io/pool` 分为 `edge`、`background`、`log` 和 `compute`。后两类另要求同前缀 `capacity=reserved`。标签由受控管理员依据实际按需容量和加密能力设置。部署前验证 Node authorizer、NodeRestriction、CNI、CSI、密钥、节点和真实云故障域。
- 每区一份 StorageClass，延迟绑定，ext4、加密、PV 回收和 PVC 删除或缩容均保留。禁止在线自动扩容。EKS 使用[标准 EBS CSI 参数](https://github.com/kubernetes-sigs/aws-ebs-csi-driver/blob/master/docs/parameters.md)和 gp3，要求 `ReadWriteOncePod`。VKE 按[动态云盘文档](https://docs.volcengine.com/docs/vke/using-dynamic-ebs-volumes?lang=zh)使用 ESSD_PL0、PostPaid 和 `ReadWriteOnce`。后者[允许同节点多 Pod 挂载](https://kubernetes.io/docs/concepts/storage/persistent-volumes/)。两云都要求服务端锁和外部隔离证明。驱动、加密或证明不满足时拒绝，禁止自动降低要求。

### 未来服务接口

1. 镜像必须以 UID/GID 10001 运行 `/usr/local/bin/ahadb serve`，只读根、无额外能力、无 API token。按[模板](ahadb/templates/workloads.yaml)解析角色、部署身份、区域、槽位、目录或同伴地址、工作目录和证书目录。拒绝未知参数。日志和计算的槽位为 `<role>-<zone>`，其他为角色名。后者仅共享服务角色身份，不能用它区分进程或授予写权。
2. `<identityPrefix>-<slot>` 提供 `ca.crt`、`tls.crt`、`tls.key`、`membership.json`。校验独立信任根、签名、成员世代、角色、部署和地域，支持轮换与撤权。启动只允许 `--bootstrap=existing-only`。首次建组需要另行受控的初始化和一次性引导记录。误挂空盘、错误卷、历史不连续或无法验证时隔离，不能自动建空库。
3. 日志进程必须先验证 `<attachmentPrefix>-<slot>` 中的签名 `receipt.json`。外部签发方实际核对 PV/CSI 卷和节点、隔离旧节点并确认旧连接不可写后，方可按当前 Pod UID、节点、卷身份、部署、成员世代和接管序号签发。服务以 Downward API 的 UID、节点、实际卷和持久进度核验，拒绝缺失、过期、复用和错误证明，持有唯一写进程排他锁直至关闭。相同 Pod 进程重启也须验证当前绑定和锁。Secret 名或文件存在不能代替验证。日志权威仍须校验成员、任期和写入世代。上述机制尚待实现和故障验证，尤其要测 VKE 同节点重复挂载和断联旧节点复活。
4. `/startupz` 等身份核验和回放，`/livez` 只反映本地进程推进能力，`/readyz` 表示能承担该角色的流量。9090 仅供 kubelet 探测，不返回业务细节。跟随者可就绪。任何探针成功都不赋予按库写权或强读屏障。多数派丢失时不得接受新写或新强读，断桶行为按[热库合同](../docs/ahadb-v1/hot-writes.md)验证。

### 网络和维护

[NetworkPolicy](ahadb/templates/network.yaml) 限定每条授权边。外部客户端和管理员需同时匹配对应命名空间及 `ahadb.io/access=<deploymentID>`，目标分别为网关 8443 和管理 9443。计算 7443、日志 7444、心跳 7445、快照 7446、归档 7447 分离。仅日志同伴的 Headless Service 发布未就绪地址，业务 Service 只发布已就绪端点。内部连接均需双向认证和逐项授权。

只有归档能向外部受控存储代理发起 443 连接，对端须匹配 `storageProxy` 及 `ahadb.io/storage-for=<deploymentID>`。代理端点及信任关系由签名配置提供。代理须限定本地域的桶和前缀，保留对象请求与条件语义，禁止业务写隐式重试。DNS 假设使用 `kube-system` 内的 `k8s-app=kube-dns`。代理、私有身份、入站网关和集群 DNS 由环境提供。NodeLocal DNS、其他网络策略的叠加、宿主流量、服务网格注入及 CNI 实际执行必须单独验收。正常事务不应依赖 Kubernetes API。

计划性维护按[维护顺序](../docs/ahadb-v1/kubernetes.md)逐一执行。全角色中断预算保留至少两个就绪副本。日志和计算使用 `OnDelete`。先登记带前态的操作，核对所有组的新旧配置多数派和接管容量，移交所涉库与主导权，再排空一个目标。退出钩子要求 `ahadb drain --local --deadline=90s`，预留 120 秒终止窗口。钩子可能失效，PDB 也不能阻止直接删除、服务故障或滚动更新。禁止强删复用身份。换盘走 learner 追赶和联合配置，恢复三 AZ、请求查证和吞吐后才处理下一台。升级渲染测试无法证明真实排空、兼容回退或故障安全。
