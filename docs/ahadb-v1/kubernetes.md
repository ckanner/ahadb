# Kubernetes 部署、变更与双云验收

2027-01-01 UTC · [总方案](README.md) · [区域容量与值班](operations.md) · [共享日志](quorum.md) · [断桶验收](hot-writes.md) · [归档](storage-lifecycle.md)

**目标架构，尚未完成集群验收。** 产品路线 A 采用每库一个活跃 SQL 负责人、多个并行事务和异区热备。提交采用协议 B，三个可用区的日志组负责持久多数派。Kubernetes 调度进程和卷，ahadb 决定库的放置、写权、成员和提交。现行对象协议 A 的 HEAD 检查及故障合同继续保留。[Helm 模板与脱机检查](../../deploy/README.md)已提供，尚无对应的多角色镜像、隔离签发器和 Operator。探针行为和故障矩阵仍待服务验收。

[本地集群验收](local-cluster.md)使用一次性 GitHub 托管虚拟机、三张本地持久卷与合成数据。首轮验证覆盖投票进程生命周期。真实可用区、云盘、对象存储和租户变更分开验证。

## 1. 两云独立部署

AWS 与火山引擎各选一个能提供三个独立可用区的地域，分别部署、压测和签收。每个地域自成集群、日志历史、信任域和归档桶。绝不把两云连成一个首版投票组。单地域永久丢失按[灾备边界](storage-lifecycle.md)处理。

| 检查项 | AWS | 火山引擎 |
|---|---|---|
| 托管集群 | [EKS 支持表](https://docs.aws.amazon.com/eks/latest/userguide/kubernetes-versions.html)列到 1.37。共同首验 1.36，单独加测 1.37。1.36 的标准支持截止日为 2027-08-02 | [VKE 支持表](https://docs.volcengine.com/docs/vke/kubernetes-version-support-policy?lang=zh)列到 1.36，维护至 2027-12。按 VKE 发布序列规划升级 |
| 日志节点 | 标准 EC2 节点组、加密 gp3 起测，按需比较预置 IOPS。实际卷与实例[必须同区](https://docs.aws.amazon.com/ebs/latest/userguide/ebs-volumes.html)。Fargate 不承载 EBS 投票盘 | 每区独立 ECS 节点池，分区子网和足够的 Pod IP。按[多可用区配置](https://docs.volcengine.com/docs/vke/recommended-configuration-for-multi-availability-zone-storage-deployment?lang=zh)选独立高性能加密云盘 |
| 驱动 | 首验 [EBS CSI](https://docs.aws.amazon.com/eks/latest/userguide/ebs-csi.html) `ebs.csi.aws.com`。上游 [v1.70.0](https://github.com/kubernetes-sigs/aws-ebs-csi-driver/releases/tag/v1.70.0) 仅作比对。按地域和集群版[查询可安装构建](https://docs.aws.amazon.com/cli/latest/reference/eks/describe-addon-versions.html)，锁到具体 `eksbuild`。Auto Mode 的 `ebs.csi.eks.amazonaws.com` 另设验证集 | [csi-ebs 发布记录](https://docs.volcengine.com/docs/vke/csi-ebs?lang=zh)列出 v1.7.0。候选 `ebs.csi.volcengine.com`，核对目标集群可安装版和实际 sidecar 版本。按[动态卷说明](https://docs.volcengine.com/docs/vke/using-dynamic-ebs-volumes?lang=zh)验证参数 |
| 桶 | 同地域 S3 Standard 通用桶 | 同地域 TOS 标准多 AZ，原生 API 和兼容入口分别验证 |
| 当前结果 | **NOT_RUN** | **NOT_RUN** |

共同版本取两家维护范围与部署工具的交集。核验日 Kubernetes 上游稳定版为 [v1.38.0](https://github.com/kubernetes/kubernetes/releases/tag/v1.38.0)，静态验证分别采用 [v1.36.8](https://github.com/kubernetes/kubernetes/releases/tag/v1.36.8) 和 [v1.37.4](https://github.com/kubernetes/kubernetes/releases/tag/v1.37.4) schema，后者仅限 EKS。[Helm v4.3.3](https://github.com/helm/helm/releases/tag/v4.3.3) 的[兼容表](https://helm.sh/docs/topics/version_skew/)覆盖 1.34 至 1.37。云上记录服务实际分配的控制平面构建、节点镜像、内核、容器运行时、CNI、CSI、文件系统和挂载选项，不能用上游补丁号代填。升级前刷新两云支持表与地域清单，优先选择仍受支持、兼容且可复现的最新补丁，重新跑受影响的故障集。

## 2. 首个可运行拓扑

一个地域起步三个日志节点、至少三个计算节点、跨区网关和独立的后台资源池。每个工作区消耗目录记录和资源额度。冷库可以释放执行实例，普通库不单建 Pod、PVC、Raft 组或 Kubernetes 自定义资源。

| 角色 | 首版安装单元 | 扩缩容与故障规则 |
|---|---|---|
| Gateway | 跨区 Deployment 和区域 Service | 按活跃流数、排队延迟、连接内存和 CPU 扩容。下线时停止接单并排空长连接。超时写按原请求查证 |
| SQL 计算池 | 三个区各有可调度的 Worker，私有执行盘可重建 | 以实际负责人、热备、回放和故障转移余量决定准入。增加实例只增加空闲容量。缩容前先移交其承诺的全部库 |
| 目录组和数据组 | 每区独立 StatefulSet，每个投票节点独占 PVC，节点可承载多个组 | 禁止 HPA 自动减票或自动格式化。成员由日志协议改变。目录与数据共用节点时将故障和额度合并核算 |
| 归档、校验、压缩、恢复 | 独立 Deployment，单次恢复可用 Job | 按最早缺口年龄、受保护积压和实际释放速率调度。限制重试、并发、内存和临时盘，不能耗尽复制资源 |
| 调度与维护 | 独立管理服务，后续由 Operator 驱动 | 只提交带前态的幂等管理命令。调度器停机可延后扩容和维护，已就绪库的正常请求无需等待调度器 |

**放置与引导。** 每区的日志池使用 `topology.kubernetes.io/zone` 硬节点亲和，投票副本分散到不同宿主。计算和网关按区和主机分散。注册时用实际节点、卷和云故障域对照目录。每个正常三票组要有三个区，每个快速接管库的主备要跨区。缺一个区就暂停新的三 AZ 承诺，保留健康多数派已有服务。单看集群 Pod 数或[拓扑分布](https://kubernetes.io/docs/concepts/scheduling-eviction/topology-spread-constraints/)推不出每个组的位置。

每区的 StatefulSet 分别创建，首个副本可同时启动。多副本共同引导时使用 `podManagementPolicy: Parallel`，不得让 `OrderedReady` 挡住后续成员。日志节点发现同伴使用单独的 Headless Service，允许[发布未就绪地址](https://kubernetes.io/docs/concepts/services-networking/dns-pod-service/)，避免首个节点等待多数派而其他节点等待其 Ready。客户端 Service 只发布就绪入口。首次初始化显式核对部署身份、预配成员清单、新卷和一次性引导记录。重启、DNS 变化、发现空目录或获取目录超时都不得自动创建新集群。

**磁盘。** 每云独立 StorageClass，使用 [`WaitForFirstConsumer`](https://kubernetes.io/docs/concepts/storage/storage-classes/) 随调度选区。PVC 在删除和缩容时保留，PV 回收策略 `Retain`。EKS 模板要求 [`ReadWriteOncePod`](https://kubernetes.io/docs/concepts/storage/persistent-volumes/)，须实测对应 CSI 构建。火山引擎[云盘动态卷说明](https://docs.volcengine.com/docs/vke/using-dynamic-ebs-volumes?lang=zh)的 PVC 仅列 `ReadWriteOnce`，允许同节点多 Pod 挂载。VKE 模板显式采用此模式，单独验收同节点第二个进程被拒和旧节点复活。两云都须由外部服务完成旧节点隔离并签发绑定实际 Pod、节点、卷和成员代的接管证明，日志进程验证后仍需唯一写进程排他锁。未实现、未实测或证明不完整时默认拒绝上线。两种挂载模式均不能产生写权。计算与热备在异区节点各有私有临时盘，禁止共享可写 SQLite 文件或挂载日志盘。卷身份、组代、节点 ID、格式和持久进度不符先隔离。不能跨区抢挂故障盘。永久丢盘使用新身份和新卷重建，旧卷经退休和保留审查后另行处置。

## 3. 可用性和资源隔离

- **数据面独立。** 正常事务的前台不访问 Kubernetes API、etcd、Operator 或对象桶。已有路由仅用于发现，日志组核对 `placement_epoch`、`owner_epoch`、授权和原请求。滚动更新、Lease 续约、Pod 名称及探针均不能产生写权。控制面离线时，仍有有效身份、网络和多数派的热库应继续服务。遇到授权过期、无法确认撤权或日志丢失多数派，按受影响范围拒绝，禁止延长旧权限。
- **按职责探测。** `startupProbe` 给身份验证和回放留时间。`livenessProbe` 只检查本进程能否继续推进，不能因丢 leader、断桶或失去多数派重启整组。`readinessProbe` 表明可以承接相应角色的流量，跟随者无需赢得选举。按库就绪由[热库条件](hot-writes.md)单独判定。`/readyz` 成功后仍可能遇到 [`NOT_LEADER`](raft-replay.md)，新强读必须重新取得匹配的读屏障。
- **按资源准入。** 日志节点预留 CPU、内存、刷盘带宽、网络和恢复空间。投票节点与热备保底容量不依赖临时竞价节点。计算节点计入两份跨区热镜像、私有写入代、旧读快照、回放和按租户保留的原结果。临时盘设置 `ephemeral-storage` 请求和限额，额外监视 inode、驱逐阈值与磁盘延迟。故障后用幸存节点的实际可用量重算，不把待启动节点算作冗余。
- **租户与权限。** 不托管租户任意代码。按服务角色隔离 ServiceAccount、网络、凭据和卷。只有必要组件能访问 Kubernetes API 或指定桶前缀。日志复制、快照与管理接口分别授权，内部连接校验双向身份。独立限制租户连接、并发、字节、CPU、磁盘和归档额度。上线前验证 CNI 实际执行隔离策略，检查临时凭据轮换、撤权和旧连接。禁止把 SQL、原始结果、凭据或高基数租户 ID 写进指标。

## 4. 维护顺序

首版用 Helm 安装工作负载、Service、最小 RBAC、网络规则、资源预算和中断预算。Chart 要校验区数、镜像摘要、存储类、保留策略、资源限制和证书引用，拒绝明文密钥和未固定镜像。日志池用 [`OnDelete`](https://kubernetes.io/docs/concepts/workloads/controllers/statefulset/)，由受控维护流程逐个替换。计算池首版以每个 Worker 独立的单副本 StatefulSet 作为受控单元，按区分配。缩容先排空指定实例，再移除该单元，避免普通 Deployment 任意挑选仍承担热库的副本。后续 Operator 接管池的创建和排空。

1. 在目录登记操作 ID、配置代、原状态、目标镜像与每个受影响组。升级前固定恢复点，验证新程序能读旧格式、混版本互通，写入格式保持旧版。存在未完成成员变更、不可恢复的归档缺口或无接管容量时暂停计划性操作。
2. 先调离 SQL 负责人、补足跨区热备、转移日志 leader。模拟目标节点消失，所有受影响组仍须有可用多数派，联合配置分别检查两侧。对同组并发排空设互斥预留，防止两个操作者各自通过检查。
3. 摘流、排空、同步和关闭，`terminationGracePeriodSeconds` 覆盖实测的退出时间。即使未执行退出钩子也要可恢复。[PDB](https://kubernetes.io/docs/concepts/workloads/pods/disruptions/) 只限制部分自愿驱逐，无法覆盖滚动更新和真实故障。常规流程禁止[强制删除后复用同一身份](https://kubernetes.io/docs/tasks/run-application/force-delete-stateful-set-pod/)。
4. 原盘安全重挂时核验身份与连续应用进度。换盘则按[成员替换协议](quorum.md)加入新 learner、追齐、进入并退出联合配置、退休旧身份。恢复三 AZ 冗余、请求查证和稳定吞吐后才维护下一节点。首次写入新格式之后，只能回到已验证兼容的版本或走停写转换，Helm 回滚不能回滚数据。
5. 后续 Operator 用 Rust [kube 5.3.0](https://github.com/kube-rs/kube/releases/tag/5.3.0) 和 [k8s-openapi 0.29.0](https://docs.rs/k8s-openapi/0.29.0/k8s_openapi/) 的 `v1_36` 绑定做候选。其[最低 Rust 版本](https://github.com/kube-rs/kube/blob/5.3.0/Cargo.toml)为 1.95.0，先解决工具链兼容。只管理集群、池、维护和恢复任务。每轮用 `(admin_epoch, revision, op_id, fingerprint)` 对照组内实际进度。副本重启或写入响应丢失必须先查证，不能按 CR 的 `status` 直接重发。Helm 与 Operator 不能同时改写同一池的副本数和更新策略。删除集群配置不自动删除业务数据。

## 5. 交付和故障验收

| 层次 | 必跑检查 | 通过依据 |
|---|---|---|
| PR 静态 | 两云默认值及覆盖值的 `helm lint`、`helm template`、目标 API schema、非法配置反例、镜像和权限检查 | 错区、共享卷、自动删除卷、漏限额和未知字段可被拒绝。保留输入、摘要、失败原文和重跑结果 |
| 本地集群 | [kind v0.33.0](https://github.com/kubernetes-sigs/kind/releases/tag/v0.33.0) 固定节点镜像摘要，模拟三个区，服务端 dry-run、实际安装、多次升级、排空、断网、杀进程、控制器重复执行、只读卷、错误卷和过期身份 | 独立客户端证明旧主被拒、重试不重复、断线可查证。模拟分区和宿主目录不能证明真实云盘同步持久性或 AZ 隔离 |
| EKS 与 VKE 各自 | 实际三 AZ、相应 CSI 和桶。核实 Pod、卷与故障区映射，单盘慢写、节点突然失联、原盘重挂、永久丢盘、节点池更替、身份轮换、入口断连及后台追赶 | 每个故障都恢复并比对数据、原结果、取消、权限与事件游标。覆盖未归档已确认尾段。重新加入的旧盘和旧计算实例不能获得旧写权 |
| Mesh 放行 | 各云分别运行[业务迁移](mesh.md)、[性能和长稳](operations.md)及[双云断桶矩阵](hot-writes.md)。另断开服务对 Kubernetes API 的访问，保留日志网络，再复验接管 | T1 只断桶仍在预算内持续服务。T2 断桶再失去主计算或一个 AZ，热备无需桶或新 Pod 即可接管。T3 丧失多数派必须拒绝新写和新强读。三者分别计分 |

[本地静态检查](../../deploy/README.md)已验证两云模板、严格 schema 与反例。服务端校验、集群运行、云盘持久性与业务验收均为 **NOT_RUN**。首轮热写沿用每秒 64 次、断桶 15 分钟的预排负载。外部见证记录每次到达、原身份、成功、未知和恢复后的查证。按故障时间线记录各组任期与配置、持久和应用水位、最紧张副本剩余窗口、接管中断、尾延迟、实际费用和原始失败。声明故障范围内已确认事务丢失、不同原结果、重复认领、跨租户泄露或任一旧主成功越权写入，均阻止放行。
