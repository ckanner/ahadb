# ahadb-buckets · 不可变归档的 HTTPS 客户端

供 [T40 连续归档](../archive/README.md) 和 [T41 保留与备份](../retention/README.md) 的后台任务装配。`Writer` 只实现 `Create`，`Reader` 只实现 `Get`。客户端不持有发布权，不执行临时选主、写 HEAD、LIST、删除、无条件 PUT 或跨桶回退。[热库写入](../../../docs/ahadb-v1/hot-writes.md) 的提交权威仍在多数派日志。对象不可用时停止推进相关归档水位，调度层按已有安全余量决定热库准入。

## 部署前提

1. 可信目录按租户、流代、密钥版本绑定 `Target.stream`，使用 [T40 定义的流摘要](../archive/README.md) `Stream::digest()`。按主存和独立备份库分别绑定桶、区域、策略代及读写身份。常规工作器必须设 `backup: None`，备份工作器只额外开放指定 `(vault, operation)` 票据。切换策略代或流代需重新绑定。
2. `Config::writer` 和 `Config::reader` 分别注入可信、非阻塞的授权回调。每次发送前和返回响应前，回调以完整键读取最新的本地证明。须校验精确目标、角色、短期单调时限、从未启用版本控制、标准多可用区、条件写已认证、受控写者及禁止提前删除或转储。任何证明未知、过期、漂移或被撤销时返回 `None`。授权源须独立核对账户、策略、桶归属、加密、生命周期、凭据有效期与可用区配置，回调不得采用租户自报的布尔值。当前包不负责向云端采集这些证明。
3. 区域路由只接受显式短期凭据。按键前缀限制独立的条件写和只读身份，禁止公共访问、其他写入者、提前清理与删除权限。严禁记录凭据、Authorization、会话令牌或响应正文。启用桶级加密与密钥授权，恢复需要保留对应密钥。应用层加解密、自动轮换和审计汇聚由外层负责。参考 [AWS 安全实践](https://docs.aws.amazon.com/AmazonS3/latest/userguide/security-best-practices.html)、[版本控制](https://docs.aws.amazon.com/AmazonS3/latest/userguide/Versioning.html)、[TOS 建桶](https://docs.volcengine.com/docs/torch-object-storage/creating-buckets?lang=zh) 与 [版本状态](https://docs.volcengine.com/docs/torch-object-storage/get-bucket-versioning?lang=en)。
4. 每个同步工作器独占一对客户端，在受限的普通工作线程上调用。禁止在 Tokio 运行时内嵌套阻塞。每个客户端有独立的单线程运行时、最多一个空闲连接和一个阻塞线程配额。调度器须限制活跃工作器数、租户并发、读写速率、重试和总存量，保留校验及丢确认恢复所需的只读预算。

## 云端合同

| 路由 | 请求合同 | 实现边界 |
| --- | --- | --- |
| AWS S3 Standard 通用桶 | `bucket.s3.region.amazonaws.com`，中国区使用 `amazonaws.com.cn`。签署 [预期拥有者](https://docs.aws.amazon.com/AmazonS3/latest/userguide/bucket-owner-condition.html) 的 12 位账号、请求体摘要、会话令牌及写条件 | 使用 [object_store 0.14.3 AwsAuthorizer](https://docs.rs/object_store/0.14.3/object_store/aws/struct.AwsAuthorizer.html)，启用 `aws-base` 和 `aws-lc-rs`。按 [通用桶命名规则](https://docs.aws.amazon.com/AmazonS3/latest/userguide/bucketnamingrules.html) 拒绝保留别名。带 `-an` 的[账户区域名称](https://docs.aws.amazon.com/AmazonS3/latest/userguide/gpbucketnamespaces.html) 须匹配账号及区域 |
| 火山引擎 TOS Standard | 中国内地 [原生区域入口](https://docs.volcengine.com/docs/torch-object-storage/parameter-configuration?lang=en) `bucket.tos-cn-*.volces.com` 或 `ivolces.com`。使用 [TOS4 单分块签名](https://docs.volcengine.com/docs/torch-object-storage/signature-mechanism-for-single-part-upload?lang=zh) 和 [AWS-LC HMAC](https://docs.rs/aws-lc-rs/1.20.0/aws_lc_rs/hmac/index.html) | 独立计算 `date/region/tos/request` 签名域，绑定临时令牌、摘要及写条件。桶归属由可信控制面确认。未采用 [S3 兼容域名](https://docs.volcengine.com/docs/torch-object-storage/compatibility-with-the-amazon-s-3-protocol?lang=en) |

两者均限定单个 ASCII 桶标签和区域标签，区域可用性由可信配置确认。拒绝调用方提供的任意主机、端口、URL、查询串及转义路径。只接受当前流的 `payload` 或 `manifest` 小写摘要键和明确授权的备份票据。使用 [reqwest 0.13.6](https://docs.rs/reqwest/0.13.6/reqwest/struct.ClientBuilder.html) 与 rustls，通过 HTTPS、TLS 1.2 及以上传输。禁用代理、跳转、自动解压和请求重试。客户端不发现环境凭据。`Route::Loopback` 只接受环回地址、指定测试证书、`.invalid` 主机与固定合成身份，拒绝调用方临时凭据。

## 成功与失败判定

- [AWS PutObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObject.html) 和 [TOS PutObject](https://docs.volcengine.com/docs/torch-object-storage/put-object?lang=zh) 都签入 `If-None-Match: *` 和 `STANDARD`。避免仅依赖在某些版本控制状态下失效的 `x-tos-forbid-overwrite`。两云皆拒绝已启用、已暂停或未知的版本控制状态。
- PUT 200 只报告已创建，412 只报告已存在。两种结果和不确定的发送超时均交由 T40/T41 用独立读身份按同一键、精确长度逐字节验证。失败时原水位保持不变。[AWS 409 条件冲突](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html) 返回不可用，调度器可退避后以原键原字节再试。回调撤权可能留下孤儿对象，不允许据此推断失败前从未写入。
- [AWS GetObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html) 和 [TOS GetObject](https://docs.volcengine.com/docs/torch-object-storage/get-object?lang=zh) 仅接受 200、唯一且精确的 Content-Length、完整正文及唯一强 ETag。ETag 只作不透明标记。拒绝部分内容、编码、版本、删除标记、非标准存储类和链接解析。归档正文写前读后均核对键中的 SHA-256，T41 另以可信目录中的摘要验证备份票据。
- 401/403 归入权限或凭据失败。缺少列桶权限时也可能收到 [403](https://docs.aws.amazon.com/AmazonS3/latest/userguide/troubleshoot-403-errors.html)，禁止据此推断空库。仅 GET 404 映射缺失。408/504 映射超时，429/503 映射限流。缺失、超时或校验失败都禁止退回旧根。

## 资源与观测

`Budget` 按客户端累计请求数和正文预算，每次按期望字节预扣，失败无退款。单对象为 1 字节至 1 MiB，每次超时大于零且最多 60 秒，同时受任务绝对截止时间和证明有效期限制。预算不含 TLS、请求头或运行时开销。非阻塞授权回调和本地同步摘要计算不会被定时器抢占，返回前再次核对时限。

按当前完整重读策略，包含基线的第 n 轮归档消耗 2 次 PUT 和 `2 + 2n` 次 GET，累计 n 轮为 `2n` 次 PUT 和 `n² + 3n` 次 GET。对 n 轮主库执行一次独立备份，源读取 `2n` 次，目标写入 `2n + 1` 次并读取 `4n + 2` 次。此口径不含前置检查、重试及后续恢复。成本还包括孤儿和备份保留、加密密钥、日志及跨区或公网流量，按 [S3](https://aws.amazon.com/s3/pricing/) 和 [TOS](https://docs.volcengine.com/docs/torch-object-storage/Billingoverview-2?lang=zh) 当期地域计价核算。

上线前启用[独立的访问日志、CloudTrail 对象事件和 CloudWatch 请求指标](https://docs.aws.amazon.com/AmazonS3/latest/userguide/monitoring-overview.html)，TOS 侧同样保留访问审计和告警。按租户追踪滞后水位、安全余量、失败分类、条件冲突、重试、外传、存储增长和孤儿数。日志单独授权、单独保留，禁止递归写入归档桶。

验证见[本地双协议实验](../../../experiments/bucket-contract/README.md)。AWS、TOS 真实桶条件写、授权与配置采集、冗余、跨区和线上负载均为 **NOT_RUN**。
