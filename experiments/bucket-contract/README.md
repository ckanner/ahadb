# 本地双协议归档合同实验

这个独立 Cargo 包仅含测试依赖和测试。它把 [HTTPS 适配器](../../crates/cloud/buckets/README.md)、[连续归档](../../crates/cloud/archive/README.md) 和 [保留目录](../../crates/cloud/retention/README.md) 接到本地的两个协议夹具上。测试数据全部合成，服务端只在环回地址监听，使用内存对象表和临时证书。不得注入真实云凭据。

在仓库根执行。构建目录与单元覆盖率分开，命令假定已安装 Rust 1.101.0。

```sh
export CARGO_TARGET_DIR="$PWD/target/bucket-contract"
cargo +1.101.0 test --locked --manifest-path experiments/bucket-contract/Cargo.toml \
  --test contract -- --nocapture --test-threads=1
cargo +1.101.0 clippy --locked --manifest-path experiments/bucket-contract/Cargo.toml \
  --all-targets -- -D warnings
```

每组断言都分别跑 AWS 和 TOS。每次通过时应有以下四类记录各两条，完整进程退出码为零。测试会处理多线程，一次只调度一条测试也会触发真实的并发请求。

| 输出标记 | 必须实际观测到的结果 |
| --- | --- |
| `BUCKET_RACE` | 两个独立客户端并发上传同一票据的不同内容，服务端在两个请求均到达后才放行，15 秒未重叠即失败。仅一个创建成功，另一个收到已存在，再次抢写不能替换胜者 |
| `BUCKET_FAULTS` | 错误摘要和流外键在本地拒绝。逐次注入损坏、截断、版本漂移、跳转、403、404、503、206 和在途撤权，每次只允许一次入站。撤权后的写请求不得出站 |
| `BUCKET_ACK` | 写入前断连、409 和写入后丢确认且回读损坏都不能推进。以相同键重试，重新验证已有对象和丢确认的清单，直至安装证明后才可观察到检查点。另建目录重试得到同一切点 |
| `BUCKET_BACKUP` | 先安装基线和一个已批准的合成段，再使用独立目标桶复制。响应丢失且回读截断时不发布，重试成功后移除主端与原目录。仅凭保留的可信票据定位信息重开，拒绝损坏票据，并核对五个对象、检查点、完整记录及原结果 |

[签名判定](tests/support/signature.rs) 在接收端从实收 HTTP 字段和正文重建规范请求，使用 RustCrypto HMAC 独立验签。AWS 路径调用 object_store 的签名器，TOS 路径执行原生 TOS4 签名，另有[官方示例](https://docs.volcengine.com/docs/torch-object-storage/signature-mechanism-for-single-part-upload?lang=zh)单元回归。服务端还核对 TLS SNI、Host、签署条件、标准存储类、令牌、载荷摘要、AWS 预期账号和请求次数。实验独立计算归档 v1 的流摘要，与 `Stream::digest()` 逐字节对照。

本地证据只覆盖 TLS 1.3、HTTP/1.1、并发调用、协议编码、故障注入和测试内的重开。条件原子性由内存夹具模拟，合成段不代表业务 SQL 已执行。云厂商 SDK、真实桶语义、权限策略采集、跨进程掉电恢复、HTTP/2、跨可用区和生产负载均未在这里验证。云端结果为 **NOT_RUN**。本包的测试结果不计入单元覆盖。
