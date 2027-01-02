# Build on an online Linux amd64 host, or with explicit --platform linux/amd64.
# Use BASE_IMAGE=ubuntu@sha256:<verified digest> to additionally pin the OS image.
# ubuntu:24.04 pins the OS release, not individual apt snapshot package versions.
ARG BASE_IMAGE=ubuntu:24.04
FROM ${BASE_IMAGE}
RUN test "$(uname -m)" = x86_64 \
 && apt-get update \
 && DEBIAN_FRONTEND=noninteractive apt-get install --yes --no-install-recommends \
      build-essential ca-certificates curl git cmake make pkg-config \
      libclang-18-dev python3 python3-venv tar xz-utils \
 && mkdir -p /opt/scap-os-evidence \
 && dpkg-query --show > /opt/scap-os-evidence/packages.txt \
 && rm -rf /var/lib/apt/lists/*
COPY dev/environment/bootstrap.py /usr/local/lib/scap-environment/bootstrap.py
COPY dev/environment/enter.sh /usr/local/bin/scap-enter
COPY dev/environment/validate.sh /usr/local/bin/scap-validate
COPY Cargo.toml Cargo.lock rust-toolchain.toml /tmp/scap-source/
COPY crates /tmp/scap-source/crates
COPY experiments/object-network /tmp/scap-source/experiments/object-network
COPY experiments/object-discovery /tmp/scap-source/experiments/object-discovery
COPY experiments/object-gc-store /tmp/scap-source/experiments/object-gc-store
COPY experiments/resource-limits /tmp/scap-source/experiments/resource-limits
# Record every probe lock without mixing independent git revisions in vendor.
COPY experiments/raft-durability/Cargo.toml experiments/raft-durability/Cargo.lock /tmp/scap-source/experiments/raft-durability/
COPY experiments/rocks-durability/Cargo.toml experiments/rocks-durability/Cargo.lock /tmp/scap-source/experiments/rocks-durability/
COPY experiments/slate-readiness/Cargo.toml experiments/slate-readiness/Cargo.lock /tmp/scap-source/experiments/slate-readiness/
COPY experiments/turso-boundary/Cargo.toml experiments/turso-boundary/Cargo.lock /tmp/scap-source/experiments/turso-boundary/
COPY experiments/log-comparison/Cargo.toml experiments/log-comparison/Cargo.lock /tmp/scap-source/experiments/log-comparison/
COPY experiments/owner-cost/Cargo.toml experiments/owner-cost/Cargo.lock /tmp/scap-source/experiments/owner-cost/
COPY experiments/owner-restart/Cargo.toml experiments/owner-restart/Cargo.lock /tmp/scap-source/experiments/owner-restart/
COPY experiments/raft-io-restart/Cargo.toml experiments/raft-io-restart/Cargo.lock /tmp/scap-source/experiments/raft-io-restart/
COPY experiments/checkpoint-restart/Cargo.toml experiments/checkpoint-restart/Cargo.lock /tmp/scap-source/experiments/checkpoint-restart/
COPY experiments/consensus-network/Cargo.toml experiments/consensus-network/Cargo.lock /tmp/scap-source/experiments/consensus-network/
COPY experiments/transaction-restart/Cargo.toml experiments/transaction-restart/Cargo.lock /tmp/scap-source/experiments/transaction-restart/
COPY experiments/gateway-network/Cargo.toml experiments/gateway-network/Cargo.lock /tmp/scap-source/experiments/gateway-network/
COPY experiments/streams-network/Cargo.toml experiments/streams-network/Cargo.lock /tmp/scap-source/experiments/streams-network/
COPY experiments/catalog-fairness/Cargo.toml experiments/catalog-fairness/Cargo.lock /tmp/scap-source/experiments/catalog-fairness/
COPY experiments/event-outbox/Cargo.toml experiments/event-outbox/Cargo.lock /tmp/scap-source/experiments/event-outbox/
COPY experiments/peer-network/Cargo.toml experiments/peer-network/Cargo.lock /tmp/scap-source/experiments/peer-network/
COPY experiments/events-restart/Cargo.toml experiments/events-restart/Cargo.lock /tmp/scap-source/experiments/events-restart/
COPY experiments/rolling-recovery/Cargo.toml experiments/rolling-recovery/Cargo.lock /tmp/scap-source/experiments/rolling-recovery/
COPY experiments/transfer-network/Cargo.toml experiments/transfer-network/Cargo.lock /tmp/scap-source/experiments/transfer-network/
COPY experiments/rotation-restart/Cargo.toml experiments/rotation-restart/Cargo.lock /tmp/scap-source/experiments/rotation-restart/
COPY experiments/archive-recovery/Cargo.toml experiments/archive-recovery/Cargo.lock /tmp/scap-source/experiments/archive-recovery/
COPY experiments/branch-restore/Cargo.toml experiments/branch-restore/Cargo.lock /tmp/scap-source/experiments/branch-restore/
COPY experiments/bucket-contract/Cargo.toml experiments/bucket-contract/Cargo.lock /tmp/scap-source/experiments/bucket-contract/
COPY experiments/archive-catchup/Cargo.toml experiments/archive-catchup/Cargo.lock /tmp/scap-source/experiments/archive-catchup/
COPY experiments/archive-spool/Cargo.toml experiments/archive-spool/Cargo.lock /tmp/scap-source/experiments/archive-spool/
COPY experiments/event-service/Cargo.toml experiments/event-service/Cargo.lock /tmp/scap-source/experiments/event-service/
COPY experiments/checkpoint-pages/Cargo.toml experiments/checkpoint-pages/Cargo.lock /tmp/scap-source/experiments/checkpoint-pages/
COPY experiments/rejoin-network/Cargo.toml experiments/rejoin-network/Cargo.lock /tmp/scap-source/experiments/rejoin-network/
# prepare installs checksum-pinned Node 22.16.0 plus its bundled npm under
# /opt/scap/node; enter.sh exposes them without relying on host Node packages.
RUN python3 /usr/local/lib/scap-environment/bootstrap.py prepare \
      --repo /tmp/scap-source --prefix /opt/scap --libclang /usr/lib/llvm-18/lib \
      --evidence /opt/scap-build-evidence \
 && chmod 755 /usr/local/bin/scap-enter /usr/local/bin/scap-validate \
 && rm -rf /tmp/scap-source /opt/scap/cargo/registry /opt/scap/cargo/git \
           /opt/scap/rustup/downloads /opt/scap/rustup/tmp /opt/scap/smoke/target /opt/scap/native-probe-target /opt/scap/cloud-compile
WORKDIR /work
ENTRYPOINT ["/usr/local/bin/scap-enter"]
CMD ["bash"]
