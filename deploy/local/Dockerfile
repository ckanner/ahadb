# Context contains only this file and the locked Linux build of ahadb-node.
FROM docker.io/library/ubuntu:24.04@sha256:541f4bc68ba6724c7bbf055e3f8e9fd1be134f690a5521a22e7904249ed82f09
COPY --chmod=0555 ahadb-node /usr/local/bin/ahadb-node
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/ahadb-node"]
CMD ["serve", "/config", "/data/ahadb"]
