# The Tracova agent: one static program, no shell, no open port.
# ./build.sh makes the programs first.
FROM --platform=$BUILDPLATFORM alpine:3.22 AS files
# The server's /proc, where "net" is the network of its first process. In the
# server's own /proc it is that of whoever reads: here, the container's.
RUN mkdir /hostproc && for f in 1 cpuinfo diskstats filesystems loadavg meminfo stat swaps sys uptime version vmstat zoneinfo; do \
      ln -s /host/proc/$f /hostproc/$f; done && ln -s /host/proc/1/net /hostproc/net

FROM scratch
ARG TARGETARCH
# Ties the image on ghcr.io to its repository.
LABEL org.opencontainers.image.source=https://github.com/tracova/tracova-agent
COPY --from=files /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=files /hostproc /hostproc
ENV HOST_PROC=/hostproc
COPY dist/tracova-agent-$TARGETARCH /tracova-agent
# Below the Collector's own limit of 160 MiB, so that Go tidies up in time.
ENV GOMEMLIMIT=140MiB
# root, because Docker's socket and the server's files belong to it; run it
# with --cap-drop ALL and --read-only, as the README says.
ENTRYPOINT ["/tracova-agent"]
