#!/bin/sh
# Builds the program for the image: ./build.sh [arch…] → dist/tracova-agent-<arch>
# (this machine's by default). Then: docker build -t tracova/agent:test .
set -eu
cd "$(dirname "$0")"
[ $# -gt 0 ] || set -- "$(go env GOARCH)"
for arch in "$@"; do
  # remove_all_sd leaves out Prometheus' discovery of a dozen clouds.
  CGO_ENABLED=0 GOOS=linux GOARCH=$arch go build -trimpath -tags remove_all_sd -ldflags "-s -w -X main.version=${VERSION:-dev}" -o "dist/tracova-agent-$arch" .
done
