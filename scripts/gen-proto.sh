#!/usr/bin/env bash
# Regenerate the Go code for proto/ in a container with pinned tool versions.
# Usage: scripts/gen-proto.sh   (from anywhere; requires docker)
set -euo pipefail

GO_IMAGE="golang:1.24"
PROTOC_VERSION="33.2"
PROTOC_SHA256="b24b53f87c151bfd48b112fe4c3a6e6574e5198874f38036aff41df3456b8caf"
PROTOC_GEN_GO_VERSION="v1.36.11"
PROTOC_GEN_GO_GRPC_VERSION="v1.6.0"

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

docker run --rm \
  -u "$(id -u):$(id -g)" \
  -e HOME=/tmp/home -e GOPATH=/tmp/go -e GOCACHE=/tmp/gocache -e GOFLAGS=-mod=mod \
  -v "${root}:/src" -w /src \
  "${GO_IMAGE}" bash -euo pipefail -c "
    mkdir -p /tmp/home /tmp/protoc
    curl -fsSL -o /tmp/protoc.zip \
      https://github.com/protocolbuffers/protobuf/releases/download/v${PROTOC_VERSION}/protoc-${PROTOC_VERSION}-linux-x86_64.zip
    echo '${PROTOC_SHA256}  /tmp/protoc.zip' | sha256sum -c - >/dev/null
    # The image has no unzip; extract with a few lines of Go.
    cat > /tmp/unzip.go <<'GO'
package main

import (
	\"archive/zip\"
	\"io\"
	\"os\"
	\"path/filepath\"
)

func main() {
	r, err := zip.OpenReader(os.Args[1])
	if err != nil {
		panic(err)
	}
	for _, f := range r.File {
		dst := filepath.Join(os.Args[2], filepath.Clean(\"/\"+f.Name))
		if f.FileInfo().IsDir() {
			continue
		}
		os.MkdirAll(filepath.Dir(dst), 0o755)
		in, err := f.Open()
		if err != nil {
			panic(err)
		}
		out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o755)
		if err != nil {
			panic(err)
		}
		if _, err := io.Copy(out, in); err != nil {
			panic(err)
		}
		out.Close()
		in.Close()
	}
}
GO
    go run /tmp/unzip.go /tmp/protoc.zip /tmp/protoc
    chmod +x /tmp/protoc/bin/protoc
    cd /src
    GOBIN=/tmp/bin go install google.golang.org/protobuf/cmd/protoc-gen-go@${PROTOC_GEN_GO_VERSION}
    GOBIN=/tmp/bin go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@${PROTOC_GEN_GO_GRPC_VERSION}
    export PATH=/tmp/bin:\$PATH
    /tmp/protoc/bin/protoc -I proto -I /tmp/protoc/include \
      --go_out=proto --go_opt=paths=source_relative \
      --go-grpc_out=proto --go-grpc_opt=paths=source_relative \
      fleet/v1/fleet.proto
  "
