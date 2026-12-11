#!/bin/sh
# Regenerates ../api from verifier.proto. Needs protoc on PATH; the two Go
# plugins are installed at pinned versions into ../.bin (git-ignored).
# Run from anywhere: sh proto/generate.sh, or go generate ./...
set -e
cd "$(dirname "$0")/.."

PROTOC_GEN_GO=v1.36.11           # matches google.golang.org/protobuf in go.mod
PROTOC_GEN_GO_RESTATE=v0.26.0    # github.com/restatedev/sdk-go/x/protoc-gen-go-restate

export GOBIN="$PWD/.bin"
go install "google.golang.org/protobuf/cmd/protoc-gen-go@$PROTOC_GEN_GO"
go install "github.com/restatedev/sdk-go/x/protoc-gen-go-restate@$PROTOC_GEN_GO_RESTATE"

# use_go_service_names keeps the Restate service names short (CronJob, not
# verifier.CronJob), so ingress paths like /MonitorTenant/<tenant>/Status stay.
protoc \
  --plugin=protoc-gen-go="$GOBIN/protoc-gen-go" \
  --plugin=protoc-gen-go-restate="$GOBIN/protoc-gen-go-restate" \
  -I proto -I proto/third_party \
  --go_out=. --go_opt=module=entity-count-verifier \
  --go-restate_out=. --go-restate_opt=module=entity-count-verifier,use_go_service_names=true \
  proto/verifier.proto
