#!/usr/bin/env bash
# Regenerates the payload messages of the starter (_gen/acme/thermo/v1/thermo.pb.go) and of the bench service (_gen/tpp/bench/v1/bench.pb.go) with protoc-gen-go and compares them with the committed copies, byte for byte.
# Usage: regen.sh [--update]
# The inputs are the descriptor sets in the link repository (examples/starter/thermo.binpb and examples/bench/bench.binpb: the proto with its imports), found at TPP_LINK_REPO or in
# embedded/link or link of a parent folder; protoc and protoc-gen-go must be on the PATH. Nothing is downloaded. Without the link repository or the tools it prints
# SKIPPED and exits 0, and compares nothing. PASS: each copy equals a fresh run. FAIL: it differs (exit 1); --update replaces the copy.
# The descriptor set has stand-ins for buf/validate and google/api, which have no Go package of their own there, so the Go packages are given by M options: the
# ones that the modules in _gen/go.mod hold (buf.build/gen/go/bufbuild/protovalidate and google.golang.org/genproto/googleapis/api). The package of the starter is
# example.test/gen/acme/thermo/v1, the import path of the generated service code (docs/generator.md 12.15). The service code itself is not made here: it needs the
# plugin, and its copies are compared with the golden files of the plugin by go test ./starter (golden_test.go).
set -u
here=$(cd "$(dirname "$0")" && pwd)
update=0
[ "${1:-}" = "--update" ] && update=1

repo=${TPP_LINK_REPO:-}
if [ -z "$repo" ]; then
  d=$here
  while [ "$d" != "/" ]; do
    for rel in embedded/link link; do
      if [ -f "$d/$rel/examples/starter/thermo.binpb" ]; then repo=$d/$rel; break 2; fi
    done
    d=$(dirname "$d")
  done
fi
if [ -z "$repo" ] || ! command -v protoc > /dev/null 2>&1 || ! command -v protoc-gen-go > /dev/null 2>&1; then
  echo "SKIPPED: the link repository (TPP_LINK_REPO), protoc or protoc-gen-go was not found: nothing was compared"
  exit 0
fi

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
status=0
# regen DESCRIPTOR_SET PROTO_PATH GO_PACKAGE: the copy is _gen/ followed by PROTO_PATH with .proto replaced by .pb.go.
regen() {
  local set=$1 proto=$2 pkg=$3 rel=${2%.proto}.pb.go
  protoc --descriptor_set_in="$set" --go_out="$tmp" --go_opt=paths=source_relative \
    "--go_opt=M$proto=$pkg" \
    '--go_opt=Mbuf/validate/validate.proto=buf.build/gen/go/bufbuild/protovalidate/protocolbuffers/go/buf/validate' \
    '--go_opt=Mgoogle/api/annotations.proto=google.golang.org/genproto/googleapis/api/annotations' \
    '--go_opt=Mgoogle/api/field_behavior.proto=google.golang.org/genproto/googleapis/api/annotations' \
    '--go_opt=Mgoogle/api/http.proto=google.golang.org/genproto/googleapis/api/annotations' \
    "$proto" || { echo "FAIL: protoc failed for $proto"; status=1; return; }
  if cmp -s "$tmp/$rel" "$here/_gen/$rel"; then
    echo "PASS: _gen/$rel equals a fresh run of protoc-gen-go"
  elif [ $update = 1 ]; then
    cp "$tmp/$rel" "$here/_gen/$rel"
    echo "UPDATED: _gen/$rel"
  else
    echo "FAIL: _gen/$rel differs from a fresh run; regen.sh --update replaces it"
    status=1
  fi
}
regen "$repo/examples/starter/thermo.binpb" acme/thermo/v1/thermo.proto 'example.test/gen/acme/thermo/v1;thermov1'
regen "$repo/examples/bench/bench.binpb" tpp/bench/v1/bench.proto 'example.test/gen/tpp/bench/v1;benchv1'
exit $status
