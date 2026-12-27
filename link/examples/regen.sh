#!/usr/bin/env bash
# Regenerates the payload messages of the starter (_gen/acme/thermo/v1/thermo.pb.go) with protoc-gen-go and compares them with the committed copy, byte for byte.
# Usage: regen.sh [--update]
# The input is the descriptor set of the starter in the link repository (examples/starter/thermo.binpb: the proto with its imports), found at TPP_LINK_REPO or in
# embedded/link or link of a parent folder; protoc and protoc-gen-go must be on the PATH. Nothing is downloaded. Without the link repository or the tools it prints
# SKIPPED and exits 0, and compares nothing. PASS: the copy equals a fresh run. FAIL: it differs (exit 1); --update replaces the copy.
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
protoc --descriptor_set_in="$repo/examples/starter/thermo.binpb" --go_out="$tmp" --go_opt=paths=source_relative \
  '--go_opt=Macme/thermo/v1/thermo.proto=example.test/gen/acme/thermo/v1;thermov1' \
  '--go_opt=Mbuf/validate/validate.proto=buf.build/gen/go/bufbuild/protovalidate/protocolbuffers/go/buf/validate' \
  '--go_opt=Mgoogle/api/annotations.proto=google.golang.org/genproto/googleapis/api/annotations' \
  '--go_opt=Mgoogle/api/field_behavior.proto=google.golang.org/genproto/googleapis/api/annotations' \
  '--go_opt=Mgoogle/api/http.proto=google.golang.org/genproto/googleapis/api/annotations' \
  acme/thermo/v1/thermo.proto || { echo "FAIL: protoc failed"; exit 1; }

fresh=$tmp/acme/thermo/v1/thermo.pb.go
copy=$here/_gen/acme/thermo/v1/thermo.pb.go
if cmp -s "$fresh" "$copy"; then
  echo "PASS: _gen/acme/thermo/v1/thermo.pb.go equals a fresh run of protoc-gen-go"
  exit 0
fi
if [ $update = 1 ]; then
  cp "$fresh" "$copy"
  echo "UPDATED: _gen/acme/thermo/v1/thermo.pb.go"
  exit 0
fi
echo "FAIL: _gen/acme/thermo/v1/thermo.pb.go differs from a fresh run; regen.sh --update replaces it"
exit 1
