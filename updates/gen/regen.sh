#!/usr/bin/env bash
# Regenerates the code of the service tpp.updates.v1.Updates in this folder and compares it with the committed copies, byte for byte.
# Usage: regen.sh [--update]
# The inputs are updates/updates.binpb (the protos with their imports), link.yaml and link.lock of the link repository, found at TPP_LINK_REPO or in
# embedded/link or link of a parent folder. protoc and protoc-gen-go must be on the PATH; protoc-gen-link is the one TPP_PROTOC_GEN_LINK names, else the
# one on the PATH, else a build of the link repository. Nothing is downloaded. When something is missing it prints SKIPPED and exits 0.
# PASS: every copy equals a fresh run. FAIL: one differs (exit 1); --update replaces it.
set -u
here=$(cd "$(dirname "$0")" && pwd)
update=0
[ "${1:-}" = "--update" ] && update=1
skip() { echo "SKIPPED: $1: nothing was compared"; exit 0; }

repo=${TPP_LINK_REPO:-}
d=$here
while [ -z "$repo" ] && [ "$d" != "/" ]; do
  for rel in embedded/link link; do
    [ -z "$repo" ] && [ -f "$d/$rel/updates/updates.binpb" ] && repo=$d/$rel
  done
  d=$(dirname "$d")
done
[ -n "$repo" ] || skip "the link repository was not found (TPP_LINK_REPO)"
command -v protoc > /dev/null 2>&1 && command -v protoc-gen-go > /dev/null 2>&1 || skip "protoc or protoc-gen-go is not on the PATH"
plugin=${TPP_PROTOC_GEN_LINK:-$(command -v protoc-gen-link || true)}
for build in release debug; do
  [ -z "$plugin" ] && [ -x "$repo/plugin/target/$build/protoc-gen-link" ] && plugin=$repo/plugin/target/$build/protoc-gen-link
done
[ -n "$plugin" ] || skip "protoc-gen-link was not found (TPP_PROTOC_GEN_LINK)"

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
mkdir "$tmp/out"
pkg='github.com/the-protobuf-project/runtime-go/updates/gen/tpp/updates/v1;updatesv1'
files=() opts=()
for f in enums types transfer calls updates; do
  files+=("tpp/updates/v1/$f.proto")
  opts+=("--go_opt=Mtpp/updates/v1/$f.proto=$pkg")
done
cp "$repo/updates/link.lock" "$tmp/link.lock"
{ cat "$repo/updates/link.yaml"; echo "go_packages:"; for f in calls transfer; do echo "  tpp/updates/v1/$f.proto: $pkg"; done; } > "$tmp/link.yaml"
set_in="--descriptor_set_in=$repo/updates/updates.binpb"
protoc "$set_in" "--go_out=$tmp/out" --go_opt=paths=source_relative "${opts[@]}" \
  '--go_opt=Mbuf/validate/validate.proto=buf.build/gen/go/bufbuild/protovalidate/protocolbuffers/go/buf/validate' \
  '--go_opt=Mgoogle/api/annotations.proto=google.golang.org/genproto/googleapis/api/annotations' \
  '--go_opt=Mgoogle/api/field_behavior.proto=google.golang.org/genproto/googleapis/api/annotations' \
  '--go_opt=Mgoogle/api/http.proto=google.golang.org/genproto/googleapis/api/annotations' "${files[@]}" || { echo "FAIL: protoc-gen-go"; exit 1; }
(cd "$tmp" && protoc "$set_in" "--plugin=protoc-gen-link=$plugin" --link_out=out \
  --link_opt=target=go,config=link.yaml,lock=link.lock,api=service,role=host tpp/updates/v1/updates.proto) || { echo "FAIL: protoc-gen-link"; exit 1; }

status=0
while IFS= read -r f; do
  if cmp -s "$tmp/out/$f" "$here/$f"; then echo "PASS: $f"
  elif [ $update = 1 ]; then mkdir -p "$here/$(dirname "$f")" && cp "$tmp/out/$f" "$here/$f" && echo "UPDATED: $f"
  else echo "FAIL: $f differs from a fresh run; regen.sh --update replaces it"; status=1; fi
done < <(cd "$tmp/out" && find . -name '*.go' | sed 's#^\./##' | sort)
exit $status
