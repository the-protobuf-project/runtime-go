#!/usr/bin/env bash
# Runs every cell of docs/benchmarks-transports.md (section 6) that the Go program can run on one machine, with a Go host and a Go device, and
# writes one result file for each process into the folder given as the argument (docs/benchmarks-format.md): memory in one process, udp, serial
# on a pty, mqtt through the test broker and CAN frames in UDP datagrams as a pair of processes for each cell, then the baselines grpc, connect
# and mqtt_plain, the codec layer and the trace variants.
# Usage: run_all.sh RESULTS_DIR            (RESULTS_DIR is made if it is not there; nothing else is written into it)
# Environment: BENCH_LABEL (host_label, default mac-1), BENCH_BUILD_PARENT (the folder in which the script makes a folder for its binaries, default
# RESULTS_DIR/.., and removes it at the end unless BENCH_KEEP=1; the script uses no other place for them), BENCH_PAUSE (seconds between cells, default 5), BENCH_ONLY (a word that a cell name must contain, to run a part),
# BENCH_MAX_LOAD (wait up to ten minutes before a cell until the 1-minute load average is below this), TPP_LINK_REPO (the link repository).
# Nothing is downloaded and nothing is started that this script does not stop. Exit code: 0 every cell valid, 1 a cell was invalid or did not run, 2 usage.
set -u
[ $# -eq 1 ] || { echo "usage: run_all.sh RESULTS_DIR" >&2; exit 2; }
if [ -z "${BENCH_CAFFEINATED:-}" ] && command -v caffeinate > /dev/null 2>&1; then exec env BENCH_CAFFEINATED=1 caffeinate -dimsu "$0" "$@"; fi
here=$(cd "$(dirname "$0")" && pwd)
examples=$(cd "$here/.." && pwd)
runtime=$(cd "$examples/../.." && pwd)
mkdir -p "$1" && results=$(cd "$1" && pwd)
build=$(mktemp -d "${BENCH_BUILD_PARENT:-$results/..}/linkbench-build.XXXXXX") || exit 2
label=${BENCH_LABEL:-mac-1}
pause=${BENCH_PAUSE:-5}
date=$(date -u +%Y-%m-%d)
export GOWORK=off GOPROXY=off CGO_ENABLED=0

repo=${TPP_LINK_REPO:-}
if [ -z "$repo" ]; then
  d=$here
  while [ "$d" != "/" ]; do
    for rel in embedded/link link; do
      [ -f "$d/$rel/examples/bench/bench.binpb" ] && { repo=$d/$rel; break 2; }
    done
    d=$(dirname "$d")
  done
fi
[ -f "$repo/examples/bench/bench.binpb" ] || { echo "the link repository was not found: set TPP_LINK_REPO" >&2; exit 2; }
sha() { shasum -a 256 "$1" | cut -d' ' -f1; }
meta=(--label "$label" --link-commit "$(git -C "$repo" rev-parse --short HEAD)" --runtime-commit "$(git -C "$runtime" rev-parse --short HEAD)"
      --bench-proto-sha256 "$(sha "$repo/examples/bench/bench.binpb")" --link-lock-sha256 "$(sha "$repo/examples/bench/link.lock")")
[ -z "$(git -C "$runtime" status --porcelain -- link)" ] || meta+=(--runtime-dirty)

trap '[ -n "${brokerpid:-}" ] && kill "$brokerpid" 2> /dev/null; [ "${BENCH_KEEP:-0}" = 1 ] || rm -rf "$build"' EXIT
(cd "$examples" && go build -o "$build/linkbench" ./bench/cmd/linkbench) || exit 2
(cd "$runtime/link/mqtt/internal/broker" && go build -o "$build/broker" .) || exit 2
lb=$build/linkbench
bad=0
dead=()

free_ok() { [ "$(df -m / | awk 'NR==2 {print $4}')" -ge 5000 ]; }
calm() {
  [ -n "${BENCH_MAX_LOAD:-}" ] || return 0
  for _ in $(seq 1 120); do
    [ "$(sysctl -n vm.loadavg | tr -d '{}' | awk -v m="$BENCH_MAX_LOAD" '{print ($1 < m)}')" = 1 ] && return 0
    sleep 5
  done
  echo "the load stayed above $BENCH_MAX_LOAD; the cell runs anyway and its file records the load" >&2
}
# note CODE NAME: remembers a cell that was invalid (1) or did not run.
note() { bad=1; [ "$1" -gt 1 ] && dead+=("$2"); echo "  exit $1: $2"; }

# pair TRANSPORT CASE LAYER INFLIGHT EXTRA_FLAGS... : one cell as a device process and a host process.
pair() {
  local tp=$1 cname=$2 layer=$3 inf=$4; shift 4
  local json=$tp; [ "$tp" = serial ] && json=serial_pty; [ "$tp" = can ] && json=can_udp
  local name=$json-$cname-$layer-f$inf
  [[ -n "${BENCH_ONLY:-}" && $name != *$BENCH_ONLY* ]] && return
  free_ok || { echo "less than 5000 MB free: stopping" >&2; exit 1; }
  calm
  local out=$results/$date-$label-go-go-$name pid=p-$(date +%s)-$RANDOM extra=("$@") dev host
  case $tp in
    udp|can) dev=(--bind 127.0.0.1:47000 --addr 127.0.0.1:47001); host=(--bind 127.0.0.1:47001 --addr 127.0.0.1:47000);;
    mqtt) dev=(--device bench-1); host=(--device bench-1);;
    *) dev=(); host=();;
  esac
  echo "cell $name"
  local w; w=$(mktemp -d "$build/cell.XXXXXX")
  "$lb" --role device --transport "$tp" ${dev[@]+"${dev[@]}"} --case "$cname" --layer "$layer" --in-flight "$inf" ${extra[@]+"${extra[@]}"} "${meta[@]}" --pair-id "$pid" \
    --out "$out-device.json" > "$w/dev.out" 2> "$w/dev.err" &
  local dp=$!
  for _ in $(seq 1 100); do grep -q READY "$w/dev.out" 2> /dev/null && break; sleep 0.1; done
  if ! grep -q READY "$w/dev.out"; then
    kill "$dp" 2> /dev/null; wait "$dp" 2> /dev/null; note 3 "$name: the device did not start: $(head -c 300 "$w/dev.err")"; rm -rf "$w"; return
  fi
  [ "$tp" = serial ] && host=(--addr "$(sed -n 's/^PTY //p' "$w/dev.out")")
  "$lb" --role host --transport "$tp" ${host[@]+"${host[@]}"} --case "$cname" --layer "$layer" --in-flight "$inf" ${extra[@]+"${extra[@]}"} "${meta[@]}" --pair-id "$pid" \
    --out "$out-host.json" > "$w/host.out" 2> "$w/host.err"
  local hc=$?
  sleep 0.5; kill -TERM "$dp" 2> /dev/null; wait "$dp"; local dc=$?
  [ $hc -eq 0 ] || { note $hc "$name host: $(head -c 300 "$w/host.err")"; }
  [ $dc -eq 0 ] || { note $dc "$name device: $(head -c 300 "$w/dev.err")"; }
  rm -rf "$w"; sleep "$pause"
}

# local NAME FLAGS... : a cell in one process (memory, the baselines, the codec layer).
local_cell() {
  local name=$1; shift
  [[ -n "${BENCH_ONLY:-}" && $name != *$BENCH_ONLY* ]] && return
  free_ok || { echo "less than 5000 MB free: stopping" >&2; exit 1; }
  calm
  echo "cell $name"
  "$lb" --role both "${meta[@]}" --pair-id "p-$name" --out "$results/$date-$label-go-go-$name-both.json" "$@" > /dev/null 2> "$build/err.txt"
  local c=$?
  [ $c -eq 0 ] || note $c "$name: $(head -c 300 "$build/err.txt")"
  sleep "$pause"
}

sizes=(8 12 128 200 1024)
# Memory: three unit sizes, every case at both layers, in one process each.
for unit in 244 20 1400; do
  for layer in gen raw; do
    local_cell "memory$unit-echo-$layer-f1" --transport memory --unit $unit --layer $layer --in-flight 1 --case all
    local_cell "memory$unit-echo-$layer-f8" --transport memory --unit $unit --layer $layer --in-flight 8 --case all
    local_cell "memory$unit-streams-$layer-f1" --transport memory --unit $unit --layer $layer --case feed.200 --case sink.200
  done
done
for n in 8 12 128 1024; do for layer in gen raw; do
  local_cell "memory244-streams$n-$layer-f1" --transport memory --layer $layer --case feed.$n --case sink.$n
done; done
for layer in gen raw; do
  local_cell "memory244-reading-$layer-f1" --transport memory --layer $layer --case echo.12.reading250 --reading-period-ms 250
  for v in trace_off trace_empty trace_ring; do
    local_cell "memory244-$v-$layer-f1" --transport memory --layer $layer --variant $v --case echo.12 --case echo.1024
  done
done
local_cell "codec" --transport memory --layer codec --case all --case feed.8 --case feed.12 --case feed.128 --case feed.1024 --case sink.8 --case sink.12 --case sink.128 --case sink.200 --case sink.1024

# Two processes for each cell. The broker of the mqtt cells is started once and stopped at the end.
"$build/broker" -addr 127.0.0.1:1883 > "$build/broker.out" 2>&1 &
brokerpid=$!
for _ in $(seq 1 50); do grep -q LISTENING "$build/broker.out" 2> /dev/null && break; sleep 0.1; done
for tp in udp serial mqtt can; do
  for layer in gen raw; do
    for n in "${sizes[@]}"; do pair $tp echo.$n $layer 1; done
    for n in 12 1024; do pair $tp echo.$n $layer 8; done
    pair $tp feed.200 $layer 1
    pair $tp sink.200 $layer 1
    pair $tp echo.12.reading250 $layer 1 --reading-period-ms 250
  done
done

# The baselines: one process each, over loopback HTTP/2 and over the broker.
for layer in grpc connect; do
  for n in "${sizes[@]}"; do local_cell "loopback_h2-echo.$n-$layer-f1" --transport loopback_h2 --layer $layer --case echo.$n; done
  for n in 12 1024; do local_cell "loopback_h2-echo.$n-$layer-f8" --transport loopback_h2 --layer $layer --in-flight 8 --case echo.$n; done
done
for n in "${sizes[@]}"; do local_cell "mqtt-echo.$n-mqtt_plain-f1" --transport mqtt --layer mqtt_plain --case echo.$n; done

if [ ${#dead[@]} -gt 0 ]; then printf 'cells that did not run or failed:\n'; printf '  %s\n' "${dead[@]}"; fi
exit $bad
