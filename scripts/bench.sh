#!/usr/bin/env bash
# Throughput/latency with 3 and 5 real processes on localhost, then a
# real-process chaos run checked for linearizability.
#   kill -9 and SIGSTOP always; network partitions via iptables when run as root.
# A control run with a seeded bug must come out NOT linearizable, or the
# chaos test is blind and its green results mean nothing.
set -euo pipefail
cd "$(dirname "$0")/.."
SECS="${SECS:-10}"
CHAOS_SECS="${CHAOS_SECS:-30}"
cargo build --release -q -p server
mkdir -p results
for n in 3 5; do
  ./target/release/raftkv-bench perf --nodes "$n" --seconds "$SECS" --clients 16 --out "results/perf_${n}.json"
done
PART=""
if [ "$(id -u)" = 0 ] && command -v iptables >/dev/null; then PART="--partitions"; fi
for n in 3 5; do
  ./target/release/raftkv-bench chaos $PART --nodes "$n" --seconds "$CHAOS_SECS" --clients 9 --seed 3 --out "results/chaos_${n}.json"
done
# Real processes are not deterministic, so the control gets up to 5 attempts
# with leader-isolation only; it must fail at least once.
caught=""
for seed in 2 3 4 5 6; do
  if ! ./target/release/raftkv-bench chaos $PART --only-partitions --nodes 3 --seconds 20 --clients 9 --seed "$seed" \
       --bug unsafe-reads --out results/chaos_control_unsafe_reads.json >/dev/null; then
    caught="$seed"; break
  fi
done
if [ -z "$caught" ]; then
  echo "control run with a seeded bug passed 5 times: the chaos test is blind" >&2
  exit 1
fi
python3 - "$caught" <<'PY'
import json, sys
p = "results/chaos_control_unsafe_reads.json"
d = json.load(open(p)); d["attempts_needed"] = int(sys.argv[1]) - 1
json.dump(d, open(p, "w"), indent=2)
PY
echo "control run with seeded bug unsafe-reads: caught on attempt $((caught - 1))"
