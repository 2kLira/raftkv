#!/usr/bin/env bash
# Long randomized fault-injection run. Writes results/torture_<n>.json.
# Every number in the README's "survived" line comes from these files.
#   SEEDS=5000 scripts/torture.sh
set -euo pipefail
cd "$(dirname "$0")/.."
SEEDS="${SEEDS:-2000}"
cargo build --release -q -p sim
mkdir -p results
for n in 3 5; do
  ./target/release/sim sweep --seeds "$SEEDS" --start 100000 --nodes "$n" --json "results/torture_${n}.json"
done
# The harness must still see every seeded bug that random search can find.
for bug in unsafe-reads sessions-not-in-snapshot lying-fsync; do
  ./target/release/sim sweep --seeds 300 --nodes 3 --bug "$bug" --expect-fail --json "results/bug_${bug}.json" >/dev/null
  echo "seeded bug $bug: detected ($(python3 -c "import json;d=json.load(open('results/bug_${bug}.json'));print(d['failed'],'of',d['seeds'],'seeds fail')"))"
done
