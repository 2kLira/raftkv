#!/usr/bin/env bash
# What CI runs: formatting-independent build, all unit/scenario/sweep tests.
set -euo pipefail
cd "$(dirname "$0")/.."
cargo test --release --workspace
