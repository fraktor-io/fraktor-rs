#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

exec cargo run -j "${CARGO_BUILD_JOBS:-2}" --quiet --release --locked \
  --manifest-path tools/syn-check/Cargo.toml -- --format text --workspace
