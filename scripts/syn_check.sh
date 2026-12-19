#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

shopt -s nullglob
crates=(crates/*/)
if (( ${#crates[@]} == 0 )); then
  echo 'syn-check: no workspace crates found' >&2
  exit 2
fi

exec cargo run -j "${CARGO_BUILD_JOBS:-2}" --quiet --release --locked \
  --manifest-path tools/syn-check/Cargo.toml -- --format text "${crates[@]%/}" examples
