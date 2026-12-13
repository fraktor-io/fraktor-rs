#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail

fixture_dir=$(cd "$(dirname "$0")" && pwd)
repo_dir=$(git -C "$fixture_dir" rev-parse --show-toplevel)
revision=${1:-303c0902c66a3861f1b63b63c92958686a6af4bc}
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT

git -C "$repo_dir" archive "$revision" Cargo.toml Cargo.lock rust-toolchain.toml crates | tar -xf - -C "$scratch"
actor_dir="$scratch/crates/fraktor-actor"
cp "$fixture_dir/public.rs" "$actor_dir/tests/issue_263_public.rs"
cp "$fixture_dir/irq-model/checks.rs" "$actor_dir/src/issue_263_checks.rs"
printf '\n#[cfg(test)]\nmod issue_263_checks;\n' >> "$actor_dir/src/lib.rs"

add_probe() {
  local module=$1 probe=$2
  cp "$fixture_dir/native/$probe.rs" "${module%/*}/issue_263.rs"
  printf '\n#[cfg(test)]\n#[path = "issue_263.rs"]\nmod issue_263;\n' >> "$module"
}

add_probe "$actor_dir/src/kernel/actor_ref/actor_ref_value.rs" actor_ref
add_probe "$actor_dir/src/kernel/executor/executor_value.rs" spawn
add_probe "$actor_dir/src/kernel/double_linked_list/double_linked_list_value.rs" list

cd "$scratch"
if ! rustc --print cfg | rg -x 'target_has_atomic="64"'; then
  printf '%s\n' 'Run this control on a host with native 64-bit atomics.' >&2
  exit 1
fi
export CARGO_TARGET_DIR="$repo_dir/target/issue-263-native"
cargo test --locked -p fraktor-actor --test issue_263_public
# The filter runs only the three probes. The ordinary suite must never observe seeded statics.
cargo test --locked -p fraktor-actor --lib '::issue_263::native_' -- --test-threads=1
