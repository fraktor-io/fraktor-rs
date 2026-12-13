#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail

fixture_dir=$(cd "$(dirname "$0")" && pwd)
cd "$fixture_dir/../.."
mode=${1:-required}
case "$mode" in
  baseline|required) ;;
  *) printf '%s\n' 'Usage: arm.sh [baseline|required]' >&2; exit 2 ;;
esac

target=thumbv7em-none-eabihf
manifest="$fixture_dir/arm-link/Cargo.toml"
out="$PWD/target/issue-263-arm"
mkdir -p "$out"

cargo check --locked -p fraktor-actor --no-default-features --target "$target"
export RUSTFLAGS='-C link-arg=--entry=entry'
cargo build --locked --manifest-path "$manifest" --target-dir "$out/with-provider" --features provider --release --target "$target"
elf="$out/with-provider/$target/release/issue-263-arm-link"
file "$elf" | rg 'ELF 32-bit.*executable, ARM, EABI5.*statically linked'
xcrun llvm-objdump -d --demangle "$elf" > "$out/provider.dis"
xcrun llvm-objdump -t --demangle "$elf" > "$out/provider.sym"
rg '<entry>:' "$out/provider.dis"

without_log="$out/without-provider.log"
if cargo build --locked --manifest-path "$manifest" --target-dir "$out/without-provider" --no-default-features --release --target "$target" > "$without_log" 2>&1; then
  if [[ "$mode" == required ]]; then
    printf '%s\n' 'Expected undefined acquire and release without a provider, but the link succeeded.' >&2
    exit 1
  fi
  file "$out/without-provider/$target/release/issue-263-arm-link" | rg 'ELF 32-bit.*executable, ARM, EABI5.*statically linked'
else
  cat "$without_log"
  [[ "$mode" == required ]]
  rg 'undefined symbol: _critical_section_1_0_acquire' "$without_log"
  rg 'undefined symbol: _critical_section_1_0_release' "$without_log"
fi

if [[ "$mode" == baseline ]]; then
  rg 'portable_atomic::imp::fallback::lock::LOCKS' "$out/provider.sym"
  if rg '_critical_section_1_0_(acquire|release)' "$out/provider.sym"; then
    printf '%s\n' 'Unexpected reachable critical-section providers in the baseline ELF.' >&2
    exit 1
  fi
fi
printf 'Inspect the entry-to-allocator path in %s for acquire, u64 update, and release.\n' "$out/provider.dis"
