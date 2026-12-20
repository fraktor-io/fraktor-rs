#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Run from the repository root with a fresh external RESULTS directory.
set -euo pipefail
opt=${1:?off or fat}
case "$opt" in off|fat) ;; *) exit 2 ;; esac
export CARGO_BUILD_JOBS=1 RAYON_NUM_THREADS=1 RUST_TEST_THREADS=1
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0 CARGO_PROFILE_TEST_DEBUG=0
export RUSTFLAGS="-C codegen-units=16 -C embed-bitcode=yes"
target=wasm32-unknown-unknown
root=${RESULTS:?set RESULTS to the private output directory outside the checkout}
mkdir -p "$root"
root=$(cd "$root" && pwd)
export CARGO_TARGET_DIR="$root/target"
out="$root/$opt"
mkdir -p "$out"
d=crates/fraktor-actor-kernel/tests/support/wasm_registration
exec > >(tee "$out/run-$opt.log") 2>&1
git rev-parse HEAD
rustc -Vv
cargo -V
node --version
cargo fetch --locked
for kind in actor stream; do
  cargo check --locked --offline -j1 -p "fraktor-$kind-kernel" --no-default-features --target "$target"
done
cargo build --locked --offline -j1 -p fraktor-actor-kernel -p fraktor-stream-kernel --no-default-features --target "$target" --message-format=json > "$out/artifacts.jsonl"
function artifact_file() {
  python3 - "$out/artifacts.jsonl" "$1" <<'PY'
import json,sys
items=[json.loads(line) for line in open(sys.argv[1])]
files={name for item in items if item.get("reason")=="compiler-artifact" and item["target"]["name"]==sys.argv[2]
       for name in item["filenames"] if name.endswith(".rlib")}
assert len(files)==1, files
print(files.pop())
PY
}
kernel=$(artifact_file fraktor_actor_kernel)
port=$(artifact_file fraktor_actor_port)
stream=$(artifact_file fraktor_stream_kernel)
deps=$(env -u RUSTFLAGS -u CARGO_TARGET_DIR -u CARGO_INCREMENTAL -u CARGO_PROFILE_DEV_DEBUG -u CARGO_PROFILE_TEST_DEBUG \
  cargo run --quiet -j2 --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- wasm deps "$out/artifacts.jsonl" "$target")
flags=(--target "$target" --edition 2021 -C opt-level=2 -C codegen-units=16 -C panic=abort
       --extern "fraktor_actor_kernel=$kernel")
while IFS= read -r dir; do flags+=(-L "dependency=$dir"); done <<<"$deps"
for lib in first second lost; do
  cfg=(--cfg "$lib")
  crate=$lib
  if [[ "$lib" == lost ]]; then crate=second;cfg+=(--cfg second);fi
  rustc "${flags[@]}" --crate-type rlib "${cfg[@]}" --crate-name "$crate" "$d/library.rs" -o "$out/lib$lib.rlib"
done
if rustc "${flags[@]}" --crate-type rlib --cfg legacy --crate-name legacy "$d/library.rs" -o "$out/liblegacy.rlib" > "$out/legacy.log" 2>&1; then
  echo "anonymous Wasm registration unexpectedly compiled";exit 1
fi
grep -F 'wasm_library_extensions!' "$out/legacy.log"
for scenario in good split reverse manual lost omitted partial duplicate empty reserved missing;do
  cfg=(--cfg "$scenario")
  second=second
  if [[ "$scenario" == manual || "$scenario" == reserved ]];then cfg+=(--cfg good);fi
  if [[ "$scenario" == split ]];then cfg+=(--cfg good);fi
  if [[ "$scenario" == lost || "$scenario" == split ]];then second=lost;fi
  dest="$out/$scenario-$opt"
  if rustc "${flags[@]}" -C "lto=$opt" --crate-type cdylib "${cfg[@]}" "$d/module.rs" \
    --extern "first=$out/libfirst.rlib" --extern "second=$out/lib$second.rlib" \
    --extern "fraktor_stream_kernel=$stream" --extern "fraktor_actor_port=$port" -o "$dest.wasm" > "$dest.log" 2>&1;then
    if [[ "$scenario" == missing ]];then echo "wrong count compiled";exit 1;fi
  else
    if [[ "$scenario" != missing ]];then tail -40 "$dest.log";exit 1;fi
    grep -F 'E0308' "$dest.log"
  fi
done
node --single-threaded "$d/loader_test.cjs" "$out" "$opt"
