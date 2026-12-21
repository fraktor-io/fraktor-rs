#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Run the #765 browser Wasm artifact in Node and pinned headless Chrome, then verify both
# reports with `xtask wasm check-reports` (#1718).
set -euo pipefail

out="${RESULTS:?set RESULTS to an output directory outside the checkout}"
chrome_path="${CHROME_PATH:?set CHROME_PATH to the Chrome binary}"
chrome_version="${CHROME_VERSION:-}"
mkdir -p "$out"

wasm="${WASM_ARTIFACT:-${CARGO_TARGET_DIR:-tools/wasm-browser-prototype/target}/wasm32-unknown-unknown/debug/wasm_browser_prototype.wasm}"
inventory="tools/wasm-browser-prototype/extensions.json"

if [[ -n "${GITHUB_STEP_SUMMARY:-}" ]]; then
  {
    echo "### Wasm Browser Runtime (#1718)"
    echo "- Node: \`$(node --version)\`"
    echo "- Chrome: \`${chrome_version:-unknown}\` (\`${chrome_path}\`)"
  } >> "$GITHUB_STEP_SUMMARY"
fi

node tools/wasm-browser-prototype/approve.mjs "$wasm" "$inventory" "$out/approval.json"
node tools/wasm-browser-prototype/run-node.mjs "$wasm" "$inventory" "$out/approval.json" > "$out/node.json"
node tools/wasm-browser-prototype/run-browser.mjs "$chrome_path" "$wasm" "$inventory" "$out/approval.json" > "$out/browser.json"
cargo run -j2 --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- wasm check-reports "$out/node.json" "$out/browser.json"
