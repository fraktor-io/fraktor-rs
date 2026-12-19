#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail
cd "$(dirname "$0")"
export PATH="$PWD/../../../node_modules/.bin:$PATH"
spec=../../fraktor-stream-kernel/specs/stream_future_source.qnt
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
quint test "$spec" --seed=0x75 --out-itf="$work/{test}.json"
jq -cnS 'reduce inputs as $trace ({}; .[input_filename | split("/")[-1] | split(".")[0]] =
  ($trace.states | map(del(.["#meta"]))))' "$work/"*.json >"$work/all"
for suffix in traces mutant; do
  name=stream_future_source_$suffix.json
  jq -cS --arg suffix "$suffix" 'with_entries(select((.key | startswith("bug")) == ($suffix == "mutant")))' \
    "$work/all" >"$work/$name"
  if [[ ${1:-} == --check ]]; then
    cmp "$work/$name" "$name"
  else
    cp "$work/$name" "$name"
  fi
done
