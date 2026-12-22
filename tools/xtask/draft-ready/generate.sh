#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail
cd "$(dirname "$0")"
export PATH="$PWD/../../../node_modules/.bin:$PATH"
trace=$(mktemp)
trap 'rm -f "$trace" "$trace.json"' EXIT
quint run ../specs/draft_ready.qnt --step=replay --max-steps=58 --verbosity=0 --seed=1 --out-itf="$trace"
jq -cS '.states | map({view,write,stopped,admission,detail} | (.admission.mqDepth, .admission.extraBlocked, .admission.queued, .admission.freeRunners, .admission.baseCap, .admission.boostCap, .admission.hardCap, .admission.effectiveCap, .admission.healthyReady, .admission.blockedReady, .admission.spent, .detail.reads, .detail.promoted, .view.veilLean, .view.veilOther, .view.ciTagLean, .view.ciTagReadiness, .view.ciTagOther, .view.unresolvedThreads) |= (.["#bigint"] | tonumber))' "$trace" > "$trace.json"
if [[ ${1:-} == --check ]]; then
  cmp tests/decisions.json "$trace.json"
else
  cp "$trace.json" tests/decisions.json
fi
