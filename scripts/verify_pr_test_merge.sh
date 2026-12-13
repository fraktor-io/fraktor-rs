#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail

run_sha=$1
base_ref=$2
event_base_sha=$3
pr_head_sha=$4

checkout_sha=$(git rev-parse --verify HEAD)
# Read the commit header directly so shallow checkout still exposes both parents.
parent_shas=$(git cat-file commit "$checkout_sha" | awk '
  /^$/ { body = 1 }
  !body && /^parent / { printf "%s ", $2 }
')
read -r -a parents < <(printf '%s\n' "$parent_shas")
printf 'Checkout SHA: %s\nRun test merge SHA: %s\nFirst parent SHA: %s\nSecond parent SHA: %s\nEvent base SHA: %s\nEvent head SHA: %s\n' \
  "$checkout_sha" "$run_sha" "${parents[0]:-}" "${parents[1]:-}" "$event_base_sha" "$pr_head_sha"
if [[ "$checkout_sha" != "$run_sha" ]]; then
  echo '::error::The checkout SHA is not the run test merge SHA.'
  exit 1
fi
if [[ ${#parents[@]} -ne 2 || "${parents[1]}" != "$pr_head_sha" ]]; then
  echo '::error::The test merge must have two parents with the PR head second.'
  exit 1
fi

# The base branch can advance between test merge creation and the fetch.
git fetch --no-tags origin "refs/heads/$base_ref"
base_tip=$(git rev-parse --verify FETCH_HEAD)
printf 'Fetched base tip SHA (%s): %s\n' "$base_ref" "$base_tip"
if ! git merge-base --is-ancestor "${parents[0]}" "$base_tip"; then
  echo '::error::The first parent is outside the fetched base branch history.'
  exit 1
fi
