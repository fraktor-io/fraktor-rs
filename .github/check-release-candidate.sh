#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail

case "$1" in
  tag) SHA="${2:?missing selected commit}" ;;
  release) SHA="$(git rev-parse HEAD)" ;;
  *) exit 2 ;;
esac
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

git rev-list --parents -n 1 "$SHA" | awk '{print NF - 1}' > "$work/parents.txt"
git show "${SHA}^:Cargo.toml" > "$work/parent-Cargo.toml" 2>/dev/null || rm -f "$work/parent-Cargo.toml"
git show "${SHA}:Cargo.toml" > "$work/current-Cargo.toml"
git show "${SHA}^:Cargo.lock" > "$work/parent-Cargo.lock" 2>/dev/null || rm -f "$work/parent-Cargo.lock"
git show "${SHA}:Cargo.lock" > "$work/current-Cargo.lock" 2>/dev/null || rm -f "$work/current-Cargo.lock"
git diff-tree --no-commit-id --name-only -r "$SHA" > "$work/changed-files.txt"
git ls-remote --tags origin > "$work/remote-tags.txt"

git merge-base --is-ancestor "$SHA" origin/main

python3 - "$GITHUB_REPOSITORY" "$SHA" "$(git rev-parse "$SHA^")" "$work/pulls.json" <<'PY'
import base64
import json
import subprocess
import sys
import time

repo, sha, parent, out_path = sys.argv[1:]

def gh_json_list(endpoint: str):
    out = subprocess.check_output(["gh", "api", "--paginate", "--slurp", endpoint], text=True)
    return [item for page in json.loads(out) for item in page]

def gh_file(path: str, ref: str):
    proc = subprocess.run(
        ["gh", "api", f"repos/{repo}/contents/{path}?ref={ref}"],
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        return None
    payload = json.loads(proc.stdout)
    if not isinstance(payload, dict) or not isinstance(payload.get("content"), str):
        return None
    return base64.b64decode(payload["content"]).decode("utf-8")

endpoint = f"repos/{repo}/commits/{sha}/pulls"
pulls = gh_json_list(endpoint)
for delay in (2, 4, 8, 16):
    if pulls:
        break
    time.sleep(delay)
    pulls = gh_json_list(endpoint)
if not pulls:
    sys.exit(f"no associated PR for {sha} after five attempts")
if len(pulls) != 1:
    sys.exit(f"ambiguous PR association for {sha}")
pull = pulls[0]
if pull.get("merge_commit_sha") != sha or not pull.get("merged_at"):
    sys.exit(f"invalid merged PR for {sha}")
num = pull.get("number")
if not isinstance(num, int):
    sys.exit(f"invalid merged PR for {sha}")
files = [entry["filename"] for entry in gh_json_list(f"repos/{repo}/pulls/{num}/files")]
head_sha = (pull.get("head") or {}).get("sha")
base_sha = subprocess.check_output(
    ["gh", "api", f"repos/{repo}/compare/{parent}...{head_sha}", "--jq", ".merge_base_commit.sha"],
    text=True,
).strip()
whole_diff = {
    "files": files,
    "before": gh_file("Cargo.toml", base_sha) if base_sha else None,
    "after": gh_file("Cargo.toml", head_sha) if head_sha else None,
}
if "Cargo.lock" in files:
    whole_diff["before_lock"] = gh_file("Cargo.lock", base_sha) if base_sha else None
    whole_diff["after_lock"] = gh_file("Cargo.lock", head_sha) if head_sha else None
pull["whole_diff"] = whole_diff

with open(out_path, "w", encoding="utf-8") as handle:
    json.dump(pulls, handle)
PY

gate_args=(
  --mode "$1"
  --repository "$GITHUB_REPOSITORY"
  --sha "$SHA"
  --parents "$work/parents.txt"
  --parent-version "$work/parent-Cargo.toml"
  --version-file "$work/current-Cargo.toml"
  --changed-files "$work/changed-files.txt"
  --pulls "$work/pulls.json"
  --remote-tags "$work/remote-tags.txt"
  --on-main true
  --allow-cargo-lock
)
if [ -f "$work/parent-Cargo.lock" ]; then
  gate_args+=(--parent-lock "$work/parent-Cargo.lock")
fi
if [ -f "$work/current-Cargo.lock" ]; then
  gate_args+=(--lock-file "$work/current-Cargo.lock")
fi

if [[ "$1" == release ]]; then
  gate_args+=(--tag "$2")
fi
python3 .github/release-gate.py check "${gate_args[@]}"
