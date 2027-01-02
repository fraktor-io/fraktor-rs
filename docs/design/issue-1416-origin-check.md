# Stop Rewriting Generated Lists in PRs (#1220, #1416)

English | [日本語](./issue-1416-origin-check.ja.md)

## Background

Issue #1220 aimed to regenerate the license-boundary manifest `docs/design/issue-206-file-origin.tsv` via `tools/license-headers/classify_file_origin.py` and require exact match in CI, preventing attribution mistakes against upstream Apache Pekko.

The initial design (PR #1316 v1) regenerated the manifest in fast gates and compared it byte-for-byte against the committed file. That failed twice in the merge queue (2026-12-05 22:20Z and 2026-12-06 00:40Z). Whenever an earlier PR in the queue (#1370, #1409) added a new `.rs` file, the merge group (`main` + earlier PR + this PR) generated rows missing from this PR's manifest because the earlier PR did not know about the check. Even after landing on `main`, concurrent PRs adding `.rs` files would edit adjacent lines in the same manifest and constantly conflict. That is the core problem of #1416.

## What Cannot Be Derived From Source Files

Comparing the manifest regenerated on `main` (2026-12-06) against the source files showed:

| Category | Rows | Relationship to Source Files |
|---|---|---|
| `crates`, SPDX = `Apache-2.0` | 976 | Every file has an `Apache-2.0` header whose notice hash matches the manifest (option B extracts it from the header). |
| `crates`, pending | 75 | None have headers; conversely, these 75 are the only headerless `.rs` files under `crates/`. |
| `other` (docs and tools) | 219 | Checks only read human-decision targets and SPDX expression validity. |

Human decisions (`issue-206-origin-decisions.tsv`) consist of a single bulk row. Thus, the only state not derivable from source files is the pending set and human decisions—neither changes when a new source file is added.

## Options Compared

| Option | Design | Concurrent PR Conflicts | Earlier PR in Queue Adds `.rs` | Attribution Error Detection |
|---|---|---|---|---|
| (a) Do not commit the manifest; regenerate in CI | Generate in CI only | None | Does not fail (no committed baseline) | No committed baseline to compare against; option B handoff loses the prior manifest. |
| (b) One file per entry | Split into `docs/design/file-origin/<path>.tsv` | None unless touching the same file | Fails if full coverage is required, because earlier PRs have no entry | Compares record against header |
| (c) Keep the manifest for pending/decision records; check attribution per changed file against `base` (chosen) | Never regenerate the manifest per PR; inspect only `.rs` files changed by the PR (or merge group) against `base` | None (manifest is not rewritten) | Passes, because earlier PRs' new files are judged by their own content | Rejects removing or altering `base` header notices; verifies new files include required third-party notices |

Option (b) reproduces the merge-queue failure whenever full coverage is enforced. Option (a) loses the input needed by option B (carrying forward prior manifest entries and notices). Option (c) stores only non-derivable state (pending files and decisions) and derives everything else from the files and their `base` revision.

## Adopted Design (c)

- `tools/license-headers/check_changed_origins.py`: inspects added, modified, and moved `.rs` files under `crates/` between `base` (`--base`, falling back to `MBT_BASE_SHA`, then merge-base with `origin/main`) and the working tree. It also inspects untouched files with a Lightbend notice when their row in `ledger/nodes.yaml` or the manifest, or their module root, changes (#4168).
  - Existing files (modified or moved): upstream notice lines present in the `base` header must remain in the same order. Adding notices is allowed; deleting or modifying them fails with `notice-lost`.
  - New files: if the classifier identifies a file as Pekko-derived and requires a third-party notice, that notice must appear in the header; otherwise it fails with `notice-missing`. Classification rules match the classifier script (option B unchanged).
  - Since #4168, a Lightbend notice that `base` did not have needs explicit Pekko evidence (`unproven-notice`), and two wrong Lightbend notices may be corrected. [The license policy](./issue-206-license-policy.md) has the conditions.
  - No allowlist or suppression mechanism exists. Legitimate notice changes (such as re-attributing an upstream source) are escalated to the owner via the maintainer on a case-by-case basis (operational decision, 2026-12-06).
- `license_headers.py --check --manifest`: continues verifying header format for all `crates/` `.rs` files, confirming the 75 pending files have no headers, and allowing MIT only for files with a human decision. Files absent from the manifest are treated as new files and restricted to `Apache-2.0`. Deleted or moved manifest entries no longer fail on their own (`manifest-missing-file` removed); the destination path is checked under the new-file rules and `check_changed_origins.py`, so moving a file to MIT still fails with `new-file-not-apache` and `mit-without-decision`.
- The `license` stage of fast gates runs these two checks. `classify_file_origin.py --check` remains available as a manual maintenance tool rather than a required gate.

## Measurements (2026-12-06, Working Branch)

- Two parallel branches: branched twice from this branch and added one new `.rs` file each under `crates/actor/kernel/src/kernel/` (with `Apache-2.0` header, manifest untouched). `git merge-tree` succeeded without conflicts in either order. On the merged result, `check_changed_origins.py --base <main>` reported 12 changed `.rs` files (2 new) with zero discrepancies, and `license_headers.py --check --manifest` reported 0 errors.
- Merge-queue failure reproduction: placed a commit unaware of this check (adding one `.rs` file without touching the manifest) on `main`, then merged this branch on top (mirroring a merge group). `check_changed_origins.py --base <main>` reported 0 discrepancies and `license_headers.py --check --manifest` reported 0 errors, whereas `classify_file_origin.py --check` failed.
- Negative controls (`check_changed_origins.py`):
  - Changing the Lightbend copyright year in `kernel/extension.rs` → exit 1 (`notice-lost`).
  - Removing the Lightbend notice from `kernel/extension.rs` → exit 1 (`notice-lost`).
  - Adding a new file under `frequency_sketch/` without the Ben Manes notice → exit 1 (`notice-missing`).
  - Adding an extra notice line to the same file's header → exit 0 (additions allowed).

## Remaining Generated Artifacts (Follow-Up to #1416)

Although #1316 changed the attribution check, PRs kept editing generated lists. Between #1316 merging (2026-12-06 09:37Z) and 2026-12-07, PRs merged into `main` edited `issue-206-file-origin.tsv` (8 PRs), `v2.0.0-undocumented-nodes.tsv` (5 PRs), and `v2.0.0-spec-port-gaps.md` (1 PR). On 2026-12-07, #1412 and #1465 became `UNMERGEABLE` in the merge queue due to conflicts in `v2.0.0-spec-port-gaps.md`. All three files were being edited unnecessarily—either because no check forbade edits (`spec-port-gaps.md`, `file-origin.tsv`) or because a check forced edits (`undocumented-nodes.tsv`).

| List | Source | Why PRs Edited It | Resolution |
|---|---|---|---|
| `v2.0.0-undocumented-nodes.tsv` | Fully derivable from the ledger and 3 reports (all 98 rows are `no-report`; only `report_ledger_1to1.py` read it) | Rule 5 of `report_ledger_1to1.py check` required matching the committed file whenever a `v2.0.0`-verified node was added | (a) Stop storing it. Removed rule 5; `list-undocumented` prints to stdout. File removed in #1747 (below). |
| `v2.0.0-spec-port-gaps.md` | Generated from ledger and upstream; summary tables and totals change whenever any node moves | No guard; PRs regenerated it manually | Keep the file, but restrict regeneration to a single publisher (below). |
| `issue-206-file-origin.tsv` | Everything except pending and human decisions is derivable from files (#1316) | No guard; PRs added rows for new `.rs` files | Reject diffs that add rows. |

### Undocumented Nodes List (`undocumented-nodes.tsv`)

Rule 5 only checked that the committed list matched the ledger. Because the list is fully derivable from the ledger and reports, dropping the file eliminates drift without narrowing coverage (operational confirmation, 2026-12-07). Rules 1–4 (1:1 consistency between reports and ledger) remain intact. Output of `list-undocumented` matched the 2026-12-07 `main` file byte-for-byte.

The file was not deleted in the same PR because PRs already in the merge queue (#1692, #1675, #1726) modified it under rule 5; deleting it immediately would have caused modify/delete conflicts (operational decision, 2026-12-07). After removing rule 5, no check read the file, and #1747 deleted it once those PRs landed.

One-file-per-entry ((b)) was considered and rejected: IDs are upstream test paths with only one column of payload, and there is no reason to commit derivable data.

### Upstream Spec Port Gaps (`spec-port-gaps.md`)

Because completion criteria and #1263 rely on this in-repository list, the file is kept (operational decision, 2026-12-07). Summary tables and total rows change on every node update, so it cannot be split one-file-per-entry. Instead, writes were restricted to one automated refresh path:

- **Regeneration**: `.github/workflows/spec-port-gaps.yml` regenerates from `main` weekly (Monday 00:00 UTC / 09:00 JST) and on manual dispatch. If changed, it creates a single commit titled `REFRESH_TITLE` (`chore(ledger): 原典の Spec の移植の不足の一覧を作り直す`) and pushes to a fresh branch `chore/spec-port-gaps-refresh-<run-id>-<attempt>` rather than updating an existing branch (pushes with `GITHUB_TOKEN` do not trigger workflows, which would stall auto-merge). Regardless of whether changes exist, branches from prior runs are deleted (closing stale refresh PRs) so an unchanged week cannot merge an older snapshot.
- **Token separation**: a read-only `render` job builds the list and uploads it as an artifact. A separate `publish` job checks out the exact `main` commit that `render` used (without preparing upstream or running `npm ci`), writes only the artifact file, and pushes. Anchoring to that commit ensures a refresh PR conflicts rather than reverting newer `main` edits, and isolates write tokens from any `npm ci` install scripts.
- **PR creation**: the workflow does not open PRs because `GITHUB_TOKEN` cannot create PRs (`can_approve_pull_request_reviews=false`), and PRs created by `GITHUB_TOKEN` would not trigger `pull_request` CI or the 3 required checks. A scheduled maintainer task uses a human token to open a PR with `gh pr create --head <branch> --base main --title "<REFRESH_TITLE>"` and enable `gh pr merge <number> --auto --squash` whenever a `chore/spec-port-gaps-refresh-*` branch exists (operational decision, 2026-12-07; no new settings or secrets). Merged branches are cleaned up by the next workflow run (`delete_branch_on_merge=false`).
- **Guard**: `ledger/tools/spec_port_gaps_guard.py` (in the `ledger` stage of fast gates) fails if the list differs from `base` (checking both working tree and index). Exceptions: in `pull_request` CI when the PR head is an in-repo branch prefixed with `chore/spec-port-gaps-refresh-` (comparing `head.repo` and `base.repo` to reject forks), and in merge groups or local runs when every commit modifying the list has a title starting with `REFRESH_TITLE` (preserved on squash). Because `pull_request` checkouts are shallow (depth 1), CI checks the branch name; `base` is set to the first parent of the test merge commit so refreshes merged into `main` after `event.base.sha` are not misattributed to the PR. Required check names remain unchanged.
- **No content equality check**: checking equality against freshly rendered output in a merge group would fail refresh PRs whenever an earlier PR in the group moved the ledger (the same failure as #1316 v1). The guard enforces that normal PRs never edit the list, identifying refresh PRs by in-repo push branch and commit title.

A refresh PR and a normal PR in the same merge group both pass as long as the normal PR does not touch the list; any normal PR that edits the list fails in its own CI first.

### File Origin Manifest (`file-origin.tsv`)

Added `manifest-row-added` to `check_changed_origins.py` to reject diffs that add paths absent from `base`. New `.rs` files are already validated by #1316's header checks and do not need manifest rows; deleting rows remains allowed. As with `spec_port_gaps_guard.py`, `pull_request` CI uses the first parent of the test merge commit as `base` so rows added on `main` after a stale `event.base.sha` are not flagged as PR additions (which actually triggered in this PR's CI).

## Measurements (2026-12-07, Working Branch)

- Two parallel branches (ledger + generated artifacts): branched twice from the same base and marked distinct nodes (`scaladsl/adapter/AdapterSpec.scala` and `GuardianStartupSpec.scala`, adjacent in the undocumented list) as `green` / `verified_against: v2.0.0`, adding one test file each.
  - On `main` (`d5fe88250`), regenerating `list-undocumented` and `spec_port_gaps.py render` on both branches caused `git merge-tree` to conflict on `v2.0.0-spec-port-gaps.md` and `v2.0.0-undocumented-nodes.tsv`.
  - On this branch, leaving both lists untouched merged cleanly with `git merge-tree`; on the merged result, `report_ledger_1to1.py check` passed rules 1–4 and `spec_port_gaps_guard.py` exited 0.
- Negative controls (`spec_port_gaps_guard.py`): regenerating the list under a commit titled `feat: port x` exited 1; the same diff titled `REFRESH_TITLE` exited 0. Simulated `pull_request` CI with `fraktor-io/fraktor-rs` branch `chore/spec-port-gaps-refresh-1` exited 0, while a fork (`someone/fraktor-rs`) with the same branch name exited 1. Tests also verify rejection when a refresh and a normal edit share a merge group, and when uncommitted edits exist in the working tree or index. Removing the title comparison caused 3 test failures.
- Negative controls (`manifest-row-added`): adding a row exited 1; deleting a row exited 0. Two parallel branches adding rows conflicted in `git merge-tree`, whereas two branches without row additions merged cleanly. Removing the row comparison caused 1 test failure.
