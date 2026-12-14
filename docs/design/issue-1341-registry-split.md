# Splitting MBT and Quint Registries Into One File per Entry (#1341)

English | [日本語](./issue-1341-registry-split.ja.md)

## Problem

MBT and Quint registrations used to live in three monolithic JSON files:

- `ledger/mbt-targets.json`: MBT targets (`targets`) and retirement reasons (`retired`)
- `mbt-replays.json`: Rust replay mappings per `.qnt` spec
- `quint-verify.json`: `.qnt` specs verified by Apalache

When contributors added entries in parallel, every PR appended near the end of the same files. That caused repeated merge conflicts, rebases against `main`, and CI reruns (#1319, #1323, #1297, etc.).

## Structure

Each registration becomes one file whose filename is its ID.

| Registration | Location | Contents |
|---|---|---|
| MBT target | `ledger/mbt-targets/<target-id>.json` | Entry object matching a `targets` value from `mbt-targets.json` |
| Retired target | `ledger/mbt-targets/retired/<target-id>.json` | Retirement reason matching a `retired` value |
| Rust replay | `mbt-replays/<replay-id>.json` | Replay entry with the target `.qnt` path added as `spec` |
| Quint verification | `quint-verify/<qnt-stem>.json` | Element matching a `specs` entry from `quint-verify.json` |

Two PRs adding distinct entries touch distinct files and never conflict. Two PRs adding the same ID create the same path, so Git stops them as a conflict instead of silently picking one body over the other.

A Git merge driver (such as `union`) was rejected. GitHub merges and merge queues ignore custom `.gitattributes` merge drivers, and `union` breaks JSON commas and braces.

## Readers

`scripts/mbt_registry.py` reads the directories and returns the same data shape as the monolithic files. Downstream tools need no logic changes:

- `scripts/mbt_test_selection.py`
- `scripts/report_qnt_gaps.py` (reads baseline commits the same way)
- `scripts/bug_pr_mbt.py` and `scripts/bug_pr_mbt_routes.py` (reads `base` and `head` commits)

Monolithic files in the working tree cause an error (#1417). Commit reads accept both monolithic files and directories because PRs branched before #1417 still have monolithic files at their `base` or `head`. Duplicate IDs across monolithic and directory sources in a commit fail, as do `quint-verify/` filenames that do not match their `spec` stem.

The shared Quint verification action (`j5ik2o/ci/actions/quint-verify`) expects a single manifest file. In the initial #1341 design, `quint-verify.yml` assembled a full manifest via `python3 scripts/mbt_registry.py quint-manifest "$RUNNER_TEMP/quint-verify.json"`. In the current PR workflow (#1709, #1936), `quint-verify.yml` generates one manifest per shard with a 120-second minimum cutoff via `python3 scripts/quint_pr_shards.py --base "$BASE" --plan "$PLAN" --shard "$((SHARD - 1))" --shards 7 --cutoff-sec 120 --output "$RUNNER_TEMP/quint-verify.json"` before calling the action.

Previously, changing `quint-verify.json` triggered verification of all `.qnt` files. Because the generated manifest lives outside the repository, it does not appear in the action's diff. The `changes` job therefore outputs `registry_changed` when `quint-verify.json`, `quint-verify/`, or `scripts/mbt_registry.py` changes, and passes an empty `base-ref` so the action checks all `.qnt` specs (`select_entries` logs "base-ref is empty; falling back to all specs").

Passing an empty string under `with:` overrides the action default rather than falling back to it, because the runner only applies defaults when the key is absent (`actions/runner` `src/Runner.Worker/ActionRunner.cs`: `if (!inputs.ContainsKey(key))`).

## Migration Steps

Many open PRs appended to the monolithic files. Migration was split into stages to avoid breaking them:

1. **Switch readers (this PR).** Leave the three monolithic files untouched. Because readers support both formats, open PRs continue without conflict.
2. **Write new entries to directories (after step 1 merges).** New PRs add per-entry files instead of appending to monolithic files. Open PRs that hit conflicts move their additions to per-entry files and reset the monolithic files to `main`.
3. **Migrate existing entries (#1417).** Ran `python3 scripts/mbt_registry.py split` to move all entries from the three monolithic files into directories and deleted those files. `split` errored if the migrated data differed from the original (`mbt_registry.py dump` diff was zero) and was removed in the same PR once no longer needed. In the same PR, readers were updated to reject monolithic files in the working tree and `python3 scripts/mbt_registry.py check` was added to fast gates so conflict resolution cannot silently resurrect deleted files.

Open PRs still appending to monolithic files at step 3 hit a modify/delete conflict and resolve it by moving their additions into per-entry files.

## Verification

`scripts/mbt_registry_test.py` (included in fast gates Python tests) verifies:

- `mbt_registry.py dump` and `bug_pr_mbt_routes` produce identical results for a pre-split monolithic commit and an equivalent one-file-per-entry commit.
- `check` fails if any of the three monolithic files exists in the working tree, passes once removed, and passes on the real repository registry.
- `git merge-tree` merges two branches adding distinct entry files cleanly, and conflicts when two branches add the same ID.
- Errors are raised for overlapping IDs across monolithic and directory sources, replays missing `spec`, and mismatched Quint filenames.

`mbt_test_selection_test.py`, `bug_pr_mbt_test.py`, and `report_qnt_gaps_test.py` materialize monolithic test fixtures into one-file-per-entry layouts via `scripts/mbt_registry_fixture.py`.

Selection behavior on the generated manifest was verified locally against `select_entries` in the shared action's `run_verify.py` (`e6ce088`): an empty `base-ref` selects all 25 specs, a `base-ref` with no `.qnt` changes selects none, and changing only `switch.qnt` selects only `switch.qnt`.
