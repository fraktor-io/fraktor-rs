# docs/baseline: Apache Pekko Baseline for Porting

English | [日本語](README.ja.md)

## Current baseline

| Field | Value |
|:---|:---|
| Authoritative tag | Apache Pekko **v2.0.0** |
| Target commit | `9fbd2283b1cf701c90a1223bf621942c191db61f` |
| Tag object | `879512455865e4a81433c8c96fd11c2b95c5bd7d` (annotated tag) |
| Decision date | 2026-11-25 |
| Decision | Owner decision: all new porting uses Apache Pekko v2.0.0 as the source of truth |
| Machine-readable source | `tools/pekko-source/pekko-baseline.env` |

The tag and commit were verified on 2026-11-25 via `git ls-remote --tags https://github.com/apache/pekko`. Among official tags, v2.0.0 is the latest stable release (`v2.1.0-M0` is newer but excluded as a milestone).

`tools/pekko-source/prepare_pekko_source.sh` prepares the upstream source in `pekko/` at the repository root. It clones at the baseline tag and fails if `HEAD` does not match the baseline commit. If `pekko/` contains an older baseline checkout or local modifications (tracked changes, non-ignored untracked files, or `assume-unchanged` / `skip-worktree` flags), the script fails without deleting anything so runs never resume against stale or edited sources and user edits are never discarded automatically. If the Git check itself fails (for example, a corrupted index), it also fails without deleting anything.

Every step that reads upstream sources (`triage`, `port-test`, `verify_red`, `record-already-green`, `ledger-update`) checks the same location (`PEKKO_ORIGINAL_ROOT`, or `pekko/` by default) through `pekko_baseline.source_tag`. `verify_red` records provenance (tag, commit, source location) in its verdict; `record-already-green` rejects verdicts with missing, invalid, or mismatched provenance and requires re-running `verify_red`. When `record-already-green` rejects a verdict, the workflow halts before `ledger-update`.

## Historical baselines

| Tag | Commit | Period | Record |
|:---|:---|:---|:---|
| `v1.7.1` | `9a54d1294c3ac7821bbed3c940769c3d5027d1ff` | 2026-11-11 to 2026-11-25 | `pekko-v1.7.1/` (frozen snapshot) |

- `pekko-v1.7.1/` is frozen and must not be edited. It is the seed of `ledger/nodes.yaml` and the source of the TestKit capability vocabulary ([supplement-recount.md](pekko-v1.7.1/supplement-recount.md) section 2).
- Nodes marked `green` or `do_not_port` during the v1.7.1 period are identified by `verified_against: v1.7.1` in the ledger. Source citations at the top of ported Rust tests (`Pekko v1.7.1: ...`), goal documents under `docs/goals/`, and historical PR verification logs remain as v1.7.1 records. Do not rewrite them to `v2.0.0` until re-verified against v2.0.0.
- Re-verifying individual nodes against v2.0.0 and updating `verified_against` happens separately from the baseline switch.

## Active paths versus historical records

Active paths are `legacy-workflow/`, `.github/workflows/`, `tools/pekko-source/`, `ledger/tools/`, `ledger/README.md`, `ledger/capabilities.yaml`, and `.gitignore`. Verify that no historical baseline tags or commits remain in active paths (also enforced in CI):

```sh
python3 ledger/tools/pekko_baseline.py check-refs
```

References to the frozen snapshot directory (`docs/baseline/pekko-v1.7.1/`) are allowed as historical citations. Tools that read the frozen v1.7.1 baseline (`ledger/tools/convert_baseline.py`, `ledger/tools/recount_supplement.py`) and the baseline environment file itself are exempt. Historical records in `docs/goals/`, `docs/decisions/`, and `crates/` are not checked. Only Git-visible files (tracked and non-ignored untracked files) are scanned; ignored run logs such as `.fraktor-state/runs/` are skipped.

## Inspecting verification status

```sh
# Check whether the current upstream checkout matches the baseline tag (prints tag; exits 1 on mismatch)
python3 ledger/tools/pekko_baseline.py source-tag

# Check consistency between relocation/deletion table and ledger, with 0 stale ID references
uv run --with pyyaml python3 ledger/tools/relocate_nodes.py check

# Audit verified_against tags, list nodes unverified against the current tag,
# and count nodes whose files are missing from the current upstream tree
uv run --with pyyaml python3 ledger/tools/pekko_baseline.py check-ledger \
  --ledger ledger/nodes.yaml --pekko pekko --list-unverified
```

Two records track how unverified nodes were resolved:

- [v2.0.0-reverification.md](v2.0.0-reverification.md): one-line-per-node re-verification of 175 decided nodes against v2.0.0, aligning `verified_against` to `v2.0.0` in the ledger.
- [v2.0.0-missing-unported.md](v2.0.0-missing-unported.md): 23 nodes whose files do not exist in v2.0.0 (9 relocated, 14 deleted upstream). Per the 2026-11-25 decision, the 14 deleted nodes are `do_not_port`, 8 relocated nodes had their `id` updated to v2.0.0 paths, and 1 case-only relocation is recorded when porting its successor. Old-to-new ID mappings, deletion commits, and check dates live in `v2.0.0-port-targets.tsv`.

New upstream v2.0.0 tests absent from the ledger are recorded in [v2.0.0-new-docs-tests.md](v2.0.0-new-docs-tests.md) (10 files under `docs/src/test`, all `do_not_port` as part of the `docs` module).

- Nodes marked `verified_against: v2.0.0` in the ledger that do not appear in the three reports above (undocumented IDs) are printed to stdout by `uv run --with pyyaml python3 ledger/tools/report_ledger_1to1.py list-undocumented`. No checked-in list file is kept (#1416), because the list is derived directly from the ledger and a shared file caused merge conflicts on every verification PR. The previous `v2.0.0-undocumented-nodes.tsv` was removed in #1747. Use `list-undocumented` to inspect current entries; the count also appears on line 1 of `check`. CI runs `report_ledger_1to1.py check` to enforce 1:1 correspondence between report rows and the ledger.

## Machine-coupled files excluded from pure-Markdown localization

Four files in `docs/baseline/` are directly coupled to `ledger/tools/` generation or parsing and remain in Japanese under the pure-Markdown localization pass (#201). Localizing them requires a dedicated follow-up PR that updates `ledger/tools/` under CI review:

- [v2.0.0-spec-port-gaps.md](v2.0.0-spec-port-gaps.md): auto-generated weekly by `ledger/tools/spec_port_gaps.py` and strictly guarded by `ledger/tools/spec_port_gaps_guard.py`.
- [v2.0.0-reverification.md](v2.0.0-reverification.md), [v2.0.0-missing-unported.md](v2.0.0-missing-unported.md), and [v2.0.0-new-docs-tests.md](v2.0.0-new-docs-tests.md): parsed directly by `ledger/tools/report_ledger_1to1.py`, which matches hardcoded Japanese H1 regexes and Japanese table column headers.

## Changing the baseline

1. Update the current tag, commit, tag object, and decision date in `tools/pekko-source/pekko-baseline.env`, and append the previous tag to `PEKKO_HISTORICAL_BASELINES` as comma-separated `<tag>:<commit>` entries (do not use spaces, or the shell executes the second token as a command).
2. Record the decision in the table in this README.
3. Confirm that `pekko_baseline.py check-refs` and `check-ledger` pass.
4. Freeze the old baseline's reports, undocumented-node records, and `ledger/tools/report_ledger_1to1.py` (with its regression tests) as historical artifacts and add them to `HISTORY_TOOLS` in `pekko_baseline.py`.

## Known limitations

For the 9 rows with null tags, changing both the declared count in the heading and the table rows together prevents detecting reverse changes.

- Overlapping rule descriptions: `RULES[1]` states that all IDs exist in the ledger and match `verified_against`, but only check 4 reports missing IDs while check 1 inspects tags only.
- Unused category: `Classifier` never returns `other` from `CATEGORIES`; it is exercised only in tests.
- The two reports without a `verified_against` column (`v2.0.0-missing-unported.md` and `v2.0.0-new-docs-tests.md`) check only ID existence in the ledger and cannot detect a reverse change that drops a target node from the report.
- YAML syntax errors or missing ledger files fail with raw tracebacks (exiting 1 to stop CI, but without formatted diagnostics).
- Tables where no line starts with `|` are silently skipped. Editing both the declared count and undocumented list to match skipped tables passes checks 3 and 5; editing only one is caught by check 3 or check 5.
- Counts in section headings (such as table row totals) are not validated; only the declared count in the document H1 is checked.
