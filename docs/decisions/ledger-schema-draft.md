# Ledger Schema Draft (Test-Class Granularity)

English | [日本語](ledger-schema-draft.ja.md)

Status: **draft (revised 2026-11-11; temporarily retained pending follow-up ledger tooling migration in #1111)**. Node granularity, IDs, node kinds, and per-case exclusions follow the approved graph model summarized in [docs/guides/porting-rules.md](../guides/porting-rules.md) (approved 2026-11-11, items 1-4; historical proposal in Git history). Field names and ordering remain draft.

## Design Principles

- The ledger is the source of truth for progress. Aggregations such as module pass rates are **computed** from the ledger and never duplicated inside it (rollup definitions live in Section 5 of the graph-model proposal).
- Separate fields mechanically convertible from the baseline (`docs/baseline/pekko-v1.7.1/ledger.yaml`) from non-convertible fields, marking the latter explicitly as unextracted (`null`).
- State transitions are recorded as outputs of runs, not edited by hand.
- Never store the same fact twice; only `id` holds the file path.

## Node (Test-Class File) Schema Draft

```yaml
- id: "actor-tests/src/test/scala/org/apache/pekko/actor/ActorConfigurationVerificationSpec.scala"
                                   # Unique key: Pekko repo-relative file path
  name: "actor-tests:ActorConfigurationVerificationSpec"
                                   # Display name <module>:<class> (not unique)
  kind: test                       # test | fixture; converter emits test for all nodes
  pekko:
    module: actor-tests            # Baseline directory (aggregation key)
    class: ActorConfigurationVerificationSpec
    test_cases_approx: 10          # Approximate; excludes taggedAs cases
  status: unported                 # unported | red | green | do_not_port | not_built
  triage:
    kind: pending                  # pending | as_is | adapt | do_not_port | not_built
    reason: null                   # Required for do_not_port and not_built (human-only); runs may record already_green reasons
  needs:
    testkit: null                  # Unextracted; array of capability IDs once known
    premise_flags: null            # Unextracted
  depends_on_impl:
    modules: []                    # Baseline referenced_modules (import approximation)
    coverage: approx               # Preserves approximation caveat
  cases:                           # Per-case accounting; empty until ported
    total: null                    # Actual upstream case count counted from Pekko source during porting
    ported: null                   # Ported case count in Rust
    passing: null                  # Passing case count from the latest run
    excluded: []                   # Human-approved exclusions: {name, reason, approved_by, approved_at}
    not_built: []                  # Not-built cases: {name, reason, alternative, approved_by, approved_at}; omitted == []
  rust:
    crate: null                    # Target crate once assigned
    test_file: null                # Path to ported Rust test file
    cases_outside_test_file: []    # Cases in crate-internal unit tests (*_test.rs): {case, file, test}; omitted == []
    tests_not_counted: []          # Main-file tests excluded from ported count: {test, kind, reason}; omitted == []
  goal: null                       # Goal identifier assigned on dispatch
  verified_against: null           # Pekko baseline tag verified against (required for decided statuses)
```

## Mapping to Approved Decisions

| Approved Item | Treatment in This Draft |
|---|---|
| 1. 1 node = 1 test-class file | 1 file per node (1,262 nodes total) |
| 2. Unique key is file path; `<module>:<class>` is display name | `id` and `name` |
| 3. Kinds `test` and `fixture` | `kind` |
| 4. Per-case exclusions are human-only node attributes | `cases.excluded` plus `cases.total`, `cases.ported`, `cases.passing` |
| 8. Do not use import approximation for ordering | `depends_on_impl.modules` is a hint only, not a gate |
| 20. `docs` is `do_not_port` (decided 2026-11-13) | 173 `docs` nodes set to `do_not_port`; excluded from pass-rate denominator, shown in exclusion rate |
| `not_built` classification (owner approved 2026-11-25) | `status: not_built` and `cases.not_built`; excluded from pass-rate denominator, reported separately |

## Field Rules

### `id` and `name`

- `id` is the Pekko repo-relative file path (unique across all 1,262 baseline nodes) and must start with `pekko.module`.
- `name` is `<module>:<class>` for display only (31 names collide across 64 nodes, e.g., `remote:RemoteDeathWatchSpec`). Never key on `name`.
- Legacy `pekko.file` was removed as redundant with `id`. The converter validates uniqueness and prefix matching and fails closed on violation.

### `kind`

- `test` holds test cases; `fixture` holds case-less base classes or helpers (e.g., `PekkoSpec`).
- The converter emits `test` for every node because `test_cases_approx == 0` is not a reliable classifier (14 of 184 zero-count nodes contain `taggedAs` tests).
- Changing `kind` to `fixture` requires human approval because it shrinks the pass-rate denominator. Fixtures use `unported`, `green`, or `do_not_port` (`red` and `cases` are unused).

### `cases`

- `total` is counted directly from Pekko source during porting (including `taggedAs` cases), distinct from `pekko.test_cases_approx`.
- `ported` and `passing` come from Rust test execution results.
- `excluded` entries require `name`, `reason`, non-blank `approved_by`, and calendar-date `approved_at` (`YYYY-MM-DD`, no timestamp). Only humans may author and record approvals in `excluded`; runs may only propose candidates with reasons and must never infer, fabricate, or record `approved_by` / `approved_at` on a human's behalf. Missing or incomplete approval records fail closed (`verify_red.py`'s `count_excluded` rejects unapproved entries and blocks `already_green`).
- `count_excluded` inspects only the target node's `cases.excluded` and lazily imports PyYAML so `record_already_green.py` runs without PyYAML when no exclusions exist.
- `not_built` entries require `name`, `reason`, `alternative` (Rust code example achieving the same behavior), `approved_by`, and `approved_at`, governed by the same human-only authorship and approval rules as `excluded`.
- `green` requires `passing == ported` and `ported + approved excluded + approved not_built == total`.

### Not-Built Classification (`not_built`)

Definition: upstream tests verify a language helper specific to Java/Scala whose observable behavior is satisfied natively by Rust language features, `std`, or existing public APIs, so no dedicated public wrapper is built.

- Requires both: (1) upstream tests verify a Java/Scala language helper (e.g., builders working around Java lambdas or type erasure), and (2) Rust language features (`match`, guards, `if let`), standard library (`Option`, etc.), or existing public APIs fulfill the observable behavior, demonstrated by a per-case `alternative` code example.
- Evaluate porting onto existing types first; always port anything with distinct observable behavior.
- Classify per case with explicit `reason` and `alternative`—never bulk-classify candidate lists. Runtime contracts, JVM-substitute designs, Java-reachability checks, and Java doc samples do not automatically qualify.
- Distinct from `excluded` (cannot be verified equivalently) and `do_not_port` (module/node out of scope); track all three counts separately.
- All-`not_built` nodes set `status: not_built`, `triage.kind: not_built`, `triage.reason` citing rationale and goal doc, `cases.total` = upstream count, `ported: 0`, `passing: 0`, `len(cases.not_built) == total`, and `rust` fields `null`.
- Mixed nodes port remaining cases and satisfy `ported + approved excluded + approved not_built == total`.
- `rollup.py` validates every `not_built` node (mapping types, integer counts, empty `cases.excluded`, unique trimmed names, non-blank fields, human approvals via `excluded_approvals.is_approved_by_human`) and excludes incomplete nodes from goal completion while continuing diagnostics for other goals.

### Mixed-Row Completion Check via `verify_green`

Applies to rows with `excluded`, `not_built`, or `carried` entries:

- `total` is the upstream case count at the verified baseline tag.
- `ported = main-file #[test] count - len(tests_not_counted) + len(cases_outside_test_file) + len(carried in other files)` (same-file carried cases are counted once).
- `passing` is the passing count matched by full test name (excluding counted `#[ignore]` tests). `already_green` evidence also cross-checks node ID, baseline tag/commit, upstream count, and passing count.
- Completion requires `passing == ported`, `total == ported + approved excluded + approved not_built`, and `ported >= carried`, rejecting duplicate names within or across the three categories and returning `ledger_rejected=true` on metadata/approval inconsistencies. After passing these completion criteria and existing checks, the row undergoes equivalence review before being recorded in the ledger. Normalization of alternate upstream case names is tracked in [#463](https://github.com/fraktor-io/fraktor-rs/issues/463).

## Convertible vs. Non-Convertible Baseline Fields

- **Mechanically converted** (`ledger/tools/convert_baseline.py`): `id`, `name`, `pekko.*`, and `depends_on_impl.modules` (223/1,262 classes resolved to modules out of 292 with extracted type refs).
- **Explicitly unextracted**: per-class `needs.testkit` / `needs.premise_flags` (`null`), `triage` (`pending`), `kind` (`test`), `cases` (`null` / `[]`), and the 314 `taggedAs` cases absent from frozen `test_cases_approx` (recount recorded in `docs/baseline/pekko-v1.7.1/supplement-recount.md`).

## State Transition Rules

| Transition | Condition | Actor |
|---|---|---|
| `unported -> red` | Rust test file registered in `rust.test_file` and at least 1 test fails | Run |
| `red -> green` | Satisfies `green` criteria above | Run |
| `green -> red` | Fails on full re-run, or upstream test understanding changes | Automated or run |
| `-> do_not_port` (and revert) | `triage.reason` recorded | Human only |
| `-> not_built` (and revert) | `triage.reason` and per-case `cases.not_built` (reason, alternative, approval) recorded | Human only |

- Example `do_not_port` reasons: module out of scope, or deleted upstream (`deleted in upstream v2.0.0 (commit <SHA>, verified <YYYY-MM-DD>)`); deleted nodes are not marked `retired` because they have no successor.
- History is tracked via Git diffs, not an in-ledger history array.
- Runs may write an `already_green: ...` reason into an empty/`null` `triage.reason` (never overwriting a human-written reason) when ported tests pass immediately with `passing == ported` and `ported + approved excluded == total`.

## Generated Artifacts

- `ledger/nodes.yaml` (all 1,262 nodes) was seeded with `python3 ledger/tools/convert_baseline.py --baseline docs/baseline/pekko-v1.7.1/ledger.yaml > ledger/nodes.yaml`.
- Re-seeding without `--existing` overwrites progress; use `--existing ledger/nodes.yaml` to preserve operational fields (`kind`, `status`, `triage`, `needs`, `cases`, `rust`, `goal`, `verified_against`) by `id` (fails closed if a stateful node disappears from the new baseline).
- `ledger/sample-actor-tests.yaml` holds a 5-node sample (`--module actor-tests --limit 5`).

## `verified_against` (Added 2026-11-25)

Tracks which official Pekko baseline tag each decided node was verified against after switching from `v1.7.1` to `v2.0.0` (`docs/baseline/README.md`):

- Allowed values: `PEKKO_BASELINE_TAG` or `PEKKO_HISTORICAL_BASELINES` from `tools/pekko-source/pekko-baseline.env`, or `null`.
- Required on decided statuses (`green`, `do_not_port`, `not_built`); omitted or `null` on `unported` / `red`.
- `pekko_baseline.py check-ledger --list-unverified` lists decided nodes not yet verified against the current tag.
- `verify_red.py`, `record_already_green.py`, and `ledger-update` inspect `pekko_baseline.source_root()` (`PEKKO_ORIGINAL_ROOT` or `pekko/`) and reject dirty, modified, or wrong-commit checkouts (including missing or mismatched `source_tag`/`source_commit`/`source_root`).
- Checked in CI via `uv run --with pyyaml python3 ledger/tools/pekko_baseline.py check-ledger --ledger ledger/nodes.yaml`.

## Unit-Test Cases (`rust.cases_outside_test_file`, Added 2026-11-26)

When an upstream case calls package-internal APIs (`private[pekko]`) mapped to `pub(crate)` in Rust, integration tests under `tests/` cannot call them directly. Place such cases in crate-internal `src/**/*_test.rs` unit tests and record them here (first precedent: `FrequencySketchSpec`, PR #223).

### Recording Outside Cases

| Field | Value |
|---|---|
| `case` | `<heading>: <case name>` from baseline Scala source (e.g., `A must: overflow`). |
| `file` | Repo-relative path to `*_test.rs` under `src/`, uniquely reachable from the crate root via `mod` declarations. |
| `test` | Module-relative `#[test]` function name matching the immediately preceding annotation comment. |

Annotate tests with `// A must: overflow` or two adjacent lines (`// under "A must"` and `// "overflow"`). Never duplicate a `(heading, case)` pair or reuse one function for two cases.

### Authoring Rules (#463)

- Main-file tests on nodes using `cases_outside_test_file` must annotate each test uniquely (`// A must: <case>` or section heading `// --- "A must" ---` + `// "<case>"`).
- List every excluded main-file function individually in `rust.tests_not_counted` (only when `test_file` is set; never use dummy padding reasons).
- Never auto-add uncounted functions to `cases.excluded` or `cases.not_built` without per-case human approval.

### `rust.tests_not_counted` and Accounting Formula

| Field | Value |
|---|---|
| `test` | Exact module-relative function name in the main test file (listed once). |
| `kind` | `auxiliary` (non-upstream helper), `deferred` (intentionally uncounted per decision), or `split` (2nd+ test for the same upstream case). |
| `reason` | Issue number or decision record justifying why this function is uncounted (citing the representative test for `split`, open `docs/pekko-differences/` row for `deferred`, or partial-carryover section). |

```text
ported = main-file #[test] count - len(rust.tests_not_counted)
       + len(rust.cases_outside_test_file) + len(cases.carried in other files)
```

For `green`, `passing == ported` and `total == ported + approved excluded + approved not_built`.

### Validation and Rejection Behavior

- **`check-ledger`**: statically validates all active rows (exit 0 on pass, exit 1 on violation). For rows with outside cases (`cases_outside_test_file`), it verifies headings and case names against upstream source at the baseline commit and compares the total case count with `total` (failing if upstream source is missing or unparseable). CI prepares `pekko/` once via `tools/pekko-source/prepare_pekko_source.sh`.
- **`verify_red`**: checks metadata before running `cargo`, returning `ledger_rejected`, `source_rejected`, or `manual_verification_required` (when any of `cases_outside_test_file`, `tests_not_counted`, or `carried` is non-empty) and aborting without modifying the ledger.
- **`verify_green`**: verifies target rows (or all active rows for a crate), confirms each outside case appears once in `cargo test -p <crate> --lib -- --list`, executes each with `--lib <fqn> -- --exact`, and aborts on `ledger_rejected=true`.
- **`record_already_green`**: re-reads the row and exception lists immediately before writing and aborts on `ledger_rejected=true`. Remaining enforcement gaps are tracked in [#463](https://github.com/fraktor-io/fraktor-rs/issues/463).

## Retirement and Carryover (`retired`, `cases.carried`, Added 2026-11-25)

Handles upstream test files removed in a baseline upgrade whose cases moved into another file (first precedent: `ActorSystemScala213PlusSpec` moved into `ActorSystemSpec` in v2.0.0):

- Move the retired node from `nodes` to the top-level `retired` list, keeping its verified fields intact and adding a nested `retired` mapping on that moved entry containing `at` (valid calendar date), `reason`, and `successor` (active node ID). Retired nodes are excluded from rollup counts and ordinary active-node baseline checks in `pekko_baseline.py check-ledger`, while `check-ledger` still validates retired lineage records (failing non-zero on invalid `retired` / `cases.carried` entries such as a non-mapping `retired` field or an invalid `retired.at` date). Keep `goal` so closed goal tables stay valid.
- Record carried cases on the successor under `cases.carried` (`name`, `from`, `source`, `rust_test`, `verified_against`, `evidence`). Do not set top-level `verified_against` on partially ported successors (`unported` or `red`).
- Partial successors set `ported = passing = carried count` (`total > ported`) and stay non-`green` so cases are never double-counted.
- `rollup.py`'s `lineage_problems` validates retired/carried consistency, prevents double-counting across successors or with `cases.excluded`, rejects carried entries on `do_not_port`/`not_built`, and ensures goals whose nodes all retired do not pass completion (PR #169, PR #170).
- When porting the remaining cases of a successor suite, keep the successor in partial state (`unported` or `red`, `ported = passing = carried count`) while in progress, keep the carried Rust test file intact, and port remaining cases into `rust.test_file`. Once all remaining cases are ported, run both the successor test file and the carried test file together in one `cargo test` invocation and update the ledger directly from that combined run's evidence and counts (`ported` and `passing` = combined sum, `total` = upstream count) in a single transition to `green`—do not record this transition via TAKT's `already_green` (`record_already_green`), because `verify_red` / `verify_green` only execute `rust.test_file` and `record_already_green` rejects rows with carried cases. Before issuing a successor goal, include this procedure explicitly in the porting instructions.
- `ledger_lines.py`, `check_needs.py`, `goal_complete_gate.py`, `convert_baseline.py --existing`, and `extract_needs.py` all respect the `retired:` section boundary without mutating retired entries.
