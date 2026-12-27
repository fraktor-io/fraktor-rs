# MBT definition criteria (Option B), extended `mbt-replays` schema, and strict structural gate design

English | [日本語](./mbt-definition-and-gate.ja.md)

> **Issue numbers.** References written `legacy-N` are issue or pull request numbers from the tracker used before this repository was re-created on 2026-12-14. They do not resolve here and are kept only as labels.

- Related issues: parent legacy-2173, stage 1 legacy-2174, stage 2 legacy-2175, stage 3 legacy-2176, merge targets legacy-2163, legacy-2164
- Role: authoritative specification for Model-Based Testing (MBT) criteria, the extended `mbt-replays` schema, and the strict structural gate `scripts/check_mbt_gate.py`.

## 1. Option B: layer separation between Lean 4 and MBT

Responsibilities for formal verification and MBT are separated by architectural layer.

| `layer` value | Target crates | Lean 4 theorem proving | Quint `.qnt` + MBT | Notes |
|---|---|---|---|---|
| `domain` | `fraktor-actor-kernel-domain` (and future `*-domain`) | **Required** | Optional (allowed only for stateful transition models) | Value objects without state transitions are not required to have MBT |
| `runtime` | `fraktor-actor-kernel`, `fraktor-actor`, `fraktor-actor-typed`, `fraktor-actor-port`, `fraktor-testkit`, `fraktor-testkit-typed`, `tools/no-std-reentry-verify` | Required after extracting pure decision logic | **Required** | Primary scope for runtime behavior, concurrency, reentrancy, and lifecycles |
| `io-adaptor` | `fraktor-actor-adaptor-std`, `fraktor-actor-adaptor-tokio` | Pure calculations only | **Required** (all files with state or concurrency primitives) | Determined mechanically from source structure with no free-form exclusion list (Section 4) |

Backward-compatibility shims, silent grandfathering layers, permanent exclusion lists, `docs/migration.md`, and `syn-check: allow` are all forbidden. Any unavoidable temporary freeze mechanism while burning down legacy debt must emit continuous per-item `warning[...]` diagnostics and GitHub Actions `::warning::` annotations on every run, and must be deleted once it reaches 0.

## 2. Five principles for real MBT

A test qualifies as MBT in this repository only if it satisfies all five principles.

1. **Direct driving of production code.**
   - The test file directly imports and drives production types and public APIs from `target_crate` (or `crate::` in the same crate). Models backed only by test-local fakes do not qualify as MBT (violation: `NO_PRODUCTION_CRATE_IMPORT`).
2. **Per-step state verification.**
   - At every step of a trace (`quint_connect::Driver` implementation or a `for`/`while` step loop), the test compares observed implementation state against model state. One-shot tests that check only the final state are forbidden (violation: `MISSING_STEP_VERIFICATION`).
3. **Exhaustive action coverage with no swallowed wildcards.**
   - Action dispatch for `.qnt` steps must never swallow unknown actions with `_ => {}`, `_ => Ok(())`, or `_ => continue`. Unhandled actions must fail via `panic!`, `unreachable!`, or `Err(...)` (violation: `SWALLOWED_ACTION_WILDCARD`).
4. **Mandatory negative controls.**
   - Every positive replay (`role: "positive"`) must link at least one negative-control replay (`role: "negative"`) in `negative_controls` that rejects a broken implementation or mutant model, registered against the same `spec` and selected by CI (violations: `MISSING_NEGATIVE_CONTROL`, `INVALID_NEGATIVE_CONTROL_REF`).
5. **1:1 linkage and zero dead entries.**
   - Every executable `.qnt` lives under `crates/*/specs/*.qnt` or `tools/*/specs/*.qnt` (stray files under `docs/` are forbidden: `STRAY_QNT_LOCATION`) and is registered in both `mbt-replays/*.json` and `quint-verify/*.json` (`UNREGISTERED_QNT`). A proof part (Section 4.3) needs only its `quint-verify` entry.
   - Every real MBT or replay test file (`*_mbt_test.rs`, `*_replay_test.rs`, and similar) is registered in `mbt-replays/*.json` (`UNREGISTERED_MBT_FILE`).
   - Dead registrations (missing `.qnt`, `source`, `fixture`, `generator`, test function name, or `run` in `ledger/mbt-targets/*.json`) and duplicate registrations of the same test function are forbidden (`DEAD_REGISTRATION`, `DUPLICATE_REPLAY_TEST`).

## 3. Extended `mbt-replays/*.json` schema

No compatibility shim accepts the legacy schema. Every `mbt-replays/<id>.json` file follows this schema:

```json
{
  "spec": "crates/actor/kernel/specs/interface/bounded_stash_contract.qnt",
  "source": "crates/actor/bundle/tests/bounded_stash_mbt_test.rs",
  "layer": "runtime",
  "target_crate": "fraktor-actor-kernel",
  "role": "positive",
  "mode": "fixture",
  "negative_controls": ["bounded-stash-mutants"],
  "package": "fraktor-actor",
  "target": "bounded_stash_mbt_test",
  "test": "bounded_stash_replays_selected_runs",
  "job": "check",
  "step": "cargo test",
  "fixture": "crates/actor/bundle/tests/bounded_stash_traces.json",
  "generator": "scripts/quint_run_fixtures.py"
}
```

| Field | Type | Requirement | Validation rule |
|---|---|---|---|
| `spec` | `string` | Required | Existing `crates/*/specs/*.qnt` or `tools/*/specs/*.qnt` (`docs/` forbidden) |
| `source` | `string` | Required | Existing `.rs` file |
| `layer` | `string` | Required | Only `"runtime"`, `"io-adaptor"`, or `"domain"` allowed (violation: `INVALID_LAYER`) |
| `target_crate` | `string` | Required | Matches a workspace crate name or `tools/*` package name and aligns with `layer` (violation: `LAYER_CRATE_MISMATCH`) |
| `role` | `string` | Required | `"positive"` or `"negative"` |
| `mode` | `string` | Required | `"quint-connect"` (standard for all new registrations, #2158) or `"fixture"` (frozen legacy entries in `mbt-replays/frozen-fixtures.lock`, or approved exceptions only) |
| `fixture_exception_kind` | `string` | Required for non-frozen `mode == "fixture"` | One of `"simulation"`, `"cli-replay"`, or `"negative-control"`; forbidden on `mode == "quint-connect"` (#2158) |
| `fixture_exception_reason` | `string` | Required with `fixture_exception_kind` | Non-empty single-line reason why `quint-connect` cannot represent the replay; must match `docs/verification/mbt-fixture-exceptions.md` 1:1 (#2158) |
| `negative_controls` | `string[]` | Required (non-empty) when `role == "positive"` | Each ID exists under `mbt-replays/<id>.json`, has `role == "negative"`, and shares the same `spec` (violations: `MISSING_NEGATIVE_CONTROL`, `INVALID_NEGATIVE_CONTROL_REF`) |
| `package` / `manifest` | `string` | Exactly one required | Matches existing `scripts/mbt_test_selection.py` |
| `target`, `test`, `job`, `step` | `string` | Required | `(package\|manifest, target, test)` is unique across all `mbt-replays/*.json` (violation: `DUPLICATE_REPLAY_TEST`). Function `test` exists in `source` (violation: `DEAD_REGISTRATION`) |
| `fixture` / `fixtures` | `string` / `string[]` | Required when `mode == "fixture"` | All referenced paths exist (`fixture` for a single file, non-empty `fixtures` array for multiple) |
| `generator` | `string` | Required when `mode == "fixture"` | Existing generator script path |
| `target_files` | `string[]` | Optional | Explicit list of production source files covered by this replay (primarily used in `io-adaptor` to declare coverage; all paths must exist) |
| `excluded_runs` | `object` | Optional | Every value is a non-empty reason string |
| `fidelity` | `object` | Optional | `operations` and `comparators` are non-empty arrays whose names identify a called operation and a function in the replay source. The registered positive replay and every linked negative control must reach all declared operations and comparators. Each comparator must compare observed values and diverge on a difference, and each negative control must assert a concrete divergence through the same calls (`REPLAY_OPERATION_NOT_REACHED`, `REPLAY_COMPARATOR_NOT_REACHED`, `REPLAY_COMPARISON_MISSING`, `NEGATIVE_CONTROL_MISSING_DIVERGENCE`). |

### `layer` and `target_crate` consistency rules

- `layer == "domain"`: `target_crate` must match `fraktor-actor-*-domain` (for example, `fraktor-actor-kernel-domain`).
- `layer == "io-adaptor"`: `target_crate` must match `fraktor-actor-adaptor-*` (for example, `fraktor-actor-adaptor-std`, `fraktor-actor-adaptor-tokio`).
- `layer == "runtime"`: `target_crate` must be an existing crate or `tools/*` package outside `domain` and `io-adaptor`.

## 4. Strict exclusion rules (mechanical structural checks)

### 4.1 Structural check for `io-adaptor` (no free-form exclusion list)

Non-test production `.rs` files under `crates/actor/adaptor-std/src/` and `crates/actor/adaptor-tokio/src/` have no free-form exclusion list. The gate strips comments and `#[cfg(test)]` blocks, scans the code body, and mechanically marks any file containing any of the following state or concurrency primitives as **MBT-required**:

- Synchronization, waiting, and notification: `Mutex`, `Condvar`, `Notify`, `Waker`, `thread::park`, `park_timeout`
- Atomic operations: `Atomic*` (`AtomicBool`, `AtomicU8`, `AtomicU64`, `AtomicUsize`, and other atomic types)
- Threads, concurrent tasks, and channels: `thread::spawn`, `spawn_blocking`, `mpsc`
- Mutable queues, heaps, and thread-local state: `BinaryHeap`, `VecDeque`, `thread_local!`
- Resource-release lifecycle: `impl Drop` (including `core::ops::Drop`, `std::ops::Drop`, and generic implementations)

If a file containing any of these primitives is not covered by a registered `layer: "io-adaptor"` (`role: "positive"`) MBT replay, the gate fails with `IO_ADAPTOR_UNCOVERED_STATEFUL_FILE`.

Coverage is satisfied mechanically when at least one registered positive `layer: "io-adaptor"` replay for the same `target_crate` meets any of these conditions:

1. Lists the production file path explicitly in `target_files`.
2. Has a replay test `source` filename stem matching `<production_stem>_mbt_test` or `<production_stem>_replay_test`.
3. References a `pub` or `pub(crate)` type or function defined in that production file from the replay test `source`.

Under `--io-adaptor`, when multiple files in the same crate share a stem or public identifier, name matching alone does not establish coverage; use `target_files` to disambiguate.

Files containing none of the listed primitives (module wiring and re-exports, error types, stateless thin factories, pure functions, or OS FFI wrappers) are automatically exempt from MBT.

### 4.2 Mechanical classification of library `.qnt`

- **Library `.qnt`.**
  - Instead of a filename exclusion list, a `.qnt` file is classified as a library only when **both** conditions hold:
    1. Another `.qnt` file references it via `import ... from "..."`.
    2. The file itself defines neither `run` nor `action` (pure types, functions, and constants).
  - Conversely, a `.qnt` file that is imported elsewhere but also defines `action` or `run` (for example, `mailbox_selection.qnt`) is treated as an executable spec and requires registration.
- **No tool-input exemption.**
  - A spec that dedicated scripts under `scripts/` also read still needs its `mbt-replays` and `quint-verify` registrations. `crates/actor/kernel/specs/impl/condition_one_clones_impl.qnt`, which `scripts/condition_one_clones_sections.py` and `scripts/condition_one_coverage.py` read, has a call-level replay (#1158). Its per-step clone counts are tracked in #1291.

### 4.3 Proof parts of a 1-step induction (`proof_part_of`)

A 1-step induction that is too large for one `quint verify` run can be split into parts. Each part is a `.qnt` file that starts from some of the arrangements that keep the parent's rules and takes one step of some of the parent's actions. It adds no behavior, so there is nothing of its own to replay. Its `quint-verify/<stem>.json` entry names the replayed model:

```json
{
  "spec": "crates/actor/adaptor-std/specs/impl/example_push_impl.qnt",
  "main": "example_push_impl",
  "invariant": "invariant",
  "max_steps": 1,
  "timeout_sec": 120,
  "full_max_steps": 1,
  "full_timeout_sec": 120,
  "proof_part_of": "crates/actor/adaptor-std/specs/impl/example_impl.qnt"
}
```

`scripts/check_mbt_gate_proof_parts.py` lets such a spec go without an `mbt-replays/*.json` registration only when all of these hold:

1. `proof_part_of` is the path of another existing `.qnt` file, `max_steps` is `1`, and `full_max_steps`, if present, is `1`.
2. The part imports the parent directly.
3. The parent is in `quint-verify/`, is no proof part itself, and has a valid positive `quint-connect` replay with negative controls. A `fixture` replay does not count.
4. The part declares no `var` and no `run`, and imports no state variables that the parent does not import. The state is the parent's.

If any rule fails, the gate reports its code (21 to 29 in Section 5), and `UNREGISTERED_QNT` as well, because the part is no longer exempt. Both modes apply the same rules. `--io-adaptor` reports the parts under the two adaptor crates only. The gate does not check that the parts together cover every action and every arrangement of the parent. Review does.

The script reads the registry and the files and prints the diagnostics. The rules are `check_domain::proof_part`, which the script calls through `xtask mbt-proof-part` when a registration has `proof_part_of`. `tools/lean/tooling/ProofPart.lean` proves that a part is exempt exactly when the four conditions hold, and that each finding is given exactly when its rule is broken.

`mbt_registry.py quint-manifest` passes `proof_part_of` through, as it does `veil`. The verify action reads only the keys it knows.

## 5. Strict gate `scripts/check_mbt_gate.py` and violation codes

The gate is implemented in `scripts/check_mbt_gate.py` and detects the violation codes below (Section 7 lists the trace-loading rules). On any violation, it prints `[<CODE>] <path>: <detail>` to stderr and exits with code `1`.

| # | Violation code | Condition detected |
|---|---|---|
| 1 | `INVALID_LAYER` | Missing `layer` or value other than `runtime`, `io-adaptor`, or `domain` |
| 2 | `LAYER_CRATE_MISMATCH` | `target_crate` is not an existing crate or does not match `layer` |
| 3 | `MISSING_NEGATIVE_CONTROL` | `role: "positive"` with missing or empty `negative_controls` |
| 4 | `INVALID_NEGATIVE_CONTROL_REF` | Entry in `negative_controls` does not exist, has `role != "negative"`, or targets a different `spec` |
| 5 | `DEAD_REGISTRATION` | Missing `spec`, `source`, `fixture`, `fixtures`, `generator`, or `test` function in `mbt-replays`; missing `spec` in `quint-verify`; or missing `spec`, `replay`, or `run` in `ledger/mbt-targets` |
| 6 | `DUPLICATE_REPLAY_TEST` | Duplicate `(package\|manifest, target, test)` tuple across `mbt-replays/*.json` |
| 7 | `UNREGISTERED_MBT_FILE` | `*mbt*.rs` or `*_replay_test.rs` containing test functions is not registered in `mbt-replays/*.json` |
| 8 | `UNREGISTERED_QNT` | Executable `.qnt` (excluding library `.qnt`) is missing from `mbt-replays` or `quint-verify` |
| 9 | `STRAY_QNT_LOCATION` | `.qnt` placed outside `crates/*/specs/` or `tools/*/specs/` (such as under `docs/`) |
| 10 | `NO_PRODUCTION_CRATE_IMPORT` | Registered MBT test `source` imports neither `crate::` nor any `fraktor_*` production crate |
| 11 | `SWALLOWED_ACTION_WILDCARD` | Registered MBT test `source` swallows unknown actions via `_ => {}`, `_ => Ok(())`, or `_ => continue` |
| 12 | `MISSING_STEP_VERIFICATION` | Registered MBT test `source` has neither a `Driver` implementation nor a step loop (`for`/`while`) |
| 13 | `IO_ADAPTOR_UNCOVERED_STATEFUL_FILE` | Production `.rs` file under `adaptor-std` or `adaptor-tokio` with state or concurrency primitives lacks `io-adaptor` MBT coverage |
| 14 | `INVALID_SCHEMA` | Missing or unknown `role`/`mode`, violation of `package` vs. `manifest` mutual exclusion, or missing/empty required string field (`spec`, `source`, `target`, `test`, `job`, `step`) |
| 15 | `SPEC_WITHOUT_POSITIVE_REPLAY` | In default mode, a spec has only negative-control replays across all registrations. In `--io-adaptor`, a spec with negative controls must have a `layer: "io-adaptor"` positive replay; a `runtime` positive replay on a shared spec does not count |
| 16 | `TARGET_REPLAY_SPEC_MISMATCH` | `spec` in a `ledger/mbt-targets` entry selected by `--io-adaptor` does not match the `spec` of its referenced replay |
| 17 | `REPLAY_OPERATION_NOT_REACHED` | A selected `fidelity` registration or linked negative control does not reach a declared operation |
| 18 | `REPLAY_COMPARATOR_NOT_REACHED` | A selected `fidelity` registration or linked negative control does not reach a declared comparator |
| 19 | `REPLAY_COMPARISON_MISSING` | A declared comparator does not compare observed values and diverge on a difference |
| 20 | `NEGATIVE_CONTROL_MISSING_DIVERGENCE` | A linked negative control does not assert a concrete divergence through the declared calls and comparators |
| 21 | `PROOF_PART_INVALID_PARENT` | `proof_part_of` is not a string, is empty, is not a normalized repository-relative `.qnt` path (absolute, `..`), or names a missing file |
| 22 | `PROOF_PART_SELF_REFERENCE` | `proof_part_of` names the spec itself |
| 23 | `PROOF_PART_NOT_ONE_STEP` | `max_steps` is missing or not the integer `1`, or `full_max_steps` is present and not `1` |
| 24 | `PROOF_PART_PARENT_NOT_IMPORTED` | The part does not import its parent directly |
| 25 | `PROOF_PART_PARENT_NOT_REGISTERED` | The parent has no `quint-verify` entry |
| 26 | `PROOF_PART_CHAINED` | The parent declares `proof_part_of` itself |
| 27 | `PROOF_PART_PARENT_WITHOUT_REPLAY` | The parent has no `role: "positive"`, `mode: "quint-connect"` registration that passes the schema, layer, file, and `negative_controls` rules |
| 28 | `PROOF_PART_DECLARES_STATE` | The part declares a `var`, or imports a `.qnt` with a `var` that its parent does not import, directly or through others |
| 29 | `PROOF_PART_DECLARES_RUN` | The part declares a `run` |
| 30 | `PROOF_PART_VERDICT_FAILED` | `xtask mbt-proof-part` gave no verdict. No part is exempt then |

The `fidelity` rules live in the Rust xtask command `mbt-fidelity` (#1641). `scripts/check_mbt_gate.py` runs it only when the selected registrations declare a `fidelity` object, and `--io-adaptor` keeps the same layer selection. For a `quint-connect` registration it also follows the replay helper `mbt_support_test.rs` beside the source: a call of `run_test` reaches the driver's `step`, `from_driver` and `eq`, through which the library drives the code and compares, and a `Mutant` passed to `assert_rejects_mutants` asserts the divergence that its `diverges` names, provided that the helper asserts that the function calling `run_test` returns `Err` with it. Other registrations are not checked by this rule yet (#1570 keeps the operation-level prototype).

## 6. Phased rollout (Stage 1 -> Stage 2 -> Stage 3)

- **Stage 1.** Introduce this specification, `scripts/check_mbt_gate.py`, and fail-first negative-control unit tests in `scripts/check_mbt_gate_test.py`, requiring unit-test execution in `check_fast_gates.sh` via `scripts/select_fast_gates.py`.
- **Stage 2.** Clean up existing registry debris (dead registrations, duplicates, `.qnt` files under `docs/design`, 30 unregistered files), migrate all `mbt-replays/*.json` to the extended schema in one wave, and enable unconditional `scripts/check_mbt_gate.py` in `scripts/check_fast_gates.sh`.
- **Stage 3.** Add `layer: "io-adaptor"` Quint specs, MBT replays, and negative controls for all stateful/concurrent files in `adaptor-tokio` and `adaptor-std`. Run `scripts/check_mbt_gate.py --io-adaptor` unconditionally in `scripts/check_fast_gates.sh` and drive `io-adaptor` violations to zero.
- **#1225.** Both CI paths run `scripts/check_fast_gates.sh`, including `--docs-only`. Each runs `scripts/check_mbt_gate.py` on every layer and again with `--io-adaptor` to keep the extra io-adaptor rules until the xtask port (#1226). `xtask check-workflows` checks the two command lines for each interpreter through `workflows_domain::runs_both_modes`. See the model in `tools/xtask/specs/mbt_gate_layers.qnt`, the proofs in `tools/lean/tooling/WorkflowsPolicy.lean`, and the replay in `tools/xtask/tests/mbt_gate_layers_mbt.rs`.

`--io-adaptor` checks replays in that layer, their referenced negative controls, `.qnt`/MBT/stateful files under both adaptors, and `quint-verify/` and `ledger/mbt-targets/` entries pointing to them. The 6 Tokio specs in `crates/actor/bundle/specs/` scheduled for relocation in legacy-2574 are included regardless of replay registration.

Both modes validate JSON syntax and top-level object structure across all three registry directories. Ledger target existence and duplicate-test checks for targeted replays are evaluated against all replay registrations. A `runtime` replay for a shared spec counts as valid if it replays the spec named by the ledger.

## 7. Trace-loading and negative-control rules

Rules that verify Principles 2 and 4 against MBT source code rather than registry metadata live in `scripts/check_mbt_gate_traces.py`. They run as part of default `python3 scripts/check_mbt_gate.py`, or standalone with `--trace-rules`.

| Violation code | Condition detected |
|---|---|
| `TRACE_NOT_LOADED` | For a replay in `mbt-replays/*.json`: `source` is missing, registered `test` cannot be resolved as a function in `source` (for example, hidden inside a macro body; scanning the whole file does not substitute), or neither `test` nor any helper function or constant it calls loads the registered `fixture`/`fixtures` via `include_str!`, `read_to_string`, `fs::read`, or `File::open`. Arguments decode Rust string literals, follow constants and `use ... as` aliases, and resolve full paths to compare against the registered path (matching filenames alone is insufficient, matching `NEGATIVE_CONTROL_MISSING_TRACE`). For `mode: quint-connect` (no fixtures), loading `.json` does not substitute; the registered `test` must call a `quint-connect` runner (such as `run_test` or `run_mbt`) or carry `#[quint_run]`/`#[quint_test]` (resolved through `use ... as` aliases). String literals and unused `quint_connect` imports do not count |
| `MBT_FILE_WITHOUT_TRACE` | Any `*mbt*.rs` or `*_replay_test.rs` with test functions (registered or not) has neither an `include_str!`/file read taking a `.json` argument in any function or constant nor a `quint-connect` runner call or `#[quint_run]`/`#[quint_test]` attribute (uses the same argument resolution as `TRACE_NOT_LOADED`) |
| `SPEC_WITHOUT_NEGATIVE_CONTROL` | A `spec` with a non-negative replay has no `role: "negative"` replay. Merely appearing in `negative_controls` does not count (prevents a positive replay from citing itself or another positive replay) |

Every trace-rule violation fails the gate. The trace rules have no baseline, allow list or exemption list: `scripts/mbt-trace-gate-baseline.json` and its loader were deleted once it held no rows (#1225).

A negative control reading the same fixture as a positive replay is valid. Replaying positive traces against a broken implementation to verify divergence (for example, `tokio-*-controls`) is a legitimate negative control.

`scripts/check_mbt_gate_traces_test.py` verifies fail-first behavior on synthetic repositories (adding a trace-less MBT, removing fixture loads, comment-only mentions, removing or flipping negative controls, and a reintroduced baseline file that must not excuse a violation) and confirms zero violations on the real repository. The latter runs in every fast-gates Python check.

`--io-adaptor` scopes Section 7 diagnostics to the targeted replays, specs, and adaptor files. Full-layer trace checks are handled by `scripts/check_mbt_gate_traces_test.py` and `--trace-rules`.

## 8. `quint-connect` standardization, frozen fixtures, and exception policy (#2158)

New MBT registrations must use `"mode": "quint-connect"` so traces are generated from the Quint specification and replayed at test time instead of pre-committing static JSON fixtures.

Enforced mechanically on every diff by `cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- mbt-replay-policy` (wired into `scripts/check_fast_gates.sh` and checked by `xtask check-workflows`; negative controls in `tools/xtask/tests/replay_policy.rs`):

- **Strictly non-increasing freeze lock (`mbt-replays/frozen-fixtures.lock`) with continuous warnings**: Backward-compatibility shims and silent grandfathering layers are forbidden. While legacy `"mode": "fixture"` registrations on `main` are being burned down, `mbt-replays/frozen-fixtures.lock` is strictly non-increasing: no row may be added relative to the base commit, and rows must be removed whenever a registration is deleted, migrated to `"mode": "quint-connect"`, or converted to an approved exception (`LOCK_GREW`, `STALE_LOCK_ENTRY`, `UNAPPROVED_FIXTURE`). On every passing run while legacy debt remains, `xtask mbt-replay-policy` emits one `warning[legacy-fixture-compat]` line per frozen entry plus a `tools/syn-check`-style summary to stderr, and emits a GitHub Actions `::warning::` annotation when `GITHUB_ACTIONS=true` so the debt can never be buried. Once the lock reaches 0 entries, it emits `warning[empty-legacy-compat-lock]` (and a GitHub Actions `::warning::`) until `mbt-replays/frozen-fixtures.lock` is deleted and the freeze mechanism is retired.
- **Migrate-on-touch**: Modifying any `fixture` / `fixtures` JSON file referenced by a frozen registration, or modifying a frozen registration's semantic fields (`spec`, `test`, `mode`, `fixture`/`fixtures`, `generator`), fails closed (`FROZEN_FIXTURE_TOUCHED`, `FROZEN_REGISTRATION_TOUCHED`) until the registration is migrated to `"mode": "quint-connect"` (and removed from `frozen-fixtures.lock`) or declared as an approved exception. When workspace crates under `crates/` move to new directories without changing their `[package].name` (determined 1:1 from base `git ls-tree` + `Cargo.toml` vs. current `cargo metadata`), `xtask mbt-replay-policy` rewrites base-side crate directory prefixes on `/` boundaries before comparing; any non-path semantic change, any 1-byte fixture difference after path rewriting, any missing base/mapped fixture, any non-1:1 collision, or any unreadable `Cargo.toml` still fails closed. When zero crates move, the check runs the exact unmodified comparison path.
- **Approved exception categories only**: A `"mode": "fixture"` registration outside `frozen-fixtures.lock` must declare `"fixture_exception_kind"` (`"simulation"`, `"cli-replay"`, or `"negative-control"`), a non-empty single-line `"fixture_exception_reason"`, an existing `"generator"` script/tool path in the repository, and a matching 1:1 row in [MBT Fixture Exceptions](../verification/mbt-fixture-exceptions.md) (`INVALID_EXCEPTION`, `EXCEPTION_INVENTORY_DRIFT`).
