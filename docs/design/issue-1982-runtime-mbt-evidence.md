# Runtime MBT Trace Evidence Recorder & Verifier (#1982)

English | [日本語](./issue-1982-runtime-mbt-evidence.ja.md)

- Related issue: #1982
- Authoritative MBT schema and gate specification: [MBT Definition and Gate](./mbt-definition-and-gate.md)

## 1. Motivation

`tools/xtask/xtask/src/trace_read.rs` previously tried to prove from static `syn` AST inspection that every test registered in `mbt-replays/*.json` loads and replays its registered Quint trace. Reproducing `rustc`'s name resolution, macro expansion, `cfg` evaluation, and helper indirections on raw ASTs created an unbounded stream of syntax edge cases.

CI already executes every registered `fixture` and `quint-connect` MBT test via `cargo test`. Recording runtime evidence from the actual test execution lets `rustc` handle all imports, macros, and indirections, and verifies 1:1 coverage against `mbt-replays/*.json` after `cargo test`.

## 2. Evidence JSONL Format and Race-Free Directory Convention

When enabled by environment variable, MBT test harnesses emit JSONL evidence records:

- `FRAKTOR_MBT_EVIDENCE_DIR`: preferred in parallel test runs (`cargo test`, `cargo nextest`). Each writer creates a unique per-process file `evidence-<pid>-<nanos>-<seq>.jsonl` with `O_CREAT | O_EXCL` (`create_new(true)`), eliminating cross-process append races.
- `FRAKTOR_MBT_EVIDENCE_PATH`: single `.jsonl` file path for sequential runs or targeted local verification.

Each JSONL line has the following fields:

| Field | Type | Required | Description |
|---|---|---|---|
| `package` | `string` | Exactly one of `package` or `manifest` | Cargo package name matching `mbt-replays/*.json` |
| `manifest` | `string` | Exactly one of `package` or `manifest` | Normalized POSIX repo-relative `Cargo.toml` path matching `mbt-replays/*.json` |
| `target` | `string` | Required | Cargo test target name matching `mbt-replays/*.json` |
| `test` | `string` | Required | Test function name matching `mbt-replays/*.json` |
| `spec` | `string` | Required | Normalized POSIX repo-relative `.qnt` path |
| `steps_replayed` | `u64` | Required | Number of Quint trace steps actually executed (`>= 1` required to pass) |
| `mode` | `string` | Optional | `"fixture"` or `"quint-connect"` |
| `role` | `string` | Optional | `"positive"` or `"negative"` |

## 3. Pure Verification Decision (`tools/xtask/specs/mbt_evidence.qnt`)

`mbt-evidence verify <root> --evidence <path-or-dir> <registration.json>...` evaluates each registration fail-closed in the following priority order:

1. `malformed_input`: any malformed JSONL line or invalid schema in the evidence input fails the run before trusting any record.
2. `missing_record`: no evidence record matched the registration's `(package|manifest, target, test)` identity.
3. `conflicting_spec`: multiple records for the same registration identity reported different `spec` paths.
4. `spec_mismatch`: the observed `spec` path does not match the registration's expected `spec`.
5. `zero_steps`: at least one matching record reported `steps_replayed == 0` (catches stub tests that never replay steps).
6. `ok`: every registration is covered by matching evidence with `steps_replayed >= 1`.

## 4. Three-Stage Rollout Plan

1. **Stage 1 (Foundation — this PR):** Add the standalone `mbt-evidence` binary (`tools/xtask/xtask/src/bin/mbt-evidence/`), its Quint specification (`tools/xtask/specs/mbt_evidence.qnt`), fixture/mutant generator config (`quint-fixtures/mbt_evidence.json`), and real-path positive/negative MBT replays (`tools/xtask/tests/mbt_evidence_mbt.rs`) proving that stub tests (0 steps, wrong spec, missing record, malformed input) are rejected.
2. **Stage 2 (Harness Emission & CI Collection):** Wire `FRAKTOR_MBT_EVIDENCE_DIR` emission into shared MBT helpers (`quint_connect` drivers and fixture loaders across crates and `tools/xtask`) and collect evidence artifacts in CI without modifying production crate behavior.
3. **Stage 3 (Enforcement Switch & Retirement):** Switch `scripts/public_api_verif_evidence.py` from static `xtask trace-read` to `mbt-evidence verify`, retire the static `syn` AST emulation engine in `tools/xtask/xtask/src/trace_read*`, and close the frozen AST-expansion issues (`#1426`–`#1435`, `#1828`–`#1913`).
