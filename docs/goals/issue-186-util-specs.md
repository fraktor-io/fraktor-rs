# Goal G0issue186: Porting util PrettyDurationSpec, GlobSpec, and SwitchSpec

English | [日本語](issue-186-util-specs.ja.md)

## Objective

Port three `util` specs (`PrettyDurationSpec`, `GlobSpec`, and `SwitchSpec`) from Pekko v2.0.0 `actor-tests` to Rust, add the corresponding implementations (`PrettyDuration`, `Glob`, and `Switch`) to `fraktor-actor` `kernel`, and mark all 3 target ledger nodes green.

The design is in [docs/design/issue-186-util-specs.md](../design/issue-186-util-specs.md). It passed independent review (changes requested: 2 high, 5 medium, 4 low) and re-review (approved: 5 low). All 5 low findings from the re-review were addressed in both design and implementation: history variables (`onAtLock`, `lastChanger`) for S5 in Quint invariants, performing rollback via CAS while holding the lock, matching by byte positions without allocating, fixing omissions and path mismatches in the file table, and recording the JDK version used to generate expected values (JDK 26).

## Target Nodes

| id | Rust integration test | Upstream cases |
|:---|:---|---:|
| `actor-tests/src/test/scala/org/apache/pekko/util/PrettyDurationSpec.scala` | `crates/actor/bundle/tests/pretty_duration_spec.rs` | 13 |
| `actor-tests/src/test/scala/org/apache/pekko/util/GlobSpec.scala` | `crates/actor/bundle/tests/glob_spec.rs` | 6 |
| `actor-tests/src/test/scala/org/apache/pekko/util/SwitchSpec.scala` | `crates/actor/bundle/tests/switch_spec.rs` | 6 |

All 3 nodes are green.

`PrettyDurationSpec` has 13 actual cases because upstream `cases.foreach` expands a 10-entry table, rather than the ledger estimate (3) or issue estimate (4). Zero cases are excluded.

The `thread-sleep` prerequisite flag on the `Switch` node was removed. Upstream case 6's `Thread.sleep(500)` runs with no other threads and does not affect the result; the port verifies via `join()` without sleeping and does not depend on that prerequisite (design sections 1.3 and 5).

## Deliverables

- Implementation: `crates/actor/bundle/src/kernel/pretty_duration/` (`PrettyDurationInput` and its `impl`, formatting in `pretty_duration_format.rs`), `crates/actor/bundle/src/kernel/glob/` (`GlobPattern`), `crates/actor/bundle/src/kernel/switch/` (`Switch`, `LockedSwitch`, drop guard)
- Ported tests: `crates/actor/bundle/tests/pretty_duration_spec.rs` (13 cases), `glob_spec.rs` (6 cases), `switch_spec.rs` (6 cases)
- Non-upstream tests: `pretty_duration_format_test.rs` (fixed `HALF_UP` cases for `%g` and out-of-`i64` range), `pretty_duration_property_test.rs`, `glob_property_test.rs`, `switch_model_test.rs`, `switch_extra_test.rs` (S5, rollback on panic, no-arg variant), `crates/actor/bundle/src/kernel/switch/switch_value_test.rs` (drop guard unit tests)
- Quint: `crates/actor/kernel/specs/impl/switch_impl.qnt`
- Ledger: marked all 3 target nodes green and updated `PrettyDurationSpec` to 13 actual cases. Regenerated `docs/baseline/v2.0.0-undocumented-nodes.tsv` via `report_ledger_1to1.py list-undocumented` to list the 3 nodes as undocumented (`no-report`)

## Process

Followed test-first red (`E0432` compile failure with no production code) to green, keeping the red commit in history.

## Verification

Executed locally.

| Command | Exit code | Result |
|:---|---:|:---|
| `cargo fmt --check` | 0 | No diff |
| `cargo clippy --workspace --all-targets -- -D warnings` | 0 | No warnings |
| `cargo test --workspace` | 0 | 1,075 passed, 0 failed |
| `cargo test -p fraktor-actor --test pretty_duration_spec --test glob_spec --test switch_spec` | 0 | 13, 6, and 6 passed |
| `scripts/quint-check-specs.sh` | 0 | All specs passed (`switch` passed 4 runs with no invariant violations, max trace length 21) |
| Ledger Python tests (`uv run --with pyyaml python3 ledger/tools/<name>_test.py`) | - | `goal_complete_gate`, `verify_red`, `verify_green`, `verify_green_test_crate`, `pekko_baseline`, `retired_lineage`, `reverify_against`, `relocate_nodes`, and `report_ledger_1to1` passed. `verify_green_test_aislop` failed in this environment because `cargo` and `bash` were not found inside the fixture; confirmed the same failure on the pre-change baseline, so it is an environment issue unrelated to this change |
| `python3 ledger/tools/rollup.py --ledger ledger/nodes.yaml --goal G0issue186` | 0 | Goal `G0issue186` complete with all 3 nodes green |
