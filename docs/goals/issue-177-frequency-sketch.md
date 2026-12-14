# Goal G0issue177: classic FrequencySketchSpec

English | [日本語](issue-177-frequency-sketch.ja.md)

[Issue #177](https://github.com/fraktor-io/fraktor-rs/issues/177) targets classic `FrequencySketchSpec` in Pekko v2.0.0. The upstream spec contains 14 cases under `"FrequencySketch" must` and 8 cases under `"FastFrequencySketch" must`, for 22 cases total. Counts were verified by counting `" in {"` occurrences in the upstream file; there are no `ignore` or `pending` cases. [Upstream test](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/util/FrequencySketchSpec.scala), [Upstream implementation](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/util/FrequencySketch.scala).

## Target Nodes

| id | Rust integration test | Upstream cases |
|:---|:---|---:|
| `actor-tests/src/test/scala/org/apache/pekko/util/FrequencySketchSpec.scala` | `crates/fraktor-actor/tests/frequency_sketch_spec.rs` | 22 |

Of the 22 cases, 20 live in `crates/fraktor-actor/tests/frequency_sketch_spec.rs` and 2 live in unit tests under `src/`. Those 2 cases are both `"detect width overflow that would have been missed by Int arithmetic"` (one under `"FrequencySketch" must` and one under `"FastFrequencySketch" must`), which directly call upstream `FrequencySketch.Bits.ceilingPowerOfTwo`. Upstream `Bits` is `private[pekko]` and callable only from specs in the same package. Because the ported `Bits` is `pub(crate)`, these 2 cases were placed in crate-internal unit tests (design decision following PR #205). Their locations are recorded in `rust.cases_outside_test_file` in the ledger (field definition in `docs/decisions/ledger-schema-draft.md`; checkers do not read this field yet, #225).

| Upstream cases | Port location |
|:---|:---|
| 13 cases under `"FrequencySketch" must`, 7 cases under `"FastFrequencySketch" must` | `crates/fraktor-actor/tests/frequency_sketch_spec.rs` |
| `"detect width overflow that would have been missed by Int arithmetic"` under `"FrequencySketch" must` | `crates/fraktor-actor/src/kernel/frequency_sketch/frequency_sketch_value_test.rs` |
| `"detect width overflow that would have been missed by Int arithmetic"` under `"FastFrequencySketch" must` | `crates/fraktor-actor/src/kernel/frequency_sketch/fast_frequency_sketch_test.rs` |

The ledger records 22 upstream cases, 22 ported, 22 passing, 0 excluded, and 0 `do_not_port`. `needs` remains empty because no TestKit features are used. The ledger `test_cases_approx: 16` is the original conversion estimate and was left unchanged. Handover notes initially listed 23 cases (15 + 8), but recounting upstream confirmed 14 cases under `"FrequencySketch" must`.

The design is recorded in [../design/issue-177-frequency-sketch.md](../design/issue-177-frequency-sketch.md) (for independent design review). PBT and Quint are non-upstream and excluded from ledger counts.

## Execution path

Implemented directly without TAKT. An earlier step wrote the tests first and marked the ledger `red` (`dce451c`, `cargo test -p fraktor-actor --test frequency_sketch_spec` failed with E0432). Production code was then added to turn the tests green.

## Public API

Placed under `fraktor_actor::kernel::frequency_sketch`. Settings are passed via structs, invalid settings return `Result`, and hashing follows the upstream algorithms (as decided).

| Upstream | Port |
|:---|:---|
| `FrequencySketch[A](capacity, widthMultiplier, resetMultiplier, depth, counterBits)(implicit hasher)` | `FrequencySketch::<A, H>::new(capacity, FrequencySketchSettings)`, or `with_hasher` when supplying a custom hasher |
| `FastFrequencySketch[A](capacity, widthMultiplier, resetMultiplier)` | `FastFrequencySketch::<A, H>::new(capacity, FastFrequencySketchSettings)` and `with_hasher` |
| Default parameter values | `Default` on each settings struct (`4, 10.0, 4, 4` and `4, 10.0`) |
| `IllegalArgumentException` from `require` | `Err(FrequencySketchError::..)` |
| `size` / `frequency` / `increment` | `size() -> i32` / `frequency(&A) -> i32` / `increment(&A)` |
| `sealed trait Hasher[A]`, `StringHasher` (`MurmurHash3.stringHash`, seed `135283237`) | `FrequencySketchHasher<A>` (sealed trait, not implementable outside the crate), `StringHasher` (default for `FrequencySketch`) |
| `value.hashCode` used by `FastFrequencySketch` | `StringHashCode` (same polynomial as `String.hashCode`, default for `FastFrequencySketch`) |
| `FrequencySketch.Bits` | `Bits` (`pub(crate)`: `ceiling_power_of_two`, `is_power_of_two`, `power_of_two_exponent`) |

Sizes and counts use `i32` with wrapping arithmetic, matching upstream `Int`. Counters are packed into 64-bit words with logical shifts and shift amounts masked modulo 64 (matching `Long`). Reset sizing replicates saturating `Double`-to-`Long` conversion followed by `toInt` truncation to the low 32 bits.

### Differences from upstream

- All upstream exceptions are represented as `FrequencySketchError` variants checked in upstream order: width overflow (`WidthOverflow`), non-power-of-two width (`WidthNotPowerOfTwo`), unsupported counter bit width (`UnsupportedCounterBits`), and negative depth (`NegativeDepth`, upstream `NegativeArraySizeException`).
- Widths less than or equal to 0 (for example, `width_multiplier` of 0 or capacity `i32::MIN`) return `WidthNotPositive`. Upstream allows construction and fails out of bounds on the first update. Because the power-of-two check accepts 0 and `i32::MIN`, the positivity check runs after it.
- When capacity exceeds `2^30`, `ceiling_power_of_two` returns `i32::MIN` as upstream does. The 64-bit product is negative, passes the upstream overflow check, and with the default multiplier its low 32 bits are 0. As a result, it returns `WidthNotPositive { width: 0 }` instead of `WidthOverflow` (added to unit tests after Devin's comment on PR #205).
- Depth 0 is accepted as upstream does: `frequency` returns `i32::MAX` and `size` is 0.
- Capacity less than or equal to 0 is also accepted as upstream does. Width equals `width_multiplier`. Resets run only when the product truncated to `i32` is positive: never for capacity 0, and for negative capacity when either a negative multiplier yields a positive product (for example, `-2.0`) or a positive multiplier produces a negative product whose low 32 bits are positive (for example, `4294967295.0` giving low 32 bits `1`). Capacity `i32::MIN` produces `ceiling_power_of_two` of `i32::MIN` and returns `WidthNotPositive` for positive width multipliers (design decision, also documented on `new`).

### Not implemented

`toDebugString` and `FrequencySketchUtil.debugString` (debug table formatting) are not implemented. Upstream tests do not use them, and no test cases were marked `do_not_port` (all cases were ported).

## Verification against upstream

Each upstream case maps to one test function with the upstream name in a comment, preserving operation and assertion order. The helper `ZipfianGenerator` and its `java.util.Random` (48-bit LCG and `nextDouble`) were ported into the test file. In the Zipfian test, upstream orders equal actual frequencies by `mutable.Map` iteration order; because tie order is not asserted, the port orders ties by ID.

Unit tests verify exact numeric parity with the JVM by running the Pekko 2.0.0 jar directly in `jshell` to capture expected values:

| Unit test | What it verifies |
|:---|:---|
| `string_hasher_test.rs` | `MurmurHash3.stringHash` values (`foo`, `bar`, `baz`, empty string, `a`) |
| `string_hash_code_test.rs` | `String.hashCode` values |
| `bits_test.rs` | All 3 `Bits` functions, plus PBT P6 (placed here because `Bits` is `pub(crate)`; property and seed unchanged) |
| `frequency_sketch_value_test.rs` | `size` every 1,000 updates across 5,000 updates (3 configurations), counter placement when width is narrower than 1 word (capacity 1 and 4, `frequency` and `size`), negative reset multiplier truncation, and invalid configuration errors |
| `fast_frequency_sketch_test.rs` | `size` across 2 configurations and invalid configuration errors |

Tracked `size` values diverge if hashing, counter indexing, or reset arithmetic differs even slightly. Because capacity 100 has a width wider than one word, it did not exercise narrow-width counter placement. Following PR #205 design review findings F1 and F3, narrow-width frequency/size checks and negative reset multiplier truncation tests were added; all matched the JVM.

## Verification

| Command | Exit code | Result |
|:---|---:|:---|
| `cargo test -p fraktor-actor --test frequency_sketch_spec` | 0 | 22 passed |
| `cargo test -p fraktor-actor --lib frequency_sketch` | 0 | 20 passed |
| `cargo test --workspace` | 0 | 1,012 passed, 0 failed (after adding 2 unit tests for design review F1 and F3) |
| `cargo clippy --workspace --all-targets -- -D warnings` | 0 | 0 warnings |
| `cargo fmt --check` | 0 | No diff |
| syn-check (2 crates under `crates/`) | 0 | 0 violations, 0 suppressions |
| `npm run check:aislop` | 0 | Matches accepted baseline |
| `verify_green.py --crate fraktor-actor` | 0 | `all_pass: true` |
| 11 CI Python test suites (`goal_complete_gate_test.py`, etc.) | 0 | All passed |
| `pekko_baseline.py check-ledger`, `check-refs`, `relocate_nodes.py check` | 0 | OK |
| `rollup.py --goal G0issue177` | 0 | `{'green': 1}`, complete (all nodes green, `do_not_port`, or `not_built`) |
| `check_needs.py --goal G0issue177` | 0 | needs closure OK |
| `cargo test -p fraktor-actor --release --test frequency_sketch_property_test` | 0 | 4 passed (PBT P1 through P7, non-upstream) |
| `quint typecheck docs/design/specs/frequency_sketch.qnt`, `..._test.qnt` | 0 | Passed |
| `quint test --main=narrow --match='^(incrementCountersToMaxValue\|resetHalvesAndAdjustsForOddCounters)$' ..._test.qnt` | 0 | 2 passing (10,000 tests each) |
| `quint run --main=narrow/fast/wide/noReset/noRows --invariant=inv --max-samples=10000 --max-steps=40 --seed=0x1 ..._test.qnt` | 0 | All `[ok] No violation found` |
| `quint run --main=bugNoOddAdjust/bugNoSaturation/bugStaleSize --invariant=inv ..._test.qnt` | 1 | All `[violation]` (negative controls) |

After setting `verified_against: v2.0.0`, `docs/baseline/v2.0.0-undocumented-nodes.tsv` was regenerated via `report_ledger_1to1.py list-undocumented` (+1 row to 50 rows, `no-report`). Before regeneration, `report_ledger_1to1_test.py` failed on check 5.

### Follow-up after PR #205 (design decision)

Documented acceptance of capacity `<= 0` in API docs, sealed `FrequencySketchHasher`, and narrowed `Bits` to `pub(crate)`. As shown in the table above, 2 upstream cases and P6 were moved into `src/` unit tests. Verification results were recorded in the follow-up PR body, and design changes are in [design section 8](../design/issue-177-frequency-sketch.md#8-pr-205-の後の追従設計決定).
