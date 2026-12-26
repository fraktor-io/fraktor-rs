# Goal G0issue188: Porting util ImmutableIntMapSpec and TokenBucketSpec

English | [日本語](issue-188-specs.ja.md)

## Objective

Port two `util` specs (`ImmutableIntMapSpec` and `TokenBucketSpec`) from Pekko v2.0.0 `actor-tests` to Rust, add the corresponding implementations (`ImmutableIntMap` and `TokenBucket`) to `fraktor-actor` `kernel`, and mark both target ledger nodes green.

The design is in [docs/design/issue-188-specs.md](../design/issue-188-specs.md). It passed independent review (changes requested: 1 high, 4 medium, 4 low) and re-review (approved: 1 medium, 3 low). All review findings were applied to both design and implementation: `saturating_add` for arriving tokens (F1), wrapping arithmetic for `last_update` and time calculations (F2), a single Quint module `crates/actor/kernel/specs/interface/token_bucket_contract.qnt` covered by CI (F3), invariant `delayIsEarliest` and negative control `bugExtraPeriod` (F4), reusing existing `kernel::Clock` for time (F5), placing property 2 PBT in unit tests because it reads private fields (N1), and using cloneable `ManualClock(Arc<AtomicU64>)` for test clocks (N2).

## Target Nodes

| id | Rust integration test | Upstream cases |
|:---|:---|---:|
| `actor-tests/src/test/scala/org/apache/pekko/util/ImmutableIntMapSpec.scala` | `crates/actor/bundle/tests/immutable_int_map_spec.rs` | 10 |
| `actor-tests/src/test/scala/org/apache/pekko/util/TokenBucketSpec.scala` | `crates/actor/bundle/tests/token_bucket_spec.rs` | 12 |

Both nodes are green with 0 exclusions. Case 12 of `TokenBucketSpec` checks all 432 combinations in a single test.

## Deliverables

- Implementation: `crates/actor/bundle/src/kernel/immutable_int_map/` (`ImmutableIntMap`, sorted `Vec<[i32; 2]>` pairs with binary search), `crates/actor/bundle/src/kernel/token_bucket/` (`TokenBucket<C: Clock>`, `TokenBucketError`, and unit test `token_bucket_value_test.rs`)
- Ported tests: `crates/actor/bundle/tests/immutable_int_map_spec.rs` (10 cases), `token_bucket_spec.rs` (12 cases)
- Non-upstream tests: `immutable_int_map_property_test.rs` (comparison against `BTreeMap` model), `token_bucket_property_test.rs` (property 1, comparison against ideal bucket), `token_bucket_value_test.rs` (property 2 T1, T2, T3, T9, construction and cost errors, and F1 overflow)
- Quint: `crates/actor/kernel/specs/interface/token_bucket_contract.qnt`
- Ledger: marked both target nodes green, and regenerated `docs/baseline/v2.0.0-undocumented-nodes.tsv` via `report_ledger_1to1.py list-undocumented` to list both nodes as undocumented (`no-report`)

## Process

Followed test-first red (`E0432` compile failure with no production code) to green.

## Verification

Executed locally.

| Command | Result |
|:---|:---|
| `cargo fmt --check` | Passed |
| `cargo clippy --workspace --all-targets -- -D warnings` | Passed |
| `cargo test --workspace` | 1,057 passed, 0 failed |
| `bash scripts/quint-check-specs.sh` | `token_bucket` 5 passing, `No violation found` |
| syn-check (`crates/*/`) | 0 violations |
| `npm run check:aislop` | Matches accepted baseline |
| `uv run --with pytest --with pyyaml python -m pytest ledger/tools` | All passed |
| `uv run --with pyyaml python3 ledger/tools/report_ledger_1to1.py check` | Checks 1 through 5 all OK |
