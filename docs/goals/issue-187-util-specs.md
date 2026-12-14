# Goal G0issue187: util IndexSpec, WildcardIndexSpec, and MessageBufferSpec

English | [日本語](issue-187-util-specs.ja.md)

[Issue #187](https://github.com/fraktor-io/fraktor-rs/issues/187) targets three `util` specs in Pekko v2.0.0 `actor-tests`: `IndexSpec` (7 cases), `WildcardIndexSpec` (8 cases), and `MessageBufferSpec` (9 cases, including 2 for `MessageBufferMap`), for 24 cases total. Counts were verified by counting `" in {"` in upstream files and matched the issue estimates. There are no `ignore` or `pending` cases. The design is in [../design/issue-187-util-specs.md](../design/issue-187-util-specs.md).

- [Upstream IndexSpec](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/util/IndexSpec.scala), [Upstream Index](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/util/Index.scala)
- [Upstream WildcardIndexSpec](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/util/WildcardIndexSpec.scala), [Upstream WildcardIndex](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/util/WildcardIndex.scala)
- [Upstream MessageBufferSpec](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/util/MessageBufferSpec.scala), [Upstream MessageBuffer](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/util/MessageBuffer.scala)

## Target Nodes

| id | Rust integration test | Upstream cases |
|:---|:---|---:|
| `actor-tests/src/test/scala/org/apache/pekko/util/IndexSpec.scala` | `crates/fraktor-actor/tests/index_spec.rs` | 7 |
| `actor-tests/src/test/scala/org/apache/pekko/util/WildcardIndexSpec.scala` | `crates/fraktor-actor/tests/wildcard_index_spec.rs` | 8 |
| `actor-tests/src/test/scala/org/apache/pekko/util/MessageBufferSpec.scala` | `crates/fraktor-actor/tests/message_buffer_spec.rs` | 9 |

In the ledger, all 3 nodes have matching upstream, ported, and passing counts (7, 8, 9), with 0 excluded and 0 `do_not_port`. Every case is placed 1:1 as a function in the integration tests. Supplemental regression tests and PBT are non-upstream and excluded from ledger counts. `Index`'s `needs` (TestKit and RNG) were left as-is because the port uses neither `ActorSystem` nor `TestKit` and replaces RNG with a fixed-seed SplitMix64 (documented in design sections 1 and 3).

## Execution path

Implemented directly without TAKT. Tests were written first and verified red via compile error (`E0432`, commit `88f3ada`), then production code was added to reach green. The design passed independent review and re-review, and `WildcardIndex` behavior followed the owner's decision (design sections 2.2, 9, and 10).

## Public API

All three live in new modules under `fraktor_actor::kernel`. Upstream marks them `private[pekko]` or `@InternalApi`; following the precedent in #177, the port exposes them publicly.

| Upstream | Port |
|:---|:---|
| `Index[K, V](mapSize)(comparator)`, `ConcurrentMultiMap` alias | `kernel::index::Index<K, V>::new(map_size, comparator)`, `ConcurrentMultiMap` type alias |
| `put` / `remove(key, value)` / `remove(key)` / `removeValue` / `clear` / `isEmpty` | `put` / `remove` / `remove_key` / `remove_value` / `clear` / `is_empty` |
| `valueIterator` / `values` / `keys` / `foreach` / `findValue` | `value_iterator` (snapshot `Vec`) / `values` / `keys` / `for_each` / `find_value` |
| `WildcardIndex[T]()`, `insert(elems, value)`, `find(elems)`, `isEmpty` | `kernel::wildcard_index::WildcardIndex<T>::new()`, `insert(&[&str], T) -> Result<Self, WildcardIndexError>`, `find(&[&str]) -> Option<&T>`, `is_empty` |
| `IllegalArgumentException` (using `"**"` as a suffix) | `Err(WildcardIndexError::DoubleWildcardAsSuffix)` |
| `MessageBuffer`, `MessageBuffer.empty` | `kernel::message_buffer::MessageBuffer<M, S>::empty()` (upstream is `(Any, ActorRef)`, port is generic) |
| `append` / `dropHead` / `head` / `foreach` / `filterNot` / `size` / `isEmpty` | `append` / `drop_head` / `head -> Option<(&M, &S)>` / `for_each` / `filter_not` / `size` / `is_empty` |
| `MessageBufferMap[I]` (`add` / `append` / `remove` / `contains` / `getOrEmpty` / `size` / `totalSize` / `foreach`) | `kernel::message_buffer::MessageBufferMap<I, M, S>` (`add` / `append` / `remove` / `contains` / `get -> Option<&MessageBuffer>` / `size` / `total_size` / `for_each`) |

### Differences from upstream

- `Index` is guarded by a single `spin::Mutex`. Each public method acquires the lock at most once, and user closures (for iteration and search) run outside the lock against a snapshot. Because the comparator runs inside the lock, API docs forbid re-entering the same `Index` from the comparator. Upstream spin-put retries and per-key locking were not replicated.
- `Index::values` deduplicates by comparator equivalence instead of `equals` so no `Eq` bound is required. Results match whenever the comparator agrees with `Eq`.
- `WildcardIndex` has two intentional differences approved by the owner: (1) fixed the lookup-key mismatch for prefix children (upstream lines 71-72), and (2) limited the `isEmpty` fix (upstream line 59) to root checks (upstream lines 30 and 45) while keeping general node checks and dual-tree switching identical to upstream, because fixing line 59 would change `find(["x"])` from `Some(2)` to `None` when `["x","a*"] -> 1` and `["**"] -> 2` are inserted. Both are pinned by regression tests. Greedy matching without backtracking, dropping the `"**"` fallback when elements are exhausted, and the double-wildcard tree ignoring prefix children match upstream.
- `WildcardIndex::insert` clones the entire tree and mutates the copy in place. Upstream copies only the modified path, so port insertion complexity is proportional to total tree size. Shared-pointer path copying was not adopted.
- `MessageBuffer::head` returns `Option` instead of `(null, null)`. `MessageBufferMap::get` returns `Option` instead of a shared empty buffer (`getOrEmpty`).

### Not implemented

- `MessageBufferMap::drop` (sending buffered contents to dead letters), because kernel types do not hold an `ActorSystem`'s dead letters. Unused by upstream cases.
- Java APIs for `Index` and `MessageBuffer` (constructors taking `java.util.Comparator` and `MessageBuffers`). Unused by upstream cases.

## Verification against upstream

Each upstream case maps to one test function with the upstream name in a comment. During design re-review, `sbt` confirmed all 8 `WildcardIndexSpec` cases still pass against upstream with both intentional differences applied. Inputs exercising differences 1 and 2 are not in upstream cases, so supplemental regression tests (`crates/fraktor-actor/src/kernel/wildcard_index/wildcard_index_value_test.rs`) pin both the upstream `sbt` results (Q1, Q2, S1, D1, D2) and the ported behavior side by side.

All three types have dependency-free model-comparison PBT (fixed-seed SplitMix64, 400 sequences): `BTreeMap<i32, BTreeSet<i32>>` for `Index`, a declarative candidate-path filter model for `WildcardIndex`, and `VecDeque` / `BTreeMap` for `MessageBuffer` and `MessageBufferMap`. Two deterministic concurrency tests were added for `Index` (total count under overlapping `put` calls, and re-entrancy from a snapshot closure guarded by a sentinel). No Quint spec was written: per the owner decision (2026-11-26), pure data structures without state transitions are outside Quint scope, which targets state-transition changes (design section 5).

## Verification

| Command | Exit code | Result |
|:---|---:|:---|
| `cargo test -p fraktor-actor --test index_spec --test wildcard_index_spec --test message_buffer_spec` | 0 | 7, 8, and 9 passed |
| `cargo test -p fraktor-actor --test index_model_test --test wildcard_index_model_test --test message_buffer_model_test` | 0 | 3, 1, and 2 passed (PBT and deterministic concurrency tests, non-upstream) |
| `cargo test -p fraktor-actor --lib` | 0 | 530 passed (including 11 supplemental regression tests) |
| `cargo test --workspace` | 0 | 1,069 passed, 0 failed |
| `cargo clippy --workspace --all-targets -- -D warnings` | 0 | 0 warnings |
| `cargo fmt --check` | 0 | No diff |
| syn-check (2 crates under `crates/`) | 0 | 0 violations, 0 suppressions |
| `npm run check:aislop` | 0 | Matches accepted baseline |
| `verify_green.py --crate fraktor-actor` | 0 | `all_pass: true` |
| CI Python tests (`goal_complete_gate_test.py` and 10 others) | 0 | All passed. Only `verify_green_test_aislop.py` failed locally because `cargo` and `node` were absent in its stub environment (ledger tool unit test unrelated to this change; to be verified in CI) |
| `pekko_baseline.py check-ledger`, `check-refs`, `relocate_nodes.py check` | 0 | OK |
| `report_ledger_1to1.py check` | 0 | OK |
| `rollup.py --goal G0issue187` | 0 | `{'green': 3}`, complete (all nodes green, `do_not_port`, or `not_built`) |
| `check_needs.py --goal G0issue187` | 0 | needs closure OK |

After setting `verified_against: v2.0.0`, `docs/baseline/v2.0.0-undocumented-nodes.tsv` was regenerated via `report_ledger_1to1.py list-undocumented` (+3 rows to 56 rows, 3 `unclassified`).
