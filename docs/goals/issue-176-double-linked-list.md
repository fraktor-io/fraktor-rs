# Goal G0issue176: classic DoubleLinkedListSpec

English | [日本語](issue-176-double-linked-list.ja.md)

Status: **green**. All 12 upstream cases were ported and pass, with 0 exclusions and 0 `do_not_port` items.

[Issue #176](https://github.com/fraktor-io/fraktor-rs/issues/176) targets classic `DoubleLinkedListSpec` in Pekko v2.0.0 (commit `9fbd2283b1cf701c90a1223bf621942c191db61f`). The upstream spec contains 12 cases under `"DoubleLinkedList" must` covering empty lists, prepending and appending, removing, moving to front or back, checking the first/last/adjacent value before inserting when absent, and scanning while a condition holds before inserting. [Upstream test](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/util/DoubleLinkedListSpec.scala), [Upstream implementation](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/util/DoubleLinkedList.scala).

This continues the series with [#124 RecencyList](issue-124-recency-list.md), [#126 SegmentedRecencyList](issue-126-segmented-recency-list.md), and [#128 FrequencyList](issue-128-frequency-list.md). It was originally planned for the same PR as [#177 FrequencySketchSpec](https://github.com/fraktor-io/fraktor-rs/issues/177), but the split changed on 2026-11-25 so #177 is handled in a separate PR.

The design (invariants, PBT properties, Quint specification and check results, edge inputs, and impact) is in [docs/design/issue-176-double-linked-list.md](../design/issue-176-double-linked-list.md), and the Quint specification is in `docs/design/specs/double_linked_list.qnt`.

## Target Nodes

| id | Rust integration test | Upstream cases | Status |
|:---|:---|---:|:---|
| `actor-tests/src/test/scala/org/apache/pekko/util/DoubleLinkedListSpec.scala` | `crates/fraktor-actor/tests/double_linked_list_spec.rs` | 12 | green (12/12/12) |

The ledger records 12 upstream cases, 12 ported, 12 passing, 0 excluded, 0 `do_not_port`, and `verified_against: v2.0.0`. `needs` remains empty because no TestKit features are used.

Case counts were recounted directly from the upstream file. There are 12 lines matching `"..." in {` (13 lines starting with a string literal, including `"DoubleLinkedList" must {`). `count_original_cases` in `verify_red.py` does not count files containing `must {` and returns `None` (same as `RecencyList` and peers). Upstream changes between v1.7.1 and v2.0.0 are limited to `870d4499cc` (#2235, import ordering) and `9dfca01566` (#3348, import style) in tests, and `4749eda97f` (#3072, replacing `private[this]`) in the implementation; cases and contracts are unchanged.

## Comparison with the existing public API

The baseline commit is `3dc4bcb` on `origin/main`. `crates/` had no general-purpose doubly linked list. `FrequencyList` contains an internal `FrequencyBuckets` (a bucket-ID-indexed doubly linked list), but it is private and hard-coded to bucket values. Therefore, a new public module `kernel::double_linked_list` was added. Existing APIs are unchanged, and kernel additions use only `alloc` and `core`.

## Public API decision (2026-11-25, approved)

Upstream `DoubleLinkedList[Node]` is intrusive: the caller's node type holds its own previous/next links, and the list takes four accessor functions to read and write those links. Rust has no 1:1 equivalent. Two candidates were evaluated and Plan A was approved (additive only, preserves existing public contracts, and matches the ID-indexed design of `RecencyList` and `FrequencyList`, so it proceeds as a standard port).

- **Plan A (adopted)**: `DoubleLinkedList<A>` owns the values and stores the links itself. Insertions return a `NodeId` for the node, and operations that take a node upstream take a `NodeId`.
- Plan B (rejected): an intrusive list taking `Rc<RefCell<Node>>` and link accessors, mirroring upstream. It requires reference cycles and runtime borrow checks, and does not fit the rest of `kernel`.

Approval conditions were: (a) document replacing the intrusive representation with handle IDs and verifying node identity via handle equality as differences from upstream in both the PR description and this document, and (b) record v2.0.0 case counts with per-case rationales for any excluded or `do_not_port` items (both are 0 here).

### Mapping to upstream

| Upstream | Port |
|:---|:---|
| `new DoubleLinkedList[Node](getPrevious, getNext, setPrevious, setNext)` | `DoubleLinkedList::<A>::new()` (links are stored by the list) |
| `isEmpty` | `is_empty()` |
| `getFirst`, `getLast` (`OptionVal[Node]`) | `get_first()`, `get_last()` (`Option<NodeId>`) |
| Reading a node's value | `list[id]`, `get(id)`, `get_mut(id)` |
| Constructor accessors `getPrevious`, `getNext` | `get_previous(id)`, `get_next(id)` |
| `prepend(node)`, `append(node)` | `prepend(value)`, `append(value)`, returning `NodeId` |
| `remove(node)` | `remove(id)`, unlinking and returning the value |
| `moveToFront(node)`, `moveToBack(node)` | `move_to_front(id)`, `move_to_back(id)` |
| `getFirstOrElsePrepend(check, newNode)` and the other 5 `OrElse` methods | Same names in `snake_case`. `check` and `isBefore`/`isAfter` are closures receiving `&A`; by-name `newNode: => Node` is `FnOnce() -> A` |
| `forwardIterator`, `backwardIterator` | `forward_iter()`, `backward_iter()` (yielding `NodeId` in order) |

### Differences from upstream

| Item | Pekko | Port |
|:---|:---|:---|
| Node ownership | Intrusive; caller nodes hold links | List owns values and links, indexed by `NodeId` |
| Verifying "the same node was returned" | Node value equality (`shouldBe b` in tests) | `NodeId` equality; tests compare the existing node ID with the returned ID |
| Passing a new node not yet in the list | Passes a pre-constructed node (such as `a`) and compares the returned node | Passes a value-constructing closure and verifies the returned ID's value and list order |
| After `remove` | The removed node still exists and can be re-inserted | Returns the value. Re-inserting produces a new ID; removed IDs are never reused |
| Passing a node not in the list | Follows stale links and can corrupt the list | Panics (`the node is in this list`). Each `NodeId` carries a list ID, so IDs from other lists also panic |
| Complexity | Constant time via direct node pointers | Logarithmic time via an ordered map lookup |

## Test-first and red evidence

Tests were written against the approved Plan A API and committed before production code (commit `62523b2`, production code unchanged). Each of the 12 upstream cases became one test function named in `snake_case`, with the upstream case name in a comment. Operations and `check` positions match upstream. Upstream `Node(value)` became the value itself (`&'static str`).

| Command | Exit code | Result |
|:---|---:|:---|
| `cargo test -p fraktor-actor --test double_linked_list_spec` | 101 | compile-red. One `E0432 unresolved import fraktor_actor::kernel::double_linked_list` (`tests/double_linked_list_spec.rs:29`). 0 tests run |

This is a compile failure, not `already_green`. The ledger was updated in this commit to `status: red`, the two `rust` fields, and `goal: G0issue176`.

## Implementation

| File | Description |
|:---|:---|
| `crates/fraktor-actor/src/kernel/double_linked_list.rs` | Module declarations and re-exports |
| `crates/fraktor-actor/src/kernel/double_linked_list/double_linked_list_value.rs` | `DoubleLinkedList<A>`. Follows the upstream steps for `insertBefore`, `insertAfter`, `link`, `unlink`, and `shiftWhile` |
| `crates/fraktor-actor/src/kernel/double_linked_list/node_id.rs` | `NodeId` (`Copy`, `Eq`, `Ord`, `Hash`) |

## Regression tests (non-upstream, excluded from ledger counts)

9 tests in `crates/fraktor-actor/src/kernel/double_linked_list/double_linked_list_value_test.rs`:

| Test | What it verifies |
|:---|:---|
| `remove_returns_the_value_and_a_removed_node_is_no_longer_in_the_list` | `remove` returns the value, the removed ID can no longer be looked up, and neighbor links are cleared |
| `a_removed_id_is_not_reused_by_a_later_insert` | Subsequent insertions do not reuse a removed ID |
| `moving_a_removed_node_panics` | Passing an ID not in the list panics |
| `previous_and_next_follow_the_links` | `get_previous` and `get_next` follow links after moves |
| `the_new_value_is_made_only_when_a_node_is_inserted` | The four `OrElse` methods that return an existing node do not invoke the new-value closure (by-name semantics) |
| `find_stops_at_the_end_of_the_list_and_inserts_there` | `find_*` stops at the list boundary and inserts there |
| `index_mut_changes_the_value_in_place` | `list[id] = ..` and `get_mut` update values in place |
| `an_id_from_another_list_does_not_name_a_node_here` | An ID from another list does not refer to a node in this list even with the same numeric index (`get` and `get_mut` return `None`) |
| `removing_an_id_from_another_list_panics` | Calling `remove` with an ID from another list panics (the same-named test and PBT in `tests/double_linked_list_model_test.rs` verify via `catch_unwind` that the list is unchanged after panic) |

## Final verification

| Command | Exit code | Result |
|:---|---:|:---|
| `cargo test -p fraktor-actor --test double_linked_list_spec` | 0 | 12 passed, 0 failed (12 upstream cases) |
| `cargo test -p fraktor-actor --lib double_linked_list` | 0 | 9 passed, 0 failed (after review fixes; 7 before) |
| `cargo test --workspace` | 0 | 77 test results, 922 passed, 0 failed, 0 ignored |
| `cargo clippy --workspace --all-targets -- -D warnings` | 0 | No warnings |
| `cargo fmt --check` | 0 | No diff |
| syn-check (per `crates/*`, Release/locked, matching CI) | 0 | fraktor-actor 270 files, fraktor-testkit 46 files, 0 violations, 0 parse failures |
| `npm run check:aislop` | 0 | Matches accepted baseline |
| `cargo check -p fraktor-actor --lib` and `git diff --check` | 0 | Passed, no issues |
| 12 CI Python tests and 4 Pekko baseline checks (including `report_ledger_1to1.py check`) | 0 | All passed |

Check 5 of `report_ledger_1to1.py check` requires nodes marked `verified_against: v2.0.0` that are absent from migration reports to be listed in `docs/baseline/v2.0.0-undocumented-nodes.tsv`. Regenerating with `list-undocumented` added 1 row (`no-report`) for this node.

Negative controls (introduced temporarily one by one and reverted each time; excluded from the final diff):

| Mutation | Result |
|:---|:---|
| `shift_while` does not advance | `find_next_element_or_else_insert_new_element` and `find_previous_element_or_else_insert_new_element` failed |
| `insert_before` ignores the previous node | `get_previous_element_or_else_insert_new_element` and `find_previous_element_or_else_insert_new_element` failed |
| `move_to_front` does not move | `move_elements_to_front` failed |
| `unlink` does not update the tail | `remove_elements` and `move_elements_to_front` failed |
| `backward_iter` stops after 1 item | 11 tests failed |

## Verification of G0 and target goal

| Command | Result |
|:---|:---|
| `rollup.py --goal G0issue176` | 1 node, `{'green': 1}`, complete (all nodes green, `do_not_port`, or `not_built`) |
| `check_needs.py --goal G0issue176` | needs closure OK |
| `rollup.py --goal G0a` through `G0f` | Each goal complete (all nodes green, `do_not_port`, or `not_built`) |
| `check_needs.py --goal G0a` through `G0f` | Each goal needs closure OK |

## PR #178 review responses

Base HEAD: `1ffe0b73d1a6fb627ed537c590009947b4c7a58a`.

| Finding | Classification | Resolution |
|:---|:---|:---|
| An ID from another list can remove an unrelated element (Devin, `double_linked_list_value.rs:279`) | Fix | Because each list numbered IDs from 0 and `NodeId` equality checked only that index, an ID from another list matched. Added a globally unique list ID (`static AtomicU64`, matching executor numbering) and included it in `NodeId`. IDs from another list miss the map (`get` returns `None`, other operations panic). Two regression tests added first failed before the fix (`assert_ne!` failed and `remove` did not panic). `DoubleLinkedList::new` is no longer `const fn` due to the atomic counter (new API in this PR with no callers yet) |
| Devin review summary (recap of the item above) | Fix | Same as above |
| CodeRabbit usage-limit notice, Codex review failure and usage-limit notices | Ignore | Notices without actionable findings; no code changes required |

## Independent design review responses (2026-11-26)

The design is in [docs/design/issue-176-double-linked-list.md](../design/issue-176-double-linked-list.md). Handling of design review findings F1 through F8 against `81d2e00` is recorded in section 8 of that document. Added PBT (`tests/double_linked_list_model_test.rs`, P1 through P5, non-upstream), aligned `next_id` and `NEXT_LIST` overflow to panic, and gave the Quint spec ghost state a value-independent predicate. Follow-up issues: [#212](https://github.com/fraktor-io/fraktor-rs/issues/212) (proptest) and [#213](https://github.com/fraktor-io/fraktor-rs/issues/213) (run Quint in CI).
