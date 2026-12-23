# #753: `ask` timing out after 20 seconds with 150,000 top-level actors

English | [日本語](./issue-753-top-level-actor-waves.ja.md)

[Issue #753](https://github.com/fraktor-io/fraktor-rs/issues/753) (parent [#729](https://github.com/fraktor-io/fraktor-rs/issues/729)). Upstream is Pekko v2.0.0 (`9fbd2283b1cf701c90a1223bf621942c191db61f`) `actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:291-296`. Base commit is `main` `10d9b4806`.

## Conclusion

The slowdown was a performance issue rather than a behavioral mismatch with upstream. Each time an actor stopped, three tables proportional to the number of stopping actors were scanned linearly, making the workload `O(n²)`:

1. Rebuilding the entire run queue (`take_runs_of`).
2. Linear scan and `Vec` shift on `/user`'s child table (`ParentEntry.children`).
3. Linear scan and `Vec` shift on each parent's child `Vec` in `ActorTree`.

All three were changed to `BTreeMap` keyed by creation sequence number plus indexes (or an index check before scanning), reducing each operation to `O(log n)`. State transitions, message order, and child iteration order are unchanged.

## Why it was slow

Case 11 creates three `Waves` actors, each spawning 50,000 top-level `Terminator` actors during `receive`. Because the queue is FIFO, all three `Waves` receives run first, leaving up to 150,000 children under `/user` and 150,000 queued `Terminator` runs. Each `Terminator` then stops in creation order.

Every stop traversed these paths (`executor_value.rs` line numbers are from `main` `10d9b4806`):

| Site | Work done | Cost per stop | When hit |
|:--|:--|:--|:--|
| `finish_terminate` (`executor_value.rs:4949`) -> `queued_to_dead_letters` (`:5304-5316`) -> `ManualExecutor::take_runs_of` (`manual_executor.rs:206-222`) | Drains the whole queue into a new `VecDeque` to remove runs for the closed mailbox | Queue length (up to 150,000) | Before timeout; every stop |
| `finish_terminate` -> `child_ended_under` (`:5021-5023`) -> `ParentEntry::remove_child` (`:334-337`) | Searches `/user`'s `Vec<ChildRecord>` with `position`, shifts with `Vec::remove`, and runs `retain` on `dying` `Vec` | Child count (up to 150,000); mostly `memmove` because stops happen from the front | Before timeout; `/user` has no cell, so its table lives in `ref_parents` |
| `child_ended_under` -> `ActorTree::remove_cell` (`:5026`, `live_actors.rs:140-157`) | Searches parent's `Vec<TreeChild>` with `position` and shifts with `Vec::remove` | Child count | Before timeout |
| `finish_terminate` -> `check_guardian_branch_progress` (`:3140`) -> `top_level_actors` (`:3088-3092`) | After `/user` begins stopping, copies and sorts all top-level actors by name on every stop just to test emptiness | Child count * log | Teardown; only after `/user` starts stopping on shutdown |

Creation paths (`try_spawn_child_from_weak`, `install_actor`, auto-naming, `ActorTree::insert_cell`, and watch registration) were already `O(1)` or `O(log n)`. `DeathWatch` in `actor_cell.rs` already used `BTreeMap`.

The 574 seconds in #741's first CI run (`f685cbfd3`) covered the whole test binary. Case 11 failed with an `ask` timeout at 20 seconds, and then system teardown stopping the remaining ~150,000 actors hit the same three scans plus `top_level_actors`. Both phases contributed to the 574 seconds.

## Upstream equivalent paths

| Upstream | Data structure | Port equivalent |
|:--|:--|:--|
| `dungeon/ChildrenContainer.scala:120-125` (`NormalChildrenContainer`) | Stores children in `immutable.TreeMap[String, ChildStats]` keyed by name; insert, lookup by name/ref, and delete are `O(log n)` | `ParentEntry.children`; preserves creation order using sequence-number keys plus ref and name indexes (see "Fix" below) |
| `dungeon/ChildrenContainer.scala:173-188` (`TerminatingChildrenContainer`) | Tracks stopping children in `toDie: Set[ActorRef]` | `ParentEntry.dying`, changed to `BTreeSet` |
| `dungeon/Children.scala:159-176` (`reserveChild`, `initChild`), `:246` (`removeChildAndGetStateChange`), `:279` (`makeChild`) | Name reservation, registration, and removal as single `TreeMap` operations | `install_actor`, `child_ended_under`, `handle_child_terminated` |
| `ActorSystem.scala:958` (`actorOf`) | Top-level actors attach to `/user`'s cell, which is a regular cell with the same child map | `/user` has no cell; its child tables are `ParentEntry` in `ref_parents` and `/user` in `ActorTree` |
| `dispatch/Mailbox.scala:262-264` (`run`) | Leaves runs of closed mailboxes in the dispatcher queue and skips them via `if (!isClosed)` | Removes them on close via `take_runs_of` (see "Fix" below) |

Upstream orders `children` by name; this port preserves creation order. That difference predates this issue and stays unchanged. Callers requiring name order (`top_level_actors`, all-for-one siblings, and child-terminated hooks) sort on read.

## Fix

### Run queue (`manual_executor.rs`)

Added a per-mailbox queued-run counter to `ManualQueue` (`queued_runs: BTreeMap<usize, usize>`, keyed by mailbox address). Increment on enqueue (`push`, `insert_user_task`) and decrement on dequeue (`remove`, called by `pop`). `take_runs_of` checks this count first; if the mailbox has zero queued runs, it returns empty without scanning. Otherwise it scans and removes them as before.

Actors normally stop during their own run, when the run is already popped and executing, so the queue holds zero runs for that mailbox. All 150,000 stops in case 11 skip the scan.

While a queued run holds an `Arc` to the mailbox, its address cannot collide with another mailbox. Removing the key when the count reaches `0` prevents stale addresses from remaining.

We did not adopt upstream's `Mailbox.run` approach of leaving closed mailbox runs in the queue, because that changes `manual.is_empty()` (used by `settle_after_run` and `Executor::with_permit` for reserved termination) and when `ReservationTracker` releases run reservations. That would change state transitions and require a Quint spec first. Adding an index keeps queue contents, dequeue order, and reservation release timing identical.

> [#2480](https://github.com/fraktor-io/fraktor-rs/issues/2480) has since put the count of the live work in the place of `manual.is_empty()`. A run counts from just before its mailbox wins it until it has ended.

### `/user` child table (`ParentEntry` in `executor_value.rs`)

> [#102](./issue-102-spawn-stop-cost.md#stage-2-one-map-in-the-child-table-boxed-actor-entries) has since moved `ChildTable` to `cell/child_table.rs` and replaced its three maps with one, by name. A lookup, an insertion and a removal still cost `O(log n)`.

Replaced `children: Vec<ChildRecord>` with `ChildTable`:

- `records: BTreeMap<u64, ChildRecord>` keyed by creation sequence number, so `iter()` preserves creation order.
- `by_ref: BTreeMap<ActorKey, u64>` mapping handle keys (ID and generation, matching `ActorRef` equality) to sequence numbers.
- `names: BTreeMap<String, usize>` tracking child counts per name for `O(log n)` name-in-use checks.

Each handle appears at most once because every child gets a fresh `next_actor_id`. Added a `debug_assert!` in `push`.

Replaced `dying: Vec<ActorRef>` with `BTreeSet<ActorKey>`, matching upstream `toDie: Set[ActorRef]`, as callers only use `is_empty`, insert, and remove.

### `ActorTree` (`live_actors.rs`)

> [#102](./issue-102-spawn-stop-cost.md#stage-1-one-map-per-parent-in-the-actor-tree) has since replaced `ChildList` and its indexes with one map per parent, by name. A lookup, an insertion and a removal still cost `O(log n)`.

Replaced per-parent `Vec<TreeChild>` with `ChildList`, storing `entries: BTreeMap<u64, TreeChild>` in insertion order plus separate name and handle-key indexes (`KindIndex`) for cells and function refs. Each index stores a set of sequence numbers, so duplicate names or handles still return the first inserted entry.

`children_of` still returns cell children in insertion order. Replaced three emptiness-only checks (`check_guardian_branch_progress` and function-ref cleanup at `:5568` and `:5621`) with `has_cell_children` to avoid cloning.

### Why no Quint spec was added

All three changes replace only container representations. Every operation returns the same elements in the same order and removes the same entries. State transitions, message order, and reservation release timing do not change, so no Quint spec or invariants were added.

## Remaining linear scans

These paths are not hit by case 11, but still scan proportionally to child count:

| Site | Behavior | When hit |
|:--|:--|:--|
| `take_runs_of` | Scans the full queue when closing a mailbox that still has queued runs | When an actor stopped externally still has runs queued |
| `ManualQueue::runnable_index`, `prioritize_run` | Searches for the first non-`/user` task when a blocked `/user` task is at the head | When a `/user` task sits at the queue head |
| `run_user_guardian_child_terminated_hook` (`:5183`) | Copies and sorts all top-level actors by name | Only when the guardian strategy has a child-terminated hook (not the default strategy) |
| `top_level_actors`, `children_of` in `stop_user_guardian`, etc. | Copies all children | Once during shutdown, or during `ActorSelection` resolution |

## Case 11 and timings

Restored case 11 (`reliably_creates_waves_of_actors`) in `crates/actor/bundle/tests/actor_system_spec.rs` to upstream counts and timeouts (3 * 50,000, 20 s `ask`, 25 s overall), reporting which wave timed out and after how long on failure.

Timings are measured on GitHub CI (debug build, single-threaded system drive) across the full `actor_system_spec` test binary:

| | CI | Time |
|:--|:--|:--|
| Before | `Run CI / check` on #741 initial HEAD `f685cbfd3` ([run 47138579893](https://github.com/fraktor-io/fraktor-rs/actions/runs/47138579893/job/144367454935)) | 574.05 s; case 11 failed with `AskTimedOut` |
| After | This PR's CI | Recorded in PR description |
