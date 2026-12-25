# Design: #709 Running child omitted from remaining children passed to child-terminated hook

English | [日本語](./issue-709-child-terminated-siblings.ja.md)

- Status: Option B selected (operations, 2026-12-03). Keep the second test as well. The fix is one line in `run_child_terminated_hook`; measure §6 items 1 through 3 after builds resume.
- Base: `main` `37a7d86d0` (after merging #702). The design and RED tests were written on #702 HEAD (`76dedd452`) and rebased.
- Tests: `crates/actor/bundle/tests/child_terminated_siblings_test.rs` (expected RED before the fix; written while local Rust builds were paused, so verification runs on GitHub CI).

## 1. Upstream behavior (Pekko v2.0.0)

- `FaultHandling.handleChildTerminated` (`dungeon/FaultHandling.scala:327-351`) first removes the terminated child from the parent's children map via `removeChildAndGetStateChange(child)` (`:328`), then calls `actor.supervisorStrategy.handleChildTerminated(this, child, children)` (`:335`).
- `children` is `childrenRefs.children` (`dungeon/Children.scala:46`). It includes every `ChildRestartStats` in the children map and excludes only reserved names (`ChildNameReserved`, `dungeon/ChildrenContainer.scala:134-135`; terminating container at `:197-198`).
- A child leaves this list only when the parent processes that child's termination. `children` still includes:
  - A child currently processing a message.
  - A child that has not started yet.
  - A child that has finished stopping and closed its mailbox, whose termination notice the parent has not processed yet.

## 2. Current implementation and root cause

- Normal parent hooks are invoked by `run_child_terminated_hook` (`executor_value.rs:4969`), which builds the remaining children list with `open_children_of(&parent)` (`:1405`).
- `open_children_of` filters `children_of` (`ActorTree::children_of`, which tracks children from creation until the parent processes their termination notice and is commented as "Pekko's `children`") using `has_cell`.
- `has_cell` returns `true` only when the cell sits in the mailbox slot (`CellSlot::Present`, `mailbox.rs:515-517`). It returns `false` when:
  - `CellSlot::Empty`: the cell is checked out while running, or not yet created.
  - `CellSlot::Closed`: the mailbox is closed.
- As a result, two kinds of children are dropped from the remaining children list:
  1. **Running child** (reported in #709). When sibling `A`'s `receive` drives the system reentrantly with `context.system().run_until_idle()` and the parent processes `B`'s termination inside it, `A`'s cell is checked out, so `A` is omitted. This path became reachable when #702 added same-thread re-entry (on `main`, it panics with `already borrowed`).
  2. **Stopped child whose notice is still queued.** When `A` and `B` stop nearly simultaneously, `B` has already finished stopping by the time the parent processes `A`'s notice, so `B` is omitted. `finish_terminate` (`executor_value.rs:4794`) sends `DeathWatchNotification` to the parent and then removes the child from the executor table via `s.actors.remove(&target.key())`. That makes `mailbox_of` return `None` and `has_cell` return `false`. Because `tree.remove_cell` runs only when the parent handles the notice (`handle_child_terminated`), `B` is still in `children_of`. By code inspection, this path is reachable even on `main` without #702 (unverified by execution yet; see §6 item 1).
- This filter is left over from #252, when `children_of` was built from the cell table ("children with a cell in their mailbox"). After `ActorTree` was introduced, `open_children_of` remained.
- The `/user` path (`run_user_guardian_child_terminated_hook`) uses `tree.children_of` directly via `top_level_actors()` without filtering. Normal parents and `/user` therefore pass inconsistent child lists.
- `run_child_terminated_hook` is the only caller of `open_children_of`.

## 3. Observable impact

When a hook branches on whether the remaining children list is empty (such as stopping the parent when the last child exits or spawning a replacement), it sees an empty list too early. Severity is minor, as stated in the issue.

## 4. Options considered

| Option | Change | Match with upstream | Diff size |
|:---|:---|:---|:---|
| A | Change `open_children_of` to keep children present in the executor table whose mailbox is not `CellSlot::Closed`, keeping running and not-yet-created children (matches the issue description) | Fixes omission 1; omission 2 remains because stopped children are removed from the table | Add a closed-check accessor on mailbox and rewrite `open_children_of` |
| B (recommended) | Delete `open_children_of` and use `children_of(&parent)` directly in `run_child_terminated_hook` | Fixes both omissions 1 and 2, matching upstream `children` and the `/user` path | Delete one function and change one call line; no new mailbox accessor |

Option B is recommended for three reasons:

- `children_of` already spans the same lifetime as upstream `children` (from creation until the parent processes the termination notice). Upstream has no mailbox-state filter.
- Distinguishing closed mailboxes from running cells (the issue's initial direction) leaves omission 2 unfixed. Upstream checks only membership in the children container.
- It unifies normal parents with `/user`, leaving a single way to compute remaining children.

Reference estimate (Jev `jev-latest`, 2026-12-03): selected Option B with probability 0.01 for A, 0.99 for B, and confidence 0.98. Estimated probability that existing tests pass under B was 0.74. Jev received only the summary of §1 through §4 without repository access; actual test results will be measured after builds resume (§6 item 2).

Caveats for Option B:

- The hook may receive an `ActorRef` for a child that has already finished stopping. Upstream behaves the same way; `context.stop` or `tell` on that ref routes to dead letters.
- Fixing omission 2 goes slightly beyond the #709 report. If Option B is not chosen, remove `the_hook_lists_a_stopped_sibling_whose_notice_is_still_queued` and file omission 2 as a separate issue.

## 5. RED tests

Added two tests in `crates/actor/bundle/tests/child_terminated_siblings_test.rs`. Both record the `(terminated_child_name, remaining_child_names)` tuples received by `default_strategy().with_child_terminated(...)`.

| Test | Scenario | Upstream expectation | Predicted on current code | A | B |
|:---|:---|:---|:---|:---|:---|
| `the_hook_lists_a_sibling_that_is_running_its_receive` | Parent spawns `b` and `a` in `pre_start`. In `a`'s `receive`, stop `b` and call `context.system().run_until_idle()` | `[("b", ["a"])]` | `[("b", [])]` (RED) | Green | Green |
| `the_hook_lists_a_stopped_sibling_whose_notice_is_still_queued` | Parent spawns `a` and `b` in `pre_start`. Test thread stops `a`, then `b`, then calls `run_until_idle()` | `[("a", ["b"]), ("b", [])]` | `[("a", []), ("b", [])]` (RED) | Still RED | Green |

## 5a. Quint specification and MBT

Existing Quint specs (`actor_termination.qnt` and others) do not model the child list passed to the hook. Added a minimal spec written solely from upstream:

- Spec: `crates/actor/bundle/specs/interface/child_terminated_siblings_contract.qnt`. One parent and two children (`a` and `b`). A child handles messages between `beginReceive` and `endReceive` and can stop only while idle (`stop` queues a notice for the parent). Like upstream `processAllSystemMessages`, `parentRun` processes all queued notices in order and records each hook call `(terminated_child, remaining_children_set)`.
- Invariant `invariant`: the remaining children passed to the `i`-th hook call equal all children minus those processed up through call `i`, including running children and stopped children whose notices are still queued.
- Two `quint test` runs match the two scenarios in §5 (`runningSiblingTest` and `queuedSiblingTest`). The CI quint job (`scripts/quint-check-specs.sh`) runs typechecking, both runs, and 10,000 random 20-step runs against `invariant`.
- Fixture: `crates/actor/bundle/tests/child_terminated_siblings_traces.json`. `scripts/child_terminated_siblings_traces.py` extracts only `input`, `target`, and `calls` from `quint test --out-itf` with seed `0x709` into plain JSON (`--check` verifies no drift).
- Replay: `replay_running_sibling_test` and `replay_queued_sibling_test` in `child_terminated_siblings_test.rs` read the fixture and check after each step that the implementation's hook calls match `calls`. Steps between `begin_receive` and `end_receive` run inside that child's `receive` via `context.system()`. Both are integration tests with no `#[ignore]`.
- Negative control (spec side, measured): Modified `parentRun` to record only "open children" (removing running and stopped children from `container`, matching the old `has_cell` filter). `quint run --invariant=invariant` found a violation and both `quint test` runs failed (2026-12-04).
- Negative control (implementation side, unmeasured): Replaying against the pre-fix `open_children_of` should fail at `parent_run` with `[{b, {}}]` in `replay_running_sibling_test` and `[{a, {}}, {b, {}}]` in `replay_queued_sibling_test`. Measure after local Rust builds resume.

## 6. Checks after builds resume

1. Confirm both tests compile and fail as predicted in §5. The second test assumes the manual executor runs `a`, then `b`, then parent, so `b`'s mailbox is already closed when the parent handles `a`'s notice. Verify the actual failure output to confirm that ordering holds.
2. Confirm existing tests that inspect remaining children still pass under Option B. In particular, `the_child_terminated_hook_keeps_the_failed_sender_while_the_failed_child_waits` in `supervision_all_for_one_regression.rs` expects `[failed]` then `[]`; because `failed` is waiting on children and its mailbox is open, Option B should match. In `sibling_termination_hook_cannot_stop_the_failed_child_before_its_reply` (`:609-624`, `all_for_one(0, ...)`), the hook ignores the remaining children argument (`move |context, _, _|`), so Option B does not affect it. By `grep`, the only tests using `with_child_terminated` that read remaining children are `:1240`, `user_guardian_child_terminated_spec.rs`, and `executor_value_test.rs:7970` (`set_guardian_strategy`). The latter two use the `/user` path and are unaffected. No production code calls `with_child_terminated`.
3. Run the full `cargo test -p fraktor-actor` suite and `scripts/check_pr.sh` (on GitHub CI). Do not modify existing specs (`actor_termination.qnt`, etc.).
4. Run the implementation-side negative control from §5a.

## 7. Unchanged components

- `run_user_guardian_child_terminated_hook` and `top_level_actors` (already match upstream).
- Public API (`SupervisorStrategy::with_child_terminated` keeps its signature; its documentation restores the upstream definition of remaining children).
- `docs/pekko-differences/`: this divergence was never recorded there; decide whether any entry is needed in the fix PR.
