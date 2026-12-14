# Goal G0issue96: SupervisorTreeSpec

English | [日本語](issue-96-supervisor-tree.ja.md)

Status: Defined, not yet issued (as of preparation on 2026-11-22). This document defines the single-node goal for GitHub issue #96 (https://github.com/fraktor-io/fraktor-rs/issues/96). Because the `goal_complete_gate.py` completion gate extracts the ID from the first line, the goal uses the dedicated ID `G0issue96`. Because CI's real-document validation requires a lowercase ID, both the ledger and this document were updated from the initial `G0Issue96`.

This preparation task itself only creates the goal document and tags `goal: G0issue96` in the ledger, then stops (no Rust test creation, no production edits, no `status` transition to `green`, no CI/workflow changes, no registration or start of follow-up tasks, no PR publication, and no merge). By contrast, completion of the goal defined by this document means that a subsequent `fraktor-porting-ng` run transitions `status` from `unported` to `green` and submits a single merge-ready PR. The acceptance criteria and required gates below apply to that goal completion (a single merge-ready PR).

kind: single (porting 1 node; a standalone goal separate from the foundational goals G0a–G0f)
requires: none (the required test infrastructure is that G0a–G0f are merged into `main` and green; on 2026-11-22, `rollup.py --goal G0a` through `--goal G0f` were executed and all confirmed to exit 0)

## Upstream Reference

- Pekko v1.7.1. In the verified local checkout, both `git rev-parse HEAD` and `git rev-parse 'v1.7.1^{commit}'` returned `9a54d1294c3ac7821bbed3c940769c3d5027d1ff`, and `git status --short` produced empty output. `tools/pekko-source/prepare_pekko_source.sh` prepares the same commit under `pekko/` in the current working directory (matching `expected` in the script).
- Upstream file: `actor-tests/src/test/scala/org/apache/pekko/actor/SupervisorTreeSpec.scala` (51 lines total; read in full and verified on 2026-11-22).

## Upstream Test Cases and Contract (Upstream :23–51)

Upstream extends `PekkoSpec` and mixes in `ImplicitSender` and `DefaultTimeout` (`:23`). Inside `"In a 3 levels deep supervisor tree (linked in the constructor) we" must { ... }`, there is exactly 1 test case (`:25–50`).

The actual test case name is:

`be able to kill the middle actor and see itself and its child restarted`

The contract and timing constraints are recorded below with upstream line references:

1. Wrap the whole test in `EventFilter[ActorKilledException](occurrences = 1).intercept { ... }` (`:28`). At the end of the block, assert that `ActorKilledException` was logged exactly once.
2. Wrap the inner body in `within(5.seconds) { ... }` (`:29`). Execution inside the block must not exceed 5 seconds.
3. Construct the 3 levels via `Props` requests to `head` and `middle` returning `ActorRef` (`:30–40`). Each actor handles `case p: Props => sender() ! context.actorOf(p)` in `receive`. Actors are created in order: `headActor = system.actorOf(p)`, `middleActor = Await.result((headActor ? p).mapTo[ActorRef], timeout.duration)`, and `lastActor = Await.result((middleActor ? p).mapTo[ActorRef], timeout.duration)`.
4. Every actor uses `OneForOneStrategy(maxNrOfRetries = 3, withinTimeRange = 1.second)(List(classOf[Exception]))` (`:31–32`). Thus up to 3 restarts are permitted for `Exception`, including `ActorKilledException`.
5. `preRestart(cause, msg)` sends its own `self.path` to `testActor` and does not call the default `preRestart` (`:36`). Because the default implementation is not called, children are not stopped.
6. Send `Kill` to `middle` (`:42`).
7. Verify notification order with `expectMsg(middleActor.path)` (`:43`) followed by `expectMsg(lastActor.path)` (`:44`). That is, the restarting `middle` calls `preRestart` first, and then the surviving child `last` is restarted when `middle` is recreated and calls `preRestart`.
8. Call `expectNoMessage(2.seconds)` (`:45`) to verify no further notifications arrive within 2 seconds. This verifies that `head` does not restart and notifications are not duplicated.
9. Call `system.stop(headActor)` (`:46`) to stop `head`, stopping the entire 3-level tree.

Upstream production code explains why the child is restarted rather than stopped and recreated: `actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:278` sends restart to surviving children after recreating the parent. Because `middle`'s `preRestart` does not call the default implementation (`postStop` and stopping children), `last` stays alive and is restarted. The subsequent port must reproduce this contract.

## Upstream Prerequisite Protocol (`needs.testkit`)

The target node in the ledger requires the following 9 capabilities (`ledger/nodes.yaml:4659`, all implemented in G0a–G0f):

| Provider | Capabilities |
|---|---|
| G0b | `extends-pekko-spec`, `pekko-spec`, `test-actor`, `implicit-sender`, `default-timeout`, `expect-msg` |
| G0c | `expect-no-message` |
| G0d | `event-filter` |
| G0f | `within` |

`needs.premise_flags` is empty (`ledger/nodes.yaml:4660`). No changes to the capability ledger `ledger/capabilities.yaml` are needed.

## Single Stage of Work

1. **Port**: Port the 1 target node from Pekko v1.7.1 and make it green (workflow `fraktor-port-node`; parent `fraktor-porting-ng`).

## Target Nodes (explicit list, 1)

`goal_complete_gate.py` reads the `id` column of the first table in this section and verifies that it matches the set of ledger nodes whose `goal` field is `G0issue96`. Keep the table at this position with the single full node ID in backticks in the `id` column. This tag was applied in this preparation task.

| id | kind | Case count (approx.) | needs.testkit |
|:---|:---|:---|:---|
| `actor-tests/src/test/scala/org/apache/pekko/actor/SupervisorTreeSpec.scala` | test | 1 | extends-pekko-spec, pekko-spec, test-actor, implicit-sender, default-timeout, expect-msg, expect-no-message, event-filter, within |

Only humans may add or remove nodes. The case count is an approximate ledger figure; the run counts the actual number and records it in the ledger (same procedure as G0d and later goals).

## Placement

- Production actor logic goes under `crates/fraktor-actor/src` (only if a gap is proven by red).
- The integration test goes in `crates/fraktor-actor/tests/supervisor_tree_spec.rs` (1 file per node, following the existing convention of placing actor verification tests in the actor crate's `tests/`; the same crate already contains supervision examples `crates/fraktor-actor/tests/supervisor_misc_spec.rs` and `crates/fraktor-actor/tests/actor_life_cycle_spec.rs`).
- Any required testkit helpers go under `crates/fraktor-testkit/src`. However, all 9 capabilities required by this goal are already implemented, so no testkit additions are assumed.

## write_scope

- `crates/fraktor-actor/tests/supervisor_tree_spec.rs` (new integration test)
- `crates/fraktor-actor/src/**` (only if a production gap is proven by the red run described below)
- `crates/fraktor-testkit/**` (only if needed, strictly when red proves that existing implementations of the 9 capabilities above are insufficient)
- Workspace root `Cargo.toml` and `Cargo.lock`
- `ledger/nodes.yaml`: only the `cases`, `status`, `rust.crate`, and `rust.test_file` fields of the target node

If changes outside this scope are required, stop and report.

## Fill Production Code Gaps Only on Proven Red

This goal ports 1 test verifying actor behavior from `actor-tests`. Production failure paths depend on the existing G0a–G0f foundation. Pre-check on 2026-11-22 showed from existing tests in `crates/fraktor-actor/src` (`crates/fraktor-actor/src/kernel/actor_system/actor_system_value_test.rs:1912`, confirming that default `pre_restart` stops children before calling the parent's `post_stop`, and `:1935`, showing `Kill` triggering restart) that default `pre_restart` stopping children, `Kill` leading to restart as `ActorKilledException`, and overriding `Actor::pre_restart` are already implemented. However, whether the target file's primary path (3-level tree where `middle`'s `preRestart` override keeps the child alive + notification order + 2-second silence + stop) passes cannot be confirmed until the actual integration test is written and red is tested.

- In the porting run for completing this goal, first port the upstream case faithfully into `crates/fraktor-actor/tests/supervisor_tree_spec.rs` and run `cargo test -p fraktor-actor --test supervisor_tree_spec`.
- Only if red (compile error or assertion failure) occurs, add the production actor logic in `crates/fraktor-actor/src` directly tied to the upstream contract that failed. Do not make unproven production changes.
- If it passes on the first run (`already_green`), follow "Handling `already_green`" below. If it is classified as `unexpected_pass` and cannot be proven `already_green`, do not fabricate a red; stop and report (do not transition this goal to `green` or close it).

## Handling `already_green` (Committed `origin/main` Path)

This upstream node has 1 case under a single named block. `count_original_cases` in `ledger/tools/verify_red.py:94` and `:98` cross-checks Scala case patterns against named-block counts and **returns `None` if it cannot account for every match**. Because the target file has an outer named block `"In a 3 levels deep supervisor tree (linked in the constructor) we" must { ... }`, the case pattern matches once while the named-block pattern matches twice (verified on 2026-11-22 by applying the same `SCALA_CASE` and `SCALA_NAMED_PREFIX` regexes from `verify_red.py` to the upstream file). Therefore `count_original_cases` returns `None`, and an initial pass is classified as `unexpected_pass` rather than `already_green` (per `verify_red.py`'s docstring; `unexpected_pass` sends the run back to `port-test`).

Accordingly, this goal document was based on the path of the `fraktor-port-node` workflow at the time (preserved at pre-decommission commit `20d5607d3744`, decommissioned in commit `35d4f952acb7`). What was confirmed at the time is:

- `verify_red` includes the transition `already_green → verify_green` (`:186–187`). When `already_green`, `record-already-green` persists `green` to the ledger only after passing `verify_green` and `equivalence-review` (`:252–305`; `record_already_green.py` writes `status`/`cases`/`triage.reason` only when `classification == already_green`).
- If it passes immediately and is classified as `unexpected_pass`, it returns to `port-test`. Because it cannot be confirmed as genuine `already_green`, `green` is not written to the ledger.

Therefore, a run for this goal must not treat an initial pass directly as proof of `green`. Handle it as follows:

1. If `verify_red` returns `already_green` (only when the sum of included upstream cases and approved exclusions equals the passing count and all target tests pass), follow the committed `origin/main` path `verify_green` → `equivalence-review` → `record-already-green` to persist `green`. Do not fabricate a failure to produce a red.
2. If classified as `unexpected_pass` (for this file, the counting constraint above prevents promotion to `already_green`), do not fabricate a failure; report the bounce-back from `port-test` along with upstream equivalence, the actual case count, the fact that `count_original_cases` returned `None`, and the raw `cargo test` output. Do not write `green`. If it cannot be handled, stop and report without editing the ledger.

**Conditional tool constraint to report**: If a separate "conservative must-block case counter" exists alongside the `already_green` path during implementation, that is a separate tool-side constraint; this document does not invent outcomes for it. If the run actually hits that constraint, do not modify `ledger/tools/`; report the constraint and where it occurred.

Do not rely on the TAKT runtime overlay visible in the working tree under `legacy-workflow/workflows/fraktor-port-node.yaml` (copied from a dirty canonical checkout). Base decisions on committed `origin/main` (`git show HEAD:`).

## Acceptance Criteria (Machine-Verifiable)

- AC1: `cargo test -p fraktor-actor --test supervisor_tree_spec` passes (the 1 ported case is green).
- AC2: `cargo test -p fraktor-actor` passes (no regressions in existing tests of the crate).
- AC3: `cargo test -p fraktor-testkit` passes (no regressions in the G0a–G0f testkit).
- AC4: `cargo clippy --workspace --all-targets -- -D warnings` passes.
- AC5: `cargo fmt --check` passes.
- AC6: `node scripts/aislop-check-bootstrap.mjs check` (same as `npm run check:aislop`) passes.
- AC7: `cargo run --quiet --release --locked --manifest-path tools/syn-check/Cargo.toml -- --format json crates/fraktor-actor` finishes with 0 violations.
- AC8: `uv run --with pyyaml python3 ledger/tools/rollup.py --ledger ledger/nodes.yaml --goal G0issue96` exits 0 (target node is green).
- AC9: Running the same rollup for `--goal G0a` through `--goal G0f` exits 0 for all 6 (no G0a–G0f regressions).
- AC10: `uv run --with pyyaml python3 ledger/tools/check_needs.py --ledger ledger/nodes.yaml --capabilities ledger/capabilities.yaml --goal G0issue96` exits 0.
- AC11: Ledger diff is limited to the target node's `cases`/`status`/`rust.crate`/`rust.test_file` fields, and `cases.total` is recorded as the actual count.
- AC12: Deliverable is submitted as a single merge-ready PR (not a draft; ready for review) with all required GitHub contexts green:
  - `Fraktor CI Gate` (the `gate` job of `.github/workflows/main-pr-ci.yml`, which `needs` `ci.yml` and requires CI success and check-result)
  - `Check unresolved comments` (review-thread resolution status published by `.github/workflows/review-thread-resolution.yml`; `required_context: Check unresolved comments`)
- AC13: This goal packages porting 1 node into 1 PR. Do not include registration or start of follow-up tasks, starting `G1a`, or changes to CI or `legacy-workflow` workflows in that PR.

## Required Gates (Human Verification Commands After Run)

```sh
cargo test -p fraktor-actor --test supervisor_tree_spec
cargo test -p fraktor-actor
cargo test -p fraktor-testkit
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --check
node scripts/aislop-check-bootstrap.mjs check
cargo run --quiet --release --locked --manifest-path tools/syn-check/Cargo.toml -- --format json crates/fraktor-actor
uv run --with pyyaml python3 ledger/tools/rollup.py --ledger ledger/nodes.yaml --goal G0issue96
for g in G0a G0b G0c G0d G0e G0f; do uv run --with pyyaml python3 ledger/tools/rollup.py --ledger ledger/nodes.yaml --goal $g; done
uv run --with pyyaml python3 ledger/tools/check_needs.py --ledger ledger/nodes.yaml --capabilities ledger/capabilities.yaml --goal G0issue96
```

The machine gates in `verify_green.py` (`cargo test -p <crate>`, `clippy`, `fmt`, syn-checker, aislop) check the same targets as the ACs above (`ledger/tools/verify_green.py:238` onward).

## Alignment with the Completion Gate (Committed `origin/main` `goal_complete_gate.py`)

The committed `origin/main` parent workflow `fraktor-porting-ng` mechanically checks goal completion with `ledger/tools/goal_complete_gate.py`. Its 3 criteria are listed below, and this document is structured to satisfy them:

- Only the **first line** of the goal document matches `^# (?:ゴール|Goal) (G0[a-zA-Z0-9]+)[：:]` (`goal_complete_gate.py:34`, `:84`). The first line is `# Goal G0issue96: SupervisorTreeSpec`.
- Read full backtick-delimited node IDs from the `id` column of the **first table** in the `## Target Nodes` section (`:95`, `:106`, `:135`). Place the table at the top of this section with only the 1 backtick-delimited ID in the `id` column.
- That ID set matches the set of ledger nodes with `goal == G0issue96` (`:146`, `:197`), after which the exit code of `rollup.py --goal G0issue96` is returned (`:202`).

CI's `goal_complete_gate_test.py` reads the actual goal documents and cross-checks the `G0[a-z0-9]+` ID against the ledger's assigned nodes. Aligning this document and the ledger on `G0issue96` allows the existing completion gate to verify completion of this single target.

## G0a–G0f Regression

Although this goal is not a foundational goal, the target test depends on the G0a–G0f foundation (testkit `within`, `expect-no-message`, `event-filter`, `implicit-sender`, `default-timeout`, `expect-msg`, and actor supervision, `Kill`, and `pre_restart`). Therefore AC9 verifies that `rollup.py --goal G0a` through `--goal G0f` all exit 0. Pre-check on 2026-11-22 confirmed all 6 goals exited 0. In addition, `cargo test -p fraktor-testkit` and `cargo test -p fraktor-actor` check for regressions in testkit and actor.

## Out of Scope (Do Not Include in This Goal's PR)

- Modifying other ledger nodes, adding/removing nodes, changing `kind`, changing to `do_not_port`, or excluding cases
- Modifying `ledger/tools/`, or changing `already_green` or case-counting tools
- Modifying CI or `legacy-workflow` workflows, or starting `G1a`
- Registering or starting follow-up tasks

## Boundary of This Preparation Task (Where to Stop)

This preparation task stops after creating the target node entry above and tagging `goal: G0issue96` in the ledger. It does not create Rust tests, edit production code, mark `status` as `green`, modify CI/workflows, register or start follow-up tasks, publish PRs, merge, or run `git add`/`commit`/`push` (git staging, commit, and push are left to TAKT task post-processing). All of that work belongs to the subsequent run responsible for completing the goal (producing a single merge-ready PR that satisfies the Acceptance Criteria and Required Gates above).

## Assumptions and Remaining Risks

- Although the target is a small 1-case test, it must satisfy 100% upstream equivalence (notification order, 2-second silence, `EventFilter` occurrence count of 1). The test runs single-threaded (advancing 1 shard on the test thread), and `expect_no_message(2.seconds)` includes real-time waiting just like upstream.
- Killing the middle actor in a 3-level tree so that it and its child restart while `head` does not restart relies on combining the default `pre_restart` stopping children (pinned by `actor_system_value_test.rs:1912`) with `middle` overriding `pre_restart` without calling the default implementation. Whether this combination passes in the integration test will be checked via red.
- The upstream case-counting behavior (`count_original_cases` returning `None` due to the outer named block) creates a constraint where an initial pass is classified as `unexpected_pass` rather than `already_green`. This constraint is documented under "Handling `already_green`" above. Do not modify the tools.
- `legacy-workflow/` in the working tree is a TAKT runtime overlay and may not match the committed `origin/main` workflow. Decisions in this document are based on committed `origin/main` (`git show HEAD:`).

## Ledger Tagging (Applied in This Preparation Task)

1. Change `goal: null` to `goal: G0issue96` on the target node (a 1-line ledger diff at `ledger/nodes.yaml:4672`). Applied in this preparation task.
2. Leave `status: unported` unchanged (`:4654`).
3. Pre-check on 2026-11-22 on a copy of the ledger showed that after preprocessing, `rollup.py --goal G0issue96` exits 1 with "1 target, 1 unported" (expected since it is incomplete), `rollup.py --goal G0a`–`G0f` all exit 0, and `check_needs.py --goal G0issue96` exits 0. Confirm with the commands above after actually applying the preprocessing.
