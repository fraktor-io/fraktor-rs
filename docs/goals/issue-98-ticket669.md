# Goal G0issue98: Ticket669Spec

English | [日本語](issue-98-ticket669.ja.md)

Single-node porting record for GitHub issue #98 (https://github.com/fraktor-io/fraktor-rs/issues/98). `goal_complete_gate.py` reads the dedicated goal ID `G0issue98` from the first line.

This preparation task itself only creates the goal document and tags `goal: G0issue98` in the ledger, then stops (no Rust test creation, no production edits, no `status` transition to `green`, no CI/workflow changes, no registration or start of follow-up tasks, no PR publication, and no merge). By contrast, completion of the goal defined by this document means that a subsequent `fraktor-porting-ng` run transitions `status` from `unported` to `green` and submits a single merge-ready PR. The acceptance criteria and required gates below apply to that goal completion (a single merge-ready PR).

kind: single (porting 1 node; a standalone goal separate from the foundational goals G0a–G0f)
requires: none (the required test infrastructure is that G0a–G0f are merged into `main` and green)

## Upstream Reference

- Pekko v1.7.1, commit `9a54d1294c3ac7821bbed3c940769c3d5027d1ff`.
- Upstream file: `actor-tests/src/test/scala/org/apache/pekko/actor/Ticket669Spec.scala` (77 lines total; fetched in full at the pinned commit and verified on 2026-11-22).
- Upstream URL: https://github.com/apache/pekko/blob/9a54d1294c3ac7821bbed3c940769c3d5027d1ff/actor-tests/src/test/scala/org/apache/pekko/actor/Ticket669Spec.scala

## Upstream Test Cases and Contract

Upstream extends `PekkoSpec` and mixes in `BeforeAndAfterAll`, `ImplicitSender`, and `DefaultTimeout` (`:28`). The outer `"A supervised actor with lifecycle PERMANENT" should { ... }` block (`:36`) contains 2 cases. The companion object `Ticket669Spec` defines the `Supervised` actor (`:64–76`).

`Supervised` always executes `throw new Exception("test")` on any received message (`:65–67`). It overrides `preRestart(reason, msg)` to send `sender() ! "failure1"` (`:69–71`) and overrides `postStop()` to send `sender() ! "failure2"` (`:73–75`).

The 2 actual case names are:

1. `be able to reply on failure during preRestart`
2. `be able to reply on failure during postStop`

The contract mapped to upstream lines:

| Upstream case | Upstream location | Case count contribution |
|:---|:---|:---|
| `be able to reply on failure during preRestart` | `:37–47` (`filterEvents` `:38`, `AllForOneStrategy(5, 10.seconds)` `:40`, obtaining child via `ask` `:41`, `supervised.!("test")(testActor)` `:43`, `expectMsg("failure1")` `:44`, `system.stop(supervisor)` `:45`) | 1 |
| `be able to reply on failure during postStop` | `:49–59` (`filterEvents` `:50`, `AllForOneStrategy(maxNrOfRetries = 0)` `:52`, obtaining child via `ask` `:53`, `supervised.!("test")(testActor)` `:55`, `expectMsg("failure2")` `:56`, `system.stop(supervisor)` `:57`) | 1 |

The contract observed by each case:

1. `preRestart` case (`:37–47`): Create a supervisor with `AllForOneStrategy(maxNrOfRetries = 5, withinTimeRange = 10.seconds)(List(classOf[Exception]))` (`:40`). Obtain the child `ActorRef` by asking `(supervisor ? Props[Supervised]())` (`:41`). Send `"test"` to the child with `implicit sender` (`testActor`) as sender (`:43`). The child throws while processing the message, and its `preRestart` replies with `"failure1"`. The test observes the reply with `expectMsg("failure1")` (`:44`). Finally, stop the supervisor with `system.stop(supervisor)` (`:45`).
2. `postStop` case (`:49–59`): Create a supervisor with `AllForOneStrategy(maxNrOfRetries = 0)(List(classOf[Exception]))` (retry limit 0, default `withinTimeRange`) (`:52`). Obtain the child with the same ask (`:53`) and send `"test"` to the child the same way (`:55`). Because the retry limit is 0, the child is stopped rather than restarted after the exception, and `postStop` replies with `"failure2"`. The test observes this with `expectMsg("failure2")` (`:56`). Finally, stop the supervisor with `system.stop(supervisor)` (`:57`).

Both cases wrap the entire sequence from creation to stop in `filterEvents(EventFilter[Exception]("test", occurrences = 1)) { ... }` (`:38`, `:50`). At the end of the block, they assert that `Exception("test")` was logged exactly once. Do not weaken this into a test that checks only the `expectMsg` reply. Pass the sender from `implicit sender` (`testActor`), preserving the explicit sender in `supervised.!("test")(testActor)`.

## Upstream Prerequisite Protocol (`needs.testkit`)

The target node in the ledger requires the following 7 capabilities (`ledger/nodes.yaml:4893`, all implemented in G0a–G0f):

| Provider | Capabilities |
|---|---|
| G0b | `extends-pekko-spec`, `pekko-spec`, `test-actor`, `implicit-sender`, `default-timeout`, `expect-msg` |
| G0d | `event-filter` |

`needs.premise_flags` is empty (`ledger/nodes.yaml:4894`). No changes to `ledger/capabilities.yaml` are needed. `filterEvents`/`EventFilter` corresponds to `event-filter`, `expectMsg` to `expect-msg`, passing sender from `implicit sender` to `implicit-sender`, and awaiting `(supervisor ? ...)` to `default-timeout`.

## Single Stage of Work

1. **Port**: Port the 1 target node from Pekko v1.7.1 and make it green (workflow `fraktor-port-node`; parent `fraktor-porting-ng`).

## Target Nodes (explicit list, 1)

`goal_complete_gate.py` reads the `id` column of the first table in this section and verifies that it matches the set of ledger nodes whose `goal` field is `G0issue98`. Keep the table at this position with the single full node ID in backticks in the `id` column. Upstream has 2 cases and 0 exclusions.

| id | kind | Case count (approx.) | needs.testkit |
|:---|:---|:---|:---|
| `actor-tests/src/test/scala/org/apache/pekko/actor/Ticket669Spec.scala` | test | 2 | extends-pekko-spec, pekko-spec, test-actor, implicit-sender, default-timeout, expect-msg, event-filter |

Only humans may add or remove nodes. The case count is an approximate ledger figure; the run counts the actual number and records it in the ledger (same procedure as G0d and later goals).

## Measured Upstream Case Count and Named-Group Constraint

`count_original_cases` in `ledger/tools/verify_red.py` compares match counts for Scala case syntax (`SCALA_CASE`, `verify_red.py:65–71`) against named-block syntax (`SCALA_NAMED_PREFIX`, `verify_red.py:75`), and returns `None` when `named != scala_cases` (`verify_red.py:237–242`). Do not modify the tool itself.

Measuring the pinned commit's upstream file with the current tool's exact regexes yielded:

| Regex | Matches | Matching lines |
|:---|---:|:---|
| `SCALA_CASE` | 2 | `:37`, `:49` (2 `"..." in {` blocks) |
| `SCALA_NAMED_PREFIX` | 3 | `:36` (outer `"A supervised actor with lifecycle PERMANENT" should {`), `:37`, `:49` |

Because `named` (3) ≠ `scala_cases` (2), `count_original_cases` returns `None`. The 1 outer `should` named block causes the discrepancy.

Measurement procedure (reproduction):

1. Fetch the upstream file at the pinned commit:
   `curl -sSL https://raw.githubusercontent.com/apache/pekko/9a54d1294c3ac7821bbed3c940769c3d5027d1ff/actor-tests/src/test/scala/org/apache/pekko/actor/Ticket669Spec.scala -o /tmp/Ticket669Spec.scala`
2. Put `ledger/tools` on the import path and apply `verify_red.SCALA_CASE` and `verify_red.SCALA_NAMED_PREFIX` to the file (`len(SCALA_CASE.findall(text))`, `len(SCALA_NAMED_PREFIX.findall(text))`).

Implications of this constraint:

- Upstream has 2 cases and 0 exclusions. Target ported count and ledger actuals are 2/2/2.
- If all cases pass on the first run, `count_original_cases` returns `None`, so `verify_red` classifies it as `unexpected_pass` rather than `already_green` (per `verify_red.py`'s docstring). Do not work around this by rewriting counts or adding intentional failures.

## Placement

- Production actor logic goes under `crates/fraktor-actor/src` (only if a gap is proven by red).
- The integration test goes in `crates/fraktor-actor/tests/ticket669_spec.rs` (1 file per node, following the existing convention of placing actor verification tests in the actor crate's `tests/`).
- Any required testkit helpers go under `crates/fraktor-testkit/src`. However, all 7 capabilities required by this goal are already implemented, so no testkit additions are assumed.

## Boundary of Part 1 (This Preparation Task)

This preparation task stops after creating the target node entry above and tagging `goal: G0issue98` in the ledger. It does not create Rust tests, edit production code, mark `status` as `green`, modify CI/workflows, register or start follow-up tasks, publish PRs, merge, or run `git add`/`commit`/`push` (git staging, commit, and push are left to TAKT task post-processing). Do not include product code, Rust tests, CI, or workflows in this task's diff.

## Completion Conditions for Part 2 (`fraktor-porting-ng`)

The subsequent goal run must satisfy the following:

### Capture Initial Red First (Fail-First)

- First port the 2 upstream cases faithfully into `crates/fraktor-actor/tests/ticket669_spec.rs`, producing the failing test and actual red result first. Run `cargo test -p fraktor-actor --test ticket669_spec` and record the raw compile or assertion failure together with the command, exit code, and diagnostics.
- Only when red occurs, add production actor logic under `crates/fraktor-actor/src` directly tied to the upstream contract that failed. Do not make unproven production changes.
- If it passes on the first run, follow "Measured Upstream Case Count and Named-Group Constraint" and "Handling `already_green` / `unexpected_pass`" below. When classified as `unexpected_pass` and not provably `already_green`, do not fabricate a red; stop and report (do not transition this goal to `green` or close it).

### Equivalence Review

- For each of the 2 upstream cases, verify that the ported Rust test observes the same contract: child creation via supervisor ask, sending from `implicit sender`, replies (`failure1`/`failure2`), exactly 1 `Exception("test")` log across creation through stop, and stopping the supervisor. Do not weaken the test to check only replies.
- Preserve the supervision policy difference: `AllForOneStrategy` with 5 retries / 10 seconds for the `preRestart` case, and max retries 0 / default `withinTimeRange` for the `postStop` case.

### Regression

- The target node in the ledger is `status: green`, with `cases.total` recorded as the actual count (`2`).
- Actor, testkit, and ledger regressions pass (see "Required Gates" below).

## Acceptance Criteria (Machine-Verifiable)

- AC1: `cargo test -p fraktor-actor --test ticket669_spec` passes (the 2 ported cases are green).
- AC2: `cargo test -p fraktor-actor` passes (no regressions in existing tests of the crate).
- AC3: `cargo test -p fraktor-testkit` passes (no regressions in the G0a–G0f testkit).
- AC4: `cargo clippy --workspace --all-targets -- -D warnings` passes.
- AC5: `cargo fmt --check` passes.
- AC6: `node scripts/aislop-check-bootstrap.mjs check` (same as `npm run check:aislop`) passes.
- AC7: `cargo run --quiet --release --locked --manifest-path tools/syn-check/Cargo.toml -- --format json crates/fraktor-actor` finishes with 0 violations.
- AC8: `uv run --with pyyaml python3 ledger/tools/rollup.py --ledger ledger/nodes.yaml --goal G0issue98` exits 0 (target node is green).
- AC9: Running the same rollup for `--goal G0a` through `--goal G0f` exits 0 for all 6 (no G0a–G0f regressions).
- AC10: `uv run --with pyyaml python3 ledger/tools/check_needs.py --ledger ledger/nodes.yaml --capabilities ledger/capabilities.yaml --goal G0issue98` exits 0.
- AC11: Ledger diff is limited to the target node's `cases`/`status`/`rust.crate`/`rust.test_file` fields, and `cases.total` is recorded as the actual count (`2`).
- AC12: Deliverable is submitted as a single merge-ready PR with all required GitHub contexts green:
  - `Fraktor CI Gate` (the `gate` job of `.github/workflows/main-pr-ci.yml`, which `needs` `ci.yml` and requires CI success and check-result)
  - `Check unresolved comments` (review-thread resolution status published by `.github/workflows/review-thread-resolution.yml`; `required_context: Check unresolved comments`)
- AC13: This goal packages porting 1 node into 1 PR. Do not include registration or start of follow-up tasks, starting `G1a`, or changes to CI or `legacy-workflow` workflows in that PR.

## Required Gates (Human Verification Commands After Run)

```sh
cargo test -p fraktor-actor --test ticket669_spec
cargo test -p fraktor-actor
cargo test -p fraktor-testkit
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --check
node scripts/aislop-check-bootstrap.mjs check
cargo run --quiet --release --locked --manifest-path tools/syn-check/Cargo.toml -- --format json crates/fraktor-actor
uv run --with pyyaml python3 ledger/tools/rollup.py --ledger ledger/nodes.yaml --goal G0issue98
for g in G0a G0b G0c G0d G0e G0f; do uv run --with pyyaml python3 ledger/tools/rollup.py --ledger ledger/nodes.yaml --goal $g; done
uv run --with pyyaml python3 ledger/tools/check_needs.py --ledger ledger/nodes.yaml --capabilities ledger/capabilities.yaml --goal G0issue98
```

## Handling `already_green` / `unexpected_pass`

This upstream node has 1 outer named `should` block and 2 cases. Because `count_original_cases` returns `None` as shown above, handle an initial pass as follows:

- If `verify_red` returns `already_green` (only when the sum of included upstream cases and approved exclusions equals the passing count and all target tests pass), persist `green` via `verify_green` → `equivalence-review` → `record-already-green`. Do not fabricate a failure to produce a red.
- If classified as `unexpected_pass` (for this node, the counting constraint above prevents promotion to `already_green`), do not fabricate a failure; report upstream equivalence, the actual case count, the fact that `count_original_cases` returned `None`, and the raw `cargo test` output. Do not write `green`. If it cannot be handled, stop and report without editing the ledger.

## Alignment with the Completion Gate (`goal_complete_gate.py`)

- Only the **first line** of the goal document matches `^# (?:ゴール|Goal) (G0[a-zA-Z0-9]+)[：:]` (`goal_complete_gate.py:34`, `:84`). The first line is `# Goal G0issue98: Ticket669Spec`.
- Read full backtick-delimited node IDs from the `id` column of the **first table** in the `## Target Nodes` section (`:95`, `:106`, `:135`). Place the table at the top of this section with only the 1 backtick-delimited ID in the `id` column.
- That ID set matches the set of ledger nodes with `goal == G0issue98` (`:146`, `:197`), after which the exit code of `rollup.py --goal G0issue98` is returned (`:202`).

## G0a–G0f Regression

Although this goal is not a foundational goal, the target test depends on the G0a–G0f foundation (testkit `event-filter`, `implicit-sender`, `default-timeout`, `expect-msg`, and actor supervision and `preRestart`/`postStop`). Therefore AC9 verifies that `rollup.py --goal G0a` through `--goal G0f` all exit 0. In addition, `cargo test -p fraktor-testkit` and `cargo test -p fraktor-actor` check for regressions in testkit and actor.

## Out of Scope (Do Not Include in This Goal's PR)

- Modifying other ledger nodes, adding/removing nodes, changing `kind`, changing to `do_not_port`, or excluding cases
- Modifying `ledger/tools/`, or changing `already_green` or case-counting tools
- Modifying CI or `legacy-workflow` workflows, or starting `G1a`
- Registering or starting follow-up tasks

## Assumptions and Remaining Risks

- Although the target is a small 2-case test, it must satisfy 100% upstream equivalence (reply in `preRestart`, reply in `postStop`, `EventFilter` occurrence count of 1, child creation via supervisor ask, sending from `implicit sender`, and stopping).
- The `preRestart` case restarts under `AllForOneStrategy` with 5 retries / 10 seconds, whereas the `postStop` case stops with retry limit 0. This difference ties directly to supervision policy configuration.
- The upstream case-counting behavior (`count_original_cases` returning `None` due to the outer named block) creates a constraint where an initial pass is classified as `unexpected_pass` rather than `already_green`. Do not modify the tools.
- `legacy-workflow/` in the working tree is a TAKT runtime overlay and may not match the committed `origin/main` workflow. Decisions in this document are based on committed `origin/main` (`git show HEAD:`).

## Ledger Tagging (Applied in This Preparation Task)

1. Change `goal: null` to `goal: G0issue98` on the target node (a 1-line ledger diff at `ledger/nodes.yaml:4906`).
2. Leave `status: unported` unchanged (`:4888`). Do not modify other fields such as `cases`, `rust`, `needs`, or `depends_on_impl`.
3. After tagging, confirm with actual commands before and after committing that `check_needs.py --goal G0issue98` exits 0, `rollup.py --goal G0issue98` exits 1 with "1 target, 1 unported" (expected since it is incomplete), and `rollup.py --goal G0a`–`G0f` all exit 0.

## Porting Results

| Pekko v1.7.1 case | Rust test | Result |
|:---|:---|:---|
| `be able to reply on failure during preRestart` | `be_able_to_reply_on_failure_during_pre_restart` | Replies `failure1` to the original sender |
| `be able to reply on failure during postStop` | `be_able_to_reply_on_failure_during_post_stop` | Replies `failure2` to the original sender |

Both cases exercise asking the supervisor with `Props`, sending from the test actor, and stopping the supervisor. Logs are filtered by the `RuntimeException` type corresponding to receive panics and the message `test`, confirming 1 occurrence per case. The ledger records 2 upstream cases, 2 ported, 2 passing, and 0 excluded.

Running `cargo test -p fraktor-actor --test ticket669_spec` with only the initial tests on top of pre-implementation goal tip `1265984086f192b3169e95e48a7773348726c9b9` exited with code 101: 1 `E0407` because `Actor::post_stop_with_context` was undefined, and 2 `E0599` because `SupervisorStrategy::all_for_one` was undefined. TAKT's automated step failed to extract the input line from the previous response and reported `unclassifiable`. Running `verify_red.py` independently with the same saved response returned `expected_compile_error`, `red_recorded=true`, `original_cases=null`, and `excluded=0`.

The resumed run passed the target tests. Because TAKT could not read back the earlier `plan.md` to enter equivalence review, the saved diff was recovered and cross-checked against upstream and verified. Windowed retry allowances are tracked per sibling, and restart occurs when all siblings are permitted. The sender of the failed receive is passed only to the failed child; normal stop hooks receive dead letters. The existing `post_stop` is called from the default implementation of the added hook.

After review fixes, `cargo test -p fraktor-actor -p fraktor-testkit` passed 361 tests. Target `needs`, target and G0a–G0f rollups, 26 goal-document checks, `verify_green.py`, clippy, fmt, aislop, and syn-check also passed.

Review fixes ensured that supervision decisions are applied to all siblings before processing stops requested by hooks. The public API distinguishes bounded `RestartWindow::Within` from cumulative `RestartWindow::Unbounded`. The standard channel boundary provides monotonic time, and custom boundaries can supply a clock.
