# Goal G0b: TestKit seed and minimal actor core

English | [日本語](g0b-testkit-seed.ja.md)

Status: Defined, not yet issued (2026-11-12). Grounded in chapters 3 and 4 of the approved graph model proposal (`docs/guides/porting-rules.md`) and issues 12, 14, and 19.
Decisions A through E were approved as recommended by the project owner on 2026-11-12 (see "Approved decisions" below).

`kind: foundation` (foundation goal; run only 1 at a time)
`requires: [G0a]` (completed; PR #10, `3d6ae5b`; `rollup.py --goal G0a` exits with code 0)

## Target Nodes (explicit list, 4)

| Order | id | kind | Case count (approx.) | needs.testkit |
|---|---|---|---|---|
| 1 | `testkit/src/test/scala/org/apache/pekko/testkit/DefaultTimeoutSpec.scala` | test | 1 | test-kit, default-timeout |
| 2 | `testkit/src/test/scala/org/apache/pekko/testkit/ImplicitSenderSpec.scala` | test | 1 | test-kit, test-actor, implicit-sender |
| 3 | `testkit/src/test/scala/org/apache/pekko/testkit/TestActorsSpec.scala` | test | 2 | extends-pekko-spec, pekko-spec, test-actor, implicit-sender, expect-msg |
| (with 3) | `testkit/src/test/scala/org/apache/pekko/testkit/PekkoSpec.scala` | fixture (updated by a human during pre-processing) | 0 | pekko-spec, test-kit |

Only a human may add or remove nodes.

## Dependency closure

- All `needs` across the 4 nodes are capabilities marked `provided_by: G0b` in `capabilities.yaml`. `check_needs.py --goal G0b` was verified to exit with code 0 (needs closure OK) on a temporary copy of the tagged ledger.
- Layer 2 and higher capabilities (`EventFilter`, `TestProbe`, `expectNoMessage`, `within`, `awaitCond`, and similar APIs) are not used.
- Components to build (minimal actor core and TestKit seed):
  - `ActorSystem` creation and shutdown (`terminate`)
  - `Props`, `actorOf`, sending to `ActorRef` (`tell`), and `sender`
  - `TestKit` / `TestKitBase`, `testActor`, `ImplicitSender`, `DefaultTimeout`, and `expectMsg`
  - `TestKitSettings` and `TestActors` (`echoActorProps`, `forwardActorProps`)
- The execution runtime follows the interim policy from issue 14: build a custom executor using local queues within a shard and channels only at boundaries. Make the boundary implementation replaceable through a trait, with 1 implementation sufficient for now. Details of how `expectMsg` waits (such as the test thread receiving from a boundary channel with a timeout) are decided and reported during the run's design phase. Final runtime selection happens after vertical-slice measurements, not in G0b.

## Approved decisions (2026-11-12)

- **A. Handling fixtures**: A human changes `PekkoSpec`'s `kind` to `fixture` during issuance pre-processing. The run builds `PekkoSpec` as prerequisite infrastructure for `TestActorsSpec` (a triage bootstrap condition). Once `TestActorsSpec` turns green, the same ledger update records `PekkoSpec` as green (for a fixture, "ported" is treated as equivalent to green). Do not run `PekkoSpec` as a standalone node through `verify_red`.
- **B. Scope of `PekkoSpec` port**: Port only the parts required for G0b. Defer the items listed under "Parts of `PekkoSpec` not ported" to later goals. Completing this subset counts as "ported".
- **C. Placement**: Place `PekkoSpec` as a public module in `fraktor-testkit`'s `src` (because 114 classes in `actor-tests` use it via `dev-dependency`).
- **D. `no_std`**: Leave undecided and proceed without requiring `no_std` for G0b. `fraktor-testkit` may be `std`-only.
- **E. Settings**: `TestKitSettings` stores the defaults from Pekko's `testkit/src/main/resources/reference.conf` as constants (`timefactor` 1.0, `single-expect-default` 3s, `expect-no-message-default` 100ms, `default-timeout` 5s, `filter-leeway` 3s). Do not build a HOCON or other configuration system. The scope of configuration reproduction will be decided in a later goal.

### Parts of `PekkoSpec` to port

- Structure corresponding to `TestKit` (`TestKitBase`) inheritance, plus `ActorSystem` creation and termination
- `beforeAll` / `afterAll` flow and the `atStartup`, `beforeTermination`, and `afterTermination` hooks
- Access to `testKitSettings`

### Parts of `PekkoSpec` not ported (deferred to later goals)

- `WatchedByCoroner`, `startCoroner` / `stopCoroner`, and `expectedTestDuration`
- `muteDeadLetters` (depends on `EventFilter` / `Mute`, layer 2)
- `spawn` (depends on dispatcher lookup and `Future`)
- `log` (`LoggingAdapter`)
- Constructors accepting `Config`, `String`, or `Map`, along with `PekkoSpec.testConf` and `mapToConfig`
- `resourcePath` and `normalizedPath`
- `ScalaFutures` `patience` and `classEqualityConstraint` / `setEqualityConstraint` for `TypeCheckedTripleEquals`

## Placement

- Create 1 new crate: `crates/actor-testkit/bundle` (Plan C rule 1).
- Place the 3 tests in `crates/actor-testkit/bundle/tests/`, with 1 file per node (Plan C rule 3).
- Place `PekkoSpec` as a public module in `crates/actor-testkit/bundle/src/`.
- Place the minimal actor core and executor inside `crates/actor/bundle` (following the `kernel` / `adaptor` phase 1 layout).

## write_scope

- `crates/actor-testkit/bundle/**`
- `crates/actor/bundle/**` (must not break existing `ActorPath` or G0a tests)
- Workspace root `Cargo.toml` (adding `members`) and `Cargo.lock`
- `ledger/nodes.yaml` (only the entries for the 4 target nodes)

## Completion criteria (machine-checkable)

- AC1: `cargo test -p fraktor-testkit` passes.
- AC2: `cargo test -p fraktor-actor` passes (no regressions in G0a).
- AC3: `uv run --with pyyaml python3 ledger/tools/rollup.py --ledger ledger/nodes.yaml --goal G0b` exits with code 0.
- AC4: `uv run --with pyyaml python3 ledger/tools/rollup.py --ledger ledger/nodes.yaml --goal G0a` exits with code 0.
- AC5: `uv run --with pyyaml python3 ledger/tools/check_needs.py --ledger ledger/nodes.yaml --capabilities ledger/capabilities.yaml --goal G0b` exits with code 0.
- AC6: The ledger diff after the issuance pre-processing commit is limited to the 4 target nodes.
- AC7: `cases.total` is recorded as actual counts for all 4 nodes (upstream estimate: 1 / 1 / 2 / 0). `rust.crate` and `rust.test_file` are also recorded (`PekkoSpec`'s `test_file` points to the fixture's `src` path).
- AC8: The executor matches the interim policy, evidenced by a boundary-replacement trait with 1 implementation in code and the run report.
- AC9: All in-workflow mechanical checks, the equivalence review, and `legacy-workflow/workflows/rules/pekko-coding-rules.md` checks (including the ban on anemic models) pass.
- AC10: Submit the output as a draft PR with the 6-item completion report and stop there. Do not start G0c.

## Non-goals

- `TestProbe`, `expectNoMessage`, `ask`, `watch`, child actor restarts, and `AutoPilot` (handled in G0c)
- `EventFilter`, `Coroner`, logging, HOCON configuration system, and `typed`
- Creating crates other than `fraktor-testkit`, changing the ledger schema, or modifying `legacy-workflow/` or `ledger/tools/`
- Marking nodes as `do_not_port`, excluding cases, or modifying status of nodes outside this goal
- Bringing in code from the old `fraktor-rs` repository
- If changes outside `write_scope` become necessary, stop and report

## provider

Cloud models, as this is a foundation goal (issue 19). Effective concurrency is 1. While Codex is at its usage limit (expected recovery 2026-11-17), use the `interim-claude` assignment in `legacy-workflow/runtime.yaml`.

## Ledger pre-processing at issuance (performed by a human)

1. Change `PekkoSpec` from `kind: test` to `kind: fixture` (Decision A; human-only operation).
2. Change `goal: null` to `goal: G0b` for the 4 target nodes.
3. Keep the ledger diff to those 5 lines only (1 `kind` line and 4 `goal` lines).

To verify, confirm that the following commands report 4 nodes with status breakdown `{'unported': 4}` and exit 1 (all unported is expected before issuance), and that needs closure exits 0:

```sh
uv run --with pyyaml python3 ledger/tools/rollup.py --ledger ledger/nodes.yaml --goal G0b
uv run --with pyyaml python3 ledger/tools/check_needs.py --ledger ledger/nodes.yaml --capabilities ledger/capabilities.yaml --goal G0b
```

Only a human may remove or reassign tags (such as on cancellation).

## Assumptions and remaining risks

- The run must be able to read Pekko v1.7.1 source files (`pekko/` or the backward-compatible `../pekko`).
- It is unverified whether `pekko-porting-ng`'s `max_steps: 80` is enough for 4 nodes (effectively 3 node invocations). Review the step count consumed by G0a and let a human adjust if needed.

## Commands for human verification after the run

```sh
cargo test -p fraktor-testkit
cargo test -p fraktor-actor
uv run --with pyyaml python3 ledger/tools/rollup.py --ledger ledger/nodes.yaml --goal G0b
uv run --with pyyaml python3 ledger/tools/rollup.py --ledger ledger/nodes.yaml --goal G0a
uv run --with pyyaml python3 ledger/tools/check_needs.py --ledger ledger/nodes.yaml --capabilities ledger/capabilities.yaml --goal G0b
git diff --stat ledger/nodes.yaml
```
