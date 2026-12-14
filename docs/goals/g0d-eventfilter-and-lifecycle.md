# Goal G0d: EventFilter and first consumer (actor lifecycle)

English | [日本語](g0d-eventfilter-and-lifecycle.ja.md)

Status: Defined, not yet issued (2026-11-13). Start awaits owner approval.
Grounded in chapter 4 and issue 12 of the approved graph model proposal (`docs/decisions/fable-graph-model-proposal.md`).
Builds on the G0c execution record (PR #36, merge commit `8c3c63b`).

`kind: foundation` (foundation goal; run only 1 at a time)
`requires: [G0c]` (PR #36 merged into `main`, and `rollup.py --goal G0a` through `G0c` all exit with code 0; measured on 2026-11-13 against the ledger at `origin/main` `21346a3`)

## Upstream protocol dependency analysis (2026-11-13, derived from upstream sources separately from aggregate counts at owner direction)

The target spec group (Plans A, B, C and successors) was re-read from upstream protocol definitions. Most ordering is determined by dependencies. Only the entry order among 3 tracks (event plus hook convergence, `ask` and `pipeTo` completion, and mailbox) is independent of dependencies.

- Ported foundation: `tell` / `sender`, `watch` + `Terminated` (`executor_value.rs:183-189`), supervision restarts, `system.stop`, minimal `ask` (`ask_future.rs:99` `await_result`, panics on timeout; no `AskTimeoutException` value type or exposed `PromiseActorRef`), success path of `pipe_to` (same file `:125`), and the testkit probe suite. Absent across all crates (verified by search): `pre_start` / `post_stop` / `pre_restart`, `become`, `PoisonPill`, `LogEvent`, `EventBus` / `EventStream`, `EventFilter`, `Status.Failure`, `ActorSelection`, `Kill`, mailbox bounds, and `within` blocks.
- Event track definition order: `LogEvent` (`Logging.scala:724`, `Error` `:811`, `NoCause` `:840`, `Warning` `:864`) -> `EventFilter` predicates (`TestEventListener.scala:88`, `matches` `:97`, `object` `:176` with `apply[ClassTag]` `:193`, `error` `:208`, `warning` `:234`). `TestEventListenerSpec` sits on this layer (no `EventStream` required; tests predicates directly). General `EventBus` (`EventBus.scala:33`, `ActorEventBus` `:68`) -> `LoggingBus` (`Logging.scala:44`) -> `EventStream` (`EventStream.scala:34`, `Unsubscriber` is watch-based `:60` / `:86` / `:94`, started at `ActorSystem.scala:1070`) -> `TestEventListener` (`TestEventListener.scala:557`) and `intercept` / `filterEvents` / `filterException` (same file `:125-:140`, `testkit/package.scala:28` / `:50` / `:53`).
- `intercept` works by publishing `Mute` / `UnMute` to `eventStream`, and logger registration subscribes by exact match to each `Error` / `Warning` / `Info` / `Debug` class (`Logging.scala:206` `addLogger`, subscription `:229`). Therefore, the minimal stream for Plan A does not need `SubchannelClassification`. `SubchannelClassification` (`EventBus.scala:136`) is first required by class-hierarchy subscriptions in `EventStreamSpec`.
- Hook track (independent of events): `preStart` / `postStop` / `preRestart` / `postRestart` (`Actor.scala:599` / `:611` / `:625` / `:643`, including default delegation), `become` / `unbecome` (`ActorCell.scala:113` / `:129` / `:137`), `PoisonPill` (`Actor.scala:52`), and `Kill` / `ActorKilledException` (same file `:67` / `:177`).
- `ActorLifeCycleSpec` is the convergence point of both tracks (`filterException[ActorKilledException]` `:50` / `:85`, `EventFilter.intercept` `:137` / `:158`, `become(discardOld=false)` `:145`, `PoisonPill` `:138`, restart via `Kill`, test helper in `Supervisor.scala:20`). Ordering `TestEventListenerSpec` -> `ActorLifeCycleSpec` is fixed by dependencies. `HotSwapSpec` (7 cases, 1 `intercept` case `:129`) and `SupervisorMiscSpec` (6 cases, hooks + `Kill` + 2 `filterEvents` / `intercept` cases) follow downstream of Plan A.
- `AskSpec` (19) and `PipeToSpec` (10) complete `ask` / `pipeTo` and are independent of the other tracks. Five cases in `AskSpec` (`:131` / `:153` / `:169` / `:190` / `:211`) touch `EventStream.subscribe` only to observe `actorSelection` + `DeadLetter`. Failure delivery in `PipeToSpec` uses `Status.Failure` (`Actor.scala:325`).
- `ActorMailboxSpec` (33) covers the mailbox family (`Mailbox.scala:362` / `:653` / `:705` / `:1046`, config resolution in `Mailboxes.scala`) and is independent of all other tracks. Starting it waits on design decisions for bounds and overflow semantics.

## Single stage of work

1. **Porting**: Port the 2 target nodes from Pekko v1.7.1 to green (workflow `fraktor-porting-ng`).

(Unlike G0c, there is no renaming stage.)

## Target Nodes (explicit list, 2)

| Order | id | kind | Case count (actual) | needs.testkit |
|---|---|---|---|---|
| 1 | `testkit/src/test/scala/org/apache/pekko/testkit/TestEventListenerSpec.scala` | test | 9 | extends-pekko-spec, pekko-spec, implicit-sender, event-filter (no prerequisite flags) |
| 2 | `actor-tests/src/test/scala/org/apache/pekko/actor/ActorLifeCycleSpec.scala` | test | 7 | extends-pekko-spec, pekko-spec, test-actor, implicit-sender, default-timeout, expect-msg, expect-no-message, expect-terminated, event-filter (prerequisite flag: thread-sleep) |

Only a human may add or remove nodes.

## Dependency closure

- On 2026-11-13, using a temporary copy of the post-G0c ledger (`origin/main` `21346a3`), tagging the 2 nodes with `goal: G0d` and setting `provided_by: G0d` for `event-filter` in `capabilities.yaml` caused `check_needs.py --goal G0d` to exit with code 0 (needs closure OK; verified on 2026-11-13). Capabilities provided by G0a through G0c assume G0c is completed on `main`.
- Components to build (proposal chapter 4 shape):
  - Log event model: `Logging` `Error` / `Warning` (distinguishing cause, origin, and message). `TestEventListenerSpec` constructs events directly and tests them against `EventFilter` predicates.
  - `EventFilter`: classic `error()` / `warning()` and typed `EventFilter[T]`, including cause matching, `NoCause`, message matching, `intercept` with `occurrences`, and `filterException`.
  - `TestEventListener` and minimal event stream: the minimal subscribe / publish path needed for `intercept` to work. Defer general `EventBusSpec` and `EventStreamSpec` porting to a later goal; build only what `intercept` requires here.
  - Actor lifecycle: `preStart` / `postStop`, default `preRestart` / `postRestart` (delegating to `postStop` / `preStart`), and whether hooks run when no restart occurs. Upstream `preRestart` accepts `reason` and `message` (`Actor.scala:625`), while the ported `post_restart` does not pass failure as a value (note in `actor_trait.rs`). How to pass `reason` is left to the run's design judgment.
  - `context.become` (including stacking with `discardOld = false`) and clearing the behavior stack on restart.
  - `Supervisor` test helper on the testkit side (upstream places this helper in `actor-tests`; accepts child creation via `ask`).
  - `PoisonPill` and `system.stop`, plus `Kill` and `ActorKilledException` (`Actor.scala:52` / `:67` / `:177`). `ActorLifeCycleSpec` triggers restarts with `Kill` and suppresses logs with `filterException[ActorKilledException]`.
- The `"clear the behavior stack upon restart"` case in `ActorLifeCycleSpec` requires both `become` stacking and clearing on restart. Decide during the run's design phase whether a minimal implementation suffices or another mechanism is needed, and report the rationale.
- Continue following the interim execution runtime policy from issue 14 (custom executor, local queues within a shard, channels only at boundaries, replaceable boundary).

## Placement

- Place log event types (`Logging` `Error` / `Warning`, `Error.NoCause`, and origin representation) in `crates/fraktor-actor/src`. Because actor runtime operations (`Kill` failures, supervision restarts) emit events, placing these types in `fraktor-testkit` would introduce a cyclic regular dependency opposite `fraktor-testkit -> fraktor-actor`. Upstream also defines `LogEvent` in the actor module's `Logging.scala` (see the dependency analysis section).
- Place `EventFilter` and `TestEventListener` in `crates/fraktor-testkit/src`, referencing the actor crate's log event types (these are TestKit capabilities; `fraktor-actor` depends on `fraktor-testkit` only as a `dev-dependency`).
- Place the minimal event stream, lifecycle hooks, and `become` implementation in `crates/fraktor-actor/src`.
- Place `TestEventListenerSpec` tests in `crates/fraktor-testkit/tests/` (1 file per node).
- Place `ActorLifeCycleSpec` tests in `crates/fraktor-actor/tests/` (Plan C rule 3: `actor-tests` belong in the actor crate being verified, with `fraktor-testkit` as a `dev-dependency`).

## write_scope

- `crates/fraktor-testkit/**`
- `crates/fraktor-actor/**`
- Workspace root `Cargo.toml` and `Cargo.lock`
- `ledger/nodes.yaml`: only the 2 target nodes

If changes outside scope are required, stop and report.

## Completion criteria (machine-checkable)

- AC1: `cargo test -p fraktor-testkit` passes.
- AC2: `cargo test -p fraktor-actor` passes (`ActorLifeCycleSpec` passes, with no regressions in G0a through G0c).
- AC3: `uv run --with pyyaml python3 ledger/tools/rollup.py --ledger ledger/nodes.yaml --goal G0d` exits with code 0.
- AC4: Running the same rollup for `--goal G0a`, `--goal G0b`, and `--goal G0c` exits with code 0 for all three (no regressions).
- AC5: `uv run --with pyyaml python3 ledger/tools/check_needs.py --ledger ledger/nodes.yaml --capabilities ledger/capabilities.yaml --goal G0d` exits with code 0.
- AC6: The ledger diff after the issuance pre-processing commit is limited to the 2 target nodes.
- AC7: `cases.total` is recorded as actual counts for both nodes, along with `rust.crate` and `rust.test_file`.
- AC8: `cargo clippy --workspace --all-targets -- -D warnings` and `cargo fmt --all --check` pass.
- AC9: Submit the output as a draft PR with the 6-item completion report and stop there. Do not start the next goal.

## Non-goals

- Remaining layer 2 infrastructure (`TestLatch`, `awaitCond`, `receiveWhile` / `receiveN` / `receiveOne`, `within`, `TestActorRef`, `LogCapturing`, and similar APIs), except what the 2 target nodes require
- Porting general `EventBusSpec` and `EventStreamSpec` (hardening the minimal event stream is deferred to a later goal)
- `typed`, configuration system, or full log output (file / console output); only the log event model and what `intercept` requires
- Changing the ledger schema, marking nodes `do_not_port`, excluding cases, or changing `kind`
- Modifying `ledger/tools/`
- Touching default mailbox bounds or overflow semantics (undecided design question; `ActorMailboxSpec` will be ported in a separate goal after that decision)
- Bringing in code from the old `fraktor-rs` repository

## provider

Cloud models, as this is a foundation goal (issue 19). Effective concurrency is 1. The assignment is selected at issuance (default as of 2026-11-13 is `interim-ollama`).

## Ledger pre-processing at issuance (performed by manager together with the goal doc PR)

Run after G0c (PR #36) is merged into `main` (already completed as of 2026-11-13).

1. Change `goal: null` to `goal: G0d` for the 2 target nodes (2-line ledger diff only).
2. Change `provided_by: null` to `provided_by: G0d` for `event-filter` in `ledger/capabilities.yaml`.
3. Run the following checks to confirm:
   - `rollup.py --goal G0d` reports 2 nodes with status breakdown `{'unported': 2}` and exits with code 1.
   - `check_needs.py --goal G0d` exits with code 0.

## Assumptions and remaining risks

- A permanent mechanism for placing Pekko source files in the run worktree is in place (PR #28: `workflow_config.runtime.prepare` runs `tools/pekko-source/prepare_pekko_source.sh` before init and each step, preparing v1.7.1 [commit `9a54d12`] at `pekko/` under the worktree root). If a run stops because it cannot read the upstream source, the manager resumes using the same mechanism.
- The scope is 2 nodes and 16 cases, similar in size to G0c (2 nodes and 18 cases). `max_steps: 80` already completed cleanly in G0c.
- Differences between classic `EventFilter` `error()` / `warning()` and typed `EventFilter[T]` are tested directly by the 9 cases in `TestEventListenerSpec`. `intercept` semantics (counting `occurrences`, mismatch behavior) are exercised first by the consumer cases in `ActorLifeCycleSpec`.
- No prior design decision exists for the log event model (representation of `Error` / `Warning` and origin). Leave this to the run's design judgment and require rationale in the report.
- Case 7 of `ActorLifeCycleSpec` (context after termination) uses `CountDownLatch` and `after` / `pipeTo`. The run provides test-side helpers for this.
- Mailbox bounds and overflow semantics are out of scope for this goal (undecided design question).

## Commands for human verification after the run

```sh
cargo test -p fraktor-testkit
cargo test -p fraktor-actor
for g in G0a G0b G0c G0d; do uv run --with pyyaml python3 ledger/tools/rollup.py --ledger ledger/nodes.yaml --goal $g; done
uv run --with pyyaml python3 ledger/tools/check_needs.py --ledger ledger/nodes.yaml --capabilities ledger/capabilities.yaml --goal G0d
git diff 0df2656 -- ledger/   # Full ledger/ diff after the pre-processing commit (0df2656); must be limited to the 2 target nodes (AC6)
```

## Note (2026-11-14, added after G0e failure)

The `context.become` implementation listed under "Components to build" in this document was not implemented in production code. The G0d lifecycle test simulated `become` semantics by holding a stack in test-local actor state. Production implementation of `become` / `unbecome` is carried out in G0e.
