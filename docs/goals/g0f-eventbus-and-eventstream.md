# Goal G0f: Complete EventBus and EventStream (EventBusSpec and EventStreamSpec)

English | [日本語](g0f-eventbus-and-eventstream.ja.md)

Status: Defined, not yet issued (prepared on 2026-11-14). Start was approved by the owner on 2026-11-15, contingent on completing prerequisite G0e.
Grounded in the G0e goal document (`docs/goals/g0e-become-and-supervision.md`), which listed porting general `EventBusSpec` and `EventStreamSpec` as a non-goal for G0e and planned it for follow-up goal G0f.
Builds on the G0e execution record.

`kind: foundation` (foundation goal; run only 1 at a time)
`requires: [G0e]` (G0e output merged into `main`, and `rollup.py --goal G0a` through `--goal G0e` all exit with code 0; as of 2026-11-15, a resumed G0e run is in progress on Ollama Cloud)

## Upstream protocol dependency analysis (2026-11-14, derived by reading upstream Pekko v1.7.1 spec sources)

- `EventBusSpec` (approx. 16 cases) combines an abstract test suite and 3 concrete bus implementations in 1 file. The abstract suite has 13 cases covering subscribe and unsubscribe outcomes, rejecting duplicate subscriptions and duplicate unsubscriptions for the same subscriber, multiple subscribers, publishing with no subscribers, single and multiple deliveries to a single subscriber, delivery only to intended subscribers, and non-delivery after unsubscribing. The 3 concrete buses are:
  - `LookupEventBus` (`LookupClassification`): maps each event to 1 classifier and looks up subscribers by classifier key.
  - `ScanningEventBus` (`ScanningClassification`): scans classifiers in order and matches them with a predicate (`matches`).
  - `ActorEventBus` (`ActorClassifier` and `ManagedActorClassification`): uses `ActorRef` as the classifier and delivers via `tell`. Adds 3 cases verifying automatic unsubscription when a managed subscriber terminates, retaining subscriptions when the classifier actor terminates, and removing the watch once all subscriptions are removed, including exact `system.eventStream` `Debug` log messages (`"actor ... has terminated, unsubscribing it from ..."` and `"unregistered watch of ... in ..."`).
- `EventStreamSpec` (17 cases) verifies `EventStream` (`LoggingBus`, layering `SubchannelClassification` on top of `EventBus`). Its core is subchannel semantics over class and trait hierarchies: subscriptions to a parent class or trait receive events of child types, and the classification index updates across `subscribe`, `unsubscribe`, and `publish`, verified against hierarchies defined in the test (`A`, `B2`, `B3`, `C` and `T`, `AT`, `ATT`, `BT`, `BTT`, `CC`, `CCATBT`). It also tests log level management (`setLogLevel` and delivery at each level), `UnhandledMessage` `Debug` logs (`"unhandled message from ..."`), `TerminatedUnsubscriber` semantics (auto-unsubscribing terminated subscribers, immediate unsubscription of an already-terminated actor, rejecting double initialization, unwatching on unsubscribe, and `Debug` log text), and rejecting a `null` subscriber.
- The key Rust mapping point and central design question for this goal is the classifier model. Rust has no Scala runtime class hierarchy (`Class.isAssignableFrom` and trait inheritance). Model classifiers as types with explicitly registered supertype relationships. Because the test defines its own hierarchy, having test code declare supertype relationships is closest to upstream semantics. In the first phase of implementation, present a design proposal for the classifier and subchannel model before coding.
- Ported foundation: `Logging` value types (`log_event`, `log_level`, `event_sink` under `crates/actor/bundle/src/kernel/actor/Logging/`), `EventFilter` and `TestEventListener` (G0d, testkit side), `watch` and `Terminated` (G0c), `TestProbe` (G0c), and `fishForMessage` (G0c). `EventBus` and `EventStream` core implementations, `LoggingBus`, and the subchannel index do not yet exist on `main` (verified on 2026-11-14 against `origin/main` `4359cef`).
- New work in G0f: the full `EventBus` classification suite (`LookupClassification`, `ScanningClassification`, `SubchannelClassification`, `ActorEventBus`, and `ManagedActorClassification`), `EventStream` (`LoggingBus`, log level management, starting default loggers, `UnhandledMessage` handling), `TerminatedUnsubscriber` (termination monitoring, automatic unsubscription, and `Debug` logs), wiring `ActorSystem`'s `eventStream`, and testkit's `within`.
- About `within`: `EventStreamSpec` uses testkit's `within`, which is not yet implemented (verified absent across all crates on `origin/main` on 2026-11-14). Implement it in `crates/actor-testkit/bundle` in this goal and set `provided_by: G0f` for `within` in `ledger/capabilities.yaml` (same pattern as `expect-no-message` in G0c and `event-filter` in G0d).
- About configuration: upstream configures loggers, log levels, and debug flags via configuration text, but the reproduction scope of the configuration system (HOCON equivalent) is an undecided design question, so this goal does not parse configuration text. Even upstream toggles `EventStream` debug mode via a constructor argument, so accept it programmatically and configure default system loggers programmatically as well. Document this choice in the PR description as a porting-fidelity decision.
- About `null` handling (decided by the owner on 2026-11-15): 2 cases in `EventStreamSpec` verify that a `null` subscriber is rejected with `IllegalArgumentException`. Map `null` to `None` in Rust. Represent the subscriber input as `Option` and reject `None` in a form equivalent to upstream's `IllegalArgumentException`. Port both cases by passing `None` to verify rejection; do not exclude them. Show the concrete `Option`-accepting API shape in the first-phase design proposal.
- `depends_on_impl.modules` in the ledger is empty for both target nodes (not extracted by seed). Populate it during the run, as done when resuming G0e.
- Execution order: `EventBusSpec` first, then `EventStreamSpec`. Because `EventStream` layers `LoggingBus` and subchannels on top of `EventBus` classification, dependencies dictate this order.

## Single stage of work

1. **Porting**: Port the 2 target nodes from Pekko v1.7.1 to green (workflow `fraktor-porting-ng`).

## Target Nodes (explicit list, 2)

| Order | id | kind | Case count (approx.) | needs.testkit |
|---|---|---|---|---|
| 1 | `actor-tests/src/test/scala/org/apache/pekko/event/EventBusSpec.scala` | test | 16 | extends-pekko-spec, pekko-spec, test-actor, expect-msg, expect-no-message, test-probe, expect-terminated, fish-for-message |
| 2 | `actor-tests/src/test/scala/org/apache/pekko/event/EventStreamSpec.scala` | test | 17 | extends-pekko-spec, pekko-spec, test-actor, expect-msg, expect-no-message, test-probe, expect-terminated, within, await-assert, fish-for-message |

Only a human may add or remove nodes. Case counts are ledger approximations; the run counts actual cases and records them in the ledger (same workflow as G0d). Because `EventBusSpec` shares an abstract suite across 3 concrete buses in 1 file, the run determines and records the actual count.

## Placement

- Place `EventBus`, `EventStream`, and `TerminatedUnsubscriber` implementations in `crates/actor/bundle/src`.
- Place both test nodes in `crates/actor/bundle/tests/` (1 file per node, following the G0d rule that `actor-tests` live in the actor crate being verified).
- Place `within` in `crates/actor-testkit/bundle/src`.

## write_scope

- `crates/actor/bundle/**`
- `crates/actor-testkit/bundle/**`
- Workspace root `Cargo.toml` and `Cargo.lock`
- `ledger/nodes.yaml`: only the 2 target nodes
- `ledger/capabilities.yaml`: only the `provided_by` field of `within`

If changes outside scope are required, stop and report.

## Completion criteria (machine-checkable)

- AC1: `cargo test -p fraktor-actor` passes.
- AC2: `cargo test -p fraktor-testkit` passes (no regressions in G0a through G0e).
- AC3: `uv run --with pyyaml python3 ledger/tools/rollup.py --ledger ledger/nodes.yaml --goal G0f` exits with code 0.
- AC4: Running the same rollup for `--goal G0a` through `--goal G0e` exits with code 0 for all five (no regressions).
- AC5: `uv run --with pyyaml python3 ledger/tools/check_needs.py --ledger ledger/nodes.yaml --capabilities ledger/capabilities.yaml --goal G0f` exits with code 0.
- AC6: The ledger diff after the issuance pre-processing commit is limited to the 2 target nodes and the `within` entry in `capabilities.yaml`.
- AC7: `cases.total` is recorded as actual counts for both nodes, along with `rust.crate` and `rust.test_file`.
- AC8: `cargo clippy --workspace --all-targets -- -D warnings` and `cargo fmt --all --check` pass.
- AC9: Submit the output as a draft PR with the 6-item completion report and stop there. Do not start the next goal.

## Non-goals

- Reproducing a configuration system (HOCON equivalent) or reading loggers and log levels from configuration text
- Porting the typed `EventStreamSpec` (a separate node in `actor-typed-tests`)
- Default mailbox bounds and overflow semantics (undecided design question; `ActorMailboxSpec` will be ported in a separate goal after that decision)
- Changing the ledger schema, marking nodes `do_not_port`, excluding cases, or changing `kind` (the 2 `null` cases are ported via `None` per the owner's decision above and are not excluded)
- Modifying `ledger/tools/`
- Domain primitive migration (PR #56 is closed; deferred and out of scope for this goal)
- Bringing in code from the old `fraktor-rs` repository

## provider

Use strong models because this is a foundation goal (issue 19). Effective concurrency is 1. Follow the default assignment at issuance. Because this is a foundation goal, the issuer selects an assignment whose profile uses strong models for planning, design, and review roles.

## Ledger pre-processing at issuance (performed together with the goal doc PR)

1. Change `goal: null` to `goal: G0f` for the 2 target nodes (2-line ledger diff only).
2. Change `provided_by: null` to `provided_by: G0f` for `within` in `ledger/capabilities.yaml` (1-line diff only).
3. Verified on 2026-11-14 against a temporary copy of the ledger at `origin/main` (`4359cef`): after pre-processing, `rollup.py --goal G0f` reports 2 nodes (`unported: 2`) and exits with code 1, and `check_needs.py --goal G0f` exits with code 0. Without pre-processing, `check_needs.py` exits with code 1 because `within` is unsatisfied. Rollups for `--goal G0a` through `--goal G0d` all exit with code 0, while `--goal G0e` exits with code 1 because it is still running.

## Assumptions and remaining risks

- The permanent mechanism for placing Pekko source files in the run worktree is in place (PR #28: `tools/pekko-source/prepare_pekko_source.sh` prepares v1.7.1 [commit `9a54d12`] at `pekko/` under the worktree root).
- The scope is 2 nodes and 33 cases (approx.), larger than G0e (13 cases). This goal builds the event subsystem nearly from scratch, so the classifier model design will determine overall complexity.
- Handling of the 2 `null` cases in `EventStreamSpec` is decided (port by mapping to `None` as described above).

## Commands for human verification after the run

```sh
cargo test -p fraktor-actor
cargo test -p fraktor-testkit
for g in G0a G0b G0c G0d G0e G0f; do uv run --with pyyaml python3 ledger/tools/rollup.py --ledger ledger/nodes.yaml --goal $g; done
uv run --with pyyaml python3 ledger/tools/check_needs.py --ledger ledger/nodes.yaml --capabilities ledger/capabilities.yaml --goal G0f
```
