# Goal G0e: Complete become/unbecome and supervision convergence (HotSwapSpec and SupervisorMiscSpec)

English | [日本語](g0e-become-and-supervision.ja.md)

Status: Defined, not yet issued (2026-11-14). Start was decided when the owner instructed on 2026-11-14 to proceed with the original plan.
Grounded in chapter 4 of the approved graph model proposal (`docs/decisions/fable-graph-model-proposal.md`) and the upstream protocol dependency analysis in the G0d goal document (`docs/goals/g0d-eventfilter-and-lifecycle.md`), which records `HotSwapSpec` and `SupervisorMiscSpec` as downstream of Plan A.
Builds on the G0d execution record (PR #50, merge commit `3afdfb5`).

`kind: foundation` (foundation goal; run only 1 at a time)
`requires: [G0d]` (PR #50 merged into `main`, and `rollup.py --goal G0a` through `--goal G0d` all exit with code 0; measured on 2026-11-14 against the ledger at `origin/main` `6e1569f`)

## Upstream protocol dependency analysis (2026-11-14, derived by reading upstream Pekko v1.7.1 spec sources)

- `HotSwapSpec` (7 cases) verifies behavior stack semantics: `become` (replace) in the constructor, multiple `become` calls in the constructor, stacked `become` (`discardOld = false`) with `unbecome`, chained stacking and `unbecome`, hot-swapping via `become` during message processing, unwinding via `unbecome`, and resetting to the initial behavior upon restart. Only the final case uses `EventFilter.intercept` (`HotSwapSpec.scala:129`). Upstream `become` and `unbecome` live at `ActorCell.scala:113`, `:129`, and `:137`.
- Because the G0d lifecycle test simulated `become` semantics with a stack inside test actor state, `context.become` was not implemented in production code during G0d (confirmed on 2026-11-14 by grepping the worktree: 0 occurrences of `become` implementation in `crates/fraktor-actor/src`). G0e builds the actual production `become` / `unbecome` implementation: the behavior stack mechanism (placed in `ActorCell` and the executor), `unbecome`, constructor-time `become` taking effect before the first message, resetting the behavior stack on restart, and full stack semantics verification. In the first phase after resume, present a behavior stack design proposal to gauge scope before implementing.
- `SupervisorMiscSpec` (6 cases) is the convergence point of supervision and child management:
  1. Restarting crashed actors and their dispatchers under `Supervisor` with `OneForOneStrategy` (`maxNrOfRetries = 3`, `withinTimeRange = 5 seconds`). Child creation uses `ask`, 4 children are killed with `Kill`, restarts are counted with a `postRestart` latch, and responses to `status` are verified. Children specify `pinned-dispatcher` and `test-dispatcher` via `withDispatcher`, defined in the spec's configuration text.
  2. Creating a named child in the constructor, restarting on exception, and verifying via `EventFilter.intercept` and `expectMsg` that `preStart` is called twice.
  3. Re-creating a child with the same name as a terminated child: receiving `Terminated` via `watch`, stopping the child with `context.stop`, and creating a new child at the same path.
  4. Rejecting a child with the same name as a live child: verifying duplicate creation raises `InvalidActorNameException`.
  5. Re-creating a child inside the failure-handling strategy: overriding `handleChildTerminated` on `supervisorStrategy` and creating a new child with the same name as the terminated child.
  6. Receiving the failed child's `ActorRef` as `sender` inside the supervision strategy's `decider`, and verifying with `EventFilter` that `Kill` produces `ActorKilledException`.
- Ported foundation: `watch` and `Terminated`, supervision restarts, `system.stop`, minimal `ask` (`await_result` in `ask_future.rs`), testkit `Supervisor` helper (G0d), `preStart` / `postStop` and default `preRestart` / `postRestart` (G0d), `Kill` and `ActorKilledException` (G0d), and `EventFilter` / `filterEvents` (G0d).
- New work in G0e: production `become` / `unbecome` implementation and applying constructor-time `become`, child name registration semantics (`InvalidActorNameException` on duplicate live name, reuse allowed after termination), the `handleChildTerminated` hook, guaranteeing `decider` receives the failed child as `sender`, and specifying a dispatcher name corresponding to `Props.withDispatcher`.
- For dispatchers, because the reproduction scope of the configuration system (HOCON equivalent) is an undecided design question, G0e does not parse configuration text. Accept the dispatcher name programmatically and record it on the interim execution runtime. Do not reproduce `PinnedDispatcher` thread-pool semantics; case 1 checks restarts and responses, not dispatcher thread identity. Document this choice in the PR description as a porting-fidelity decision.
- Execution order: `HotSwapSpec` first, then `SupervisorMiscSpec`. All prerequisites for `HotSwapSpec` are ready, whereas `SupervisorMiscSpec` introduces more new surface area, so dependencies dictate this order.

## Single stage of work

1. **Porting**: Port the 2 target nodes from Pekko v1.7.1 to green (workflow `fraktor-porting-ng`).

## Target Nodes (explicit list, 2)

| Order | id | kind | Case count (approx.) | needs.testkit |
|---|---|---|---|---|
| 1 | `actor-tests/src/test/scala/org/apache/pekko/actor/HotSwapSpec.scala` | test | 7 | extends-pekko-spec, pekko-spec, implicit-sender, expect-msg, event-filter (no prerequisite flags) |
| 2 | `actor-tests/src/test/scala/org/apache/pekko/actor/SupervisorMiscSpec.scala` | test | 6 | extends-pekko-spec, pekko-spec, test-actor, default-timeout, expect-msg, event-filter (no prerequisite flags) |

Only a human may add or remove nodes. Case counts are ledger approximations; the run counts actual cases and records them in the ledger (same workflow as G0d).

## Placement

- Place `become` / `unbecome`, child name registration, and supervision strategy hooks in `crates/fraktor-actor/src`.
- Place both test nodes in `crates/fraktor-actor/tests/` (1 file per node, following the G0d rule that `actor-tests` live in the actor crate being verified).
- Place any needed testkit helpers in `crates/fraktor-testkit/src`.

## write_scope

- `crates/fraktor-actor/**`
- `crates/fraktor-testkit/**`
- Workspace root `Cargo.toml` and `Cargo.lock`
- `ledger/nodes.yaml`: only the 2 target nodes

If changes outside scope are required, stop and report.

## Completion criteria (machine-checkable)

- AC1: `cargo test -p fraktor-actor` passes.
- AC2: `cargo test -p fraktor-testkit` passes (no regressions in G0a through G0d).
- AC3: `uv run --with pyyaml python3 ledger/tools/rollup.py --ledger ledger/nodes.yaml --goal G0e` exits with code 0.
- AC4: Running the same rollup for `--goal G0a`, `--goal G0b`, `--goal G0c`, and `--goal G0d` exits with code 0 for all four (no regressions).
- AC5: `uv run --with pyyaml python3 ledger/tools/check_needs.py --ledger ledger/nodes.yaml --capabilities ledger/capabilities.yaml --goal G0e` exits with code 0.
- AC6: The ledger diff after the issuance pre-processing commit is limited to the 2 target nodes.
- AC7: `cases.total` is recorded as actual counts for both nodes, along with `rust.crate` and `rust.test_file`.
- AC8: `cargo clippy --workspace --all-targets -- -D warnings` and `cargo fmt --all --check` pass.
- AC9: Submit the output as a draft PR with the 6-item completion report and stop there. Do not start the next goal.

## Non-goals

- Reproducing a configuration system (HOCON equivalent) or reading dispatcher definitions from configuration text
- Reproducing dispatcher thread-pool semantics (such as dedicated threads for `PinnedDispatcher`)
- Porting general `EventBusSpec` and `EventStreamSpec` (planned for follow-up goal G0f)
- Default mailbox bounds and overflow semantics (undecided design question; `ActorMailboxSpec` will be ported in a separate goal after that decision)
- `typed`, changing the ledger schema, marking nodes `do_not_port`, excluding cases, or changing `kind`
- Modifying `ledger/tools/`
- Domain primitive migration (PR #56 is closed; deferred and out of scope for this goal)
- Bringing in code from the old `fraktor-rs` repository

## provider

Use strong models because this is a foundation goal (issue 19). Effective concurrency is 1. Follow the default assignment at issuance. The default on `main` is `interim-ollama`. Because Ollama Cloud hit its monthly usage cap on 2026-11-14, the primary checkout worktree switched uncommitted to `interim-dgx` (routing all roles to DeepSeek V4.1 Flash on DGX Spark); review the default once the cap resets on 2026-11-30.

## Ledger pre-processing at issuance (performed together with the goal doc PR)

1. Change `goal: null` to `goal: G0e` for the 2 target nodes (2-line ledger diff only).
2. No change to `ledger/capabilities.yaml` is needed; the 2 target nodes' needs are already closed by capabilities from G0b and `event-filter` from G0d.
3. Verified on 2026-11-14 against a temporary copy of the ledger at `origin/main` (`6e1569f`): `rollup.py --goal G0e` reports 2 nodes with status breakdown `{'unported': 2}` and exits with code 1, `check_needs.py --goal G0e` exits with code 0, and rollups for `--goal G0a` through `--goal G0d` all exit with code 0.

## Assumptions and remaining risks

- The permanent mechanism for placing Pekko source files in the run worktree is in place (PR #28: `tools/pekko-source/prepare_pekko_source.sh` prepares v1.7.1 [commit `9a54d12`] at `pekko/` under the worktree root).
- The scope is 2 nodes and 13 cases (approx.), smaller than G0d (2 nodes and 16 cases).
- Case 1 of `SupervisorMiscSpec` uses `CountDownLatch`; the run provides a test-side helper (same handling as case 7 of G0d).
- `become` / `unbecome` does not exist in production code (confirmed on 2026-11-14); G0e implements it in production code from scratch.

## Commands for human verification after the run

```sh
cargo test -p fraktor-actor
cargo test -p fraktor-testkit
for g in G0a G0b G0c G0d G0e; do uv run --with pyyaml python3 ledger/tools/rollup.py --ledger ledger/nodes.yaml --goal $g; done
uv run --with pyyaml python3 ledger/tools/check_needs.py --ledger ledger/nodes.yaml --capabilities ledger/capabilities.yaml --goal G0e
```
