# FSM verification for #2474

The [requirements ledger](links.yaml) links each scenario to its Quint runs and Rust replays. Rust replays runs and random walks of the correct model. For negative controls, it performs the same operations and checks where the first observation differs from the value the mutant specifies.

## Full verification and negative controls

The registrations in `quint-verify/` define how to verify the correct model. For each changed specification, `bash scripts/check_pr.sh` checks the invariant up to the registered Full step bound.

| Spec | Full steps | Time on spark2 |
| --- | ---: | ---: |
| `fsm_logging` | 7 | 4.268 s |
| `fsm_timer_boundaries` | 6 | 4.517 s |
| `fsm_failed_initialize_timers` | 12 | 5.513 s |

The table shows the times that Quint 0.35.0 and Apalache 0.62.4 reported with `[ok]` at commit `7aff99929ac4df5a6951860057f55df8d8696228`. These times exclude waiting and container startup. The 12 mutants took between 3.478 and 4.151 seconds to violate their target invariants.

The existing `fsm_timing` model used the same Full bound as main `2dd20be5e1`, namely 6 steps. On AMD, verification took 43.702 seconds. On spark2, it took 76.352 seconds. This change excludes that model and its registration. Do not use the difference between hosts to estimate verification times for the added models.

Each mutant below selects a faulty version of a transition from the correct `step`. For each row, pass the spec name, step, invariant, and Full step bound to the following command. Check that the output includes `[violation]` and names the target invariant.

```sh
heavy-queue-quint-verify -- --main "$spec" --step "$step" \
  --invariant "$invariant" --max-steps "$full_steps" \
  "crates/actor/bundle/specs/$spec.qnt"
```

| Gap | Spec | Mutant run | Verification step | Broken invariant |
| --- | --- | --- | --- | --- |
| GAP-FSM-002 | `fsm_logging` | `bugIgnoresDebugSettingTest` | `stepIgnoresDebug` | `debugLinesMatchSettings` |
| GAP-FSM-003 | `fsm_logging` | `bugReadsNewestFirstTest` | `stepReadsNewest` | `rollingLogKeepsLatestBeforeHandling` |
| GAP-FSM-005 | `fsm_timer_boundaries` | `bugSingleStaysInTableTest` | `stepSingleTable` | `singleLeavesTable` |
| GAP-FSM-005 | `fsm_timer_boundaries` | `bugSingleFiresTwiceTest` | `stepSingleDuplicate` | `singleFiresOnce` |
| GAP-FSM-005 | `fsm_timer_boundaries` | `bugRepeatLeavesTableTest` | `stepRepeatTable` | `repeatStaysInTable` |
| GAP-FSM-005 | `fsm_timer_boundaries` | `bugNamedInheritsSenderTest` | `stepWrongSender` | `namedDispatchMatches` |
| GAP-FSM-006 | `fsm_timer_boundaries` | `bugLongNamedArmsTest` | `stepLongNamed` | `longNamedNeverArms` |
| GAP-FSM-006 | `fsm_timer_boundaries` | `bugStateDelayCheckedEarlyTest` | `stepEarlyState` | `stateAppliedBeforeDelayCheck` |
| GAP-FSM-007 | `fsm_timer_boundaries` | `bugStopLeavesNamedDeadlineTest` | `stepStopNamed` | `stoppedNeverArms` |
| GAP-FSM-007 | `fsm_timer_boundaries` | `bugStopLeavesStateDeadlineTest` | `stepStopState` | `stoppedNeverFires` |
| GAP-FSM-008 | `fsm_failed_initialize_timers` | `bugKeepsTimersTest` | `stepKeepsEarlier` | `failedInitializeKeepsOnlyLaterTimers` |
| GAP-FSM-008 | `fsm_failed_initialize_timers` | `bugStopEndsLaterTimersTest` | `stepClearsLater` | `failedInitializeKeepsOnlyLaterTimers` |

## Upstream and Rust observations

- GAP-FSM-002 and GAP-FSM-003 correspond to `FSMActorSpec.scala:263-333`. `FSM.scala:963-1023` shows how the FSM reads settings, records events before processing, and orders log entries. The Rust replay captures the debug lines that EventStream emits and the history that the state function reads from `get_log()` and sends in its reply.
- GAP-FSM-005 corresponds to `FSMTimingSpec.scala:77-100,131-140`. The default arguments in `FSM.scala:141-150,822-833` and `Scheduler.scala:151-158,291-298,355-358`, together with the handling of noSender in `ActorCell.scala:615-619`, determine the sender. The Rust replay checks the timer table, scheduler reservations, and the sender the target FSM sees when it processes the message.
- GAP-FSM-006 follows the upstream implementation. `LightArrayRevolverScheduler.scala:248-253` checks the limit. `FSM.scala:596-605` adds a named timer to the table only after the reservation succeeds. `FSM.scala:886-912` reserves the state timer only after sending transition notifications and updating the state. The Rust replay checks reservations at the limit and 1 tick above it, transition notifications, state, and exceptions.
- GAP-FSM-007 corresponds to `FSMActorSpec.scala:224-261` and `FSMTimingSpec.scala:55-62`. `FSM.scala:924-945` cancels reservations on stop. The Rust replay checks the named timer reservation immediately after the stop and the dead letters when the virtual clock reaches both deadlines after the stop.
- GAP-FSM-008 follows the upstream implementation. An undefined initial state triggers termination in `FSM.scala:700-702,885-890`. `FSM.scala:933-945` cancels the timers active at that point and records the stop reason. Subsequent starts and cancellations in `FSM.scala:593-618` still take effect. Because the stop reason is already recorded, a second termination in `FSM.scala:924-945` skips cancellation. The Rust replay reads the reservations at the end of construction and after the stop.
