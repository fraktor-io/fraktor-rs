# Porting record for StashSpec and StashBufferTest (#1295)

English | [日本語](./issue-1295-stash-specs.ja.md)

Status: record for the #1295 PR. The overall plan is `docs/design/actor-typed-plan.md` (hereafter "the plan"), the `StashBuffer` design is `docs/design/issue-1200-actor-typed-t0a.md`, and the precedent for handling deferred cases is PR #1327 for #1273 (recorded in `docs/design/issue-1273-behavior-actor-context-specs.md`, which landed in #1327).

Pinned revision: Pekko v2.0.0 `9fbd2283b1cf`.

## Conclusion

(Addendum, completion of #1295) Ported the remaining 8 cases (the T4, T5 and T3, T4, T5 rows in the table) to `stash_spec.rs`; all 19 cases pass and `StashSpec` is marked green in the ledger. Two upstream divergences surfaced during porting and were fixed in the same change.

- Supervision log format: upstream logs `Supervisor <class name> saw failure[ [count]]: <getMessage>` (`Supervision.scala:103-107`; count is included only for backoff, `:359-360`). Fraktor previously logged custom text such as `Supervisor saw failure, restarting: ...`. Updated `FailureMatcher::log_failure` to match upstream, with the three supervisors passing their class names (`StopSupervisor`, `ResumeSupervisor`, `RestartSupervisor`). `failure during PreRestart` is logged without the supervisor prefix, matching upstream.
- Panic payload message: `ActorError` captured from a panic previously reported `<panic>`. Added `WeakActorSystem::describe_failure` in kernel reading the system's `FailureDescriptions`, wired through `ActorLogger::describe_failure` (`KernelActorLogger` queries the system), so supervision logs and cause type names match upstream `getMessage` and class names.

For the 2 "slow stopping child" cases, upstream blocks the child in `PostStop` on a `CountDownLatch` and releases it from the test thread. Because the test kit drives the system on the test thread, a latch would also block the thread releasing it. Matching `timer_spec.rs`, the child sleeps for a fixed interval (200ms) in `PostStop`. As upstream does, the tests assert that `get-current` receives `current-00` from the restarted behavior and that the stash is empty; because the system runs on a single thread, they do not directly prove that `get-current` passed through the supervisor's stash (supervisor stash ordering is covered by `receiveWhileRestarting` and `childTerminated` in `typed_supervision.qnt`).

The divergence where the parent user guardian logs `TypedActorFailedError` a second time on stop-supervision failure requires changes in `internal/adapter/` and was split into #2278.

`StashBufferTest` remains folded into `StashBufferSpec` per the owner decision on 2026-12-06. Verified the 2 approved `excluded` entries in the ledger and their 2 target tests (`a_stash_buffer_must_process_elements_in_the_right_order` and `a_stash_buffer_must_answer_exists_and_contains_correctly` in `stash_buffer_spec.rs`), with no changes needed.

Formal verification extended `crates/actor-typed/kernel/specs/interface/stash_unstash_failure_contract.qnt` with resume transitions (`resumeFailure`, `crashResume`, `failErrorResume`), remaining stash count (`stashed`), and invariants `resumeAsPekko`, `stashKeepsTheRest`, and `restartEmptiesStash`. The MBT (`stash_unstash_failure_mbt_test.rs`) constructs restart and resume with `Behaviors::supervise` and the stash with `Behaviors::with_stash` on the initial behavior, and adds 3 negative controls (resume ignores preserved behavior, resume drops the stash, and restart retains the old stash).

(Addendum, #1394) Group T1 (#1394) added typed `ActorSystem`, `ActorTestKit`, and `TestProbe`, and ported the 8 cases waiting only on T1 in the table below to `crates/actor-typed-testkit/bundle/tests/stash_spec.rs`. The remaining 11 cases waited on #1397 (T4), #1395 (T5), and #1396 (T7). The remainder of this section records the state at the time of the initial PR.

None of the 19 cases in `scaladsl/StashSpec` are ported in the initial PR. Every case spawns actors in a live system and verifies them with `TestProbe`, and typed does not yet have a system, `TestProbe`, or `Behaviors.supervise`. Rewriting them to `BehaviorTestKit` would test the stub context rather than a real actor cell. Matching `ActorContextSpec` in #1273, they are left unrewritten with their waiting groups and reasons recorded in the ledger (operations decision, 2026-12-06).

`javadsl/StashBufferTest` (2 cases) is folded into Scala `StashBufferSpec` by owner decision (2026-12-06). Both cases are recorded in ledger `cases.excluded` (category: folded by design), and because the target is green, the node is marked green.

## StashSpec cases and waiting groups

Upstream runs 2 cases from `AbstractStashSpec` under both `ImmutableStashSpec` (functional behavior) and `MutableStashSpec` (`AbstractBehavior`). The ledger estimate of 19 counts each of those 2 cases once. When ported, each case test runs both variants just like `BehaviorSpec`. Because fraktor has no `AbstractBehavior`, the Mutable variant is written as a type implementing `ExtensibleBehavior`.

| Case (`StashSpec.scala` line) | Requirements beyond the system | Waiting group |
|:--|:--|:--|
| support unstash all (221) | | T1 |
| support unstash a few at a time (242) | Interleaving of self-sent `Unstash` and external `Msg` in the mailbox | T1 |
| work with initial Behaviors.same (331) | | T1 |
| work with intermediate Behaviors.same (349) | | T1 |
| work with supervised initial Behaviors.same (371) | `supervise(..).onFailure(stop)` | T4 |
| work with supervised intermediate Behaviors.same (394) | `supervise(..).onFailure(stop)` | T4 |
| work with Behaviors.same when switching Behavior while unstashing one (419) | | T1 |
| signal PostStop to the latest unstashed behavior on failure (477) | Stopping on unsupervised failure, `LoggingTestKit` | T1, T5 |
| signal PostStop to the latest unstashed behavior on failure with stop supervision (483) | `supervise(..).onFailure(stop)`, `LoggingTestKit` | T4, T5 |
| signal PreRestart to the latest unstashed behavior on failure with restart supervision (517) | `restart`, `LoggingTestKit` | T4, T5 |
| signal PreRestart ... with restart supervision and slow stopping child (527) | `restart`, supervisor stash while waiting for child stop, `LoggingTestKit` | T4, T5 |
| signal PreRestart ... with backoff supervision (539) | `restartWithBackoff`, `LoggingTestKit` | T3, T4, T5 |
| signal PreRestart ... with backoff supervision and slow stopping child (553) | `restartWithBackoff`, waiting for child stop, `LoggingTestKit` | T3, T4, T5 |
| handle resume correctly on failure unstashing (565) | `resume`, `LoggingTestKit` | T4, T5 |
| be possible in combination with setup (612) | | T1 |
| deal with unhandled the same way as normal unhandled (636) | System event stream `UnhandledMessage` (`createUnhandledMessageProbe`) | T1, T7 |
| deal with initial stop (673) | `expectTerminated` | T1 |
| deal with stop (688) | System dead letters (`createDeadLetterProbe`), `expectTerminated` | T1, T7 |
| work with initial same (712) | | T1 |

Breakdown: 8 in T1, 1 in T1 and T5, 2 in T1 and T7, 2 in T4, 4 in T4 and T5, and 2 in T3, T4, and T5. Backoff schedules restarts via `scheduleOnce` and waits on T3 (§4.1 of the plan). Probes receiving unhandled messages and dead letters through the event stream rely on §2 rows 13 (event stream) and 14 (dead letters) and wait on T7.

**Porting note.** Fraktor's `Behaviors::with_stash` factory does not receive a context; `unstash` and `unstash_all` take the context as an argument (see "Passing context as an argument" in `issue-1200-actor-typed-t0a.md`). Where upstream calls `unstashAll` (lines 331, 349, 371, 394) or `unstash` (line 419) directly inside the `withStash` factory, wrap with `Behaviors::setup` to obtain the context. This is a transcription difference, not a behavioral difference.

## StashBufferTest

| Case | StashBufferSpec case verifying the same behavior |
|:--|:--|
| testProcessElementsInTheRightOrder | process elements in the right order (`stash_buffer_spec.rs`) |
| testAnyMatchAndContains | answer 'exists' and 'contains' correctly (Java `anyMatch` maps to fraktor `exists`) |

Fraktor unifies the Scala and Java DSLs (`issue-1200-actor-typed-t0a.md`). Both cases test the same operations on `StashBuffer`. Under Decision 2 in §5.2 of the plan, the owner decided to fold them (2026-12-06).

## Verification

- Read upstream `StashSpec.scala` and `StashBufferTest.java` (v2.0.0) to count cases and required test kit features.
- Confirmed from `crates/actor-typed/kernel/src` and `crates/actor-typed-testkit/bundle/src` that the typed crates do not yet provide a system, `TestProbe`, `supervise`, or `LoggingTestKit`.
- `spec_port_gaps.py` in the acceptance criteria lands in #1290 and was not run in this PR.
