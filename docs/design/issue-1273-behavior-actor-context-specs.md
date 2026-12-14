# Porting BehaviorSpec and ActorContextSpec (#1273)

English | [日本語](./issue-1273-behavior-actor-context-specs.ja.md)

Status: design and record for the #1273 PR. The parent issue is #1177, the overall plan is `docs/design/actor-typed-plan.md` (hereafter "the plan"), and the T0a design is `docs/design/issue-1200-actor-typed-t0a.md`.

Pinned revision: Pekko v2.0.0 `9fbd2283b1cf`.

## Purpose

Port upstream tests for `Behavior` and `ActorContext`, whose implementations landed earlier, so behavioral gaps surface early. The target is `BehaviorSpec` (24 cases) and `ActorContextSpec` (22 cases) in `actor-typed-tests`. Cases that run on the T0 synchronous test kit (`BehaviorTestKit`) are ported now; cases requiring a live system are left with their reason and target group.

## Gaps found during porting (#1310)

Many `BehaviorSpec` variants attach a signal handler to a behavior built with `receive`. Fraktor's `Behaviors` lacked that entry point, and `ReceiveBehavior` always treated signals as unhandled. `Behaviors.receiveMessageWithSame` was also missing. These were filed as #1310 and added in this PR.

| Addition | Upstream |
|:--|:--|
| `Behaviors::receive_with_signal(on_message, on_signal)` | scaladsl `Behaviors.receive(onMessage).receiveSignal(onSignal)`, javadsl `Behaviors.receive(onMessage, onSignal)` |
| `Behaviors::receive_message_with_same(on_message)` | `scaladsl/Behaviors.scala:154-156` |
| `BehaviorTestKit::context_mut` | `BehaviorTestKitImpl.context` (used by `Unhandled` in `BehaviorSpec`; `private[pekko]` upstream) |

**Shape of `receive_with_signal`.** In upstream scaladsl, `Behaviors.receive` returns `Receive[T]`, which is itself a `Behavior[T]` and exposes `.receiveSignal`. Because Rust values lack subtyping, mirroring that shape would change the return type of `Behaviors::receive` and require `.into()` at every existing call site. Adding a two-argument function matching javadsl's `receive` is purely additive, so we chose that shape. `ReceiveBehavior` stores an `Option` signal handler and returns unhandled when absent, matching upstream `unhandledSignal`.

**Signal handlers are total functions.** Upstream scaladsl handlers are partial functions where unmatched signals become unhandled. Fraktor handlers accept the `Signal` enum and return a `Behavior`, returning `Behaviors::unhandled()` for signals they do not handle. The observable behavior is identical.

## BehaviorSpec

### Variants and case groups

Upstream divides cases into 7 groups (traits) and mixes them into 16 concrete classes (variants), running the same cases for each variant. `behavior_spec.rs` defines one `#[test]` per case and runs every variant that mixes in that case's group. Because ledger `ported` counts `#[test]` functions in the file, cases map 1:1 to tests.

| Variant (upstream line) | Messages | Become, Unhandled | Lifecycle, BecomeWithLifecycle | Stoppable | Reuse | This PR |
|:--|:--:|:--:|:--:|:--:|:--:|:--|
| FullBehaviorSpec (346) | Yes | Yes | Yes | Yes | | Run |
| ReceiveBehaviorSpec (350) | Yes | Yes | Yes | Yes | | Run |
| ReceiveMessageWithSameBehaviorSpec (384) | Yes | | | | | Run |
| ImmutableWithSignalScalaBehaviorSpec (400) | Yes | Yes | Yes | Yes | | Run |
| ImmutableScalaBehaviorSpec (437) | Yes | Yes | | Yes | | Run |
| MutableScalaBehaviorSpec (468) | Yes | Yes | | Yes | | Run |
| TransformMessagesScalaBehaviorSpec (506) | Yes | Yes | Yes | Yes | Yes | T1 |
| DeferredScalaBehaviorSpec (514) | Yes | Yes | Yes | Yes | | Run |
| InterceptScalaBehaviorSpec (529) | Yes | Yes | Yes | Yes | Yes | Run |
| RestarterScalaBehaviorSpec (555) | Yes | Yes | Yes | Yes | Yes | T4 |
| ImmutableWithSignalJavaBehaviorSpec (561) | Yes | Yes | Yes | Yes | | Folded into ImmutableWithSignalScala |
| ImmutableJavaBehaviorSpec (594) | Yes | Yes | | Yes | | Folded into ImmutableScala |
| TransformMessagesJavaBehaviorSpec (623) | Yes | Yes | Yes | Yes | Yes | Folded into TransformMessagesScala (T1) |
| DeferredJavaBehaviorSpec (635) | Yes | Yes | Yes | Yes | | Folded into DeferredScala |
| TapJavaBehaviorSpec (650) | Yes | Yes | Yes | Yes | Yes | Folded into InterceptScala |
| RestarterJavaBehaviorSpec (676) | Yes | Yes | Yes | Yes | Yes | Folded into RestarterScala (T4) |

§4.2 of the plan assumed only `FullBehaviorSpec` used a real system. In fact, all upstream cases run on `BehaviorTestKit`, and `FullBehaviorSpec` extends `ScalaTestWithActorTestKit` without using the system. We therefore run this variant as well.

**Java DSL variants.** Fraktor unifies the Scala and Java DSLs (`docs/design/issue-1200-actor-typed-t0a.md`). The 6 Java variants produce the same behaviors as their Scala counterparts and are folded into the Scala variants (owner-approved, 2026-12-06).

**Variants with identical shapes.** Full, Receive, and ImmutableWithSignalScala differ only in whether Scala matches messages with a partial function or a `match` expression. Because fraktor has one message-handling form, all three are constructed by the same helper function while staying listed separately to preserve correspondence with the variant table.

**MutableScala.** Upstream `AbstractBehavior` is an `ExtensibleBehavior` with `onMessage` and `onSignal`. Because fraktor has no `AbstractBehavior`, a type implementing `ExtensibleBehavior` holds mutable state. Where upstream returns `this`, fraktor returns `same`; both canonicalize to the current behavior.

**Upstream helpers.** `Aux` and `checkAux` map to an `Aux` enum (none, Deferred `Done` inbox, tap inbox). `Siphon` is used only by `TransformMessages` variants and is not added yet. Upstream `AuxPing` is never sent by any case and is omitted. Because the second argument of `GetState()(s)` does not participate in upstream equality, the behavior matches `GetState(_)`.

### Counting

Every case also runs under either `TransformMessagesScala` (T1) or `RestarterScala` (T4). Because cases with temporarily missing variants are not counted as ported, all 23 tests are listed in ledger `rust.tests_not_counted` (`kind: deferred`), keeping `ported` at 0. The reason is recorded in #1311 and a temporary entry in `docs/pekko-differences.md`. Once the missing variants land, `tests_not_counted` will be removed.

The remaining 1 case, Lifecycle must "must react to PreStart" (`BehaviorSpec.scala:207-209`), contains only ScalaTest `pending` upstream with nothing to assert, and typed has no `PreStart` signal. The owner approved excluding it on 2026-12-06, and it is recorded in ledger `cases.excluded`.

## ActorContextSpec

Out of 22 cases, the compile-only case "be usable from Behavior.interpretMessage" was ported to `actor_context_spec.rs`. Upstream defines a `lazy val` without running it, so the ported test likewise constructs the behavior without running it.

"not allow null messages" (`ActorContextSpec.scala:662-669`) checks that sending JVM `null` throws `InvalidMessageException`. Because Rust references and values have no `null`, the owner initially approved excluding it on 2026-12-06 and recording it in `cases.excluded`. Later in #1663, following the owner principle (2026-12-06: do not exclude `null` handling as JVM-specific; port it using `Option::None`), the exclusion was removed and ported as `an_actor_context_must_not_allow_null_messages`, verifying that typed `ActorRef::try_tell(None)` rejects with the same `InvalidMessageException` message.

The remaining 20 cases all spawn actors in a live system and verify them with `TestProbe`. Rewriting them to `BehaviorTestKit` would test the stub context instead of the real `ActorContext`, so they are not rewritten. Their waiting groups follow §4.2 of the plan.

| Case | Waiting group |
|:--|:--|
| canonicalize behaviors | T1 |
| signal post stop after voluntary termination | T1 |
| stop a child actor | T1 |
| not stop non-child actor | T1 |
| watch a child actor before its termination | T1 |
| watch a child actor after its termination | T1 |
| unwatch a child actor before its termination | T1 |
| return the right context info | T1 |
| return right info about children | T1 (#715) |
| not have problems stopping already stopped child | T1 |
| stop upon stop | T1, T5 (`LoggingTestKit`) |
| terminate upon not handling Terminated | T1, T5 (`LoggingTestKit`) |
| create a named adapter | T2 |
| set small receive timeout | T3 |
| set large receive timeout | T3 |
| schedule a message | T3 |
| correctly wire the lifecycle hook | T4, T5 |
| restart and stop a child actor | T4, T5 |
| reset behavior upon restart | T4, T5 |
| not reset behavior upon resume | T4, T5 |

(Addendum, #1394) In group T1 (#1394), 8 of the T1 cases in the table above were ported to `actor_context_spec.rs`, and `children` and `child` were added to typed `ActorContext` (matching upstream `ActorContext.children` and `child`). Re-reading the table corrected two dependencies: "canonicalize behaviors" uses `createUnhandledMessageProbe` and waits on #1396 rather than T1, and "return the right context info" uses `context.system` and waits on #1363.

(Addendum, #2625) Added `set_receive_timeout` and `cancel_receive_timeout` to typed `ActorContext`, and ported the T3 cases "set small receive timeout" and "set large receive timeout" to `actor_context_spec.rs`.

Upstream runs these cases across 5 decorations (Normal, TransformMessages, Deferred, NestedDeferred, Intercept). When ported, each case test will run across the decorations just like `BehaviorSpec`.

## Verification

- `cargo test -p fraktor-testkit-typed --test behavior_spec --test actor_context_spec` passes (23 and 1 tests).
- Reverting `ReceiveBehavior::receive_signal` to return unhandled without calling the handler causes the Lifecycle and BecomeWithLifecycle cases to fail (verified locally).
