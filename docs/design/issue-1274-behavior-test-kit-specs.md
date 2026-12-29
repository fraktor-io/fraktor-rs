# Porting BehaviorTestKitSpec and BehaviorTestKitTest (#1274)

English | [日本語](./issue-1274-behavior-test-kit-specs.ja.md)

Status: design and record for the #1274 PR. The overall plan is `docs/design/actor-typed-plan.md` (hereafter "the plan"), and the structure follows `docs/design/issue-1273-behavior-actor-context-specs.md` from #1273.

Pinned revision: Pekko v2.0.0 `9fbd2283b1cf`.

## Purpose

Port upstream `scaladsl/BehaviorTestKitSpec` (35 cases) and `javadsl/BehaviorTestKitTest` (18 cases) from `actor-testkit-typed` against the `BehaviorTestKit` implementation that landed earlier.

## Findings

Almost all upstream cases send commands to the shared fixture `Parent.init` (`BehaviorTestKitSpec.scala:70-188`) and assert what the behavior did through its context as `Effect` values. The context methods used by those commands do not exist yet on typed `ActorContext<T>` (which currently has `self_ref`, `current_behavior`, `on_unhandled`, and `send_to_dead_letters`). `Parent.init` itself is also wrapped in `Behaviors.withTimers`.

Per operations decision (Option A), this PR adds only the test kit side and splits the missing `ActorContext` methods into per-group enhancement issues.

| Issue | Group | Methods |
|:--|:--|:--|
| #1333 | T1 | `spawn`, `spawnAnonymous`, `stop`, `watch`, `unwatch`, `watchWith`, `system.address`. Includes type-erased spawn design and `Behavior` equality questions |
| #1334 | T2 | `spawnMessageAdapter`, `messageAdapter`, `ask` |
| #1335 | T3 | `Behaviors.withTimers`, `scheduleOnce`, `Cancellable` |
| #1336 | T5 | Context logging and `CapturedLogEvent` |
| #1337 | T6 | Typed `Props` |
| #1338 | T7 | Receptionist and `ServiceKey` |

## Additions

| Addition | Upstream |
|:--|:--|
| `behavior_test_kit::effect::Effect` (currently `NoEffects` only) | `Effect` and `NoEffects` in `Effect.scala` |
| Effect queue on `StubbedActorContext` | `EffectfulActorContext.effectQueue` |
| `BehaviorTestKit::expect_effect` | `BehaviorTestKitImpl.expectEffect` |
| `BehaviorTestKit::expect_effect_matching` | `BehaviorTestKitImpl.expectEffectPF` and `expectEffectType` |

Because Rust enum variants are not distinct types, `expectEffectType[E]` is expressed via a matcher closure passed to `expect_effect_matching`. When no effect has been recorded, `NoEffects` is passed to the matcher (matching how upstream `expectEffectPF` and `expectEffectClass` handle `NoEffects`). Methods that record effects will be added alongside the corresponding context methods in the issues above.

## BehaviorTestKitSpec

Added the 3 `NoEffects` cases to `crates/actor-testkit-typed/bundle/tests/behavior_test_kit_spec.rs` (the location from §3.3 of the plan), running against a trimmed `receive`-only fixture with no commands. Because the upstream fixture wraps with `withTimers`, these tests do not yet verify that timers record no effect. All 3 cases are therefore listed in ledger `rust.tests_not_counted` (`kind: deferred`, #1335) with `ported` at 0, to be removed once T3 (#1335) restores the full upstream fixture. A temporary entry was added to `docs/pekko-differences.md`.

| Upstream line | Case | This PR | Waiting group |
|--:|:--|:--|:--|
| 220 | allow assertions on effect type | Deferred | T1 |
| 227 | allow expecting NoEffects by type | Written (not counted) | T3 |
| 232 | allow expecting NoEffects | Written (not counted) | T3 |
| 237 | return if effects have taken place | Deferred | T1 |
| 244 | allow assertions using partial functions - no match | Deferred | T1 |
| 255 | allow assertions using partial functions - match | Deferred | T1 |
| 264 | allow assertions using partial functions - match on NoEffect | Written (not counted) | T3 |
| 272 | allow retrieving log messages issued by behavior | Deferred | T5 |
| 279 | allow clearing log messages issued by behavior | Deferred | T5 |
| 288 | return default address | Deferred | T1 |
| 295 | spawn: create children when no props specified | Deferred | T1 |
| 302 | spawn: create children when props specified and record effects | Deferred | T1, T6 |
| 311 | spawnAnonymous: create children when no props specified and record effects | Deferred | T1 |
| 318 | spawnAnonymous: create children when props specified and record effects | Deferred | T1, T6 |
| 328 | spawnMessageAdapter: create adapters without name and record effects | Deferred | T2 |
| 335 | spawnMessageAdapter: create adapters with name and record effects | Deferred | T2 |
| 344 | messageAdapter: create message adapters and record effects | Deferred | T2 |
| 350 | messageAdapter: create message adapter and receive messages via the newly created adapter | Deferred | T1, T2 |
| 369 | run behaviors with messages without canonicalization | Deferred | T2 |
| 378 | signal: not throw thread validation errors when context log is accessed | Deferred | T5 |
| 388 | watch: record effects for watching and unwatching | Deferred | T1 |
| 396 | watch: record effects for watchWith | Deferred | T1 |
| 407 | child actor support: allow retrieving and killing | Deferred | T1 |
| 427 | child actor support: stop and restart a named child | Deferred | T1 |
| 441 | receptionist: register with receptionist without crash | Deferred | T7 |
| 445 | receptionist: capture Register message in receptionist's inbox | Deferred | T7 |
| 456 | timer support: schedule and cancel timers | Deferred | T3 |
| 483 | timer support: schedule and fire timers | Deferred | T1, T3 |
| 506 | timer support: schedule and fire timers multiple times | Deferred | T1, T3 |
| 543 | scheduleOnce: return a Cancellable that follows the Cancellable contract | Deferred | T3 |
| 567 | ask: reify the ask for inspection | Deferred | T2 |
| 591 | ask: allow the ask to be completed with success | Deferred | T2, T5 |
| 619 | ask: allow the ask to be manually timed out | Deferred | T2, T5 |
| 646 | ask: not allow a completed ask to be completed or timed out again | Deferred | T2, T5 |
| 679 | ask: not allow a timed-out ask to be completed or timed out again | Deferred | T2, T5 |

"run behaviors with messages without canonicalization" sends `SpawnAdapterWithName`. Substituting a different command would let it run now, but that would alter the upstream fixture's command, so it waits on T2 unchanged.

## BehaviorTestKitTest

Tests the same behavior as `BehaviorTestKitSpec` through javadsl (18 cases, of which `allowAssertionsUsingPartialFunctions` is an empty `@Disabled` stub and `canUseTimerScheduledInJavaApi` is compile-only). Because fraktor has a single DSL, by owner decision (2026-12-06, Option A), 16 cases are folded into `BehaviorTestKitSpec`, while `allowAssertionsUsingPartialFunctions` (empty upstream) and `canUseTimerScheduledInJavaApi` (no Rust counterpart) are excluded. The ledger records all 18 cases under approved `cases.excluded` with their category and target cases. No separate Java test file is written. The node's status tracks its fold target and turns green when `BehaviorTestKitSpec` turns green.

## Verification

- `cargo test -p fraktor-testkit-typed --test behavior_test_kit_spec` passes (3 tests).
