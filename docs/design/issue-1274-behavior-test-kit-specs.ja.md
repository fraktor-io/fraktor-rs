# BehaviorTestKitSpec と BehaviorTestKitTest の移植（#1274）

[English](./issue-1274-behavior-test-kit-specs.md) | 日本語

状態：#1274 の PR の設計と記録。計画は `docs/design/actor-typed-plan.md`（以下「計画」）、形は #1273 の `docs/design/issue-1273-behavior-actor-context-specs.md` に倣う。

固定の版：Pekko v2.0.0 `9fbd2283b1cf`。

## 目的

実装が先に入った `BehaviorTestKit` に、原典の `actor-testkit-typed` の `scaladsl/BehaviorTestKitSpec`（35件）と `javadsl/BehaviorTestKitTest`（18件）を移す。

## 分かったこと

原典のケースは、ほぼすべて共通の fixture `Parent.init`（`BehaviorTestKitSpec.scala:70-188`）に命令を送り、behavior が context で行ったことを `Effect` として確かめる。命令が使う context の口は、今の typed の `ActorContext<T>`（`self_ref`・`current_behavior`・`on_unhandled`・`send_to_dead_letters`）に無い。`Parent.init` 自体も `Behaviors.withTimers` で包まれている。

運用判断（案 A）で、この PR はテストキットの側だけを足し、ActorContext に足す口は束ごとに enhancement の issue に切り出した。

| issue | 束 | 口 |
|:--|:--|:--|
| #1333 | T1 | spawn・spawnAnonymous・stop・watch・unwatch・watchWith、`system.address`。spawn の型を消す設計と Behavior の等しさの論点を含む |
| #1334 | T2 | spawnMessageAdapter・messageAdapter・ask |
| #1335 | T3 | `Behaviors.withTimers`・scheduleOnce・`Cancellable` |
| #1336 | T5 | context のログと `CapturedLogEvent` |
| #1337 | T6 | typed の `Props` |
| #1338 | T7 | receptionist と `ServiceKey` |

## 足したもの

| 足したもの | 原典 |
|:--|:--|
| `behavior_test_kit::effect::Effect`（今は `NoEffects` だけ） | `Effect.scala` の `Effect`・`NoEffects` |
| `StubbedActorContext` の効果の列 | `EffectfulActorContext.effectQueue` |
| `BehaviorTestKit::expect_effect` | `BehaviorTestKitImpl.expectEffect` |
| `BehaviorTestKit::expect_effect_matching` | `BehaviorTestKitImpl.expectEffectPF` と `expectEffectType` |

Rust の enum の variant は型ではないので、`expectEffectType[E]` は `expect_effect_matching` の matcher で variant を見る形にした。記録が無いときは `NoEffects` を matcher に渡す（原典の `expectEffectPF` と `expectEffectClass` が `NoEffects` を扱うのと同じ）。効果を記録する口は、上の issue で context の口と一緒に足す。

## BehaviorTestKitSpec

`crates/actor-testkit-typed/bundle/tests/behavior_test_kit_spec.rs`（計画 §3.3 の置き場所）に、NoEffects の3件を書いた。命令を持たない `receive` だけの縮めた fixture で回す。原典の fixture は `withTimers` で包まれているので、タイマーがあっても効果が記録されないことは確かめていない。そこで3件は台帳の `rust.tests_not_counted`（kind deferred、#1335）に置き、`ported` は 0 にした。T3（#1335）で fixture を原典どおりに戻したら外す。`docs/pekko-differences.md` に一時的の行を置いた。

| 原典の行 | ケース | この PR | 待つ束 |
|--:|:--|:--|:--|
| 220 | allow assertions on effect type | 残す | T1 |
| 227 | allow expecting NoEffects by type | 書いた（数えない） | T3 |
| 232 | allow expecting NoEffects | 書いた（数えない） | T3 |
| 237 | return if effects have taken place | 残す | T1 |
| 244 | allow assertions using partial functions - no match | 残す | T1 |
| 255 | allow assertions using partial functions - match | 残す | T1 |
| 264 | allow assertions using partial functions - match on NoEffect | 書いた（数えない） | T3 |
| 272 | allow retrieving log messages issued by behavior | 残す | T5 |
| 279 | allow clearing log messages issued by behavior | 残す | T5 |
| 288 | return default address | 残す | T1 |
| 295 | spawn: create children when no props specified | 残す | T1 |
| 302 | spawn: create children when props specified and record effects | 残す | T1、T6 |
| 311 | spawnAnonymous: create children when no props specified and record effects | 残す | T1 |
| 318 | spawnAnonymous: create children when props specified and record effects | 残す | T1、T6 |
| 328 | spawnMessageAdapter: create adapters without name and record effects | 残す | T2 |
| 335 | spawnMessageAdapter: create adapters with name and record effects | 残す | T2 |
| 344 | messageAdapter: create message adapters and record effects | 残す | T2 |
| 350 | messageAdapter: create message adapter and receive messages via the newly created adapter | 残す | T1、T2 |
| 369 | run behaviors with messages without canonicalization | 残す | T2 |
| 378 | signal: not throw thread validation errors when context log is accessed | 残す | T5 |
| 388 | watch: record effects for watching and unwatching | 残す | T1 |
| 396 | watch: record effects for watchWith | 残す | T1 |
| 407 | child actor support: allow retrieving and killing | 残す | T1 |
| 427 | child actor support: stop and restart a named child | 残す | T1 |
| 441 | receptionist: register with receptionist without crash | 残す | T7 |
| 445 | receptionist: capture Register message in receptionist's inbox | 残す | T7 |
| 456 | timer support: schedule and cancel timers | 残す | T3 |
| 483 | timer support: schedule and fire timers | 残す | T1、T3 |
| 506 | timer support: schedule and fire timers multiple times | 残す | T1、T3 |
| 543 | scheduleOnce: return a Cancellable that follows the Cancellable contract | 残す | T3 |
| 567 | ask: reify the ask for inspection | 残す | T2 |
| 591 | ask: allow the ask to be completed with success | 残す | T2、T5 |
| 619 | ask: allow the ask to be manually timed out | 残す | T2、T5 |
| 646 | ask: not allow a completed ask to be completed or timed out again | 残す | T2、T5 |
| 679 | ask: not allow a timed-out ask to be completed or timed out again | 残す | T2、T5 |

"run behaviors with messages without canonicalization" は `SpawnAdapterWithName` を送る。別の命令に替えれば今でも回るが、原典の fixture の命令を替えることになるので、替えずに T2 を待つ。

## BehaviorTestKitTest

javadsl の DSL で、`BehaviorTestKitSpec` と同じ振る舞いを確かめる（18件、うち `allowAssertionsUsingPartialFunctions` は本体の無い `@Disabled`、`canUseTimerScheduledInJavaApi` は compile だけを確かめる）。fraktor の DSL は1つなので、オーナーの決定（2026-12-06、案 A）で、16件を `BehaviorTestKitSpec` へ畳み、`allowAssertionsUsingPartialFunctions`（原典に中身が無い）と `canUseTimerScheduledInJavaApi`（対象が Rust に無い）を外した。台帳は18件を承認済みの `cases.excluded` に記録し、区分と畳み先のケースを書く。Java の版には試験を書かない。ノードの状態は畳み先と同じにし、`BehaviorTestKitSpec` が green になったら green にする。

## 確かめたこと

- `cargo test -p fraktor-testkit-typed --test behavior_test_kit_spec` が通る（3件）。
