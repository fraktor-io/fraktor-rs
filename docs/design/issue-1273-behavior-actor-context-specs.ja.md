# BehaviorSpec と ActorContextSpec の移植（#1273）

[English](./issue-1273-behavior-actor-context-specs.md) | 日本語

状態：#1273 の PR の設計と記録。親の issue は #1177、計画は `docs/design/actor-typed-plan.md`（以下「計画」）、T0a の設計は `docs/design/issue-1200-actor-typed-t0a.md`。

固定の版：Pekko v2.0.0 `9fbd2283b1cf`。

## 目的

実装が先に入った `Behavior` と `ActorContext` の原典の試験を移し、原典にある振る舞いの漏れを先に見つける。対象は `actor-typed-tests` の `BehaviorSpec`（24件）と `ActorContextSpec`（22件）である。T0 の同期のテストキット（`BehaviorTestKit`）で動くケースを移し、系が要るケースは理由と束を付けて残す。

## 移植で見つかった漏れ（#1310）

`BehaviorSpec` の変種の多くは、`receive` で作った behavior に signal の handler を付ける。fraktor の `Behaviors` にはその口が無く、`ReceiveBehavior` は signal をいつも unhandled にしていた。`Behaviors.receiveMessageWithSame` も無かった。#1310 として起票し、この PR で足した。

| 足したもの | 原典 |
|:--|:--|
| `Behaviors::receive_with_signal(on_message, on_signal)` | scaladsl の `Behaviors.receive(onMessage).receiveSignal(onSignal)`、javadsl の `Behaviors.receive(onMessage, onSignal)` |
| `Behaviors::receive_message_with_same(on_message)` | `scaladsl/Behaviors.scala:154-156` |
| `BehaviorTestKit::context_mut` | `BehaviorTestKitImpl.context`（`BehaviorSpec` の `Unhandled` が使う。原典でも `private[pekko]`） |

**`receive_with_signal` の形。** 原典の scaladsl では `Behaviors.receive` が `Receive[T]` を返し、それ自体が `Behavior[T]` で、`.receiveSignal` を持つ。Rust の値に部分型は無いので、同じ形にすると `Behaviors::receive` の戻り値の型が変わり、今の呼び出し側すべてに `.into()` が要る。javadsl の2引数の `receive` に当たる関数を足す形にすると、足すだけで済む。後者を採った。`ReceiveBehavior` は signal の handler を `Option` で持ち、無いときは原典の `unhandledSignal` と同じく unhandled を返す。

**signal の handler は全域の関数。** 原典の scaladsl の handler は部分関数で、当たらない signal は unhandled になる。fraktor の handler は `Signal` の enum を受け取って `Behavior` を返し、扱わない signal には `Behaviors::unhandled()` を返す。結果は同じである。

## BehaviorSpec

### 変種とケースの組

原典はケースを7つの群（trait）に分け、16の具象クラス（変種）が群を混ぜて、変種ごとに同じケースを回す。`behavior_spec.rs` はケースごとに1つの `#[test]` を置き、そのケースの群を混ぜた変種を全部回す。台帳の `ported` はファイルの `#[test]` の数で数えるので、ケースと試験は1対1になる。

| 変種（原典の行） | Messages | Become・Unhandled | Lifecycle・BecomeWithLifecycle | Stoppable | Reuse | この PR |
|:--|:-:|:-:|:-:|:-:|:-:|:--|
| FullBehaviorSpec（346） | ○ | ○ | ○ | ○ | | 回す |
| ReceiveBehaviorSpec（350） | ○ | ○ | ○ | ○ | | 回す |
| ReceiveMessageWithSameBehaviorSpec（384） | ○ | | | | | 回す |
| ImmutableWithSignalScalaBehaviorSpec（400） | ○ | ○ | ○ | ○ | | 回す |
| ImmutableScalaBehaviorSpec（437） | ○ | ○ | | ○ | | 回す |
| MutableScalaBehaviorSpec（468） | ○ | ○ | | ○ | | 回す |
| TransformMessagesScalaBehaviorSpec（506） | ○ | ○ | ○ | ○ | ○ | T1 |
| DeferredScalaBehaviorSpec（514） | ○ | ○ | ○ | ○ | | 回す |
| InterceptScalaBehaviorSpec（529） | ○ | ○ | ○ | ○ | ○ | 回す |
| RestarterScalaBehaviorSpec（555） | ○ | ○ | ○ | ○ | ○ | T4 |
| ImmutableWithSignalJavaBehaviorSpec（561） | ○ | ○ | ○ | ○ | | ImmutableWithSignalScala に畳む |
| ImmutableJavaBehaviorSpec（594） | ○ | ○ | | ○ | | ImmutableScala に畳む |
| TransformMessagesJavaBehaviorSpec（623） | ○ | ○ | ○ | ○ | ○ | TransformMessagesScala に畳む（T1） |
| DeferredJavaBehaviorSpec（635） | ○ | ○ | ○ | ○ | | DeferredScala に畳む |
| TapJavaBehaviorSpec（650） | ○ | ○ | ○ | ○ | ○ | InterceptScala に畳む |
| RestarterJavaBehaviorSpec（676） | ○ | ○ | ○ | ○ | ○ | RestarterScala に畳む（T4） |

計画 §4.2 は `FullBehaviorSpec` だけが本物の系を使うとしていた。原典のケースはどれも `BehaviorTestKit` で動き、`FullBehaviorSpec` は `ScalaTestWithActorTestKit` を継ぐだけで系を使わない。そこでこの変種も回す。

**Java の DSL の変種。** fraktor は Scala と Java の DSL を1つにまとめた（`docs/design/issue-1200-actor-typed-t0a.md`）。Java の6変種は Scala の同名の変種と同じ behavior になるので、Scala の変種に畳んだ。オーナーが 2026-12-06 に承認した（オーナー承認）。

**同じ形になる変種。** Full・Receive・ImmutableWithSignalScala は、Scala でメッセージを部分関数で受けるか `match` で受けるかだけが違う。fraktor には受け方が1つしか無いので、3つとも同じ関数で作る。変種の表との対応を残すため、変種は3つとも並べた。

**MutableScala。** 原典の `AbstractBehavior` は、onMessage と onSignal を持つ `ExtensibleBehavior` である。fraktor には `AbstractBehavior` が無いので、`ExtensibleBehavior` を実装した型で可変の状態を持つ。原典が `this` を返すところは `same` を返す。どちらも canonicalize の後は今の behavior になる。

**原典の補助。** `Aux` と `checkAux` は enum の `Aux`（無し、Deferred の `Done` の inbox、tap の inbox）にした。Siphon は TransformMessages の変種だけが使うので、まだ無い。原典の `AuxPing` はどのケースも送らないので、写していない。`GetState()(s)` の2つ目の引数は原典の等しさに入らないので、behavior は `GetState(_)` で受ける。

### 数え方

どのケースも、TransformMessagesScala（T1）か RestarterScala（T4）の変種でも回る。一時的に足りない変種があるケースは移植済みに数えない決まりなので、23本の試験はすべて台帳の `rust.tests_not_counted`（kind: deferred）に置き、`ported` は 0 にした。理由は #1311 と `docs/pekko-differences.md` の一時的な行に書いた。変種が揃ったら、`tests_not_counted` を外す。

残る1件の Lifecycle must "must react to PreStart"（`BehaviorSpec.scala:207-209`）は、原典の本体が ScalaTest の `pending` だけで、確かめる中身が無い。typed に `PreStart` の signal も無い。オーナーが 2026-12-06 に外すことを承認し（オーナー承認）、台帳の `cases.excluded` に載せた。

## ActorContextSpec

22件のうち、compile だけを確かめる "be usable from Behavior.interpretMessage" を `actor_context_spec.rs` に移した。原典は `lazy val` を作るだけで動かさないので、移した試験も behavior を作るだけで動かさない。

"not allow null messages"（`ActorContextSpec.scala:662-669`）は、JVM の null を送ると `InvalidMessageException` になることを確かめる。Rust の参照と値に null は無く、確かめる対象が無い。オーナーが 2026-12-06 に外すことを承認し（オーナー承認）、台帳の `cases.excluded` に載せた。その後 #1663 で、オーナーの原則（2026-12-06「null の扱いは JVM 固有として外さず、`Option::None` に置き換えて移す」）に従って除外を外し、typed の `ActorRef::try_tell(None)` が同じ文面の `InvalidMessageException` で拒むことを確かめる試験として移した（`an_actor_context_must_not_allow_null_messages`）。

残る20件は、どれも系に actor を spawn して `TestProbe` で確かめる。`BehaviorTestKit` に書き換えると、試すのが本物の `ActorContext` ではなく stub の context になってしまうので、書き換えない。待つ束は次のとおりである（計画 §4.2）。

| ケース | 待つ束 |
|:--|:--|
| canonicalize behaviors | T1 |
| signal post stop after voluntary termination | T1 |
| stop a child actor | T1 |
| not stop non-child actor | T1 |
| watch a child actor before its termination | T1 |
| watch a child actor after its termination | T1 |
| unwatch a child actor before its termination | T1 |
| return the right context info | T1 |
| return right info about children | T1（#715） |
| not have problems stopping already stopped child | T1 |
| stop upon stop | T1、T5（`LoggingTestKit`） |
| terminate upon not handling Terminated | T1、T5（`LoggingTestKit`） |
| create a named adapter | T2 |
| set small receive timeout | T3 |
| set large receive timeout | T3 |
| schedule a message | T3 |
| correctly wire the lifecycle hook | T4、T5 |
| restart and stop a child actor | T4、T5 |
| reset behavior upon restart | T4、T5 |
| not reset behavior upon resume | T4、T5 |

（追記、#1394）T1 の束（#1394）で、上の表の T1 のうち8件を `actor_context_spec.rs` に移した。typed の `ActorContext` に `children`・`child` を足した（原典の `ActorContext.children`・`child`）。表を読み直して2件の待ち先を直した。canonicalize behaviors は `createUnhandledMessageProbe` を使うので、T1 でなく #1396 を待つ。return the right context info は `context.system` を使うので、#1363 を待つ。

（追記、#2625）typed の `ActorContext` に `set_receive_timeout`・`cancel_receive_timeout` を足し、T3 のうち set small receive timeout と set large receive timeout を `actor_context_spec.rs` に移した。

原典はこれらを5つのデコレーション（Normal、TransformMessages、Deferred、NestedDeferred、Intercept）で回す。移す時は `BehaviorSpec` と同じく、ケースごとの試験でデコレーションを回す。

## 確かめたこと

- `cargo test -p fraktor-testkit-typed --test behavior_spec --test actor_context_spec` が通る（23件と1件）。
- `ReceiveBehavior::receive_signal` を handler を呼ばずに unhandled を返す形に戻すと、Lifecycle と BecomeWithLifecycle のケースが落ちる（手元で確かめた）。
