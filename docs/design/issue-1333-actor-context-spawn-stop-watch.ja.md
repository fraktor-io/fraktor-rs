# typed の ActorContext の spawn・stop・watch と、BehaviorTestKit の効果の記録（#1333）

[English](./issue-1333-actor-context-spawn-stop-watch.md) | 日本語

状態：#1333 の PR の設計と記録。計画は [`docs/design/actor-typed-plan.md`](./actor-typed-plan.ja.md)（以下「計画」）、ケースの表は [`docs/design/issue-1274-behavior-test-kit-specs.md`](./issue-1274-behavior-test-kit-specs.ja.md)（以下「#1274 の表」）。

固定の版：Pekko v2.0.0 `9fbd2283b1cf`。原典の行番号は `actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/` からの相対。

## 目的

T1 の束のうち、behavior が context で子を作り、止め、watch する口を typed の `ActorContext<T>` に足し、`StubbedActorContext` がそれを `Effect` として記録する。`BehaviorTestKit` には、効果と子を読む口（`has_effects`・`retrieve_effect`・`retrieve_all_effects`・`child_inbox`・`child_test_kit`・`run_ask`）を足す。

## 結論

- **型を消す口と、型付きの口に分ける。** trait の `ActorContext<T>` には object safe な口だけを足す（`spawn_child`・`stop_child`・`watch_ref`・`unwatch_ref`・`watch_ref_with`）。利用者が呼ぶ型付きの口（`spawn`・`spawn_anonymous`・`stop`・`watch`・`unwatch`・`watch_with`）は、`impl dyn ActorContext<T> + '_` の inherent な関数にする。behavior は `&mut dyn ActorContext<T>` を受け取るので、import なしで呼べる（§1）。
- **子の behavior は `ChildBehavior` で型を消す。** `Behavior<U>` を `Any` に入れ、型と同一性を比べる口を持たせる。`Behavior` 自体には `PartialEq` を足さない（§2）。
- **子の reference は、型を消した `ActorRef<Box<dyn Any + Send>>` で返し、`spawn` が `ActorRef<U>` に包む。** 包む型は crate の中だけのもの（§1）。
- **stub の子の `BehaviorTestKit<U>` は、試験が初めて子を読むときに作る。** そのときに子の behavior が start する。原典は spawn のときに start する。この違いは `docs/pekko-differences.md` に一時的の行として置き、原典どおりに戻す形を #1361 で行う（運用判断、2026-12-06。§3）。#1361 で戻した（[`docs/design/issue-1361-stubbed-child-start.md`](./issue-1361-stubbed-child-start.ja.md)）。
- **Props は足さない（T6、#1337）。** `Spawned` と `SpawnedAnonymous` は props を持たない。等しさは behavior と名前で比べる。

## 1. 型を消す形

behavior は context を `&mut dyn ActorContext<T>` で受け取る（`behavior.rs` の `interpret_message`、`ExtensibleBehavior::receive`）。`fn spawn<U>(..) -> ActorRef<U>` を trait に足すと、trait が object safe でなくなる。

trait には、子の型を消した口を足す。

| trait の口 | 型付きの口（`impl dyn ActorContext<T>`） | 原典 |
|:--|:--|:--|
| `spawn_child(behavior: ChildBehavior, name: Option<&str>) -> ActorRef<Box<dyn Any + Send>>` | `spawn(behavior, name) -> ActorRef<U>`、`spawn_anonymous(behavior) -> ActorRef<U>` | `spawn`、`spawnAnonymous` |
| `stop_child(child: &ActorRef<Infallible>)` | `stop(child: &ActorRef<U>)` | `stop` |
| `watch_ref(other: &ActorRef<Infallible>)` | `watch(other: &ActorRef<U>)` | `watch` |
| `unwatch_ref(other: &ActorRef<Infallible>)` | `unwatch(other: &ActorRef<U>)` | `unwatch` |
| `watch_ref_with(other: &ActorRef<Infallible>, message: T)` | `watch_with(other: &ActorRef<U>, message: T)` | `watchWith` |

- 止める・watch する相手の型は使わないので、`ActorRef::to_nothing` で `ActorRef<Infallible>` にして渡す。`Terminated` が持つ参照と同じ形である。
- trait の口と型付きの口を同じ名前にすると、`dyn` の上で名前が衝突する。trait の口は context を作る側（stub と、後の kernel の adapter）が実装するもので、behavior は型付きの口を呼ぶ。
- 返す reference は、メッセージを `Box<dyn Any + Send>` で受ける。`spawn` は、それを crate の中の `AnyActorRef<U>`（`tell` で箱に入れて渡す）で包んで `ActorRef<U>` にする。path と uid は同じなので、`ActorRef` の等しさは変わらない。
- 名前の重複（原典は `InvalidActorNameException`）と、子でない相手の `stop`（原典は `IllegalArgumentException`）は panic にする。原典では behavior の中で例外が飛び、behavior が失敗する。fraktor の behavior の失敗も panic で、`BehaviorTestKit::run` は panic を `PostStop` の後に投げ直す。

kernel の adapter（「やらないこと」）も、同じ `spawn_child` を実装する。ただし adapter も `spawn_child` の中では `U` を知らず、`downcast::<U>` を呼べない（stub と同じ壁）。kernel は子の start を遅らせられないので、adapter の issue では、`ChildBehavior::new::<U>` のときに `U` で単相化した「`Props` を作る関数」を `ChildBehavior` に持たせ、adapter はそれを呼んで子を作る形にする（#734 の `with_guardian` が `Props` を取るのと同じ形）。その関数の要る境界（kernel のメッセージは `Send + Sync` を求める）で `new` と `spawn` の `U` の境界が変わりうる。trait の口の形は変わらない。

## 2. Behavior の等しさ

原典の `Spawned(Child.initial, "child0")` は、behavior を `==` で比べる。`Behavior` は `equals` を持たないので、参照の等しさになる（`Effect.scala` の `Spawned.equals`）。

fraktor の `Behavior<T>` は、同一性を比べる crate の中の口 `is_instance`（`Arc::ptr_eq` と、`same`・`stopped` などの値の比較）を既に持つ。`ChildBehavior` は、作るときに型ごとの比べる関数を持ち、型が同じで `is_instance` が成り立つときに等しい。`Behavior` に公開の `PartialEq` は足さない。

試験の fixture は、原典の `val Child.initial` と同じく、1つの値を `OnceLock` に置いて複製を配る。呼ぶたびに作ると `Arc` が別になり、等しくならない。

## 3. stub の子

原典の `StubbedActorContext.spawn`（`internal/StubbedActorContext.scala`）は、子ごとに `BehaviorTestKitImpl[U]` を作り、そこで子の behavior を start する。fraktor の stub は `spawn_child` で `U` を知らないので、`BehaviorTestKit<U>` を作れない。`U` を知るのは、spawn を呼ぶ behavior の側と、子を読む試験の側だけである。

そこで stub は、子ごとに次を持つ。

- 型を消した behavior（`ChildBehavior`）
- 型を消した受け箱（`Box<dyn Any + Send>` の列）と、それに届ける reference
- 作った後の `BehaviorTestKit<U>`（`Box<dyn Any + Send>`。まだ無いこともある）

`child_test_kit::<U>(&ActorRef<U>)` と `child_inbox::<U>(..)` が初めて呼ばれたときに、`ChildBehavior` から `Behavior<U>` を取り出し、同じ受け箱を持つ `BehaviorTestKit<U>` を作る。このとき子の behavior が start する。`TestInbox` は、子の受け箱と同じ列を読めるように、中の列を `Box<dyn Any + Send>` にする（公開の口は変えない）。

原典との違い：子の start が spawn のときでなく、試験が子を読むときになる。子の start で外に見えること（`setup` の中で他の actor に送る、panic する、効果を記録する）が、原典より遅れる。子の start を spawn のときに行うには、型を消した context（すべての口を `Box<dyn Any>` で受ける2つめの trait）と、それを `ActorContext<U>` に見せる型が要り、公開の口がほぼ倍になる。今は行わず、差異の表に一時的の行として置き、#1361 で戻す。#1361 で戻した（[`docs/design/issue-1361-stubbed-child-start.md`](./issue-1361-stubbed-child-start.ja.md)）。

運用判断（2026-12-06）で、子の start が何かをするケースは、この形では観測が変わりうるので数えず、#1361 を待つ。数えるケースの子は、どれも start で何もしない（§5 の表の「子の start」）。

匿名の子の名前は、原典の `Helpers.base64` と同じく `$a`、`$b`、… にする。kernel の `next_spawn_name` は `$` と10進の番号で、crate の外から使えないので、stub が自分で数える。

## 4. Effect

`Effect` は、`WatchedWith` が behavior のメッセージを持つので、`Effect<T>` にする。

| 変種 | 原典 | 等しさ |
|:--|:--|:--|
| `NoEffects` | `NoEffects` | |
| `Spawned(Spawned)` | `Spawned(behavior, childName, props)` | behavior と名前（`ref` は比べない） |
| `SpawnedAnonymous(SpawnedAnonymous)` | `SpawnedAnonymous(behavior, props)` | behavior（`ref` は比べない） |
| `Stopped(String)` | `Stopped(childName)` | 名前 |
| `Watched(ActorRef<Infallible>)` | `Watched(other)` | 参照 |
| `Unwatched(ActorRef<Infallible>)` | `Unwatched(other)` | 参照 |
| `WatchedWith(ActorRef<Infallible>, T)` | `WatchedWith(other, message)` | 参照とメッセージ |

`Spawned` と `SpawnedAnonymous` は、試験が期待を作るための構築子（reference なし。原典の `apply` が `ref = null` にするのと同じ）と、記録された子の reference を読む `child_ref` を持つ。

記録の順は原典どおり：`spawn` は子を作ってから、`stop`・`watch`・`unwatch`・`watchWith` は記録してから本体を行う（`internal/EffectfulActorContext.scala`）。`stop` は、子でない相手でも `Stopped` を記録してから panic する。

## 5. BehaviorTestKitSpec の数え方

この節の表は、#1274 の表のうち T1 を待つ行の行き先を決め直したものである。220・302・318 は T6（#1337）、288 は #1363（運用判断、2026-12-06）を待つ。#1274 の表と食い違うときは、この表に従う。

fixture は、原典の `Parent.init`（`BehaviorTestKitSpec.scala:70-188`）から `Behaviors.withTimers` を外し、命令を T1 のもの（`SpawnChild`・`SpawnChildren`・`SpawnAnonymous`・`StopChild`・`SpawnAndWatchUnwatch`・`SpawnAndWatchWith`・`SpawnSession`・`KillSession`）に絞った。命令の本体は原典どおり。

`withTimers` は、包むだけでは効果を記録しない。タイマーの効果は `startTimer` などを呼んだときにだけ記録される（`EffectfulActorContext.mkTimer`）。T1 の命令はタイマーを使わない。だから、spawn・stop・watch の効果が記録されることを確かめるケースは、縮めた fixture でも観測が変わらない。これらを数える（運用判断、2026-12-06）。効果が無いことを確かめるケースは、包んだときに何も記録されないことを確かめていないので、#1350 の3件と同じく数えない。

| 原典の行 | ケース | この PR | 子の start |
|--:|:--|:--|:--|
| 220 | allow assertions on effect type | 待つ（T6、#1337）。`props should === Props.empty` を確かめる | |
| 237 | return if effects have taken place | 書いた（数えない、#1335）。前半が効果の無いことを確かめる | `Child.initial`（`receive`）。何もしない |
| 244 | allow assertions using partial functions - no match | 書いた（数える） | `Child.initial`（`receive`）。何もしない。子を読まない |
| 255 | allow assertions using partial functions - match | 書いた（数える） | 同上 |
| 288 | return default address | 待つ（#1363）。typed の `ActorContext.system` が要る | |
| 295 | spawn: create children when no props specified | 書いた（数える） | `Child.initial` を2つ。何もしない。子を読まない |
| 302 | spawn: create children when props specified and record effects | 待つ（T6、#1337） | |
| 311 | spawnAnonymous: create children when no props specified and record effects | 書いた（数える） | `Child.initial` を2つ。何もしない。子を読まない |
| 318 | spawnAnonymous: create children when props specified and record effects | 待つ（T6、#1337） | |
| 388 | watch: record effects for watching and unwatching | 書いた（数える） | `Child.initial`。`childInbox` で読んだときに start するが、何もしない |
| 396 | watch: record effects for watchWith | 書いた（数える） | 同上 |
| 407 | child actor support: allow retrieving and killing | 書いた（数える） | session は `receiveMessage`。`childTestKit` で読んだときに start するが、何もしない |
| 427 | child actor support: stop and restart a named child | 書いた（数える） | `Child.initial`。何もしない。子を読まない |

`receive` と `receiveMessage` の behavior は、start で自分を返すだけで、送りも記録もしない（`Behavior::start` は deferred と interceptor のときだけ中を動かす）。だから、子を読む前と後で、試験が見るものは変わらない。

数えるのは8件、数えずに書くのは1件。#1350 の3件と合わせ、台帳は ported 8、tests_not_counted 4 になる。

負の対照は `tests/behavior_test_kit_effect_test.rs` に置いた。別の名前の子、等しく見える別の behavior の値、spawn の後の `NoEffects` を期待すると落ちること、名前の重複と子でない相手の `stop` が behavior を失敗させること（`stop` は失敗の前に `Stopped` を記録する）、別の型で子を読むと落ちること、匿名の子の名前が `$a`・`$b`・…・`$~`・`$ab` になることを確かめる。

`allow assertions using partial functions - no match` は、原典では `AssertionError` の文言が `expected matching effect but got: ` で始まることを確かめる。fraktor では panic の文言を `catch_unwind` で読んで同じことを確かめる。

## 6. 足す公開の口

`fraktor-actor-typed-kernel`：

- `context::ChildBehavior`（`new`・`downcast`・`Clone`・`PartialEq`・`Debug`）
- `ActorContext` の trait の口 5つ：`spawn_child`・`stop_child`・`watch_ref`・`unwatch_ref`・`watch_ref_with`
- `impl dyn ActorContext<T>` の型付きの口 6つ：`spawn`・`spawn_anonymous`・`stop`・`watch`・`unwatch`・`watch_with`

`fraktor-testkit-typed`：

- `Effect` を `Effect<T>` に変え、変種 6つを足す
- `behavior_test_kit::effect::spawned::Spawned`・`SpawnedAnonymous`
- `behavior_test_kit::ReplyInbox`（`receive_reply`・`expect_reply`・`expect_no_reply`・`has_reply`）
- `BehaviorTestKit`：`has_effects`・`retrieve_effect`・`retrieve_all_effects`・`child_inbox`・`child_inbox_named`・`child_test_kit`・`run_ask`
- `StubbedActorContext`：`ActorContext` の新しい口の実装、`child_inbox`・`child_inbox_named`・`child_test_kit`

## やらないこと

- kernel の系での spawn（T1 の adapter の issue）。
- typed の `Props`（T6、#1337）、`ActorContext.system`（#1363）、message adapter・ask（T2）、timers（T3）。
- 子の start を spawn のときに行う形（§3、#1361 で戻した）。
