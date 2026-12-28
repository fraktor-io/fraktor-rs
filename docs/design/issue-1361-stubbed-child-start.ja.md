# #1361：StubbedActorContext の子を spawn のときに start する

[English](./issue-1361-stubbed-child-start.md) | 日本語

原典 Pekko v2.0.0 の `StubbedActorContext.spawn`・`spawnAnonymous`（`actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/StubbedActorContext.scala:115-129`）は、子ごとに `BehaviorTestKitImpl` を作り、その構築子で子の behavior を start する（`Behavior.validateAsInitial(Behavior.start(initialBehavior, context))`）。#1333 では、stub が spawn の時点で子のメッセージの型を知らないので、子の start を試験が初めて子を読むときに遅らせた（`docs/design/issue-1333-actor-context-spawn-stop-watch.md` §3）。この issue で原典どおり spawn のときに start する形に戻す。

## 形

- `fraktor-actor-typed-kernel` に `context::erased::ErasedActorContext` を足した。`ActorContext` の口を、actor のメッセージを `Box<dyn Any + Send>` にして受ける object safe な trait である。`current_behavior` は持たない（start している子はまだ behavior を走らせていない。原典の `currentBehaviorProvider` も start の間は未設定）。
- crate の中の `ErasedContextView<U>` が `ErasedActorContext` を `ActorContext<U>` に見せる。メッセージは箱に入れて渡し、`self_ref` は箱の reference を `ActorRef<U>` にする。
- `ChildBehavior::new::<U>` は、`U` で単相化した start の関数を持つ。`ChildBehavior::start(&mut dyn ErasedActorContext)` は、それで子の behavior を start し、`validate_as_initial` を通した `Behavior<U>` を箱で返す。
- stub（`fraktor-testkit-typed`）の `StubbedChild::new` は、子の受け箱を作ってすぐに `StartingChild`（`ErasedActorContext` の実装）の中で子を start する。子の start の panic は spawn を呼んだ親の behavior の失敗になり、子は登録されず、`Spawned` も記録されない（原典は構築子の例外で `_children` への登録と効果の記録の前に抜ける）。
- `StartingChild` は、子が start の間にしたこと（自分への送信、子の spawn と効果、未処理のメッセージ、dead letters）を箱のまま持つ。試験が `child_test_kit::<U>`・`child_inbox::<U>` で初めて子を読むときに、それを型付きの `StubbedActorContext<U>` に移し、start した behavior をそのまま走らせる `BehaviorTestKit<U>` を作る。子の behavior を二度 start しない。

## 公開の口

- `fraktor-actor-typed-kernel`：`context::erased::ErasedActorContext`（trait）、`ChildBehavior::start`。
- `fraktor-testkit-typed`：変わらない。

## 試験

- `behavior_test_kit_spec.rs` の2件（子の `setup` の送信が spawn の直後に届く、子の start の panic が親の `run` の panic になる）。原典のケースではないので台帳では `tests_not_counted`（auxiliary）に置く。
- `behavior_test_kit_effect_test.rs` に、子が start の間にしたことを子の test kit が引き継ぐことを確かめる1件を足した。
- #1333 の数えるケースは、子が start で何もしないので観測が変わらない（#1333 の §5 の表）。#1361 を待っていたケースは無い。
