# `ActorTestKit::create_unhandled_message_probe` と `create_dead_letter_probe`（#1396 / T7）

- 対象 issue: [#1396](https://github.com/fraktor-io/fraktor-rs/issues/1396)（計画 T7 の一部、typed `ActorContext`・kernel への変更なし）
- 根拠の原典版: Apache Pekko `v2.0.0` (`9fbd2283b1cf`)
- 解けるケース数: **2 件**（`StashSpec.scala:636` `deal with unhandled the same way as normal unhandled`、`StashSpec.scala:688` `deal with stop`）
- 前提: T1（`#1394` の `ActorTestKit` / `TestProbe`）と `#209`（kernel の `DeadLetter` / `UnhandledMessage` の `EventStream` 発行）は `origin/main` に投入済み。
- スコープ外: `Receptionist`（`#1338`）、`createDroppedMessageProbe`。

---

## 1. Pekko `v2.0.0` の根拠（`file:line`）

| 項目 | 原典 `file:line` | 既定の振る舞い・不変条件 |
|---|---|---|
| `ActorTestKit.createUnhandledMessageProbe` | `actor-testkit-typed/.../scaladsl/ActorTestKit.scala:291-293` | `TestProbe[pekko.actor.UnhandledMessage]` を作り、系の `eventStream` に購読したうえで、購読完了が確定してから返す。 |
| `ActorTestKit.createDeadLetterProbe` | `actor-testkit-typed/.../scaladsl/ActorTestKit.scala:299-301` | `TestProbe[pekko.actor.DeadLetter]` を作り、系の `eventStream` に購読したうえで、購読完了が確定してから返す。 |
| 購読完了の保証 | `actor-testkit-typed/.../scaladsl/ActorTestKit.scala:311-323` | 原典では非同期の `EventStream.Subscribe` のためダミーイベントを流して受信確認する。fraktor では kernel の `EventStream::subscribe` が共有バスへの同期登録なので、登録呼び出しが `true` を返した時点で購読完了が確定する。 |
| `StashSpec` L636 | `actor-typed-tests/.../scaladsl/StashSpec.scala:636-671` | `stash` から `unstashAll` した結果が `Behaviors.unhandled` を返すと、通常の未処理メッセージと同様に `UnhandledMessage` が `eventStream` に 2 回発行される。 |
| `StashSpec` L688 | `actor-typed-tests/.../scaladsl/StashSpec.scala:688-710` | `unstashAll` の途中で 1 件目（`"one"`）を処理して `Behaviors.stopped` を返すと、残った 2 件目（`"two"`）が dead letters に送られ、`deadLetterProbe.receiveMessage().message == "two"`、さらに `probe.expectTerminated(ref)` が成立する。 |

---

## 2. `fraktor-actor-typed` と `fraktor-testkit-typed` の設計

### 2.1 `fraktor_actor_typed::event::{DeadLetter, UnhandledMessage}`（`no_std`）

`crates/fraktor-actor-typed/src/adapter/actor_context_adapter.rs:79-87` では、typed actor が `on_unhandled` / `send_to_dead_letters` を呼ぶとき、メッセージ `T: Send + 'static` を `CarriedMessage<T>`（`Mutex<Option<T>>`、`crates/fraktor-actor-typed/src/adapter/carried_message.rs:34-65`）に包んで kernel の `Message` へ載せる。また kernel の `DeadLetter` / `UnhandledMessage` は `Debug` を実装していないため（kernel は変更しない）、`fraktor-actor-typed::event` に `Clone + Debug` を持つ typed ビュー `DeadLetter` / `UnhandledMessage` を置く。

- `DeadLetter::from_classic` / `UnhandledMessage::from_classic`: kernel のイベントを包む。
- `with_message<T: 'static, R>(&self, f: impl FnOnce(&T) -> R) -> Option<R>`: 直接の `T` または `CarriedMessage<T>` を `LentMessage::lend` で取り出し、**ロックを保持せずに** `f` へ渡す（`AGENTS.md` の `lock-callback` 規約に準拠）。`LentMessage` は `Some` を取得した場合のみ `Drop` 時に `put_back` する（並行読み取りで `None` を受け取った側が値を消去・panic しないようにする）。
  - **通常経路での `UnhandledMessage` の中身**: `Behaviors::empty()` と、`receive_partial` 系の 4 関数で `PartialReceive::Unhandled(msg)` を返した behavior は、メッセージを消費せずに返す。`Behavior::interpret_message` がそれを `PartialReceive::Unhandled` として返し、`ActorAdapter` は値を保持した `CarriedMessage::new` を発行するので、`with_message` は `Some` を返す（#400）。一方、`receive` 系でメッセージを値で受け取ってから `Behaviors::unhandled()` を返した場合は、メッセージが behavior 内で消費済みのため、`ActorAdapter` は空の `CarriedMessage::<T>::empty()` を発行し、正しい型 `T` を指定しても `with_message` は `None` を返して `f` を呼ばない。interceptor（`Behaviors::supervise` を含む）の内側で返されたメッセージも、`ReceiveTarget::apply` が `Behavior<T>` を返すため空の箱になる。`StashBuffer` 経由の `on_unhandled` は値を保持した `CarriedMessage::new` を発行するため `Some` を返す。
- `EventStreamBridge` は `pre_start` で転送先プローブの classic 参照を `watch` し、`Terminated` を受けたら自身を `stop` して `EventStream` から購読解除される（停止済みプローブへの `DeadLetter` 転送による無限連鎖を防ぐ）。

### 2.2 `ActorTestKit` と `EventStreamBridge`（`crates/fraktor-testkit-typed/src/actor_test_kit/`）

kernel の `EventStream` は classic の `ActorRef` へ `UnhandledMessage` / `DeadLetter` を配信し、typed の `TestProbe<M>` は typed の `ActorRef<M>` で受ける。`EventStreamBridge<C, M>`（1 型 1 ファイル: `event_stream_bridge.rs`）を `WeakActorSystem::system_actor_of` で `/system` 配下に一意な名前で起動し、`EventStream::subscribe` で同期購読して `probe.actor_ref().tell(wrap(event.clone()))` へ橋渡しする：

- `ActorTestKit::create_unhandled_message_probe(&self) -> TestProbe<UnhandledMessage>`
- `ActorTestKit::create_dead_letter_probe(&self) -> TestProbe<DeadLetter>`

- **同期購読の保証**: `EventStream::subscribe` は即座に購読表へ反映されるため、`create_*_probe()` が返った直後に発行された `UnhandledMessage` / `DeadLetter` を取りこぼさない。
- **循環参照なし**: `EventStreamBridge` は `probe.actor_ref()` を保持するだけで、システム終了時に `EventStream` とともに解放される。

---

## 3. 移植した 2 ケース（`crates/fraktor-testkit-typed/tests/stash_spec.rs`）

- `unstashing_must_deal_with_unhandled_the_same_way_as_normal_unhandled`（`StashSpec.scala:636-671`）
- `unstashing_must_deal_with_stop`（`StashSpec.scala:688-710`）
