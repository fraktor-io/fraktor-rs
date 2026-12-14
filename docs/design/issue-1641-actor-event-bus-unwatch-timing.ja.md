# `#1641` `ActorEventBus` が watch を外す時点の原典 v2.0.0 との照合・観察可能な差の検証

[English](./issue-1641-actor-event-bus-unwatch-timing.md) | 日本語

- 対象 issue：[#1641](https://github.com/fraktor-io/fraktor-rs/issues/1641)
- 作成系統・モデル：`antigravity / gemini-4-neon-medium`
- 原典参照：Apache Pekko `v2.0.0`（commit `879512455865e4a81433c8c96fd11c2b95c5bd7d`）
- RED 試験：`crates/fraktor-actor/tests/actor_event_bus_unwatch_timing_test.rs`

---

## 1. 原典 Pekko v2.0.0 と fraktor の対比（`file:line`）

| 操作・挙動 | 原典 Pekko `v2.0.0` の実装（`file:line`） | fraktor（`origin/main` `d5fe88250`） |
| :--- | :--- | :--- |
| `subscribe(X, A)` に続き `subscribe(X, B)` | `EventBus.scala:309-330, 419-422`：CAS 成功ごとに `Register(X, seqNr)` を送信。`ActorClassificationUnsubscriber.scala:44-50` で毎回 `registered watch for X in <bus>` を出力し `context.watch(X)` を呼ぶ。`DeathWatch.scala:36-47` の `watching` は集合（参照カウンタ無し）なので 2 回目の `watch(X)` は no-op。 | `actor_event_bus.rs:140-158`：`SharedSubscriptions::watch(&X)` が未監視の初回のみ `true` を返すため、`registered watch` デバッグ事象は 1 回のみ出力。 |
| `unsubscribe(X, A)`（`B` の購読が残る状態） | `EventBus.scala:366-383, 427-430`：他組の有無を見ず、CAS 成功ごとに無条件で `Unregister(X, seqNr)` を送信。`ActorClassificationUnsubscriber.scala:55-61` で即座に `unregistered watch of X in <bus>` を出力し `context.unwatch(X)` を呼ぶ。`DeathWatch.scala:68-77` は `watching -= X` で即座に監視を解除する。 | `actor_event_bus.rs:166-177`：`!self.subscriptions.holds_subscription_of(subscriber)` を確認し、他に購読が残る間は `unwatch` も `unregistered watch` 出力も行わない。 |
| 上記の後に `X` が停止し、`publish(event(B))` を呼ぶ | `ActorClassificationUnsubscriber` は既に `X` を `unwatch` 済みのため `Terminated(X)` を受け取らない（`ActorClassificationUnsubscriber.scala:66-73` は不発）。結果、`(B, X)` が `mappings` に残り続け、`publish(event(B))` は停止済み `X` へ `X ! event`（`EventBus.scala:398`）して **`DeadLetter`** を発生させ、`unsubscribe(X, B)` も **`true`** を返す。 | `X` の監視が継続しているため停止コールバック（`actor_event_bus.rs:104-119`）が発火し、`(B, X)` が削除される。`publish(event(B))` は `DeadLetter` を出さず、`unsubscribe(X, B)` は **`false`** を返す。 |
| 原典 `EventBusSpec.scala` の記述 | `EventBusSpec.scala:248-280`：テスト名は `"must unregister subscriber only after it unsubscribes from all of it's subscriptions"` だが、`unsubscribe(subs, a1)` 直後に `unregistered watch` が**出ていないこと**は検証せず、`unsubscribe(subs, a2)` 後に `fishForMessage` で `unregistered watch` を拾うだけのため、実装が `a1` 解除時に出していても通過してしまう。 | `crates/fraktor-actor/tests/event_bus_spec.rs:962-1002`：原典 Spec のテスト名どおり「最後の組の解除時のみ watch 解除」として実装・検証している。 |

---

## 2. 利用者から観察できる差（結論：**差あり**）

原典 Pekko `v2.0.0` の実装と fraktor の間には、以下の **利用者から直接観察できる 2 つの差**（およびデバッグ出力回数の差）が存在する。

1. **部分解除時のデバッグ事象タイミング**：`subscribe(X, A)`・`subscribe(X, B)` 後に `unsubscribe(X, A)` を呼んだ時点で、原典実装は `event_stream` に `Debug("unregistered watch of <X> in <bus>")` を出すが、fraktor は出さない。
2. **部分解除後に購読者が停止したときの残存購読と `DeadLetter`**：`unsubscribe(X, A)` 後に `X` を止め `publish(event(B))` すると、原典実装では `(B, X)` が残ったまま停止済み `X` へ配送されて `DeadLetter` が発生し `unsubscribe(X, B)` が `true` を返すが、fraktor では停止時に `(B, X)` が消去され `DeadLetter` は発生せず `unsubscribe(X, B)` が `false` を返す。

---

## 3. 差を示す RED 試験

`crates/fraktor-actor/tests/actor_event_bus_unwatch_timing_test.rs` に、上記 2 つの観察可能な差をそれぞれ検証する RED 試験を配置した（実装は未変更）：

1. `partial_unsubscribe_emits_unregistered_watch_debug_immediately_as_in_pekko`
2. `termination_after_partial_unsubscribe_leaves_remaining_subscription_and_dead_letters_as_in_pekko`

### 実測結果

- `cargo test -p fraktor-actor --test actor_event_bus_unwatch_timing_red_test`（`heavy-queue run --priority bug:#1641`）：`0 passed; 2 failed`（0.50s）で 2 件とも想定どおり RED を確認。
  - `partial_unsubscribe_emits_unregistered_watch_debug_immediately_as_in_pekko`：部分解除後に `unregistered watch` が出ず `timeout (500ms) during fishForMessage` で失敗。
  - `termination_after_partial_unsubscribe_leaves_remaining_subscription_and_dead_letters_as_in_pekko`：停止時に `(a2, subs)` が削除されたため `bus.unsubscribe(&subs, &a2)` が `false` となり失敗。
- `uv run python3 scripts/check_src_hygiene.py`：`checked 779 file(s), 0 violation(s)`。

### 原典 Pekko `v2.0.0` 実機実行による観測（`sbt` / Corretto 21）

`~/Sources/github.com/j5ik2o/pekko` の `v2.0.0`（commit `9fbd2283b1`）を一時 worktree へ取り出し、`ActorEventBusSpec` に検証ケースを 1 件追加して `heavy-queue run --priority bug:#1641 -- mise exec java@corretto-21.0.13.1.2 -- sbt "actor-tests/testOnly org.apache.pekko.event.ActorEventBusSpec -- -z 1641"` を実行した実測出力：

```text
[info] ActorEventBusSpec:
Coroner Thread Count starts at 16 in org.apache.pekko.event.ActorEventBusSpec
[info] ActorEventBus
[OBS-0] unsubscribe(X, A) = true
[OBS-1] debug right after partial unsubscribe(X, A): Debug(ActorClassificationUnsubscriber,class org.apache.pekko.event.ActorClassificationUnsubscriber,unregistered watch of Actor[pekko://ActorEventBusSpec/user/$d#-1018282347] in org.apache.pekko.event.ActorEventBusSpec$MyActorEventBus@64e7c5a4)
[OBS-2] deadLetter after X stopped and publish(B): DeadLetter(Notification(Actor[pekko://ActorEventBusSpec/user/$c#1886746805],42),Actor[pekko://ActorEventBusSpec/deadLetters],Actor[pekko://ActorEventBusSpec/user/$d#-1018282347])
[OBS-3] unsubscribe(X, B) after X stopped = true
[WARN] [12/07/2026 06:34:11.680] [ActorEventBusSpec-pekko.actor.default-dispatcher-6] [pekko://ActorEventBusSpec/user/$d] received dead letter: Notification(Actor[pekko://ActorEventBusSpec/user/$c#1886746805],42)
[info] - observe unwatch timing on partial unsubscribe (#1641 verification) (44 milliseconds)
[info] Run completed in 2 seconds, 208 milliseconds.
[info] Total number of tests run: 1
[info] Suites: completed 1, aborted 0
[info] Tests: succeeded 1, failed 0, canceled 0, ignored 0, pending 0
[info] All tests passed.
```

これにより、原典 `v2.0.0` 実機で (1) 部分解除 `unsubscribe(X, A)` 直後に `Debug("unregistered watch of ...")` が出ること、(2) `X` 停止後の `B` 宛 `publish` で `DeadLetter` が出ること、(3) `X` 停止後の `unsubscribe(X, B)` が `true` を返すこと、の 3 点すべてを実測で確認した。

---

## 4. `#1641` の方針判断への材料

- 原典 Pekko `v2.0.0` の実装は、自身の Spec 名（`"must unregister subscriber only after it unsubscribes from all of it's subscriptions"`）に反して部分解除時に `unwatch` してしまい、停止済み購読者のエントリリークと `DeadLetter` を起こす挙動になっている。
- **原典実装に合わせる場合**：本 RED 試験 2 本をそのまま受け入れ条件にし、`actor_event_bus.rs:171` の `!holds_subscription_of` 条件を外して `actor_event_bus_order.qnt` の `watched` 規則を更新する。
- **原典 Spec 名（fraktor 現行挙動）を採る場合**：本調査の `file:line` を根拠に `docs/pekko-differences/` へ意図的差異として記録する。
