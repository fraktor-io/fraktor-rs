# `#1665` typed `TestProbe` の `awaitAssert`・`fishForMessage`・`within`・期限付き `receiveMessages` 設計メモ

- 対象 issue：[#1665](https://github.com/fraktor-io/fraktor-rs/issues/1665)
- 作成系統・モデル：`antigravity / gemini-4-neon-medium`（初版）。実装時に `claude / claude-opus-5-5` が `TestProbeImpl.scala` と照らして直した（§4）
- 原典参照：Apache Pekko `v2.0.0`（commit `879512455865e4a81433c8c96fd11c2b95c5bd7d`）
  - `actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/scaladsl/TestProbe.scala:30-51, 84, 115-120, 181-188, 208-223, 244-252`
  - `actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/FishingOutcome.scala`（型の定義）
  - `actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestProbeImpl.scala:89-157, 200-225, 265-332, 357-402`（振る舞いの正本）
  - `actor-testkit-typed/src/test/scala/org/apache/pekko/actor/testkit/typed/scaladsl/TestProbeSpec.scala:71-157`
  - `actor-testkit-typed/src/test/java/org/apache/pekko/actor/testkit/typed/javadsl/TestProbeTest.java:72-148`
- 対象既存実装：
  - `crates/fraktor-testkit-typed/src/test_probe/test_probe_value.rs`
  - `crates/fraktor-testkit/src/test_kit/test_kit_value.rs:97, 248`（classic `receive_n`・`await_assert`）
  - `crates/fraktor-testkit/src/test_kit/test_probe.rs:228`（classic `fish_for_message`）

---

## 1. API 対照表

typed `TestProbe<M>`（`test_probe_value.rs`）は全メソッドが `&self` を取り、期限を取る版は `_within` 接尾辞で表す。classic `fraktor-testkit` の `await_assert(max, interval, assertion)` の引数順に揃える。Rust に多重定義が無いので、原典の `hint` を省く版は `hint` に `""` を渡す（原典の `fishForMessage(max)(fisher)` も `fishForMessage(max, "")(fisher)` を呼ぶ。`TestProbeImpl.scala:284-285`）。

| 原典 typed | typed `TestProbe<M>` |
| :--- | :--- |
| `receiveMessages(n, max)` | `receive_messages_within(n, max)`（`max` を dilate） |
| `fishForMessage(max, hint)(fisher)` | `fish_for_message(max, hint, impl FnMut(&M) -> FishingOutcome) -> Vec<M>` |
| `fishForMessagePF(max, hint)(pf)` | `fish_for_message_pf(max, hint, impl FnMut(&M) -> Option<FishingOutcome>) -> Vec<M>`（部分関数の不一致は `None`） |
| `within(min, max)(f)` / `within(max)(f)` | `within(min, max, f)` / `within_max(max, f)` |
| `remainingOrDefault` / `remaining` / `remainingOr(d)` | `remaining_or_default()` / `remaining()` / `remaining_or(d)` |
| `awaitAssert(a, max, interval)` / `awaitAssert(a, max)` / `awaitAssert(a)` | `await_assert(max, interval, a)` / `await_assert_within(max, a)` / `await_assert_default(a)` |

`FishingOutcome` は原典では `org.apache.pekko.actor.testkit.typed` の直下（`TestKitSettings` と同じ階層）にあるので、crate の直下 `src/fishing_outcome.rs` に置き、`lib.rs` で `mod fishing_outcome; pub use fishing_outcome::FishingOutcome;` と配線する。

## 2. 振る舞い（`TestProbeImpl.scala` のとおり）

- **fishing**（L300-332）：`max` を dilate する。1件ごとに `receive_one(timeout)` で受け、`timeout` から受信と fisher にかかった時間を引いて次へ進む。末尾で締切を別に確かめることはしない（遅い fisher が `Complete` を返せば成功する）。
  - 時間切れ：`timeout ({max:?}) during fishForMessage, seen messages {seen:?}, hint: {hint}`
  - `Fail(error)`：`{error}, hint: {hint}`
  - 部分関数の不一致：`Unexpected message {msg:?} while fishing for messages, seen messages {seen:?}, hint: {hint}`
- **within**（L135-157）：`max` だけを dilate する（`min` はしない）。外側の締切までの残り `rem` が `min` より短ければ `required min time … not possible` で panic する。締切は `start + min(max, rem)`。`f` が panic しても外側の締切を戻す（`catch_unwind` してから戻し、`resume_unwind`）。終わりに `min <= diff` を確かめ、最後の確かめが何も受けなかった `expect_no_message` でなければ `diff <= min(max, rem)` も確かめる。
- **lastWasNoMessage**（L95, 200-225）：`receive_one` と `within` の入口で下ろし、`expect_no_message` が何も受けなかったときに立てる。
- **remainingOrDefault**（L102-118）：`within` の中なら締切までの残り、外なら `single_expect_default_timeout`（dilate 済み）。`expect_message`・`receive_message`・`receive_messages`・`expect_terminated` の期限なしの版はこれを使う。`expect_no_message()` は原典どおり `expect_no_message_default_timeout` のまま。
- **awaitAssert**（L357-402）：`max` を dilate し、`interval` は dilate しない。最初の待ちは `min(max, interval)`。失敗したとき `now + 待ち >= stop` なら最後の panic を `resume_unwind` で投げ直し、そうでなければ待ってから再試行する。待つ間は `Thread.sleep` の代わりに `SystemDriver::run_until` でシステムのメッセージを配る（ほかの待ちと同じ）。期限なしの版は `remaining_or_default()` を dilate せずに使う。

## 3. 試験

- 原典の10ケースは `tests/test_probe_spec.rs`（6件）と `tests/test_probe_test.rs`（4件）に `#[ignore]` なしで置く。失敗するケースは `#[should_panic(expected = …)]` で原典の文面を見る（時間切れと不一致を取り違えないため）。
- `testAwaitAssertThrowingCheckedException`（`TestProbeTest.java:97-107`）は原典どおり期限なしの `awaitAssert` を使う。Rust に検査例外は無いので、失敗は panic として呼び手に届くことを見る。
- 原典の Spec が見ない `within` の帳簿（入れ子、`min` の違反、`max` の超過、`expect_no_message` の後の超過の許し、panic 後の締切の戻し、`remaining` の外での panic）は `src/test_probe/test_probe_value_test.rs` で見る。

## 4. 初版からの直し

- fishing の末尾の締切の確かめを外した（原典に無い）。panic の文面を原典に合わせた。
- `within` に `min` の事前の確かめ、`min(max, rem)` での上限、`lastWasNoMessage` を足した。
- `remaining`・`remainingOr` を足した（`within` の兄弟）。
- `FishingOutcome` の置き場を crate の直下にした（原典の package に合わせる）。
- `testAwaitAssertThrowingCheckedException` を期限なしの版にした（原典どおり）。
