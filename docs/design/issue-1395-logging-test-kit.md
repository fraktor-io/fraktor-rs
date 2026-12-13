# 設計メモ：#1395 `LoggingTestKit`（typed 系のログ期待値検証、T5）

- **対象 Issue**: [#1395](https://github.com/fraktor-io/fraktor-rs/issues/1395)（解けるケース数：約 14+ 件 — `StashSpec` 7 件・`DeferredSpec` 4 件・`WatchSpec` 1 件・`ActorContextSpec` 3+ 件、さらに T5 の 9 ノードの共通基盤）
- **原典（Pekko `v2.0.0`）**:
  - `pekko/actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/scaladsl/LoggingTestKit.scala:35-214`
  - `pekko/actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/LoggingTestKitImpl.scala:36-172`
  - `pekko/actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/LoggingEvent.scala`
  - `pekko/actor-testkit-typed/src/main/resources/reference.conf`（`filter-leeway = 3s`・`expect-no-message-default = 100ms`）
  - `pekko/actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/StashSpec.scala:460-570`
  - `pekko/actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/DeferredSpec.scala`
  - `pekko/actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/WatchSpec.scala`
- **参照した既存実装**:
  - `crates/fraktor-testkit-typed/src/test_kit_settings.rs`（`expect_no_message_default_timeout` 既存、`filter_leeway` を追加）
  - `crates/fraktor-testkit-typed/src/system_driver.rs`（`SystemDriver::run_until` でテストスレッドから系を駆動）
  - `crates/fraktor-testkit/src/event_filter/event_filter_value.rs`（classic `EventFilter` の原因型／階層照合パターン）
  - `crates/fraktor-actor-kernel/src/kernel/actor_system/actor_system_value.rs`（`event_sink` / `set_event_sink` / `event_stream`）

---

## 1. 原典の既定の振る舞い（一切弱めずそのまま保つ）

classic `EventFilter` と異なり、typed `LoggingTestKit` は以下の既定契約を持つ（`LoggingTestKitImpl.scala:37-38, 86-120`）：

| 項目 | 原典の既定値・契約 | 根拠 |
|---|---|---|
| `occurrences` | **既定 `1`**（classic `EventFilter` の `Int.MaxValue` ではない）。`usize::MAX` を明示したときのみ件数無制限 | `LoggingTestKitImpl.scala:38, 81, 88` |
| `check_excess` | **既定 `true`**。期待回数を超えて一致した場合、`"Received {-todo} excess messages on ..."` で失敗する | `LoggingTestKitImpl.scala:38, 114-115` |
| `occurrences == 0` | ブロック終了後、`settings.expect_no_message_default_timeout()`（既定 `dilated(100ms)`）の間さらに系を駆動して非同期の余剰ログが無いか確かめる | `LoggingTestKitImpl.scala:108-109` |
| 待機上限 | `settings.filter_leeway()`（既定 `dilated(3s)`）。不足時は `"Timeout (...) waiting for {todo} messages on ..."` で失敗する | `LoggingTestKitImpl.scala:111-113` |
| フィルタ解除 | `try / finally`（Rust では RAII Drop ガード）で、ブロック正常終了・panic どちらでもフィルタを確実に外し、`todo` を `occurrences` にリセットする | `LoggingTestKitImpl.scala:117-120` |
| `empty` の照合 | 条件未指定でも `matches` は全条件 `forall`（`true`）になる点に注意しつつ、ファクトリメソッド（`info` / `warn` / `error` / `dead_letters` / `custom`）で絞り込む | `LoggingTestKitImpl.scala:61-68`, `LoggingTestKit.scala:126-213` |
| 入れ子と照合の順 | `TestAppender` は filter を前に足し（`filters ::= filter`）、最初に一致した1つだけが数える（`exists`）。外すときは最初の等しい1つを外す。appender は logger ごとにあり、事象は自分の logger と上の logger の appender に届くので、logger 名ごとに1回数える。投げる filter は一致しない扱い | `TestAppender.scala`（`addTestFilter`・`removeTestFilter`・`filter`） |
| logger 名 | `loggerName` は照合の前に、どの事象を受け取るかを決める（`custom` も呼ばれない） | `LoggingTestKitImpl.scala:70`、`TestAppenderSpec` の only filter events for given logger name |

---

## 2. 実装（`crates/fraktor-testkit-typed/src/logging_test_kit/`、1 ファイル 1 型）

`crates/fraktor-testkit-typed/src/logging_test_kit.rs` が子を `mod x; pub use x::X;` で配線する（公開は `LoggingEvent` と `LoggingTestKit` だけ）。

| ファイル | 型 | 役割 |
|---|---|---|
| `logging_event.rs` | `pub struct LoggingEvent` | 原典 `LoggingEvent`。kernel の `LogEvent` から `from_log_event` で写す。logger 名は送り手の型（`actor_log_class`）、無ければ送り手そのもの（原典 `Slf4jLogger` の `DummyClassForStringSources`）。MDC に `pekkoSource` を入れ、続けて事象の MDC を文字列で入れる |
| `logging_test_kit_value.rs` | `pub struct LoggingTestKit` | 原典 `LoggingTestKitImpl` の条件10個と `expect`。既定は occurrences=1・check_excess=true。待ちは `TestKitSettings::filter_leeway()`（3s）と `expect_no_message_default_timeout()`（100ms）。失敗の文面は原典どおり `Timeout (..) waiting for N messages on ..` と `Received N excess messages on ..` |
| `cause_filter.rs` | `CauseFilter`（crate 内） | 原因の照合。型（`TypeId`、`error_cause::<A>()`・`with_cause::<A>()`）か、kernel が名前で出す例外（`error_cause_named`・`with_cause_named`、`ActorInitializationException` など）。名前は classic の `EventFilter` の `CauseHierarchy`（#382）で `isInstance` のようにサブクラスにも当たる（`fraktor-testkit` への依存はオーナーの承認 2026-12-07。原典 `build.sbt:604-605` の `actorTestkitTyped.dependsOn(..., testkit ...)` と同じ向き）。`TestException` は `RuntimeException`・`NoStackTrace` の子として入れ、利用者の例外は名前なら `with_cause_subclass`、値の型なら `with_cause_type_subclass::<C>()` で足す（kernel は原因の値を `Debug` の文字列で名付けるので、型の名前は型から引く） |
| `armed_filter.rs` | `ArmedFilter`（crate 内） | `expect` 1回ぶんの `todo` と `awaitDone`・`awaitNoExcess` |
| `listener_state.rs` | `ListenerState`（crate 内） | 系ごとの filter の列（新しい順）と、logger 名ごとの先頭一致。述語はロックの外で呼ぶ |
| `log_listener.rs` | `LogListener`（crate 内） | 系の event stream に購読させる function ref。最初の `expect` で作り、最後の `expect` が終わると購読を外して止める |
| `armed_expectation.rs` | `ArmedExpectation`（crate 内） | `try`/`finally` に当たる Drop。ブロックが panic しても filter を外す |

捕まえ口は `set_event_sink` ではなく系の event stream にした。event stream は購読した function ref に、事象を出したその場で渡す（試験のスレッドから出しても、アクターの実行の中から出しても、`run_one` を待たずに数が増えることを試して確かめた）ので、原典の Logback の appender と同じく、ブロックの中で出した事象はブロックが終わった時点で数え終わっている。ブロックが送ったメッセージでアクターがこれから出す事象は、まだ数えていない。`occurrences` が0より大きく、その数に達していれば、`expect` は系を進めずに終わるので、後から出る余りの事象は見ない（原典の `awaitDone` と同じ。`TestAppenderSpec` の find excess messages の注記）。`occurrences` が0のときだけ `expect-no-message-default` の間系を進めて、後から出る事象も見る。sink は executor の失敗の事象しか受けず（`LogPublisher` や `event_stream().publish` の事象は流れない）、外す口も無い。event stream は原典で Logback に流れる事象（`Slf4jLogger` が購読する先）の全部を持つ。

`crates/fraktor-testkit-typed/src/test_exception.rs` に原典 `TestException` を足した。`TestKitSettings::filter_leeway()` を足した（`reference.conf` の `filter-leeway = 3s`）。

### 原典との違い（既定の振る舞いは変えない）

- `trace` は無い。kernel の `LogLevel` は classic の4段（Error・Warning・Info・Debug）だけで、TRACE の事象は出ない。`docs/pekko-differences.md` の一時的の行にし、#1719 で戻す。
- 原因の型（`TypeId`）は型そのものだけに当たる。Rust の値にサブクラスは無いので、観測できる差は無い。
- `checkLogback` は JVM の classpath の検査で、写すものが無い。
- 原典の `todo` はテストキットの値に乗り `finally` で戻すが、移植は `expect` ごとの `ArmedFilter` に持たせた（同じ値を入れ子で使っても数が混ざらない）。

## 3. 試験

| ファイル | 中身 |
|---|---|
| `tests/logging_test_kit_spec.rs` | 原典 `LoggingEventFilterSpec.scala`（クラス `LoggingTestKitSpec`）12件 |
| `tests/test_appender_spec.rs` | 原典 `TestAppenderSpec.scala` 7件。SLF4J の logger は型名を送り手にした `LogPublisher`、`Future` の非同期は actor で写した |
| `tests/logging_test_kit_test.rs` | 原典の Spec の外の契約：既定値、足りないとき・余るときの文面、入れ子の先頭一致、logger ごとの数え、`::` の logger 階層、ブロックが panic したあとに filter が残らないこと、投げる述語、typed actor の失敗の照合、原因の名前の階層、`expect` の後に述語を持ち続けないこと（`Weak::upgrade().is_none()`）、`Drop` で事象を出す述語、`dead_letters` |
| `tests/logging_test_kit_mbt_test.rs` | `specs/logging_test_kit.qnt` の9つの run の再生と、変異3つ（全 filter が数える・余りを見逃す・終わった filter を残す）を退ける負の対照 |
| `tests/deferred_spec.rs` | must stop when exception from factory、must not allow setup(same) |
| `tests/stash_spec.rs` | signal PostStop to the latest unstashed behavior on failure（477）。PostStop が最後に unstash した振る舞いに届かない（#1713）ので `#[ignore]`。文字列でない panic の値の文面が空になる件（#1714）もこのケースが見る |

## 4. 検証コマンド

```sh
heavy-queue run -- cargo test -p fraktor-testkit-typed
node_modules/.bin/quint test crates/fraktor-testkit-typed/specs/logging_test_kit.qnt --main logging_test_kit
python3 scripts/quint_run_fixtures.py --check logging_test_kit
bash scripts/check_pr.sh
```
