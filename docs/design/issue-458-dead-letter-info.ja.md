# デッドレターの Info から読めるメタデータ（#458）

[English](./issue-458-dead-letter-info.md) | 日本語

既定のリスナーが生成する型付き `Info` で、マーカー名、末端のメッセージ型、外側の宛先参照の種別を読める。Pekko v2.0.0 と一致するのは、マーカー名と属性キー、およびどのメッセージと宛先を参照するかである。

| 項目 | Pekko v2.0.0 | fraktor |
|---|---|---|
| マーカー | Info に付いた LogMarker の名前が `pekkoDeadLetter` | `Info::marker_name()` が `Some("pekkoDeadLetter")` を返す |
| 属性 `pekkoMessageClass` | WrappedMessage を再帰的に外し、末端の JVM クラスの `getName` を入れる | `Info::marker_property("pekkoMessageClass")` が既知の通知を外した末端の Rust 型名（例 `i32`）を返す。SystemMessage は種別ごとの名前になる。未知のキーは None |
| log class | 外側の宛先参照の `getClass` | 外側の宛先参照に記録された種別の既存の整数値。deadLetters は −1、トップレベルは −2、子は −3、root guardian は −4、router head は −5、test-support の TestActor は −6、未分類は 0 |

原典の基点は `9fbd2283b1cf701c90a1223bf621942c191db61f`。マーカーの生成と属性キー、メッセージと宛先の選び方および関連テストは次の行で確認できる。[ActorLogMarker.scala 19–32](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/actor/ActorLogMarker.scala#L19-L32)・[DeadLetterListener.scala 137–164](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/event/DeadLetterListener.scala#L137-L164)・[Logging.scala 958–968・1738](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/event/Logging.scala#L1738)・[MarkerLoggingSpec.scala 18–66](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/event/MarkerLoggingSpec.scala#L18-L66)

## 公開 API と互換差

> 履歴上の注記: この節は PR #543 時点の設計を記録したものであり、現在のコードとは異なる。現在の `LogMarker` は属性を持つ構造体であり、デッドレターの `Info` はマーカーを持ち（`Info::marker()` は `Some`）、`LogEvent::marker_property` は `Option<&MdcValue>` を返す。

PR #543 で型付き `Info` に `marker_name` / `marker_property` を追加し、後続の案 A 実装で `LogEvent` トレイトにもデフォルト実装（`None`）付きの `marker_name(&self) -> Option<&str>` と `marker_property(&self, _key: &str) -> Option<&str>` を追加した（`Info` は完全修飾委譲 `Info::marker_name(self)` / `Info::marker_property(self, key)`、`Error` は `self.marker.map(|m| m.name())` で実装）。これにより `EventSink::publish(&self, event: &dyn LogEvent)` を含む共通ログインターフェースからも `pekkoDeadLetter`・`pekkoMessageClass`・`SECURITY` を観測できる。`Warning` および `Debug` へのマーカー対応は `#458` の範囲外とする。

残る表現差は環境の違い（`pekkoMessageClass` が JVM クラス名ではなく Rust 型名、`log_class` が JVM `Class[?]` ではなく既存整数値 `i32`）と設計上の選択（公開 enum `LogMarker` の網羅 `match` 互換を保つため `Security` のみとし、デッドレターの `Info::marker()` は `None` を維持）に切り分け、既存公開 API の破壊的変更なしに `#458` を完了とする。

Rust 側の根拠は `kernel/actor/logging/log_event.rs`、`kernel/actor/logging/info.rs`、`kernel/actor/logging/error.rs`、`kernel/event/dead_letter_listener.rs`、`kernel/actor/actor_ref/actor_ref_value.rs`、`kernel/actor/logging/event_sink.rs`（いずれも `crates/fraktor-actor-kernel/src` 配下）。旧 main の `kernel/executor/executor_value.rs:1106` は全宛先に class 0 を与えていた。

## 固定回帰

main `6e6d9a856bf073417fb5ea41146ec9f82a3e5412` に試験 `5ed26502e46d7869ae2daf0cc5fc25170e47e36e`、製品 `ee60169fa506cc4327d6ae6341a7dc85d0b6bfff` の順に積んだ（PR #543）。さらに `LogEvent` / `EventSink` 経由の観測を固定する回帰テスト 2 件（`event_sink_observes_dead_letter_marker_and_log_class_through_log_event`、`dyn_log_event_reports_marker_consistently_for_ordinary_security_and_error_events`）を [公開 API の試験](../../crates/fraktor-actor/tests/dead_letter_log_metadata_test.rs) に追加した（製品変更前はいずれも `E0599` で RED）。[内部試験](../../crates/fraktor-actor-kernel/src/kernel/event/dead_letter_listener_test.rs)
