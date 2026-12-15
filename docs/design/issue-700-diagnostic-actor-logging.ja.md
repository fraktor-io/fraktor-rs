# #700・#701：DiagnosticActorLogging と MDC の値の型

[English](./issue-700-diagnostic-actor-logging.md) | 日本語

差の一覧の一時的なずれ2行（#700、#701）を、原典 Pekko v2.0.0 どおりに戻す。戻したら、LoggerSpec の Ticket 3671 を移植済みに数え直し、2行を閉じる。[Issue #700](https://github.com/fraktor-io/fraktor-rs/issues/700) · [Issue #701](https://github.com/fraktor-io/fraktor-rs/issues/701)

## 原典の振る舞い

`DiagnosticActorLogging`（`actor/src/main/scala/org/apache/pekko/actor/Actor.scala:372-384`）は次のとおりである。

```scala
trait DiagnosticActorLogging extends Actor {
  val log = pekko.event.Logging(this)
  def mdc(currentMessage: Any): MDC = emptyMDC
  override protected[pekko] def aroundReceive(receive: Actor.Receive, msg: Any): Unit =
    try {
      log.mdc(mdc(msg))
      super.aroundReceive(receive, msg)
    } finally {
      log.clearMDC()
    }
}
```

ここから読み取れる約束は次の4つである。

1. 受信のたびに、`mdc(msg)` の結果をアクターのロガーに入れてから振る舞いを走らせる。
2. 振る舞いを抜けたら、正常に戻ったときも例外のときも MDC を消す（`finally`）。`mdc(msg)` が投げたときも消す。
3. 包むのは `aroundReceive` に渡された `receive` で、これは振る舞いのスタックの先頭である。`context.become` で積んだ振る舞いにも MDC が付く。
4. 包むのは受信だけである。`preStart`・`postStop`・`preRestart` は包まないので、そこで出すログは空の MDC を運ぶ。

`MDC` の型は `Map[String, Any]`（`event/Logging.scala:1176`）で、値は任意の型である。LoggerSpec の Ticket 3671（`LoggerSpec.scala:241-281`）は `w.mdc("requestId") == 1`、`w.mdc("currentMsgLength") == 22` と、整数として照合する。消費側の `Slf4jLogger.withMdc`（`slf4j/.../Slf4jLogger.scala:135-140`）は `String.valueOf(v)` で文字列にしてから slf4j の MDC へ渡す。

## #700 の設計（追加だけ）

### 公開面

- `kernel::actor::DiagnosticActorLogging`（トレイト、`Actor` を親に持つ）。
  - `fn log(&mut self) -> &mut LogPublisher`：原典の `val log` に当たる。
  - `fn mdc(&mut self, current_message: &Message) -> Mdc`：原典の `mdc(currentMessage)` に当たる。既定は `empty_mdc()`。
- `Props::diagnostic(factory)`：`factory` はアクターの log を受け取ってアクターを返す。原典はクラスが mixin を持てば `Props[A]` で効く。Rust には mixin の上書きがないので、「このアクターは DiagnosticActorLogging である」ことを Props を作るときに型で示す。

公開の `around_receive` は足さない。原典の `aroundReceive` は `protected[pekko]` で、利用者の上書き点ではないからである。

### 仕組み

- `Actor` に、利用者が名前を書けないトークン（`DeliveryToken`）を取る内部フックを2つ足した。`enter_delivery` と `leave_delivery` で、既定はどちらも何もしない。先例は `initialize_before_install` の `BeforeInstallToken` である。既存の `Actor` の実装は変わらない。
- `Props::diagnostic` が作るアクターは、crate 内の包み（`DiagnosticActorAdapter<A>`）である。`Actor` の各メソッドを中の `A` に渡し、2つのフックだけを上書きする。`enter_delivery` で `A::mdc(msg)` を `A::log()` に入れ、`leave_delivery` で消す。
- `ActorContext::run_behavior` は、スタックの先頭を取り出す前に `enter_delivery` を呼ぶ。スタックの先頭のフレームも最初の `receive` も、その後で走る（約束 3）。
- `leave_delivery` は `ActorCell::receive` が、failure catcher から戻った後に呼ぶ。正常に戻ったときも、振る舞いや `mdc` が panic して catcher が止めたときも呼ばれる（約束 2）。unsafe は使わない。
- ライフサイクルのフック（`pre_start`、`post_stop`、`pre_restart`、`post_restart`）は包まない（約束 4）。

### log source と log class

原典の `Logging(this)`（`event/Logging.scala:655-659`）は、log source を `self.path.toString`（`LogSource.fromActor`、`:334-337`）、log class を `getClass`（`:293`）にする。

- log source：包みが `pre_start` の前（作り直しでは `initialize_before_install` の中）に、context からアクターのパスを取り、log をシステムの event stream に結び付ける。原典どおりである。factory が受け取る log は、それまで宛先を持たない。
- log class：fraktor の log class は `i32` で、アクターの型を持てない。executor がアクターの出すイベントに付ける `3`（`ACTOR_LOG_CLASS`）を使う。この差は #703 と差の一覧の open 行に分けた。

## #701

#701 は既存の公開シグネチャを変えるので、オーナー裁定を待っている。設計は `docs/design/issue-701-mdc-value.md` に分けた。裁定が出るまで製品コードは変えない。Ticket 3671 は、原典が整数として照合する値を文字列で照合しているので、#701 を戻すまで数えない。

## 確かめ方

- RED を先に書いた（コミット a5bb65935）。`DiagnosticActorLogging` が無いのでコンパイルできない。
  - `logger_spec.rs` の Ticket 3671 は、テスト側の set と clear を外して `Props::diagnostic` で作る形にした。
  - `diagnostic_actor_logging_test.rs` の補助テスト4本が、log source がアクターのパスであること、push した振る舞いでも `mdc` が呼ばれること、受信の外（`post_stop`）の log が空の MDC であること、受信が panic した後の log が空の MDC であることを固定する。
- 負の対照：次の変異で、それぞれのテストが落ちることを確かめた。
  - `leave_delivery` を呼ばない：`post_stop` と panic の2本が落ちた。
  - 消すのを正常に戻ったときだけにする：panic の1本が落ちた。
  - フレームでは `enter_delivery` を呼ばない：push の1本が落ちた。
  - `mdc` を入れない：補助3本と Ticket 3671 が落ちた。
  - log source をパスにしない：log source の1本が落ちた。
- 全ゲート（`scripts/check_pr.sh`）を通す。
