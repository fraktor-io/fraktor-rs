# #2316 メッセージ変換の失敗を `MessageAdaptionFailure` として behavior の監督へ渡す

## 目的

Pekko v2.0.0 は、メッセージ変換関数の失敗を信号 `MessageAdaptionFailure` として behavior に渡し、behavior の監督に処理させる。fraktor では変換関数の panic が behavior の外で kernel の失敗になり、親の戦略が決めていた。そのため、classic の親が adapter 経由で起動した名前つきの typed 子は、親の戦略（classic の既定なら再起動）に従っていた。この文書は、原典との対応、変えた経路、`no_std` で panic を捕まえられない経路の扱いを書く。

## 原典との対応

| 原典（v2.0.0） | 約束 | fraktor |
|---|---|---|
| `MessageAndSignals.scala:123-127` | `MessageAdaptionFailure(exception)` は信号の一つ | `behavior::MessageAdaptionFailure`、`Signal::MessageAdaptionFailure` |
| `ActorAdapter.scala:202-222`（`withSafelyAdapted`） | 変換関数の失敗を信号で behavior に渡し、変換後のメッセージは渡さない | `ActorAdapter::with_safely_adapted` |
| `ActorAdapter.scala:108-114`・`:186-200` | 対象は `AdaptMessage`（spawn した adapter・ask・pipeToSelf）と登録した adapter（`adaptAndHandle`） | `AdaptMessage<T>`・`AdaptMessage<Box<dyn Any + Send>>`・`AdaptWithRegisteredMessageAdapter` の 3 つの腕 |
| `BehaviorImpl.scala:73-76`（`unhandledSignal`） | 信号を扱わない behavior は原因を投げ、監督に処理させる | `ReceiveBehavior::receive_signal` が、扱わなかった（`unhandled` を返した）`MessageAdaptionFailure` を `Err(cause)` にする |
| `scaladsl/adapter/package.scala:111-130` | classic の文脈の `spawnAnonymous`・`spawn` はどちらも `supervise(..).onFailure(SupervisorStrategy.stop)` で包み、`rethrowTypedFailure = false` で起動する。親の戦略は渡さない | `ClassicActorContextOps::{spawn_anonymous, spawn}` はどちらも `PropsAdapter::props` を kernel に渡すだけにした |

## 変えた経路

1. `ActorAdapter` は、変換関数を `FailureMatcher::run_intercepted`（`execution_host().catch`）の中で呼ぶ。panic したら `ActorError::from_panic_payload` で原因にし、`Signal::MessageAdaptionFailure` として `handle_signal` へ渡す。変換後のメッセージは behavior へ渡さない。
2. 型の合わないメッセージ（`ActorAdapter::receive` の最後の腕で、`T` でも classic から素で送られた `T` でもないもの）は、これまで behavior の外で panic していた。これを `ActorError::message("a typed actor cannot handle a message of type …")` を原因とする `MessageAdaptionFailure` にした。原典では型消去のため、別のクラスのメッセージは behavior の中で `ClassCastException` や `MatchError` になり、behavior の監督が受ける。fraktor は型の検査が behavior の前に来るので、信号として behavior の監督へ渡す。
3. `ReceiveBehavior` は、`on_signal` が `MessageAdaptionFailure` に `unhandled` を返したとき（`on_signal` が無いときも）、原因を `Err` で返す。`supervise` の割り込み（`StopSupervisor`・`RestartSupervisor`・`ResumeSupervisor` の `around_signal`）がこれを受ける。`Behaviors::empty` は `unhandled`、`Behaviors::ignore` は `same` を返し、原典の `interpret` と同じく投げない。
4. #2282 で `ClassicActorContextOps::spawn_anonymous` だけに渡していた停止の戦略（`actor_of_with_strategy(.., stopping_strategy())`）を外した。変換の失敗は behavior の停止の監督が受けるので、匿名と名前つきのどちらも、親の戦略を呼ばずに止まる。

## 監督の結果

| 子の起動 | behavior が信号を扱わない | behavior が信号を扱う |
|---|---|---|
| classic の親から adapter 経由（匿名・名前つき） | 停止の監督が止める。親の decider は呼ばれない | 動き続ける |
| typed の文脈の `spawn`（監督なし、`rethrowTypedFailure = true`） | 失敗が親へ渡り、typed の親の戦略（`ActorAdapter.supervisorStrategy`）が子を止める | 動き続ける |

## `no_std` で panic を捕まえられない経路

- 変換関数の型は `Fn(U) -> T`（`ErasedMessageAdapter`）で、失敗を値で返せない。変換の失敗は panic でしか表せない。
- `no_std` の最終バイナリが結ぶ `ExecutionHost`（`crates/fraktor-actor/src/lib.rs` の `NoopExecutionHost`）の `catch` は、本体を呼んで `Ok(())` を返すだけで、panic を捕まえない。この host では、変換関数の panic は `with_safely_adapted` を素通りし、ターゲットの決め方（`panic = "abort"` なら停止、巻き戻せるなら呼び出し元へ）で処理が終わる。`MessageAdaptionFailure` は届かず、監督も働かない。`Behaviors::supervise` が behavior の panic を捕まえられないのと同じ制約で、`supervise` 側と同じ `FailureMatcher::run_intercepted` を使っているので、両者の振る舞いは揃う。
- 型の合わないメッセージの経路は panic を使わず、`ActorError` の値を信号に載せる。そのため `no_std` でも `MessageAdaptionFailure` として behavior の監督へ届く。
- `no_std` で変換の失敗を監督に渡したい利用者は、変換関数を失敗しない形にし、失敗を表すメッセージ（`T` の一つの値）に変換して behavior の中で `Err` を返す。変換関数が `Result` を返す API は原典に無いため、足さない。

## 仕様の曖昧さと注意点

- 原典の型の合わないメッセージの扱いは型消去に頼っていて、behavior の書き方で結果が変わる（メッセージを `T` として使わない behavior は失敗しない）。fraktor は型を検査するので、いつも `MessageAdaptionFailure` になる。
- 原典の `withSafelyAdapted` は、変換関数が `null` を返したときに警告して捨てる。Rust の変換関数は `null` を返せないので、この腕は無い。
- `typed_classic_adapter.qnt` の `restartAdapted` と、それを再生する試験は、adapter 経由で起動した親に型の合わない素のメッセージを送って、kernel に再起動させていた。原典ではこの親は停止の監督の下にあり、型の合わないメッセージでは止まる。この変更で fraktor も止まるようになったので、再起動のきっかけを、classic の親の all-for-one の戦略の下にいる兄弟の失敗に替えた。仕様の状態と遷移は変わらない。

## 検証

- `crates/fraktor-actor-typed/specs/message_adaption_failure.qnt`（クリーンルーム）と `quint-verify/message_adaption_failure.json`。
- 1:1 の MBT `crates/fraktor-testkit-typed/tests/message_adaption_failure_mbt_test.rs`。負の対照 3 件（`named_fails_to_parent`・`failure_skips_behavior`・`handles_behind_stopped`）。
- 回帰試験 `crates/fraktor-testkit-typed/tests/typed_classic_adapter_test.rs`。匿名と名前つき、変換関数の panic と型の合わないメッセージの 4 通りで、子が止まり、親の decider が呼ばれないことを確かめる。
