# 仕様と検証の注意点

[English](spec-ambiguities-and-pitfalls.md) | 日本語

## 公開 API の確認で見つけた注意点

Rust の公開経路と Pekko v2.0.0 を照合したとき、どの条件で何を期待するかを記録する。各行に一意の ID、領域、Rust の実装位置、Pekko の原典、再現条件、誤った前提を置いたときの影響、検証での扱い、判断状況を置く。再現条件には、実行環境、操作の順序、期待する観測を含める。判断状況は根拠が変わった時点で更新する。

| ID | 領域 | Rust 実装 | シナリオ・仕様の境界 | 潜在リスク | 検証での扱い | 判断状況 | Pekko v2.0.0 原典 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| V-001 | Actor の終了 | [actor_system_value.rs:890](../../crates/actor/kernel/src/kernel/actor/actor_system/actor_system_value.rs#L890) | 自分で駆動する構成で `terminate()` を呼び、以後駆動しない。呼び出しは終了を開始する。残った処理がある場合、完了には追加の駆動が要る。原典は dispatcher のスレッドが処理する。 | `terminate()` が戻った時点で資源を閉じると、終了フックや停止通知の完了より先に破棄する。 | `actor_system_lifecycle_status.qnt` と `actor-system-lifecycle-status` で停止要求と Future の完了を別のステップとして照合する。 | 実行環境の違いとして確定。 | [ActorSystem.scala:1120–1148](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala#L1120-L1148) |
| V-002 | Actor のブロッキング終了 | [actor_system_blocking.rs:62](../../crates/actor/kernel/src/kernel/actor/actor_system/blocking/waits.rs#L62) | `blocking-api` で `close()` を呼ぶと、設定した期限まで待ちながら系を駆動する。機能を外した構成では `terminate()`、駆動、`when_terminated()` の完了確認を組み合わせる。 | 一定時間で完了するという呼び手の前提が、機能構成を変えたときに崩れる。 | `actor-system-close` の正の再生と、駆動を省く・時間制限を外す負の対照で区別する。 | 実行環境の違いとして確定（[#730](../pekko-differences/730.yaml)）。 | [ActorSystem.scala:1137–1141](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala#L1137-L1141) |
| V-003 | 致命的な配送失敗と終了コールバック | [executor_value.rs, `SharedTables::stop_all`](../../crates/actor/kernel/src/kernel/executor/executor_value.rs) | 終了コールバックを登録後、未捕捉の配送 panic で系を終了経路へ入れる。致命フラグ付きの停止では未実行コールバックを取り出して破棄する。原典の `terminate()` 経路はコールバックの連鎖を持つ。 | 終了コールバックだけで後始末する利用者は、致命的な配送失敗の際に後始末を観測できない。 | 通常終了と致命的終了を分け、コールバック実行、登録物の Drop、受付閉鎖を個別に観測する。 | 安全側の環境差として確定（[#480](../pekko-differences/480-fatal-unwind-callback.yaml)）。 | [ActorSystem.scala:875–896](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala#L875-L896)、[同:1335–1358](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala#L1335-L1358) |
| V-004 | 停止中のセルの Drop | [executor_value.rs, `SharedTables::finish_termination`](../../crates/actor/kernel/src/kernel/executor/executor_value.rs) | セルの Drop が巻き戻り、host が捕捉する。停止経路は致命フラグを付けて巻き戻りを再開する。境界閉鎖より前で止まった場合、次の駆動で停止を再試行する。 | 最初の駆動で終了 Future が完了すると仮定すると、未完了の終了を見落とす。 | `fatal_stop_unwind.qnt` と Rust 再生で、panic 直後と再駆動後を観測する。 | 実行環境の違いとして確定（[#971・#983](../pekko-differences/971-983-cell-drop-panic.yaml)）。 | [FaultHandling.scala:247–276](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala#L247-L276) |
| V-005 | Dispatcher のタスク実行 | [dispatcher_execution_context.rs:219](../../crates/actor/kernel/src/kernel/executor/dispatcher_execution_context.rs#L219) | 既定の実行器も factory もない host で `execute` する。タスクは呼び出し元で実行される。原典の `executeTask` は executor service に投入する。 | 送信後にロックを解放する設計では、タスクが先に走って同じ資源を待つ。 | `dispatcher_execution_context.qnt` と Rust 再生の実行器経路に加え、host を外した構成で呼び出し元の文脈を観測する。 | `no_std` 境界の違いとして確定（[#1913](../pekko-differences/1913-no-std-execution-context.yaml)）。 | [Dispatcher.scala:103–113](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala#L103-L113) |
| V-006 | 再入の識別 | [reentrant_cell.rs:100](../../crates/actor/kernel/src/kernel/sync/reentrant_cell.rs#L100) | `context_id` を返さない host で同じ呼び手が再入する。所有者と照合できず、保持者が解放するまで待つ。原典の `ReentrantLock` はスレッドを識別する。 | 単一の実行文脈が自分の解放を待ち続ける。 | 再入の成否を `try_take` 相当の一回の判定で観測する。名前付き・名前なしの host をともに通す。 | 実行環境の違いとして確定（[#1767](../pekko-differences/1767-no-std-reentry.yaml)）。 | [BoundedBlockingQueue.scala:42–48](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/util/BoundedBlockingQueue.scala#L42-L48) |
| V-007 | 背後キューの借用中の再入 | [reentrant_cell.rs:177](../../crates/actor/kernel/src/kernel/sync/reentrant_cell.rs#L177) | 要素の等値比較から同じキューを参照する。ロックの再入に成功しても、背後キューを借用中なので次の借用は panic する。原典は背後キューの操作と反復子に依存する。 | 読み取りだけのつもりの比較や外部コールバックで panic する。 | `a_call_from_inside_an_element_equality_panics` で拒否を固定し、借用が終わってから再入できる経路も確認する。 | Rust の借用による制約として確定（[#1767](../pekko-differences/1767-backing-queue-reentry.yaml)）。 | [BoundedBlockingQueue.scala:144–160](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/util/BoundedBlockingQueue.scala#L144-L160)、[同:214–242](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/util/BoundedBlockingQueue.scala#L214-L242) |
| V-008 | テストキットの予約効果の等値 | [scheduled.rs:87](../../crates/actor/testkit-typed/src/behavior_test_kit/effect/scheduled.rs#L87) | 同じ遅延と宛先を持つ、別々に記録した `Scheduled` のメッセージを値で比較しようとする。記録時に等値比較を登録していないため panic する。原典は case class の等値を使う。 | 記録した効果どうしを等値比較するテストが、メッセージの内容を判定する前に停止する。 | `Scheduled::expected` と記録済みの効果を比較するケース、および記録どうしの比較を拒むケースを固定する。 | オーナー承認済み（[#2031](../pekko-differences/2031-scheduled-equality.yaml)）。 | [Effect.scala:268–270](https://github.com/apache/pekko/blob/v2.0.0/actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/Effect.scala#L268-L270) |
| V-009 | テストキットの message adapter | [stubbed_actor_context.rs:354](../../crates/actor/testkit-typed/src/behavior_test_kit/stubbed/stubbed_actor_context.rs#L354) | `spawn_message_adapter` に `Clone` を要求しない入力を渡す。変換後の値は親が受け取り、変換前の値を子の inbox に記録する経路はない。原典は子と親にそれぞれ値を渡す。 | 子の inbox を変換前の入力の監査に使うテストが空の inbox を読む。 | 子のハンドルが入力型で引けること、変換結果が親に届くこと、記録する効果を別々に確認する。 | オーナー承認済み（[#2031](../pekko-differences/2031-spawn-message-adapter-inbox.yaml)）。 | [StubbedActorContext.scala:175–189](https://github.com/apache/pekko/blob/v2.0.0/actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/StubbedActorContext.scala#L175-L189) |
| V-010 | ロガーの起動期限 | [event_stream.rs:699](../../crates/actor/kernel/src/kernel/event/event_stream.rs#L699) | ブロッキング待機を持たない host で `InitializeLogger` を送り、応答前に系が静止する。時計上の期限より早く失敗し得る。原典は `Await.result` で設定時間まで待つ。 | 割り込みなどから遅れて返すロガーを、応答しないロガーと同じ扱いにする。 | 応答あり、異種応答、静止後の遅延応答を分け、警告・結果・ログ水準を観測する。 | オーナー承認済み（[#1925](../pekko-differences/1925.yaml)）。 | [Logging.scala:216–243](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/event/Logging.scala#L216-L243) |
| V-011 | ByteString の共有ビュー | [byte_string_value.rs:967](../../crates/actor/kernel/src/kernel/bytes/byte_string/byte_string_value.rs#L967) | 共有 ByteString の非空ビューを取得する。Rust のビューは元の backing を共有する `&[u8]`。原典の unsafe ビューのテストは backing 配列への書き込み可能性も確認する。 | JVM と同じ可変ビューを要求して所有権や値の整合を損なう。 | 非空、件数、元の backing とのポインタ同一性を確認する。 | JVM 固有の違いとして確定（[#428](../pekko-differences/428.yaml)）。 | [ByteStringSpec.scala:2280–2291](https://github.com/apache/pekko/blob/v2.0.0/actor-tests/src/test/scala/org/apache/pekko/util/ByteStringSpec.scala#L2280-L2291) |
| V-012 | Stream の fuzzing 順序 | [graph_interpreter.rs:91](../../crates/stream/kernel/src/kernel/interpreter/graph_interpreter.rs#L91)、[同:298](../../crates/stream/kernel/src/kernel/interpreter/graph_interpreter.rs#L298) | キューに複数のイベントを入れて fuzzing を有効にする。Rust は seed を持つ状態から dequeue を選び、chase を無効にする。原典も chase を無効にし、dequeue は `ThreadLocalRandom` を使う。 | Pekko の一回の dequeue 順を Rust テストの期待値にすると、実装が満たすべき順序制約と乱数列を取り違える。 | 同じ Rust seed での再現性と、複数の dequeue 順での終端・需要の不変条件を別々に扱う。原典との列の同一性は契約として扱わない。 | seed は Rust の再現手段。複数順序の証拠の対応付けは追跡中。 | [GraphInterpreter.scala:237–242](https://github.com/apache/pekko/blob/v2.0.0/stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala#L237-L242)、[同:729–742](https://github.com/apache/pekko/blob/v2.0.0/stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala#L729-L742) |

## 弱参照からの拡張登録はホストの待機シグナルを使う

弱参照からの登録中に同じ ID を別の呼び出しから登録する。待機シグナルを提供しないホストでは、後続の登録は `ExtensionInProgress` を返す。シグナルを提供するホストでは、両方の実行文脈 ID が匿名でも待つ。このときファクトリ自身が再入すると、作成側と同じ実行文脈だと判定できず、classic の作成期限で戻る。Pekko の typed は期限なしで待つ。 [actor_system_extensions.rs:182](../../crates/actor/kernel/src/kernel/actor/actor_system/extensions.rs#L182)、[ActorSystem.scala:1208–1219](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala#L1208-L1219)、[ExtensionsImpl.scala:132–137](https://github.com/apache/pekko/blob/v2.0.0/actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ExtensionsImpl.scala#L132-L137)

`noWaitSignalTest`、`anonymousRegistrationTest`、`timedOutRegistrationTest` を実際の登録 API で再生する。作成の成否と待ち手の期限切れを別々に照合する。 [extension_registry.qnt](../../crates/actor/bundle/specs/extension_registry.qnt)

## StashBuffer の `clear` は貸し出し元のバッファを空にする

Pekko の `clear` はバッファの先頭と末尾を外す。`foreach` や `exists` はノードから値を読んでコールバックを呼ぶ。Rust 版ではロックを外してコールバックを呼ぶため、読み手が値を持っている間に `clear` が実行されることがある。 [Pekko v2.0.0 の `StashBufferImpl.scala:93–98,136–155`](https://github.com/apache/pekko/blob/v2.0.0/actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala#L93-L155)

`clearWhileLentTest` は、先頭の値を貸し出してから `clear` を呼び、読み手が戻った後もバッファが空であることを確認する。貸し出し中の ID は返却まで残るため、バッファ内の貸し出し印とは別に追跡する。 [`stash_buffer_lending.qnt:215–220`](../../crates/actor/typed/specs/stash_buffer_lending.qnt#L215-L221)

## LoggingTestKit の計数と判定は `run` の期待値で照合する

Pekko の `TestAppender` はロガーごとに、登録が新しいフィルタからイベントを渡し、最初に受理したフィルタで止まる。`LoggingTestKitImpl` は、計数が指定回数を超えたときに `checkExcess` が有効なら失敗する。 [Pekko v2.0.0 の `TestAppender.scala:115–126`](https://github.com/apache/pekko/blob/v2.0.0/actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestAppender.scala#L115-L126) [Pekko v2.0.0 の `LoggingTestKitImpl.scala:79–119`](https://github.com/apache/pekko/blob/v2.0.0/actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/LoggingTestKitImpl.scala#L79-L119)

同じロガーのフィルタを二つ登録して一件を発行すると、期待する計数は新しいフィルタで 1、古いフィルタで 0 になる。指定回数 1 で二件を発行すると、期待する判定は `excess` になる。Quint の不変条件は購読の有無と結果のキーを検査する。具体的な計数と判定は `nestedSameLoggerTest` と `excessTest` の期待値を使って、負の対照と Rust のリプレイで照合する。 [`logging_test_kit.qnt:105–160`](../../crates/actor/testkit-typed/specs/logging_test_kit.qnt#L105-L161)

## 致命的な停止は、フレームが残っていても実行器の表を取り出す

メッセージの配達のフレーム（#2322）とライフサイクルのフックのフレーム（#102）は、全体の `running` ではなく、実行器の表の `ActorEntry` とセルが共有する `CellActivity` の数で数える。致命的な停止の後始末は、別の実行コンテキストがその間に始めた実行を待たずに、表を取り出す。そのような実行があるときは `CellActivity` の記録を残すので、アクターの最後のフレームが戻るまで `is_live` は真のままである。`live_actor_at` は表そのものを探すので、表を取り出した後は、パスからアクターが見つからない。 [executor_value.rs, `SharedTables::stop_all`](../../crates/actor/kernel/src/kernel/executor/executor_value.rs) [executor_value.rs, `ExecutorState::runs_frame`](../../crates/actor/kernel/src/kernel/executor/executor_value.rs)

この状態は、メッセージの配達では [executor_value_test.rs, `fatal_stop_all_publishes_termination_once_after_last_reservation_drops`](../../crates/actor/kernel/src/kernel/executor/executor_value_test.rs) が、ライフサイクルのフックでは [executor_value_test.rs, `an_actor_lives_until_its_hook_returns_although_a_fatal_end_closed_the_system`](../../crates/actor/kernel/src/kernel/executor/executor_value_test.rs) が確かめる。

## 繰り返しタイマーの再 arm での期限の下限の引き下げは、外しても試験では見分けられない

実行器は期限の下限を、索引へタイマーを入れるたびに下げる。繰り返しの FSM タイマーの再 arm は `fire_due_timers` の遅い道の中でしか起きない。そこでは下限が `now` 以下で、次の期限は `now` より後にある。そのため、再 arm で下限を下げなくても、下限はすでに次の期限より前にある。この引き下げは、索引へ入れるたびに下げるという規則を構造として保つために残している（#2322）。 [`fsm_timers.rs:399`](../../crates/actor/kernel/src/kernel/executor/timing/fsm_timers.rs#L399) [executor_value.rs, `SharedTables::fire_due_timers`](../../crates/actor/kernel/src/kernel/executor/executor_value.rs)

## 監督は型の違うメッセージも受ける

Pekko の監督は `BehaviorInterceptor[Any, I]` で、`InterceptorImpl.receive` は `interceptMessageClass` が `Any` なので、どの型のメッセージも `aroundReceive` に渡す。`unsafeUpcast` で届いた別の型のメッセージの失敗も、監督の戦略が決める。 [Pekko v2.0.0 の `Supervision.scala:73-74`](https://github.com/apache/pekko/blob/v2.0.0/actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala#L73-L74)

fraktor の監督は `BehaviorInterceptor<T>` なので、型の違うメッセージは `around_receive` を通らない。この経路の失敗は監督を素通りして actor を止めていた。`around_bypassed_message` で監督がこの失敗を扱い、再起動中は stash する（#1397）。 [`behavior_interceptor.rs`](../../crates/actor/typed/src/behavior/behavior_interceptor.rs) [`typed_supervision.qnt` の `bypassedFailuresSupervised`](../../crates/actor/typed/specs/typed_supervision.qnt)

## 持ち主のいない監督のタイマーの signal は behavior に届く

`ScheduledRestart` と `ResetRestartCount` は signal で、監督は自分のものでなければ内側へ渡す。外側の監督の再起動で内側の監督が作り直されると、古い内側の監督が予約した `ResetRestartCount` は持ち主がいないまま behavior に届く。原典の試験はこれを確かめている。fraktor では `Signal::Supervisor` として届く（#1397）。 [Pekko v2.0.0 の `Supervision.scala:240-253`](https://github.com/apache/pekko/blob/v2.0.0/actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala#L240-L253) [Pekko v2.0.0 の `SupervisionSpec.scala:1036-1060`](https://github.com/apache/pekko/blob/v2.0.0/actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/SupervisionSpec.scala#L1036-L1060)

## 満杯の再起動の stash が捨てた入力は Dropped に載る

原典は、捨てた入力と `Stash is full in [RestartSupervisor]` を `Dropped` に載せる。fraktor は入力を運ばず、理由の文面も違っていた（#1397）。 [Pekko v2.0.0 の `Supervision.scala:123-127`](https://github.com/apache/pekko/blob/v2.0.0/actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala#L123-L127)

## restartWithBackoff の randomFactor に上限は無い

原典の `restartWithBackoff` は `randomFactor` を検査しない。試験も 2.0 と 23.0 を使う。fraktor は 0.0 から 1.0 に限っていたので、負でない有限の値を受けるようにした（#1397）。 [Pekko v2.0.0 の `SupervisorStrategy.scala:85`](https://github.com/apache/pekko/blob/v2.0.0/actor-typed/src/main/scala/org/apache/pekko/actor/typed/SupervisorStrategy.scala#L85)

## LoggingTestKit の型の照合は、kernel が包んだ例外に当たらない

kernel は作成や再起動の失敗を `ActorInitializationException`（とその下の `PreRestartException`・`PostRestartException`）の名前で記録し、包んだ失敗を cause の値として持つ。原典の `LoggingTestKit.error[T]` は `isInstance` で比べるので、包んだ例外の型では当たらない。fraktor の型の照合は cause の値の型で比べていたので、包んだ例外の記録にも当たっていた（#1397）。 [`cause_filter.rs`](../../crates/actor/testkit-typed/src/logging_test_kit/cause_filter.rs)

## 監督は失敗の具体的な型で照合する

原典の `onFailure[T]` は `T` のサブクラスも受ける。fraktor の監督は `FailureCause` の `is::<T>()` で具体的な型を比べるので、親の型で子の失敗を受けられない。`SupervisionSpec` の移植では、投げる型を監督の型に合わせ、`onFailure[Exception]` を `on_failure_any` で写した。どう直すかは設計の判断として残っている（#1397）。 [`failure_matcher.rs`](../../crates/actor/typed/src/internal/supervision/failure_matcher.rs)

## MBT の登録の JSON でキーが重なると前の値が読まれない

`json.loads` は重なったキーの後の値を採る。`mbt-replays/typed-supervision.json` は `negative_controls` を2回持ち、1つ目の負の対照は読まれていなかった。`mbt_registry.py` は重なったキーで落とす（#1397）。 [`mbt_registry.py`](../../scripts/mbt_registry.py)

## quint verify の終了コードだけでは検証の結果が分からない

以前の包み `heavy-queue-quint-verify` がローカルに戻った際に、判定行を出さずに終了コード 0 を返したことがある。同じ仕様を検証した結果、2 手の反例が出た。正しい仕様では `[ok]`、負の対照では狙った不変条件で `[violation]` が出ることを確認する。[#1397](https://github.com/fraktor-io/fraktor-rs/issues/1397)

## Quint の代入では右辺の論理式を括弧で囲む

Quint は `x' = a or b` を `(x' = a) or b` と解釈する。右辺で計算した真偽値を次の状態に入れるには、`x' = (a or b)` と書く。`and` を含む右辺も同様に括弧で囲む。ストリームの設計図を検証した際、括弧がない式で共有の変異を見逃した。[設計時の再現と検証](../design/issue-2504-stream-blueprint-reuse.ja.md#92-quint-と-fixture-の書き方の決まり)

## 起動の失敗の上限：最初の起動は自分を数え、同期の再起動の連鎖では窓を開いたままにする

最初の起動の失敗は `handleExceptionOnStart` が決め、`(restartCount + 1) >= maxRestarts` で、期限がまだ無ければ期限に余りがあるとみなす。`with_limit(1, ..)` は最初の起動の失敗で止まる。再起動のあとの起動の失敗は `handleException` が決め、`restartCount >= maxRestarts` と期限で比べる（#1397）。 [Pekko v2.0.0 の `Supervision.scala:219-221,298-315,337-344`](https://github.com/apache/pekko/blob/v2.0.0/actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala#L298-L344)

原典の `prepareRestart` は、期限が切れていれば再起動の回数を 1 に戻す（`Supervision.scala:437-441`）。子を待たない `Restart` の再起動は同期に続くので、上限が無いか、窓が連鎖より短いと、再起動の後の起動が失敗し続ける限り再帰は終わらない。原典では致命的な `StackOverflowError` でしか抜けられない。fraktor は同期の再起動の連鎖の中で起動が失敗したとき、上限なしならすぐに伝播し（原典が最初の起動に使う規則、`Supervision.scala:305-306`）、有限の上限なら窓を開いたままにして上限の回数で止める。途中で成功し得る一時的な失敗も、上限に届けば止まる。これは原典との差で、環境の違いとして [`docs/pekko-differences/1397-restart-start-failure-chain.yaml`](../pekko-differences/1397-restart-start-failure-chain.yaml) に記録した（オーナー承認・3105）。 [`restart_supervisor.rs` の `handle_restart_start_failure`](../../crates/actor/typed/src/internal/supervision/restart_supervisor.rs) [`supervision_regression_test.rs` の `live_restart_with_tiny_window_start_failure_terminates_without_overflow`](../../crates/actor/testkit-typed/tests/supervision_regression_test.rs)

## CircuitBreaker の許可例外とリスナー通知

許可例外を返す本体を呼ぶと、既定の失敗判定は成功と数え、呼び出し元は元の例外を受け取る。独自の失敗判定が失敗と答えれば回路は開くが、許可例外の失敗通知は抑える。呼び出しタイムアウトをゼロにすると、本体の失敗をすべて数えて通知する。Rust では `exceptionAllowlistTest` が [`Attempt::complete`](../../crates/actor/kernel/src/kernel/pattern/circuit_breaker/call.rs#L208) を通る 3 経路を照合する。 [Pekko v2.0.0 の CircuitBreaker.scala:747–757, 810–851](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala#L747-L851)

Pekko の回路遮断器自身のタイムアウトは `TimeoutException` の匿名サブクラスを使う。許可リストは具体型を比べるため、Rust でも回路遮断器自身の期限切れには `CircuitBreakerException::TIMEOUT_CLASS`、本体が返したエラーには本体の具体型名を使う。`droppedCallStillTimesOutTest` が両方を照合する。 [Pekko v2.0.0 の CircuitBreaker.scala:727, 747–752](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala#L727-L752)
