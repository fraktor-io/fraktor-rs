# #375　同期 set_state で遷移先の既定期限を選ぶ

基点は #370 取り込み後の main `91de2a376d78b57736d2475ae1a225f6640de729`。変更対象は `Fsm::handle_sync_set_state` の期限選択と、それを説明する同期 API の rustdoc。公開型・メソッドを増やす必要はない。固定 main では、状態2に50 msを登録して期限省略で移ると、状態は2になるが50 ms後もデータは7のままだった。上限超過の既定値でも遷移は完了し、例外は届かなかった。[再現報告](issue-375-sync-state-timeout-repro.md)

## 期限を選ぶ位置

Pekko の TestFSMRef.setState は省略された期限を Option(null) として applyState に渡す。makeTransition は未登録先なら終了処理に進む。登録先では遷移ハンドラと通知を実行し、currentState を更新する。その後、明示の最大有限値は予約を作らず、その他の非負の有限値はその値で予約し、省略時だけ更新後の状態から既定値を引く。したがって、明示の最大有限値と同じ数値が既定値として選ばれた場合は通常の上限検査に進む。[TestFSMRef.scala 66–71](https://github.com/apache/pekko/blob/v2.0.0/testkit/src/main/scala/org/apache/pekko/testkit/TestFSMRef.scala#L66-L71) [FSM.scala 886–912](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/FSM.scala#L886-L912)

固定 main の `crates/actor/bundle/src/kernel/actor/fsm.rs` では、通常遷移の `apply_next` が更新済みの `current` から `state_timeouts` を引く。同期経路の `handle_sync_set_state` も、`make_transition` が真で通常の `flush_timer_ops_result` が成功した位置で、この既定値の検索式を利用できる。通常遷移全体を呼ぶと、予約方法と失敗を返す経路まで変わる。同期側では以下の順で値だけを選び、既存の追加予約と返信処理につなぐ。

|要求の timeout|選択|
|---|---|
|明示 i64::MAX ns|予約も超過通知もなし。既定値を引かない。|
|その他の明示値|指定値を使う。既定の有無・大きさは影響しない。|
|省略|遷移を適用した actor の current の状態名で state_timeouts を引く。名前も省略した場合は先行キュー処理後の実際の状態。登録値なしなら予約も超過通知もなし。|

選択した値が上限以下なら、ゼロを含めて既存の `arm_state_timer_additional_with_context` に一度だけ渡す。上限超過なら予約せず、その Duration を今回の `SyncSetStateReply::Processed(Some(d))` に渡す。既定 i64::MAX ns もこの経路。未登録先なら従来の terminate と Processed(None) に進み、既定値を検索しない。対象そのものが存在しない既存の未処理経路も保つ。

## #370 が提供する経路

> **#2486 からの予約。** 下に出る `StateExtra` と `fsm_state_extra_slots` はもう無い。状態の期限は系の scheduler に予約し、FSM は最新の予約の取っ手だけを持つ（`FSM.scala:739-741, 901-904`）。取り消しはその取っ手 1 つにだけ働くので、「他 actor・名前付きタイマを走査しない」は作りで守られる。

`TestFsmRef::set_state` → `FsmHandle::set_state_on_caller` → 私有 FIFO 確認 → `WeakActorSystem::run_sync_set_state` → `Executor::receive_sync_set_state` → `Fsm::handle_sync_set_state`。返信は呼び出しごとに作る。executor は同じ貸出内で元の失敗、停止、処理済み返信の順に確定する。testkit は貸出後に自分の Ok(Some(d)) だけを checkMaxDelay の panic に変換する。遷移失敗、flush 失敗、unwind の優先順を維持する。公開 sequence や遷移後の共有スナップショットで結果を照合しない。

有限の既定値で追加予約する場合も、現在の StateExtra と actor ごとの fsm_state_extra_slots を使う。旧予約の世代を進めない。取消は対象 actor の通常枠と追加予約から現存する最新の seq を選び、他 actor・名前付きタイマを走査しない。失敗・既定値なし・超過の場合は取消索引に何も足さない。保存版の fsm_state_latest や共有返信欄を移植する必要はない。公開 SetState の sequence・state・data・timeout の4欄、公開キューと汎用直接受信の事前取消・同枠置換を維持する。この2経路では省略しても既定値を選ばず、汎用直接受信の正常な遷移は Completed を返す。

## 保存モデルとの照合（旧版の記録）

保存版は `5114e7e16c30de18661d4528509327f7c164872b` の `docs/design/issue-370-375-set-state-timer.md` と `crates/actor/testkit/specs/interface/test_fsm_ref_contract.qnt`。当時の公開 SetState 一経路の設計に対し、固定 main では下表の applySetState を**同期要求**に対応させる。モデルの状態1は既定なし、2は有限、3は超過。scheduled は未発火予約、stSid は最新参照、generation は配送印の世代、lastCall は完了した呼び出しの観測。実装の取消索引や返信の所有は別途検査する。[保存版設計](https://github.com/fraktor-io/fraktor-rs/blob/5114e7e16c30de18661d4528509327f7c164872b/docs/design/issue-370-375-set-state-timer.md) [保存モデル](https://github.com/fraktor-io/fraktor-rs/blob/5114e7e16c30de18661d4528509327f7c164872b/crates/fraktor-actor/specs/test_fsm_ref.qnt)

|保存した run|同期経路で確認すること|
|---|---|
|destinationDefaultAloneTest|旧予約なしで有限既定だけを選ぶ。手動時計で期限直前0件、期限に1件。|
|explicitTimeoutOverridesOverLimitDefaultTest|超過既定の状態に短い期限を明示し、その期限だけで正常に発火する。|
|destinationDefaultAndOldDeadlineTest|旧50 ms・既定200 ms。旧印・新印を同世代で順に受理する。最初の受信で既定なしの状態へ移して通常遷移による追加予約を区別する。|
|overLimitDefaultPreservesOldDeadlineTest|状態とデータの更新後、呼び手に既定超過。新規予約0件で旧期限は新状態に届く。|
|oldDeadlineSurvivesSetStateTest|既定なしへ省略で移り、旧予約だけが届く。|
|ordinaryBeforeBothDeadlinesTest|通常受信で最新予約を取り消し、旧印は世代不一致で捨てる。|
|missingStateTerminatesOnceTest|未登録先では既定値を扱わず、既存の初回終了処理・再試行・停止理由の解除を保つ。|

## 現行 CI モデルと実経路の対応

`91de2a3` の CI 対象は明示値だけで単一予約を作り、同期呼び出しでも世代を進めていた。今回、その同じ `crates/actor/testkit/specs/interface/test_fsm_ref_contract.qnt` の既存 action と負の対照を更新した。上の保存版の23件と、以下の現行モデルの試験件数は別集計である。

|現行モデル|実経路と対象の観測|
|---|---|
|Timeout の Omitted / Disabled / Finite / OverLimit、selected|名前省略なら actor の current を採用。登録状態1に既定なし、2に有限、3に超過を置き、9は未登録。同期で省略した時だけ既定を選ぶ。Disabled は明示最大値。|
|deliver(Sync)、applySetState|正常に処理された同期の遷移と返答を1ステップにまとめる。旧予約を同じ世代に残し、新しい有限値に次の sid を割り当てる。|
|deliver(Queued)、deliver(Direct)|公開4欄の配送後の処理。旧世代を無効にし、省略で既定を張らない。公開超過の通知なし。FIFO 確認、4欄の型、direct の Completed は Rust で検査する。|
|eligible、issueState、receiveStateMark|同じ世代で有効な未発行の印を個別に発行し、その後の受信で世代を照合する。firstLiveSid は古い印の誤受理を検出する検査用の境界。通常イベントへの応答による再予約は省く。|
|lastCall、callerPanicMatchesMove|登録済みの遷移に対応する超過と、判定された結果の整合。別 caller、失敗、停止、flush、unwind をまたぐ結果の寿命は表現しない。|

`eligible` は物理的な予約索引ではない。世代変更後にまだ executor に残っている旧行と、新予約が先に発火した後に現存する最大 seq の行を取り消す操作は Rust の責務である。同期の未登録先は生きた未発行予約のない場合をモデル化し、終了処理による最新予約の取消・停止理由の再利用は Rust で検査する。

## 現行モデルの実測

Quint 0.32.0 の型検査に成功。CI と同じ既定 backend の `quint test` で21件成功し、宣言した run の件数と一致した。同じモデルの Rust backend でも seed `0xf347925f9d7f64e8`、10,000トレース・最大20ステップで invariant の違反は0件。既存16件に次の5件を加えた。

|追加した固定例|検出した変異（一時コピーで各1箇所変更）|
|---|---|
|omittedDeadlineUsesMovedStateTest|状態2の有限既定を省略する|
|oldExplicitAndDestinationDefaultTest|同期の新予約で旧予約を消す、または同期でも世代を進める|
|explicitSelectionAndOldReservationTest|超過既定を無視する、明示無効化で既定を選ぶ、状態3で有限の明示値より超過既定を優先する|
|queuedOmissionTest|公開キュー配送でも省略時に既定を選ぶ|
|directOmissionTest|汎用直接受信でも省略時に既定を選ぶ|

8変異はすべて対応する固定例の expect で失敗した。正のモデルでは `quint run --backend=typescript --seed=0x375 --invariant=invariant --max-samples=10000 --max-steps=20` に各 action の witness を指定し、不変条件の違反は0件。全トレース長は初期状態を含め21。以下は action を少なくとも一度通ったトレース数で、分母はそれぞれ10,000。網羅証明ではない。

|action|到達トレース数|action|到達トレース数|
|---|---:|---|---:|
|同期 setState|7,287|公開キュー|7,107|
|汎用直接受信|7,201|sendEvent|9,830|
|startTimer|9,886|cancelTimer|9,812|
|timerDue|4,916|stateTimerDue|1,691|
|acceptNamed|1,669|dropNamed|2,020|
|acceptState|438|dropState|737|
|restart|9,790| | |

## Rust 実装候補の合格条件

- 手動時計で同期の `omitted_timeout_does_not_arm_the_destination_default` を正の期待に更新する。旧予約なし、状態2の既定50 msで、49 msは未発火、50 msで1回。公開キューと汎用直接受信に同じ初期状態・省略で50 msでも0件という逆向き対照を個別に置き、旧予約がある場合の取消、公開4欄と direct の Completed も観測する。既定なしの P1 と既存の旧期限試験の期待は維持する。
- 旧50 ms・新既定200 ms の累計発火は49/50/199/200 msで0/1/1/2。最初のハンドラが既定なしの状態へ移るか、その応答で再予約を明示的に無効化する。既定ゼロも初回応答で再予約を止め、同時刻の即時印は1回だけと確認する。ゼロは索引行を作らず、時刻加算があふれる場合も現行 scheduler は Ok で行を作らないため、予約関数の呼び出し回数と索引行数を区別する。
- 先行キューの後に名前も期限も省略し、実際の状態の既定が選ばれること。既定なし・明示最大値は旧予約を維持する。有限明示は超過既定を上書きし、超過明示は有限既定へ戻らない。上限ちょうどは予約、上限+1 ns と既定 i64::MAX ns はデータ・遷移反映後に呼び手だけで超過となる。旧期限は新状態に届き、再起動0件。
- 未登録先での終了処理と停止理由の解除を確認する。遷移 panic、時計なしの named timer flush 失敗、有限既定を予約する時点で時計がない場合を別々に検査する。停止なら停止エラー、失敗と停止が重なれば元の失敗。返信書込後の失敗では私有返信を破棄する。
- 貸出後の既存ラッチで既定超過と正常を両順に交差させ、当該 caller だけが panic。捕捉可能な失敗後の正常再試行と、ラッチから caller が unwind した後の正常再試行に超過は残らない。未捕捉 unwind による executor の fatal は同一 actor 上の再試行の対象外。
- 通常受信・停止に伴う取消は対象 actor の現存最新の予約に作用する。新しい予約が先に発火した場合も検査し、古い行の印が通常受信後に届いても世代で棄却する。既存の索引4試験で他 actor や名前付きタイマを走査しないことを維持する。同期 API の rustdoc と内部メソッドの説明を省略時の選択、明示無効化、超過通知に合わせる。
