# #369 名前付きタイマのメッセージは FSM 自身が処理する

## 1. 今の形

対象は #390 取込み後の main `6f2a72a`。以下の Rust の本番ファイルは `crates/actor/bundle/src/kernel` 以下にある。

1. `actor/fsm_timer_flush.rs:86–96` が予約を反映する。`actor/actor_context.rs:444–457` の `schedule_fsm_named_timer` は、予約の原因になったイベントの `self.sender()` を `FsmTimerRequest.sender` に入れる。
2. `executor/executor_value.rs:1234–1239` は遅延ゼロなら直ちに、その送り手で FSM へ印を送る。正の遅延では期限行に送り手を保存し（1253行）、繰り返すたびに引き継ぎ（1410行）、発火時に使う（1421–1422行）。
3. `actor/fsm.rs:850–874` はインスタンス・名前・世代を照合し、単発の登録を取り除き、状態タイマを取り消す。875–881行が印の送り手を取り出し、受理した内容を `offer_event_forwarding` に渡す。493–522行では状態関数が応答し、同名の取消が `pending_ops` に無く、印の送り手が FSM 自身と異なるとき、遷移を適用する前にその送り手へ内容の複製を送る（518行）。通常の受信と状態タイムアウトは `offer_event` を通る（483–485、894、909行）。

#450 の「FSM のタイマ操作の反映」では、#378 と #380 が予約・取消を反映する時点を扱う。#390 で #380 の操作を set_state の呼出し中に反映するようになった。期限の起点や監督応答までの窓は #378 に残っている。#369 は同じ `pending_ops` を転送の判断に使っているが、失敗も反映の遅れもなく再現する。操作の反映を早めても、印が依頼元の送り手を保持し、受理時に複製を送る原因は残る。

## 2. 原典の約束

Apache Pekko v2.0.0 の `FSM.scala:141–151` で、`Timer.schedule` は通常の内容をタイマの印で包み、対象アクター宛てに予約する。自動受信メッセージだけは直接予約する。単発・固定遅延・固定周期とも送り手の指定を省く。`Scheduler.scala:158,298,358` の既定値は `Actor.noSender` であり、`AbstractDispatcher.scala:46–51` が封筒の送り手を `system.deadLetters` にする。したがって名前付きタイマの状態関数から見た `sender()` は dead letters になる。

`FSM.scala:822–833` は所有者・登録名・登録世代が一致した印だけを受理する。状態タイマを取り消して状態世代を進め、単発なら登録を外してから `processMsg(msg, t)` を呼ぶ。古い印は状態も世代も変えずに捨てる。`processMsg` は現在のデータと内容でイベントを作り、自分の状態関数へ渡す（858–865行）。引数 `t` はイベントの出所を表す。宛先には使わない。`TimeoutMarker` は別の分岐で状態世代を照合する（818–821行）。状態タイマは FSM 自身が予約する（901–904行）。呼出し元には暗黙の `self`（`Actor.scala:518`）があり、封筒の送り手は FSM 自身になる。停止時のキュー掃除は残った封筒をそのまま dead letters に渡す（`Mailbox.scala:422–426,1052–1055`）。そのため停止前に積んだ名前付きの印の DeadLetter.sender は dead letters、状態タイマの印では FSM 自身である。

`FSMTimingSpec.scala:25–30,198,220–235,252–260` では、テストが構築時に渡した tester へ状態関数が明示的に送る。取消後に同名で張り直すケースは102–113、237–251行。旧予約の印を捨てる根拠は本体823行にある。`FSMActorSpec.scala:224–260` は停止時のタイマ解除と状態タイマの有効性を調べる。受理した内容の転送を期待するテストではない。

## 3. 直したあとの形

> **#2486 からの予約。** 下に出る `schedule_fsm_named_timer`・`FsmTimerRequest`・`FsmScheduledTimer`・`FsmTimerSlot`・`insert_fsm_timer`・`fire_one_fsm_timer` はもう無い。予約は FSM 自身が系の scheduler に頼み、その時に送り手を渡す。送り手は変わらず、名前付きの印は dead letters、状態タイマの印は FSM 自身である。

- `ActorContext::schedule_fsm_named_timer` から予約元の取得を外し、`FsmTimerRequest` と `FsmScheduledTimer` から `sender` を除く。`Executor::insert_fsm_timer` と `Executor::fire_one_fsm_timer` では、稼働中の名前付きの印には `self.dead_letters()`、状態タイマの印には原典の暗黙の self に当たる `target.clone()` を使う。`FsmTimerSlot` を借用して選べば、遅延ゼロ・期限到達・再登録のいずれも予約者の参照を必要としない。停止後の期限と PoisonPill・Kill の既存の直接配送は既に dead letters を使っている。
- `Fsm::receive` の Named 分岐は既存の照合・単発の消費・状態タイマ取消の後、`self.offer_event(context, &timer_message, false)` を呼ぶ。`offer_event_forwarding` の本体を `offer_event` に戻し、転送引数、取消を探すロック、518行の送信を外す。`apply_event`、未処理時の `apply_unhandled`、`apply_next` に渡す受信時の送り手、操作反映の順を保つ。名前付きの印だけ再提示を無効にする。内容が遷移先の状態名と一致しても、遷移先の関数を同じイベントで呼び直さない（現行の再提示は fsm.rs:455–468,523–542）。通常受信と状態タイムアウトの呼出しは従来のままとする。通常のメッセージへの返信は従来の送り手に届く。
- #234 の所有境界を守る。期限行・再予約は Executor が所有し、状態関数・タイマ登録は FSM が所有する。両者は既存のメールボックスと値の印で連絡する。tester の参照はテスト用の機械が持つ。共有可変状態やロックを足す必要はない。

## 4. 申し送り

**テストの書き手へ。** 依頼元 A、明示的な報告先 B、FSM を別々にする。A から開始を送り、単発の Tick を張る。Tick のハンドラは B に「処理した」と `context.sender()` を報告し、取消をせずに遷移する。B の報告が1通、記録した送り手が `context.dead_letters()` と同じ、配送を処理し終えた A の受信が0通、の3点を別々に観測する。現行では B に記録される送り手は A で、A にも Tick が届く。送り手だけを修正すると複製が dead letters へ流れるので、開始前に DeadLetter も購読し、この FSM が送った当該 Tick が0件であることを確認する。遅延ゼロと正の遅延の双方を通す。

**再提示を検出する入力。** `with_state_display()` を使い、状態0にいる FSM の単発タイマに文字列 `"1"` を登録する。状態0のハンドラは B に「0で受信」と送って状態1へ遷移し、状態1のハンドラも同じ文字列を見れば「1で受信」と送る。キューを処理し終えた B の報告列は「0で受信」の1件だけ。現行の `reoffer = true` では2件目が届く。

**旧世代を検出する入力。** 手動時計を固定し、初期化を済ませてキューを空にする。開始ハンドラの中で旧単発を遅延ゼロで張り、取り消し、同じ名前で内容の異なる新単発を40ms後に張る。3操作が順に反映される際、最初の予約が旧印をメールボックスに積む（executor_value.rs:1220–1239）。このケースでは開始ハンドラから報告を送らず、他のアクターや購読者にも仕事を作らない。

1. 開始の1通を処理した直後に、時計を固定したまま次の `run_one()` が真になることを確かめる。この時点で処理できるのは旧印だけなので、これがキューに入ったことの検査になる。残りを処理し、A と B とも0通を確認する。世代照合を外すと、旧印が現行登録から新しい内容を取り出し、この時点で B に届く。
2. 40ms進めてからキューを処理する。B の報告は新しい内容の1通だけ、A は0通。原典のケース7は取消前に `mailbox.hasMessages` を待つ（FSMTimingSpec.scala:237–251）。この補助検査は遅延ゼロの経路と手動時計で旧印を確実に残す。

`crates/actor/bundle/tests/fsm_timing_spec.rs:175,214–253,287–316` の `start_fsm → machine_props → state_machine` に tester を渡す。Props が再生成できるよう factory 内で参照を複製し、各ハンドラは `context.tell(&tester, Tick)` 等を返値の構築前に実行する。230–231行の送り手の説明も直す。購読時の CurrentState(Initial) を受け取り、Initial から出る遷移の通知を除いた後の期待順は次のとおり。

| 入力 | tester の受信順 | 原典 FSMTimingSpec.scala |
|---|---|---|
| TestSingleTimer | Tick → Transition(TestSingleTimer, Initial) → 追加なし | 77–86、206–208、220–224 |
| TestSingleTimerResubmit | Tick → Tock → Transition(TestSingleTimerResubmit, Initial) → 追加なし。Tick を送ってから同名で Tock を予約する | 88–100、225–235 |
| TestRepeatedTimer | Tick 5通 → Transition(TestRepeatedTimer, Initial)。残数4で開始し、各回まず Tick を送る。残数0の5回目で取消と遷移を行う | 131–140、209–211、252–260 |

Rust の444–499行の受信期待はこの順を検査する。現在の245–251行は5回数えた**次の**受信で取り消す。取消の回にも通知する原典の状態関数を写し、6回目を待たない。

**muse へ。** §3 の予約・配送と受理を合わせて変更する。片方だけでは状態関数が依頼元を見るか、核が dead letters に内容を複製する。tester への明示送信は状態関数内なので、`fsm_transition.rs:68–88` のリスナー通知より先に届く。タイマの反映時点を変える #450 の実装は別に扱う。

## 5. Quint の見直し

既存の `crates/actor/kernel/specs/interface/fsm_timing_contract.qnt` の NamedMark に送り手を加えた。`namedDispatch` はその一手で核が内容を渡した（宛先、送り手）の列である。`namedDispatchMatches` は受理した手で [(Machine, DeadLetters)]、それ以外で空列を要求する。

- (a) `scripts/quint_fsm_timing_mutants.py` に namedDispatchMatches を登録した。M31 は発火時の送り手を Starter に変え、M32 は受理時に (Starter, Machine) への余分な配送を加える。どちらも型検査を通り、同じ不変条件の反例と namedPayloadOnlyAtMachineTest の失敗の両方で検出した。32変異全てが期待した結果になった。
- (b) 同テストで予約・発火・受理に到達する。cancelledTimerQueuedMarkDroppedTest は取消・再予約後の旧世代の棄却、repeatedTimerKeepsFiringUntilCancelledTest は反復の2回の受理を通り、各分岐で不変条件を検査する。既存の29個の witness（scripts/quint_fsm_timing_mutants.py）も全て到達した。単発受理1,534列、反復受理1,525列、世代違いの棄却1,052列だった。
- (c) namedTimerDue は Executor の印の送信、namedMarkMatches は Fsm::receive の三条件、acceptNamedWith は offer_event(reoffer = false) による状態関数への1回の引渡し、dropNamed は照合不成立時の return に対応する。ハンドラ内で tester へ明示的に送る処理は namedDispatch の外にある。eid は予約ごとの内容を区別する代理値である。
- (d) Quint 0.32.0 で型検査と32件のテストが通り、最大20手×10,000列の模擬実行で invariant 違反は出なかった。実時間、期限ゼロの専用経路、明示送信と遷移通知のメールボックス順、実際の ActorRef はモデルの外にあり、§4 の Rust テストで調べる。

## 6. 差の一覧

設計段階では `docs/pekko-differences.md:59` の #369 を open のまま残す。§4 の red を本番修正が通し、余分な配送と送り手継承の両方が消えた段階で、同じ行に修正 PR と原典行を追記して状態を closed にする。65行の #377 は停止前にキューに積まれた封筒を扱う。§2 の原典に従い、状態タイマの self は正しいので変更不要。名前付きの送り手は #369 の封筒生成時に直る。#377 の判定では、両方の印が停止前に積まれたことを確認してから停止し、それぞれの DeadLetter.sender を別々に照合する。停止後に期限を迎えた行は別の経路である。

## 7. 後でよい

- **#390／#380 の回帰検査。** 実装後に fsm_test、fsm_timing_spec、fsm_transition_spec、test_fsm_ref_regression_test、test_fsm_ref_spec を再実行する。通常イベントの依頼元への返信と、set_state の直後に見える状態・タイマを確認する。代表例は timeout_limit_uses_state_from_the_preceding_set_state、transition_timer_is_active_on_return、failed_transition_preserves_its_single_timer。
- **台帳の件数。** A/B・再提示・旧世代の補助検査は #369 の回帰として扱う。FSMTimingSpec の原典ケース7・8はそれぞれメールボックスの観測、停止・再開を伴うケースを移してから計上する。差の解消と台帳の移植数は別に判定する。現在の台帳は unported、total／ported／passing は未設定である。
