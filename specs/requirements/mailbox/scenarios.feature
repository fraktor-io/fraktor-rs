# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: Mailbox・MessageQueue・BoundedBlockingQueue の選択・経路制御・スケジューリング・有界待機
  mailbox 領域の 10 本の Quint 仕様の不変条件・遷移・証人からリバースで起こした受け入れの具体例（reverse-draft）。
  壊した版で不変条件が破れる run（負の対照）はシナリオにせず、links.yaml の negative_control_runs で EARS に結ぶ。

  @SCN-MBX-001 @EARS-MBX-001 @status:reverse-draft
  シナリオ: メールボックス設定と要件の優先順位どおりにキュー種別を選び不整合を拒否する
    前提 Props・dispatcher・RequiresMessageQueue・Stash・BalancingDispatcher の各組み合わせがある
    もし システムが各組み合わせについてメールボックスを生成する
    ならば Pekko v2.0.0 の選択表と一致するキュー種別が選ばれ不整合は拒否される

  @SCN-MBX-002 @EARS-MBX-002 @EARS-MBX-003 @status:reverse-draft
  シナリオ: 閉じたメールボックスへの監視要求は終了通知を返し再送停止要求は抑止する
    前提 子アクターのメールボックスが既に閉じている
    もし 監視要求と再送された停止要求が閉じたメールボックスへ届く
    ならば 監視者には存在未確認の終了通知が返り再送停止要求は SuppressedDeadLetter として抑止される

  @SCN-MBX-003 @EARS-MBX-004 @status:reverse-draft
  シナリオ: 有界メールボックスが満杯のときの送信は送信者側で DeadLetter になり空きが出れば再び受理される
    前提 容量 2・pushTimeOut 0 の有界メールボックスが開いている
    もし 2 件の送信のあとに追加送信を行い、その後にドレインしてから再送信する
    ならば 満杯時の超過送信は即座に DeadLetter になり空きが生じた後の送信は処理される

  @SCN-MBX-004 @EARS-MBX-005 @status:reverse-draft
  シナリオ: 停止済みメールボックスへの通常送信は即座に DeadLetter になる
    前提 メールボックスが停止している
    もし 停止後に通常メッセージを送信する
    ならば メッセージはキューに積まれず即座に DeadLetter へ送られる

  @SCN-MBX-005 @EARS-MBX-006 @status:reverse-draft
  シナリオ: 終了時の同一ドレインと封印後のクリーンアップでメッセージが配置順かつ FIFO で排出される
    前提 終了処理中のメールボックスにシステムメッセージが残り、通常メッセージは FIFO キューに残っている
    もし システムドレインとフック完了の後にメールボックスを封印して残余をクリーンアップする
    ならば 封印後にアクターは呼ばれずシステムと通常の残余が配置順と各配置内 FIFO で排出される

  @SCN-MBX-006 @EARS-MBX-006 @status:reverse-draft
  シナリオ: 終了時のフック失敗・子待機・開いた巻き戻しでもシステムメッセージと残余を欠落なく処理する
    前提 終了処理中にフック失敗・子アクターの完了待ち・処理失敗による巻き戻しが起こり得る
    もし それぞれの経路を経てドレインと封印後のクリーンアップを完了する
    ならば すべてのシステムメッセージはちょうど 1 回処理され残余メッセージも欠落なく排出される

  @SCN-MBX-007 @EARS-MBX-007 @status:reverse-draft
  シナリオ: 複数の送信者が競合してもメールボックスの実行予約は 1 回に保たれ 2 つ目のワーカーは空振りする
    前提 開いたメールボックスへ複数の送信者が同時にメッセージを送り予約を競合する
    もし 送信者が登録・予約を行い 2 つのワーカーが取り出しを試みる
    ならば 同時実行者は最大 1 つに保たれスケジュール状態と実行状態が一致する

  @SCN-MBX-008 @EARS-MBX-007 @EARS-MBX-008 @status:reverse-draft
  シナリオ: 実行完了直前の遅延送信や古い読み取りでも取り残しなく再スケジュールされる
    前提 実行中のメールボックスの終了判定と並行して遅延メッセージが到着する
    もし 実行完了の登録確認または古い読み取りにより予約判定を行う
    ならば メッセージは取り残されず再スケジュールされる

  @SCN-MBX-009 @EARS-MBX-008 @status:reverse-draft
  シナリオ: スループット上限に達するとスレッドを譲り残余メッセージを再スケジュールする
    前提 メールボックスにスループット上限を超える通常メッセージが積まれている
    もし ワーカーが上限まで処理して実行を譲る
    ならば 上限を超えて連続実行せず残余メッセージのために再スケジュールされる

  @SCN-MBX-010 @EARS-MBX-009 @status:reverse-draft
  シナリオ: 一時停止中は通常メッセージを呼び出さず外部からの再開後に処理する
    前提 アクターに対して Suspend が送られている
    もし 通常メッセージが到着したあとに外部から Resume が送られる
    ならば 一時停止中は通常メッセージを呼び出さず再開後に処理する

  @SCN-MBX-011 @EARS-MBX-009 @EARS-MBX-012 @status:reverse-draft
  シナリオ: メッセージ処理の失敗で一時停止し親からの再開後に残余メッセージを処理する
    前提 複数のメッセージが積まれたメールボックスで最初の処理が失敗する
    もし メールボックスが一時停止して親の判断を待ち Resume を受ける
    ならば 再開前は次のメッセージを呼ばず再開後に残余メッセージを処理する

  @SCN-MBX-012 @EARS-MBX-010 @status:reverse-draft
  シナリオ: システムメッセージは通常メッセージより先に処理され開始済みドレインを完了してから通常処理へ戻る
    前提 通常メッセージが積まれた状態でシステムメッセージが到着する
    もし 次の通常メッセージの前またはドレイン中にシステムメッセージが到着する
    ならば すべてのシステムメッセージを通常メッセージより先に漏れなく処理する

  @SCN-MBX-013 @EARS-MBX-011 @status:reverse-draft
  シナリオ: 閉鎖後の通常送信・残余システムメッセージ・閉鎖後システムメッセージは DeadLetter へ送られる
    前提 メールボックスが Terminate により閉鎖され、配送対象は DeadLetter として発行される種類のメッセージである
    もし 閉鎖時に残っていたシステムメッセージや閉鎖後の通常・システムメッセージが存在する
    ならば 閉鎖後にアクターを呼び出さずすべての未処理メッセージを DeadLetter へ送る

  @SCN-MBX-014 @EARS-MBX-011 @EARS-MBX-013 @status:reverse-draft
  シナリオ: 外部閉鎖は実行中のワーカーを待ち門の外で起床とアクター解放を行う
    前提 メールボックスに待機中の予約または実行中のワーカーがある
    もし 外部閉鎖または実行中の Terminate がメールボックスを閉じる
    ならば 実行中の処理と競合せずゲート解放後に起床とアクター解放を完了する

  @SCN-MBX-015 @EARS-MBX-012 @EARS-MBX-025 @status:reverse-draft
  シナリオ: 受信中やドレイン中のパニックおよびシステムメッセージ失敗でも状態を壊さず復帰または終了へ繋ぐ
    前提 メッセージ受信またはシステムメッセージドレインの途中でパニックや失敗が発生する
    もし 回復可能なパニック・致死パニック・システムメッセージ失敗の各経路を処理する
    ならば 残余の再スケジュール・システムフラグ再設定・親への失敗通知または終了義務が保たれる

  @SCN-MBX-016 @EARS-MBX-014 @status:reverse-draft
  シナリオ: ディスパッチャがスケジュール予約を拒否したときスケジュールビットを下げて詰まりを防ぐ
    前提 スレッドプールがシャットダウンしており予約が拒否される状態である
    もし 送信者または実行完了時の再予約が拒否される
    ならば メールボックスはスケジュールビットを下げた状態へ戻す

  @SCN-MBX-017 @EARS-MBX-015 @EARS-MBX-016 @status:reverse-draft
  シナリオ: ControlAware メールボックスは ControlMessage を通常メッセージより先に各キュー FIFO で取り出す
    前提 ControlAware メールボックスが開いている
    もし 通常メッセージと ControlMessage を混在させて投入し順に取り出す
    ならば ControlMessage が通常メッセージより優先され各キュー内は FIFO で取り出される

  @SCN-MBX-018 @EARS-MBX-016 @EARS-MBX-017 @status:reverse-draft
  シナリオ: 有界 ControlAware メールボックスは容量超過を DeadLetter に送り無界では上限を超えて受理する
    前提 有界または無界の ControlAware メールボックスが開いている
    もし 容量を超える件数の通常メッセージと ControlMessage を投入する
    ならば 有界では容量を超えず超過分が DeadLetter になり無界では全件が受理される

  @SCN-MBX-019 @EARS-MBX-018 @status:reverse-draft
  シナリオ: 有界メールボックスで push 待機中の送信者は空き発生で起床し枠を奪われたら再び待機し期限超過は DeadLetter になる
    前提 容量 1 の有界メールボックスが満杯で送信者が push 待機している
    もし デキューで空きが生じて待機者が起床する、または別送信者が枠を取った後に再待機する、またはタイムアウトする
    ならば 空きを取れた待機者は投入を完了し枠を奪われた待機者は再待機しタイムアウトした送信者は DeadLetter になる

  @SCN-MBX-020 @EARS-MBX-019 @status:reverse-draft
  シナリオ: 有界メールボックスが閉鎖されると push 待機中の送信者を起こし閉鎖後の遅延投入を防いで DeadLetter にする
    前提 容量 1 の有界メールボックスが満杯で送信者が push 待機している
    もし メールボックスが閉鎖され待機者が起床して再試行する
    ならば キューは空のまま保たれ既存要素と待機中の送信メッセージはすべて DeadLetter になる

  @SCN-MBX-021 @EARS-MBX-020 @EARS-MBX-027 @status:reverse-draft
  シナリオ: BoundedBlockingQueue の put と take は満杯・空でブロックし相手の操作や要素の取り除きで登録順に起床する
    前提 容量 2 で背後に FIFO のキューを持つ BoundedBlockingQueue がある
    もし 満杯時に put を、空時に take を複数呼び出し、その後に take・put・poll・clear を行う
    ならば 待機者は取りこぼしなく登録順に起床して要素の投入または取得を完了し、remove・clear・drainTo も空きを待つ putter を起こし、drainTo は背後のキューの取り出しの順（ここでは FIFO）に移す

  @SCN-MBX-022 @EARS-MBX-026 @status:reverse-draft
  シナリオ: BoundedBlockingQueue の即時 offer・poll・peek はブロックせず満杯時は拒否し空時は未取得を返す
    前提 容量 2 で背後に FIFO のキューを持つ BoundedBlockingQueue がある
    もし 容量を超えて即時 offer を呼び、peek を呼び、空になるまで poll を呼ぶ
    ならば 満杯時の offer はブロックせず拒否され poll は FIFO で要素を返し空時は未取得を返し、peek は先頭を取り除かずに返す

  @SCN-MBX-023 @EARS-MBX-021 @status:reverse-draft
  シナリオ: BoundedBlockingQueue で外部シグナルにより起床した待機者は背後のキューを再確認して再待機する
    前提 BoundedBlockingQueue に満杯待機中の putter または空待機中の taker がいる
    もし 要素数が変化しないまま外部シグナルで待機者が起床する
    ならば 待機者はキューの状態を再確認し容量超過や空取りをせず再び待機する

  @SCN-MBX-024 @EARS-MBX-022 @status:reverse-draft
  シナリオ: BoundedBlockingQueue の期限付きの offer と poll は期限まで待ち期限を過ぎれば失敗を返す
    前提 容量 2 の BoundedBlockingQueue が満杯か空である
    もし 期限付きの offer か poll を呼び、期限内に空きか要素ができる場合と、できないまま期限を過ぎる場合を比べる
    ならば 期限内か期限に起きたときに空きか要素があれば受理か取得をして相手を起こし、無いまま期限を過ぎれば offer は false、poll は null を返す

  @SCN-MBX-025 @EARS-MBX-023 @status:reverse-draft
  シナリオ: BoundedBlockingQueue の remove で比較が失敗してもキュー内の既存要素を失わない
    前提 容量 2 の BoundedBlockingQueue に 2 要素が入っている
    もし 要素の比較が失敗する（原典では例外、Rust ではパニック）remove を実行する
    ならば キュー内の既存要素は消失せずそのまま取り出せる

  @SCN-MBX-026 @EARS-MBX-024 @status:reverse-draft
  シナリオ: BoundedBlockingQueue の反復子 remove は再挿入された同一オブジェクトを削除し同値の別オブジェクトは残す
    前提 BoundedBlockingQueue の先頭要素を反復子が保持している
    もし 保持中の削除・取り出し後の同一オブジェクト再挿入に対する削除・同値の別オブジェクト投入に対する削除を実行する
    ならば 同一オブジェクトだけが削除され値が等しい別オブジェクトはキューに残る

  @SCN-MBX-027 @EARS-MBX-003 @status:reverse-draft
  シナリオ: 閉じたメールボックスへの抑止の印の無いシステムメッセージは DeadLetter になり Unwatch は捨てられる
    前提 子アクターのメールボックスが既に閉じている
    もし Resume・Unwatch・Recreate・再送された停止要求が順に閉じたメールボックスへ届く
    ならば Resume と Recreate は DeadLetter に、停止要求は SuppressedDeadLetter になり、Unwatch は通知も DeadLetter も出さない

  @SCN-MBX-028 @EARS-MBX-011 @status:reverse-draft
  シナリオ: 閉じる前に受け付けた送信は閉鎖のドレインが待って取り出し閉じた後の送信は DeadLetter になる
    前提 送信者が閉鎖の前にメールボックスへの通常メッセージの送信を始めている
    もし メールボックスが閉じられ、その後に別の送信者が DeadLetter として発行される種類の通常メッセージを送る
    ならば 閉鎖の前に受け付けた送信のメッセージはドレインで取り出され、閉じた後の送信は DeadLetter になり、閉じたメールボックスの実行はメッセージを取り出さない

  @SCN-MBX-029 @EARS-MBX-007 @status:reverse-draft
  シナリオ: 送信者が競合しても実行は 1 つだけ渡されメッセージはキューに届いた順に取り出される
    前提 開いたメールボックスに 2 つの送信者がメッセージを送る
    もし 2 つの送信者が実行の予約を競い、渡された実行がメッセージを取り出す
    ならば 実行は 1 つだけ渡され、メッセージはキューに届いた順に取り出される

  @SCN-MBX-030 @EARS-MBX-008 @status:reverse-draft
  シナリオ: 実行の終わりに残ったメッセージは実行自身の予約か割り込んだ送信者の予約で拾われる
    前提 実行がメッセージを取り出している間に別の送信者がメッセージを送る
    もし 実行が終わって予約を外し、実行自身が再び予約するか、その間に送信者が予約する
    ならば 残ったメッセージのための実行がちょうど 1 つ渡される

  @SCN-MBX-031 @EARS-MBX-028 @status:reverse-draft
  シナリオ: 非負の期間から作った pushTimeOut は 0 なら即時になり正なら秒とナノ秒を変えずに期限として保つ
    前提 有界メールボックスに渡す pushTimeOut を非負の期間から作る
    もし 期間が 0 であるか、正の秒とナノ秒を持つ
    ならば 0 は待たない即時の待ち方になり、正の期間は同じ秒とナノ秒を期限に持つ有限の待ち方になり、即時の定数は待たず、無期限の定数は空きが出るまで待つ

  @SCN-MBX-032 @EARS-MBX-029 @status:reverse-draft
  シナリオ: 無界・有界の Priority メールボックスはコンパレータの優先順に取り出し有界満杯時は溢れを DeadLetter にする
    前提 無界または有界の Priority メールボックスが開いている
    もし 異なる優先度のメッセージを順不同で投入し、有界では容量を超える送信も行い、順に取り出す
    ならば 受理されたメッセージは低ランク優先のコンパレータ順に取り出され、有界の超過分は容量を超えず DeadLetter になる

  @SCN-MBX-033 @EARS-MBX-029 @status:reverse-draft
  シナリオ: 無界・有界の StablePriority メールボックスはコンパレータ優先順と同優先度内の FIFO 順序を保つ
    前提 無界または有界の StablePriority メールボックスが開いている
    もし 同じ優先度を含む複数のメッセージを投入して順に取り出す
    ならば 低ランク優先のコンパレータ順に従い、同じ優先度のメッセージは到着順（FIFO）に取り出される

  @SCN-MBX-034 @EARS-MBX-027 @status:reverse-draft
  シナリオ: 優先度キューを背後に持つ BoundedBlockingQueue の drainTo はコンパレータ優先順に移し空き待ちの putter を起こす
    前提 優先度付き背後キュー（安定 FIFO あり）を持つ有界 BoundedBlockingQueue に複数優先度の要素が入っている
    もし 最大件数を指定して drainTo を繰り返し呼ぶ
    ならば 要素はコンパレータ優先順（同優先度は到着順）に指定件数まで移され、1 件以上移したときに空き待ちの putter が起こされる

  @SCN-MBX-035 @EARS-MBX-006 @status:reverse-draft
  シナリオ: Priority メールボックスの終了時 cleanUp は残った通常メッセージをコンパレータ優先順で DeadLetter へ送る
    前提 優先度付きメールボックスに複数優先度の通常メッセージが残っている
    もし メールボックスを閉じて cleanUp を実行し、その後に追加メッセージを送る
    ならば 残っていた通常メッセージはコンパレータ優先順（同優先度は到着順）で DeadLetter へ送られ、閉鎖後の送信もキューに入らず DeadLetter になる

  @SCN-MBX-036 @EARS-MBX-001 @EARS-MBX-004 @status:reverse-draft
  シナリオ: 単一消費者用のメールボックスで連続送信と応答を処理する
    前提 dispatcher の throughput を 1 にし、SingleConsumerOnlyUnboundedMailbox または容量 1 の NonBlockingBoundedMailbox を選ぶ
    もし 受信前に 2 通送り、その後に同じ設定の 2 つのアクターが互いに応答を繰り返す
    ならば 非有界では両方を順に受け取り、有界では後の 1 通が DeadLetter になり、応答を終えた両アクターが停止する
