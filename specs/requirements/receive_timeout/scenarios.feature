# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: ReceiveTimeout の設定・再予約・発火・停止・再起動・子終了フック・0 遅延起動・typed の通知
  receive_timeout.qnt と typed_receive_timeout.qnt の不変条件・遷移・証人からリバースで起こした受け入れの具体例（reverse-draft）。
  壊した版で不変条件が破れる run（負の対照）はシナリオにせず、links.yaml の negative_control_runs で EARS に結ぶ。

  @SCN-RT-001 @EARS-RT-001 @EARS-RT-002 @status:reverse-draft
  シナリオ: 有限タイムアウトを設定すると予約され、無限または未指定へ戻すと取り消される
    前提 アクターセルの受信タイムアウトは未指定でタスクは空である
    もし 受信タイムアウトを正の有限時間に設定するメッセージの処理を終える（処理の後の検査を含む）
    ならば タイムアウトタスクは予約状態になり世代が 1 つ進む
    もし 受信タイムアウトを無限または未指定へ変えるメッセージの処理を終える（処理の後の検査を含む）
    ならば タイムアウトタスクは空に戻る

  @SCN-RT-002 @EARS-RT-003 @status:reverse-draft
  シナリオ: 通常メッセージを処理すると有限タイムアウトの期限が予約し直される
    前提 アクターセルに有限の受信タイムアウトが予約されている
    もし タイムアウトに影響する通常メッセージを処理する（そのハンドラは受信タイムアウト設定を変えない）
    ならば タイムアウトタスクは新しい世代の予約状態へ更新される

  @SCN-RT-003 @EARS-RT-004 @status:reverse-draft
  シナリオ: NotInfluenceReceiveTimeout メッセージは予約済みの期限も発火済みタスクも動かさず ReceiveTimeout 処理後に再予約される
    前提 アクターセルに有限の受信タイムアウトの期限が予約されている
    もし NotInfluenceReceiveTimeout メッセージを設定変更なしで処理する
    ならば 予約済みの期限は動かない
    もし 期限が到達して ReceiveTimeout が積まれ、さらに NotInfluenceReceiveTimeout メッセージを設定変更なしで処理する
    ならば タイムアウトタスクは発火済みのまま維持される
    もし キューに積まれた ReceiveTimeout を処理する（そのハンドラは受信タイムアウト設定を変えない）
    ならば ReceiveTimeout が 1 回配送されタイムアウトタスクが予約状態に戻る

  @SCN-RT-004 @EARS-RT-005 @EARS-RT-006 @status:reverse-draft
  シナリオ: 期限到達で発火した ReceiveTimeout は送信元なし（noSender）で 1 回だけ積まれる
    前提 アクターセルに有限の受信タイムアウトが予約されている
    もし 予約された期限が到達する
    ならば タイムアウトタスクは発火済みになり送信元なしの ReceiveTimeout が 1 件だけ積まれる

  @SCN-RT-005 @EARS-RT-007 @status:reverse-draft
  シナリオ: 発火後にタイムアウトを解除しても既にキューへ積まれた ReceiveTimeout は配送される
    前提 有限の受信タイムアウトが発火し ReceiveTimeout が 1 件メールボックスに積まれている
    もし 受信タイムアウトを未指定へ変えるメッセージの処理を終えて（処理の後の検査を含む）から積まれた ReceiveTimeout を処理する（そのハンドラは受信タイムアウト設定を変えない）
    ならば タイムアウトタスクは空になり ReceiveTimeout は 1 件配送される

  @SCN-RT-006 @EARS-RT-001 @EARS-RT-005 @EARS-RT-007 @status:reverse-draft
  シナリオ: ReceiveTimeout 待機中に再度有限設定すると新しい期限が予約され 2 回分の配送が保存される
    前提 有限の受信タイムアウトが発火し ReceiveTimeout が 1 件メールボックスに積まれている
    もし 受信タイムアウトを再度正の有限時間に設定するメッセージの処理を終えて（処理の後の検査を含む）新しい期限が到達する
    ならば メールボックスに ReceiveTimeout が 2 件積まれる
    もし 2 件の ReceiveTimeout を順に処理する（そのハンドラは受信タイムアウト設定を変えない）
    ならば ReceiveTimeout は 2 件とも配送される

  @SCN-RT-007 @EARS-RT-008 @status:reverse-draft
  シナリオ: アクターを停止すると予約済みタイムアウトが取り消され発火しない
    前提 アクターセルに有限の受信タイムアウトが予約されている
    もし アクターセルを停止する
    ならば タイムアウトタスクは空になり以降の期限到達は起こらない

  @SCN-RT-008 @EARS-RT-009 @status:reverse-draft
  シナリオ: 生成処理とライフサイクルフックが設定を変えなければ、再起動しても受信タイムアウト設定と待機中 ReceiveTimeout が保持され期限が再予約される
    前提 有限の受信タイムアウトが発火し ReceiveTimeout が 1 件メールボックスに残っている
    かつ 生成処理（コンストラクタ・factory）とライフサイクルフック（既定の postRestart が呼ぶ preStart を含む）は受信タイムアウト設定を変えない
    もし アクターセルが失敗後に再起動する
    ならば 受信タイムアウトは有限設定のまま新しい期限が予約され待機中の ReceiveTimeout も 1 件残る

  @SCN-RT-009 @EARS-RT-010 @status:reverse-draft
  シナリオ: 子アクター終了フックが設定を変えない場合、親のタイムアウト期限は移動せず維持される
    前提 親アクターセルに有限の受信タイムアウトが予約されている
    かつ 子の終了は保留中の再起動・生成・停止を完了させない
    もし 子アクター終了フックが設定を変えずに実行される
    ならば 親のタイムアウトタスクと世代は変更されず維持される

  @SCN-RT-010 @EARS-RT-010 @status:reverse-draft
  シナリオ: 子アクター終了フックがタイムアウトを解除しても既存の期限は残り発火と配送の後に取り消される
    前提 親アクターセルに有限の受信タイムアウトが予約されている
    かつ 子の終了は保留中の再起動・生成・停止を完了させない
    もし 子アクター終了フックが受信タイムアウトを未指定へ変更する
    ならば 既存のタイムアウトタスクは予約状態のまま残る
    もし その期限が到達し積まれた ReceiveTimeout を処理する（そのハンドラは受信タイムアウト設定を変えない）
    ならば ReceiveTimeout は 1 件配送され処理後の検査でタイムアウトタスクが空になる

  @SCN-RT-011 @EARS-RT-010 @status:reverse-draft
  シナリオ: 子アクター終了フックでの設定変更は次の通常または NotInfluenceReceiveTimeout メッセージ処理時に反映される
    前提 親アクターセルの受信タイムアウトは未指定でタスクは空である
    かつ 子の終了は保留中の再起動・生成・停止を完了させない
    もし 子アクター終了フックが正の有限時間の受信タイムアウトを設定する
    ならば その時点ではタスクは空のままである
    もし 次の通常メッセージか NotInfluenceReceiveTimeout メッセージを処理する（そのハンドラは受信タイムアウト設定を変えない）
    ならば その処理の後の検査で期限が予約される

  @SCN-RT-012 @EARS-RT-011 @status:reverse-draft
  シナリオ: preStart の 0 遅延タイムアウト起動時に PoisonPill が先着すると 2 回の 0 遅延タイムアウトはいずれも deadLetters へ破棄される
    前提 preStart で 0 遅延の受信タイムアウトを設定するアクターへ起動前から PoisonPill が積まれている
    かつ PoisonPill が最初に処理されるメッセージである
    もし 起動と PoisonPill 処理が完了する
    ならば アクターは停止し PoisonPill 処理前後の 2 件の 0 遅延 ReceiveTimeout は配送されず破棄される

  @SCN-RT-013 @EARS-RT-012 @status:reverse-draft
  シナリオ: 投入順に実行するディスパッチャで先行メッセージが無く停止もしなければ、FSM の 0 遅延 StateTimeout と 0 遅延 ReceiveTimeout が重なると StateTimeout が先に届き続けて ReceiveTimeout も届く
    前提 ディスパッチャは 0 遅延の送信を投入順に実行する
    かつ 起動前に FSM アクターへ他のメッセージは積まれていない
    かつ StateTimeout のハンドラはアクターを停止しない
    かつ FSM アクターが 0 遅延の StateTimeout と 0 遅延の受信タイムアウトを同時に設定して起動する
    もし 起動時の 0 遅延メッセージが配送される
    ならば StateTimeout が ReceiveTimeout より先に届き続けて 0 遅延の ReceiveTimeout も届く

  @SCN-RT-014 @EARS-RT-001 @status:reverse-draft
  シナリオ: NotInfluenceReceiveTimeout メッセージのハンドラで設定を変えると、変えた設定で期限が予約し直される
    前提 アクターセルの受信タイムアウトは未指定か、正の有限時間の期限が予約されている
    もし NotInfluenceReceiveTimeout メッセージのハンドラが受信タイムアウトを正の有限時間に設定する
    ならば ハンドラの後の検査でタイムアウトタスクは新しい世代の予約状態になる

  @SCN-RT-015 @EARS-RT-013 @status:reverse-draft
  シナリオ: typed の behavior が設定した受信タイムアウトは、期限ごとに保持している通知を届ける
    前提 typed のアクターは受信タイムアウトを設定していない
    もし behavior が通知 a で受信タイムアウトを設定し、ほかのメッセージを処理したあと、期限が過ぎる
    ならば behavior は通知 a を受け取る
    もし さらに期限が過ぎる
    ならば behavior は通知 a をもう一度受け取る
    もし behavior が通知 b で設定し直してから期限が過ぎる
    ならば behavior は通知 b を受け取る

  @SCN-RT-016 @EARS-RT-013 @status:reverse-draft
  シナリオ: 期限と競合した設定し直しが先に処理されると、ReceiveTimeout は新しい通知を届ける
    前提 typed の behavior は通知 a で受信タイムアウトを設定している
    もし 通知 b での設定し直しがメールボックスに積まれたまま期限が過ぎ、ReceiveTimeout がその後ろに積まれる
    ならば behavior は通知 a ではなく通知 b を受け取る

  @SCN-RT-020 @EARS-RT-013 @status:reverse-draft
  シナリオ: 期限と競合したほかのメッセージが先に処理されても、ReceiveTimeout は保持している通知を届ける
    前提 typed の behavior は通知 a で受信タイムアウトを設定している
    もし 設定を変えないメッセージがメールボックスに積まれたまま期限が過ぎ、ReceiveTimeout がその後ろに積まれる
    ならば behavior はそのメッセージのあとに通知 a を受け取る

  @SCN-RT-017 @EARS-RT-014 @status:reverse-draft
  シナリオ: 解除したあとに届いた ReceiveTimeout は捨てられる
    前提 typed の behavior は通知 a で受信タイムアウトを設定している
    もし behavior が受信タイムアウトを解除し、そのあとに classic の ReceiveTimeout がアクターへ届く
    ならば behavior は何も受け取らず、アクターはほかのメッセージに応え続ける

  @SCN-RT-021 @EARS-RT-014 @status:reverse-draft
  シナリオ: 解除の後ろに積まれた ReceiveTimeout は捨てられる
    前提 typed の behavior は通知 a で受信タイムアウトを設定し、その期限は有効なままである
    もし 解除がメールボックスに積まれたまま期限が過ぎ、ReceiveTimeout がその後ろに積まれる
    ならば behavior は何も受け取らない

  @SCN-RT-018 @EARS-RT-014 @status:reverse-draft
  シナリオ: 通知を処理する behavior がその場で解除すると、そのあとは何も届かない
    前提 typed の behavior は通知 a で受信タイムアウトを設定し、通知 a の処理の中で受信タイムアウトを解除する
    もし 期限が過ぎて通知 a を受け取ったあと、classic の ReceiveTimeout がもう一度アクターへ届く
    ならば behavior は通知 a を 1 回だけ受け取る

  @SCN-RT-019 @EARS-RT-015 @status:reverse-draft
  シナリオ: 停止の後ろに積まれた ReceiveTimeout は届かない
    前提 typed の behavior は通知 a で受信タイムアウトを設定している
    もし 停止の命令がメールボックスに積まれたまま期限が過ぎ、ReceiveTimeout がその後ろに積まれる
    ならば アクターは停止し、behavior は通知 a を受け取らない

  @SCN-RT-022 @EARS-RT-003 @EARS-RT-004 @status:reverse-draft
  シナリオ: Identify と NotInfluenceReceiveTimeout は期限を動かさず、通常メッセージは期限を予約し直す
    前提 アクターセルに有限の受信タイムアウトが予約されている
    もし Identify と NotInfluenceReceiveTimeout メッセージを設定変更なしで順に処理する
    ならば 予約済みの期限と世代は変わらない
    もし 通常メッセージを設定変更なしで処理する
    ならば タイムアウトタスクは新しい世代の予約状態へ更新される

  @SCN-RT-023 @EARS-RT-001 @EARS-RT-005 @status:reverse-draft
  シナリオ: 発火した ReceiveTimeout は設定された有限タイムアウトの Duration を運ぶ
    前提 アクターセルの受信タイムアウトは未指定である
    もし 受信タイムアウトを特定の有限時間に設定し、予約された期限が到達する
    ならば 発火した ReceiveTimeout は設定された有限時間と同じ Duration を保持する

  @SCN-RT-024 @EARS-RT-004 @status:reverse-draft
  シナリオ: Timers で定期送信された NotInfluenceReceiveTimeout メッセージは受信タイムアウトの期限を維持する
    前提 アクターセルに有限の受信タイムアウトが予約されている
    もし Timers 経由で送信された NotInfluenceReceiveTimeout メッセージを処理する
    ならば 予約済みの期限と世代は変わらず、期限到達時に設定された Duration の ReceiveTimeout が積まれる

  @SCN-RT-025 @EARS-RT-001 @status:reverse-draft
  シナリオ: NotInfluenceReceiveTimeout ハンドラ内でタイムアウトを複数回変更しても最後の設定で 1 回だけ再予約される
    前提 アクターセルに有限の受信タイムアウトが予約されている
    もし 1 回の NotInfluenceReceiveTimeout ハンドラの中で受信タイムアウトを別の値へ変えてから元の有限時間へ戻す
    ならば ハンドラの後の検査で最後の設定の Duration を持つ新しい世代の期限が予約される

  @SCN-RT-026 @EARS-RT-001 @EARS-RT-009 @status:reverse-draft
  シナリオ: 再起動の preStart で初めて設定した受信タイムアウトは finishRecreate の検査で即座に予約される
    前提 アクターセルの受信タイムアウトは未指定でタスクは空である
    もし アクターセルが失敗後に再起動し、再起動時の preStart で初めて有限の受信タイムアウトを設定する
    ならば finishRecreate の検査で期限が予約され、期限到達時に設定された Duration の ReceiveTimeout が積まれる
