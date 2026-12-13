# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: GraphStageLogic ライフサイクル（段 1 範囲）
  Pekko v2.0.0 の GraphStage と GraphInterpreter のライフサイクル規則から順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-SSL-001 @EARS-SSL-001 @EARS-SSL-002 @EARS-SSL-003 @EARS-SSL-005 @status:reverse-draft
  シナリオ: preStart 後に全ポートが閉じると postStop が 1 回だけ実行されて終了する
    前提 ステージは未開始状態である
    もし preStart が実行され入力ポートと出力ポートが閉じて終了処理が走る
    ならば preStart と postStop はそれぞれ 1 回だけ実行され終了後にハンドラは呼ばれない

  @SCN-SSL-002 @EARS-SSL-004 @status:reverse-draft
  シナリオ: keepGoing が有効な間は全ポートが閉じても終了せず解除後に終了する
    前提 ステージが開始済みで keepGoing が有効である
    もし 入力ポートと出力ポートが閉じる
    ならば keepGoing が解除されるまでステージは終了せず解除後に postStop が 1 回実行される

  @SCN-SSL-003 @EARS-SSL-002 @EARS-SSL-004 @status:reverse-draft
  シナリオ: completeStage は保留 emit が無い前提で keepGoing 中であっても全ポートを閉鎖し正常終了させる
    前提 ステージが開始済みで keepGoing が有効かつ保留中の Emitting ハンドラが無い
    もし completeStage が実行され終了処理が走る
    ならば 入出力ポートが閉鎖され失敗フラグを立てずに postStop が 1 回実行される

  @SCN-SSL-004 @EARS-SSL-006 @status:reverse-draft
  シナリオ: failStage は未閉鎖かつ下流未キャンセルの出力ポートを失敗かつ閉鎖状態にして終了させる
    前提 ステージが開始済みで出力ポートが未閉鎖かつ下流未キャンセルである
    もし failStage が実行され終了処理が走る
    ならば 入出力ポートが閉鎖され未閉鎖かつ下流未キャンセルだった出力ポートが失敗状態となり postStop が 1 回実行される

  @SCN-SSL-005 @EARS-SSL-007 @status:reverse-draft
  シナリオ: 保留 Emitting ハンドラがある状態で completeStage を呼ぶと保留要素送出後に出力閉鎖と postStop が走る
    前提 ステージが開始済みで出力ポートに保留中の Emitting ハンドラが存在する
    もし completeStage が呼ばれた後に保留要素が送出完了する
    ならば 保留送出が完了するまで出力は閉じず送出完了後に出力が閉じて postStop が 1 回実行される

  @SCN-SSL-006 @EARS-SSL-008 @status:reverse-draft
  シナリオ: 保留 Emitting ハンドラがある状態で failStage を呼ぶと保留送出を打ち切って出力を失敗閉鎖し終了する
    前提 ステージが開始済みで出力ポートに保留中の Emitting ハンドラが存在する
    もし failStage が実行され終了処理が走る
    ならば 保留中の Emitting は打ち切られ出力ポートは失敗かつ閉鎖状態となり postStop が 1 回実行される
