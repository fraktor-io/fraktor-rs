# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: RestartSource・RestartFlow・RestartSink と RetryFlow
  Pekko v2.0.0 の原典コードとテストから順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-SRR-001 @EARS-SRR-001 @EARS-SRR-002 @status:reverse-draft
  シナリオ: RestartWithBackoffLogic が期限超過で再起動回数をリセットし上限到達で終了伝播する
    前提 Restart ステージは初期状態である
    もし 失敗再起動・タイマー発火・期限超過・上限回数の再起動・上限到達終了を順に実行する
    ならば restartCount は maxRestarts を超えず上限到達後は再起動せず終了する

  @SCN-SRR-002 @EARS-SRR-003 @EARS-SRR-004 @status:reverse-draft
  シナリオ: RetryFlowCoordinator が再試行中の外部上流完了を放出まで待機して完了する
    前提 RetryFlowCoordinator は待機状態である
    もし 外部要素投入・再試行予約・外部上流完了・最終結果放出を順に実行する
    ならば retryNo は maxRetries 以下に保たれ放出後にステージが完了する

  @SCN-SRR-003 @EARS-SRR-003 @status:reverse-draft
  シナリオ: 進行中要素が無い状態で内部フローが要素を放出すると失敗する
    前提 RetryFlowCoordinator は進行中要素が空である
    もし 内部フローからの不正な要素放出を実行する
    ならば ステージが失敗状態へ遷移する
