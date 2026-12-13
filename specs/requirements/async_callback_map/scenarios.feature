# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: AsyncCallback と非同期変換演算子（mapAsync・foldAsync・scanAsync・foreachAsync）
  Pekko v2.0.0 の原典コードとテストから順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-SAM-001 @EARS-SAM-001 @EARS-SAM-002 @status:reverse-draft
  シナリオ: AsyncCallback が開始前事象を先にフラッシュし停止後の呼び出しを拒否する
    前提 コールバックは開始前の PreStart 状態である
    もし 開始前 invoke・onStart フラッシュ・実行中 invoke・停止・停止後 invokeWithFeedback を順に実行する
    ならば 開始前事象が先に配送され停止後にハンドラは実行されず detached 失敗が記録される

  @SCN-SAM-002 @EARS-SAM-003 @EARS-SAM-004 @EARS-SAM-005 @EARS-SAM-007 @EARS-SAM-008 @status:reverse-draft
  シナリオ: MapAsync と FoldAsync/ScanAsync が並列上限・順序・パーティション排他・完了待機を守る
    前提 MapAsync とパーティション状態は空である
    もし 別パーティションの 2 要素を投入し後続完了・先頭完了・順序放出・ScanAsync 初期値・FoldAsync 完了を実行する
    ならば 進行中数が parallelism 以下に保たれ順序通りに放出され空になってから FoldAsync が完了する

  @SCN-SAM-003 @EARS-SAM-003 @EARS-SAM-006 @status:reverse-draft
  シナリオ: MapAsyncUnordered の完了順放出と Stop 時の 1 回 decider 評価による即座の失敗
    前提 2 要素が進行中である
    もし 後続スロット完了を非順序放出し先頭スロット失敗で Stop を実行する
    ならば decider 評価回数は 1 回以内で即座にステージ失敗へ遷移する
