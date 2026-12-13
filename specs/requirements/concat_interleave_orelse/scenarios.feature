# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: 逐次・切替合流演算子 Concat・Prepend・Append・Interleave・OrElse
  Pekko v2.0.0 原典コードと原典 Spec から順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-CIO-001 @EARS-CIO-001 @EARS-CIO-002 @status:reverse-draft
  シナリオ: Concat は先頭完了後に次入力へ進み Interleave は segmentSize で折り返し切替する
    前提 2 入力の Concat または Interleave が稼働している
    もし Concat で先頭完了後に次入力を処理し Interleave で segmentSize 件放出後に完了する
    ならば 先頭未完了での先読みがなくセグメントカウンタが常に上限未満に保たれる

  @SCN-CIO-002 @EARS-CIO-003 @EARS-CIO-004 @status:reverse-draft
  シナリオ: OrElse は一次要素で二次キャンセルし空完了時のみ二次切替し一次失敗時は失敗終了する
    前提 2 入力の OrElse が稼働している
    もし 一次要素送出・一次空完了・一次失敗の各経路を実行する
    ならば 一次要素時は二次キャンセル、空完了時は二次切替、失敗時は非切替で失敗終了する
