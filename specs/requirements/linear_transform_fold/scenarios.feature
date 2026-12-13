# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: Stream 線形要素変換・収集・畳み込み・状態付き変換
  Pekko v2.0.0 原典コードと原典 Spec から順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-SLT-001 @EARS-SLT-001 @EARS-SLT-002 @status:reverse-draft
  シナリオ: Map・Filter・Collect・CollectFirst・CollectWhile の要求駆動と早期完了が守られる
    前提 ステージが初期状態である
    もし 原典 Pekko v2.0.0 が定める遷移系列を実行する
    ならば 対象ドメインのすべての不変条件が成り立つ

  @SCN-SLT-002 @EARS-SLT-003 @EARS-SLT-004 @EARS-SLT-005 @status:reverse-draft
  シナリオ: Scan の zero 先行・Fold の 1 回放出・Reduce の空失敗が守られる
    前提 ステージが初期状態である
    もし 原典 Pekko v2.0.0 が定める遷移系列を実行する
    ならば 対象ドメインのすべての不変条件が成り立つ

  @SCN-SLT-003 @EARS-SLT-006 @status:reverse-draft
  シナリオ: StatefulMap と StatefulMapConcat の状態保持と onComplete 末尾放出が守られる
    前提 ステージが初期状態である
    もし 原典 Pekko v2.0.0 が定める遷移系列を実行する
    ならば 対象ドメインのすべての不変条件が成り立つ
