# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: Stream グルーピング・スライディング・制限・取得破棄・挿入
  Pekko v2.0.0 原典コードと原典 Spec から順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-SWL-001 @EARS-SWL-001 @EARS-SWL-002 @EARS-SWL-003 @status:reverse-draft
  シナリオ: GroupedWeighted と GroupedAdjacentByWeighted の重み・キー境界が守られる
    前提 ステージが初期状態である
    もし 原典 Pekko v2.0.0 が定める遷移系列を実行する
    ならば 対象ドメインのすべての不変条件が成り立つ

  @SCN-SWL-002 @EARS-SWL-004 @status:reverse-draft
  シナリオ: Sliding は step > n のとき未完ウィンドウのみ完了時フラッシュする
    前提 ステージが初期状態である
    もし 原典 Pekko v2.0.0 が定める遷移系列を実行する
    ならば 対象ドメインのすべての不変条件が成り立つ

  @SCN-SWL-003 @EARS-SWL-005 @EARS-SWL-006 @EARS-SWL-007 @status:reverse-draft
  シナリオ: LimitWeighted 超過失敗・Take 上限完了・Drop と Intersperse が原典通りに動作する
    前提 ステージが初期状態である
    もし 原典 Pekko v2.0.0 が定める遷移系列を実行する
    ならば 対象ドメインのすべての不変条件が成り立つ

  @SCN-SWL-004 @EARS-SWL-008 @EARS-SWL-009 @status:reverse-draft
  シナリオ: GroupedAdjacentByWeighted の関数の失敗は同じエラーのまま監督の判定に従う
    前提 ステージが初期状態である
    もし 原典 Pekko v2.0.0 が定める遷移系列を実行する
    ならば 対象ドメインのすべての不変条件が成り立つ

  @SCN-SWL-005 @EARS-SWL-010 @EARS-SWL-011 @status:reverse-draft
  シナリオ: GroupedAdjacentByWeighted のキーの比較の失敗は監督を通らずにストリームを失敗させる
    前提 ステージが初期状態である
    もし 原典 Pekko v2.0.0 が定める遷移系列を実行する
    ならば 対象ドメインのすべての不変条件が成り立つ
