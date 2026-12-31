# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: Stream 逆圧・バッファ・Batch/Conflate・Expand/Extrapolate
  Pekko v2.0.0 原典コードと原典 Spec から順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-SRB-001 @EARS-SRB-001 @EARS-SRB-002 @EARS-SRB-003 @status:reverse-draft
  シナリオ: Buffer の直通し・Backpressure・上流完了時ドレインが守られる
    前提 ステージが初期状態である
    もし 原典 Pekko v2.0.0 が定める遷移系列を実行する
    ならば 対象ドメインのすべての不変条件が成り立つ

  @SCN-SRB-002 @EARS-SRB-004 @EARS-SRB-006 @status:reverse-draft
  シナリオ: Batch と Conflate の pending 退避・逆圧・再シードが守られる
    前提 ステージが初期状態である
    もし 原典 Pekko v2.0.0 が定める遷移系列を実行する
    ならば 対象ドメインのすべての不変条件が成り立つ

  @SCN-SRB-003 @EARS-SRB-005 @status:reverse-draft
  シナリオ: Expand と Extrapolate はイテレータ残余をドレインしてから完了する
    前提 ステージが初期状態である
    もし 原典 Pekko v2.0.0 が定める遷移系列を実行する
    ならば 対象ドメインのすべての不変条件が成り立つ
