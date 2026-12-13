# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: Stream CancellationStrategy とライフサイクルフック
  Pekko v2.0.0 原典コードと原典 Spec から順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-SCL-001 @EARS-SCL-001 @EARS-SCL-005 @status:reverse-draft
  シナリオ: 即時 CancellationStrategy 解決と Sink.onComplete の 1 回通知が守られる
    前提 ステージが初期状態である
    もし 原典 Pekko v2.0.0 が定める遷移系列を実行する
    ならば 対象ドメインのすべての不変条件が成り立つ

  @SCN-SCL-002 @EARS-SCL-002 @status:reverse-draft
  シナリオ: AfterDelay は別経路の先行完了により抑止される
    前提 ステージが初期状態である
    もし 原典 Pekko v2.0.0 が定める遷移系列を実行する
    ならば 対象ドメインのすべての不変条件が成り立つ

  @SCN-SCL-003 @EARS-SCL-003 @EARS-SCL-004 @status:reverse-draft
  シナリオ: doOnFirst は初回のみ発火し doOnCancel は原因分類付きで 1 回発火する
    前提 ステージが初期状態である
    もし 原典 Pekko v2.0.0 が定める遷移系列を実行する
    ならば 対象ドメインのすべての不変条件が成り立つ
