# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: Stream 基本 Source と基本 Sink
  Pekko v2.0.0 原典コードと原典 Spec から順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-SBS-001 @EARS-SBS-001 @EARS-SBS-003 @status:reverse-draft
  シナリオ: SingleSource と IteratorSource が要素数通りに要求駆動放出する
    前提 ステージが初期状態である
    もし 原典 Pekko v2.0.0 が定める遷移系列を実行する
    ならば 対象ドメインのすべての不変条件が成り立つ

  @SCN-SBS-002 @EARS-SBS-002 @status:reverse-draft
  シナリオ: MaybeSource が解決・下流キャンセル・異常停止のすべてで Promise を確定する
    前提 ステージが初期状態である
    もし 原典 Pekko v2.0.0 が定める遷移系列を実行する
    ならば 対象ドメインのすべての不変条件が成り立つ

  @SCN-SBS-003 @EARS-SBS-004 @EARS-SBS-005 @EARS-SBS-006 @status:reverse-draft
  シナリオ: Head・HeadOption・TakeLast・NeverSink の終端と上限が守られる
    前提 ステージが初期状態である
    もし 原典 Pekko v2.0.0 が定める遷移系列を実行する
    ならば 対象ドメインのすべての不変条件が成り立つ

  @SCN-SBS-004 @EARS-SBS-007 @status:reverse-draft
  シナリオ: SeqSink とその複製が受信した要素と終端を独立して記録する
    前提 同じ SeqSink とその複製を別々のグラフで実体化する
    もし 空のまま、または交互に要素を送り、一方を完了させ、もう一方を失敗させる
    ならば 各グラフは開始時と受信のたびに一件ずつ要求し、自分の受信順と終端だけを保持する
