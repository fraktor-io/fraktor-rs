# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: Stream 監督指示・エラー回復・エラー変換・wireTap 異常隔離
  Pekko v2.0.0 原典コードと原典 Spec から順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-SSR-001 @EARS-SSR-001 @EARS-SSR-002 @EARS-SSR-003 @EARS-SSR-004 @EARS-SSR-009 @status:reverse-draft
  シナリオ: 監督指示 Stop・Resume・Restart と onErrorContinue が原典通りに動作する
    前提 ステージが初期状態である
    もし 原典 Pekko v2.0.0 が定める遷移系列を実行する
    ならば 対象ドメインのすべての不変条件が成り立つ

  @SCN-SSR-002 @EARS-SSR-005 @EARS-SSR-008 @status:reverse-draft
  シナリオ: recover・onErrorComplete・wireTap が失敗を適切に回復または隔離する
    前提 ステージが初期状態である
    もし 原典 Pekko v2.0.0 が定める遷移系列を実行する
    ならば 対象ドメインのすべての不変条件が成り立つ

  @SCN-SSR-003 @EARS-SSR-006 @EARS-SSR-007 @status:reverse-draft
  シナリオ: recoverWithRetries の回数上限と mapError のエラー置換が守られる
    前提 ステージが初期状態である
    もし 原典 Pekko v2.0.0 が定める遷移系列を実行する
    ならば 対象ドメインのすべての不変条件が成り立つ
