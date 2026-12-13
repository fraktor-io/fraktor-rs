# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: TimerGraphStageLogic と時間・タイムアウト・遅延・ウィンドウ演算子
  Pekko v2.0.0 の原典コードとテストから順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-STT-001 @EARS-STT-001 @status:reverse-draft
  シナリオ: タイマーの予約・キャンセル・再予約後に最新世代のみが発火し keepAlive も動作する
    前提 タイマーは未登録である
    もし 予約・キャンセル・再予約・最新世代配送・keepAlive 注入を順に実行する
    ならば 古い世代は発火せず最新世代のみ 1 回 onTimer が呼ばれる

  @SCN-STT-002 @EARS-STT-002 @EARS-STT-003 @EARS-STT-004 @status:reverse-draft
  シナリオ: GroupedWeightedWithin のタイマー・閾値フラッシュと TakeWithin の期限完了が成立する
    前提 グループバッファは空である
    もし 要素投入・タイマーフラッシュ・連続投入による閾値フラッシュ・TakeWithin 完了を実行する
    ならば 空グループは放出されずバッファは上限未満に保たれ TakeWithin 後は放出されない

  @SCN-STT-003 @EARS-STT-001 @EARS-STT-005 @status:reverse-draft
  シナリオ: タイムアウト満了でタイマーを閉じてステージ失敗へ遷移する
    前提 タイマーが予約済みである
    もし タイムアウト満了を実行する
    ならば ステージがタイムアウト失敗し活性タイマーがクリアされる
