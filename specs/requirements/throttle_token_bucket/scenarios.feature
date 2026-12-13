# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: Throttle（TokenBucket・Shaping・Enforcing・監督）
  Pekko v2.0.0 の原典コードとテストから順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-STH-001 @EARS-STH-001 @EARS-STH-003 @EARS-STH-004 @status:reverse-draft
  シナリオ: Shaping モードでトークン消費・監督スキップ・遅延中上流完了の保持後に要素を放出して完了する
    前提 Throttle は Shaping モードで満タンのバーストを持つ
    もし 予算内 2 要素の放出・costFn スキップ・予算超過の遅延予約・上流完了・タイマー放出を順に実行する
    ならば 保持要素が放出された直後にステージが完了しバケットはリセットされない

  @SCN-STH-002 @EARS-STH-001 @EARS-STH-002 @status:reverse-draft
  シナリオ: Enforcing モードでトークン補充と消費の後に不足が発生すると即座に失敗する
    前提 Throttle は初期状態である
    もし Enforcing モード選択・消費・補充・消費・予算超過を実行する
    ならば 遅延タイマーは起動せずステージが即座に失敗する
