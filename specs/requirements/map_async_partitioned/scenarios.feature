# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: キーごとの非同期処理

  @SCN-MAP-001 @EARS-MAP-001 @status:reverse-draft
  シナリオ: 後続のキーが先に完了する
    前提 A1、B2、B3 の順に入力し、A1 と B2 が実行中である
    もし B2 が先に完了する
    ならば 順序ありでは A1 の出力を待ち、順序なしでは B2 を出力して B3 を開始する

  @SCN-MAP-002 @EARS-MAP-002 @status:reverse-draft
  シナリオ: キャンセル後に処理が完了する
    前提 B2 が実行中で B3 が待機している
    もし 下流がキャンセルした後に B2 が完了する
    ならば B2 を出力せず B3 も開始しない
