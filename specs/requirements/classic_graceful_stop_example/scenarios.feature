# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: classic の gracefulStop の実行例

  @SCN-CGS-001 @EARS-CGS-001 @status:reverse-draft
  シナリオ: 稼働中の仕事の転送
    前提 子のワーカーを watch する稼働中のコーディネーターがある
    もし 何も残っていない状態で仕事を1件送る
    ならば コーディネーターとワーカーに1通ずつ、合わせて2通が届く

  @SCN-CGS-002 @EARS-CGS-002 @status:reverse-draft
  シナリオ: Shutdown の後の拒否と子を待つ停止
    前提 子のワーカーを watch する稼働中のコーディネーターがある
    もし gracefulStop で Shutdown を送り、続けて仕事を1件送ってから1通ずつ配る
    ならば ワーカーが止まり、仕事が断られ、そのあとコーディネーターが止まって gracefulStop が true で終わる
