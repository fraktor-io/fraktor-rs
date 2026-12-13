# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: 分岐演算子 Broadcast・Balance・Partition・WireTap・alsoTo
  Pekko v2.0.0 原典コードと原典 Spec から順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-FOR-001 @EARS-FOR-001 @EARS-FOR-002 @status:reverse-draft
  シナリオ: Broadcast は全出力 pull で上流を pull し nonEagerCancelOutputs のキャンセルで継続する
    前提 2 出力の Broadcast が稼働している
    もし 全出力 pull 後に push するまたは nonEager 出力がキャンセルする
    ならば 同期配布され nonEager 除外出力のキャンセルでは稼働を継続する

  @SCN-FOR-002 @EARS-FOR-003 @status:reverse-draft
  シナリオ: Balance は waitForAllDownstreams 中の未 pull 出力キャンセルで待機を解除し Partition は範囲外で失敗する
    前提 Balance または Partition が稼働している
    もし Balance で片側 pull 後に他方がキャンセルするまたは Partition で範囲外添字を受ける
    ならば Balance は待機解除して上流を pull し Partition は失敗終了する

  @SCN-FOR-003 @EARS-FOR-004 @status:reverse-draft
  シナリオ: WireTap は outTap のキャンセル後も outMain の pull を透過する
    前提 WireTap の両出力が開いている
    もし outTap がキャンセルした後に outMain が pull する
    ならば ステージは稼働を維持し上流へ pull する
