# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: log と logWithMarker（水準・Off・extract と marker・失敗の記録・監督・ロガー）
  Pekko v2.0.0 の原典コードとテストから順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-SLG-001 @EARS-SLG-001 @EARS-SLG-002 @EARS-SLG-004 @status:reverse-draft
  シナリオ: 既定の水準で各要素と上流の完了を Debug で記録する
    前提 log は既定の水準を持つ
    もし 要素を 2 つ通してから上流が完了する
    ならば 各要素が Debug で 1 回ずつ記録されてから下流へ渡り、上流の完了が Debug で 1 回記録される

  @SCN-SLG-002 @EARS-SLG-001 @EARS-SLG-002 @status:reverse-draft
  シナリオ: 要素の記録を Off にすると extract を評価しない
    前提 logWithMarker は onElement が Off で extract が例外を投げる
    もし 要素を 2 つ通してから上流が完了する
    ならば extract は評価されず、要素はそのまま渡り、上流の完了だけが記録される

  @SCN-SLG-003 @EARS-SLG-001 @EARS-SLG-006 @status:reverse-draft
  シナリオ: Attributes の水準で記録し、marker を要素の記録にだけ付ける
    前提 logWithMarker は onElement が Warning、onFinish が Info の水準を持つ
    もし 要素を 1 つ通してから上流が完了する
    ならば 要素は marker 付きの Warning で、上流の完了は marker なしの Info で記録される

  @SCN-SLG-004 @EARS-SLG-003 @status:reverse-draft
  シナリオ: 上流の失敗を水準に応じた形で記録する
    前提 log は onFailure が Error か Debug の水準を持つ
    もし 上流が失敗する
    ならば Error では原因の例外を添えて、Debug では原因を文中に入れて記録される

  @SCN-SLG-005 @EARS-SLG-007 @status:reverse-draft
  シナリオ: 渡された LoggingAdapter で記録する
    前提 log に LoggingAdapter を渡す
    もし 要素を 1 つ通してから上流が完了する
    ならば 記録はすべて渡されたアダプタから出る

  @SCN-SLG-006 @EARS-SLG-005 @status:reverse-draft
  シナリオ: extract の例外を監督の判断に従って扱う
    前提 log の extract が例外を投げる
    もし Resume か Stop の監督で要素を通す
    ならば Resume ではすべての要素が飛ばされて完了し、Stop ではステージが失敗する

  @SCN-SLG-007 @EARS-SLG-004 @status:reverse-draft
  シナリオ: 下流の取り消しを 1 回だけ記録し、引いていた要素を記録しない
    前提 log は上流から引いている
    もし 下流が取り消す
    ならば 下流の終了が 1 回だけ記録され、以後は何も記録されない
