# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: KillSwitch（UniqueKillSwitch・SharedKillSwitch）
  Pekko v2.0.0 の原典コードとテストから順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-SKS-001 @EARS-SKS-001 @EARS-SKS-002 @status:reverse-draft
  シナリオ: UniqueKillSwitch の shutdown で流れが完了し、後の abort は無視される
    前提 UniqueKillSwitch を挟んだ流れが要素を素通しで流している
    もし shutdown を呼んで知らせが届いた後に abort を呼ぶ
    ならば 流れは完了し、後の abort は何も変えない

  @SCN-SKS-002 @EARS-SKS-007 @status:reverse-draft
  シナリオ: UniqueKillSwitch の abort で流れが同じ例外で失敗する
    前提 UniqueKillSwitch を挟んだ流れが稼働している
    もし abort を呼んで知らせが届く
    ならば 流れは abort の例外で失敗する

  @SCN-SKS-003 @EARS-SKS-001 @EARS-SKS-006 @EARS-SKS-007 @status:reverse-draft
  シナリオ: SharedKillSwitch の shutdown と abort が登録済みのすべての流れに届く
    前提 1つの SharedKillSwitch から2つの流れを materialize している
    もし shutdown か abort を呼び、知らせを順に届ける
    ならば 2つの流れがどちらも同じ終わり方をする

  @SCN-SKS-004 @EARS-SKS-003 @status:reverse-draft
  シナリオ: 終わった SharedKillSwitch から materialize した流れは即座に終わる
    前提 SharedKillSwitch は既に abort されている
    もし 新しい流れを materialize する
    ならば 流れは登録されずに開始と同時に abort の例外で失敗する

  @SCN-SKS-005 @EARS-SKS-004 @status:reverse-draft
  シナリオ: 正常に完了した流れには後の shutdown も残った知らせも効かない
    前提 SharedKillSwitch の流れの一方が正常に完了しているか、知らせを受ける前に止まる
    もし shutdown を呼ぶか、取り出した知らせが届く前に流れが止まる
    ならば 止まった流れの状態は変わらず、終わりの遷移は1回だけである

  @SCN-SKS-006 @EARS-SKS-002 @EARS-SKS-005 @status:reverse-draft
  シナリオ: 聞き手の callback の中から呼んだ abort は無視される
    前提 SharedKillSwitch の2つの流れに shutdown の知らせを取り出した
    もし ロックを離してから1つ目の callback を呼び、その中で abort を呼び、続けて2つ目に届ける
    ならば abort は無視され、2つの流れはどちらも完了する
