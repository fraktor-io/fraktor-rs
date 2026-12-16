# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: 外出の依頼ごとに子アクターを起動する

  @SCN-CPS-001 @EARS-CPS-001 @status:reverse-draft
  シナリオ: 2 人の持ち物が別々の順番で届く
    前提 Alice と Bobby がそれぞれ外出を依頼した
    もし Alice の鍵と Bobby の財布が届き、Alice が返事を待つ時間を過ぎる
    ならば どちらの子も返事をせずに残りの持ち物を待つ
    かつ それぞれの持ち物がそろうと、その子だけが依頼者に返事をして停止する
