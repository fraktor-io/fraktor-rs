# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: 同期整列演算子 Zip・ZipWith・ZipN・ZipAll・ZipLatest・ZipWithIndex・Unzip
  Pekko v2.0.0 原典コードと原典 Spec から順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-ZUA-001 @EARS-ZUA-001 @EARS-ZUA-002 @status:reverse-draft
  シナリオ: Zip は全入力揃いで放出し ZipAll は片側完了後も補完で継続する
    前提 2 入力の Zip または ZipAll が稼働している
    もし 全入力到着でペア放出し ZipAll では片側完了後に他方要素を補完放出する
    ならば 未揃い放出がなく ZipAll は片側完了のみで終了しない

  @SCN-ZUA-002 @EARS-ZUA-003 @EARS-ZUA-004 @status:reverse-draft
  シナリオ: ZipLatest は両側初回到着後に放出し Unzip は片側キャンセル後も残存出力を継続し全出力キャンセルで終了する
    前提 ZipLatest または Unzip が稼働している
    もし ZipLatest で両側到着後に放出して完了し Unzip で片側キャンセル後に残存出力を pull して全出力キャンセルする
    ならば 初回未揃い放出がなく Unzip の稼働全出力同期 pull と全出力キャンセル終了が守られる

  @SCN-ZUA-003 @EARS-ZUA-005 @status:reverse-draft
  シナリオ: ZipAll は両側の完了と排出の後も下流 pull が届くまで完了しない
    前提 2 入力の ZipAll が稼働し下流 pull が未着である
    もし 両方の入力が未放出要素を残さずに完了する
    ならば ZipAll は完了せず、次の下流 pull で完了する
