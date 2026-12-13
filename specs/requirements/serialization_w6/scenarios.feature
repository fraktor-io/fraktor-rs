# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: 非同期の直列化器と同期の呼び出し

  @SCN-ASER-001 @EARS-ASER-001 @status:reverse-draft
  シナリオ: 非同期の直列化器を引いて非同期の口で往復する
    前提 非同期の直列化器を型に割り当てる
    もし その型のメッセージで直列化器を引き、非同期の口で直列化と逆直列化をする
    ならば 同じ直列化器が返り、元と等しいメッセージが得られる

  @SCN-ASER-002 @EARS-ASER-002 @status:reverse-draft
  シナリオ: 同期の口で呼ぶと警告が出る
    前提 非同期の直列化器を型に割り当てる
    もし 同期の口で直列化と逆直列化をする
    ならば 呼び出しごとに警告が 1 回出る

  @SCN-ASER-003 @EARS-ASER-003 @status:reverse-draft
  シナリオ: 待てる構成で保留中の future を待つ
    前提 blocking-api の feature がある構成で、非同期の操作が保留中の future を返す
    もし 同期の口で呼び、別のスレッドが future を完了させる
    ならば 呼び出しは完了を待ち、完了した値か失敗を返す

  @SCN-ASER-004 @EARS-ASER-004 @status:reverse-draft
  シナリオ: 待てない構成で保留中の future を捨てる
    前提 blocking-api の feature が無い構成で、非同期の操作が保留中の future を返す
    もし 同期の口で呼ぶ
    ならば IllegalState の失敗が返り、future は完了しないまま捨てられる
