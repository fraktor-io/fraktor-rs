# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: typed タイマー実行例

  @SCN-TTE-001 @EARS-TTE-001 @status:reverse-draft
  シナリオ: Buncher の期限と件数での送信
    前提 項目を保持していない Buncher がある
    もし 項目を順に送り時計を進める
    ならば 最初の入力で期限が決まり、上限に達するか期限が来た時点で項目が入力順に届く

  @SCN-TTE-002 @EARS-TTE-002 @status:reverse-draft
  シナリオ: TailChopping の予備送信と最初の応答
    前提 主と予備の宛先がある
    もし 主の応答か期限を待ち、予備の応答または最終期限まで時計を進める
    ならば 最初の応答を返して停止する。双方が応答しなければ予備送信後の期限にタイムアウトを一度返す

  @SCN-TTE-003 @EARS-TTE-003 @status:reverse-draft
  シナリオ: 固定遅延での許可と待機枠
    前提 最初の許可を渡した rate limiter の待機枠が二件埋まっている
    もし 次の要求を送り補充を二回進める
    ならば 次の要求は拒否され、待機中の二件は到着順に一回の補充につき一件ずつ許可される
