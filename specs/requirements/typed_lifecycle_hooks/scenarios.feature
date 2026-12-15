# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: typed アクターの終わり方と MDC

  @SCN-TLH-001 @EARS-TLH-001 @status:reverse-draft
  シナリオ: close は別のディスパッチャの子の停止を待つ
    前提 pinned ディスパッチャで子を動かすシステムがある
    もし close を呼ぶ
    ならば close が成功で戻ったときにはすべての子が止まり whenTerminated が完了しており、返事をしない終了フックがあれば期限で誤りを返す

  @SCN-TLH-002 @EARS-TLH-002 @status:reverse-draft
  シナリオ: PoisonPill はどのプロトコルでもシグナルとして届く
    前提 PoisonPillInterceptor で包んだアクターがある
    もし PoisonPill を送る
    ならば プロトコルが String でも Box<dyn Any + Send> でも PoisonPill でもアクターは止まる

  @SCN-TLH-003 @EARS-TLH-003 @status:reverse-draft
  シナリオ: 停止時のコールバックは PostStop の後に一度だけ走る
    前提 stopped_with_post_stop を返すアクターがある
    もし アクターを止める
    ならば 直前の PostStop が正常に終わればコールバックが一度だけ走り、失敗すれば走らない

  @SCN-TLH-004 @EARS-TLH-004 @status:reverse-draft
  シナリオ: 外側の with_mdc が勝ち、MDC は必ず消える
    前提 with_mdc を入れ子にして監督したアクターがある
    もし ログを出すメッセージと panic するメッセージを送る
    ならば 処理中のログは外側の MDC を持ち、処理の後のログと失敗のログはメッセージの MDC を持たない
