# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: StreamRefs（SourceRef・SinkRef・StreamRefResolver）
  Pekko v2.0.0 の原典コードとテストから順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-SRF-001 @EARS-SRF-001 @EARS-SRF-002 @EARS-SRF-003 @EARS-SRF-006 @EARS-SRF-010 @status:reverse-draft
  シナリオ: SourceRef が握手の後に順序どおり受理し、背圧に従って出し切ってから完了する
    前提 SourceRef の受信段は相手の握手を待っている
    もし 握手・下流の要求・要素2件の受理・RemoteStreamCompleted・下流の要求2回を順に実行する
    ならば 要素は順序番号どおりに出され、受信バッファが空になってから完了し、古い購読タイマーは何もせずに切れる

  @SCN-SRF-002 @EARS-SRF-005 @status:reverse-draft
  シナリオ: SourceRef の下流の取り消しが Ack か期限で終わり、待つ間に届いた要素を捨てる
    前提 SourceRef の受信段は Running で要素を1件出している
    もし 下流の取り消し・取り消しの後に届いた要素の処理・Ack の受信を順に実行する
    ならば 取り消しの後に届いた要素は下流へ出されずに捨てられ、Ack か取り消しの期限で取り消しが終わる

  @SCN-SRF-003 @EARS-SRF-004 @EARS-SRF-007 @EARS-SRF-009 @status:reverse-draft
  シナリオ: SourceRef が購読タイムアウトと相手の停止の期限で失敗し、停止の後の通知を捨てる
    前提 SourceRef の受信段は相手の購読か最終信号を待っている
    もし 購読タイムアウト、または相手の Terminated・遅れて届いた要素・終了期限を順に実行する
    ならば 受信段は失敗し、停止の後に届いた通知とタイマーは何も変えない

  @SCN-SRF-004 @EARS-SRF-008 @status:reverse-draft
  シナリオ: SourceRef が相手の失敗と信頼しない送信者の通知で失敗する
    前提 SourceRef の受信段は Running である
    もし RemoteStreamFailure か信頼しない送信者からの通知を受信する
    ならば 受信段は RemoteStreamRefActorTerminatedException か InvalidPartnerActorException で失敗する

  @SCN-SRF-005 @EARS-SRF-011 @EARS-SRF-012 @EARS-SRF-013 @EARS-SRF-015 @status:reverse-draft
  シナリオ: SinkRef が累積要求の範囲で順序どおりに送り、相手の停止を待って完了する
    前提 SinkRef の送信段は相手の累積要求を待っている
    もし 累積要求・要素の送出・小さい累積要求・要素の送出・上流の完了・相手の Terminated を順に実行する
    ならば 送った数は累積要求を超えず、追加の累積要求で止まらず、相手の Terminated を受けてから完了する

  @SCN-SRF-006 @EARS-SRF-014 @EARS-SRF-017 @EARS-SRF-018 @EARS-SRF-020 @status:reverse-draft
  シナリオ: SinkRef が接続前の終了を接続後に送り、接続されなければ購読タイムアウトで失敗する
    前提 SinkRef の送信段は初期の相手なしで作られている
    もし 上流の失敗・最初の累積要求・相手の Terminated を順に実行するか、購読タイムアウトを起こす
    ならば 保留した失敗は接続の直後に相手へ送られ、接続されないときは購読タイムアウトで失敗し、停止の後は何も送らない

  @SCN-SRF-007 @EARS-SRF-016 @EARS-SRF-019 @status:reverse-draft
  シナリオ: SinkRef が相手の取り消しに Ack を返し、最終信号より先の Terminated では期限を待つ
    前提 SinkRef の送信段は接続済みで自分の最終信号をまだ送っていない
    もし 相手の取り消しの受信、または相手の Terminated と期限か遅れて届いた取り消しを順に実行する
    ならば 取り消しでは上流を取り消して Ack を返し、Terminated の後は期限までに最終信号が無ければ失敗する

  @SCN-SRF-008 @EARS-SRF-021 @EARS-SRF-022 @status:reverse-draft
  シナリオ: SourceRef と SinkRef は1回だけ実体化できる
    前提 SourceRef または SinkRef は未実体化である
    もし 同じ参照の実体化を3回要求する
    ならば 1回目だけが成功し、残りは already been materialized で断られる

  @SCN-SRF-009 @EARS-SRF-023 @status:reverse-draft
  シナリオ: StreamRefResolver が SourceRef と SinkRef を直列化形式から同じアクターへ解決する
    前提 SourceRef または SinkRef が手元のアクターを指している
    もし 直列化形式へ変えてから解決する
    ならば 解決した参照は既定のアドレスを補った同じアクターを指す

  @SCN-SRF-010 @EARS-SRF-024 @status:reverse-draft
  シナリオ: SourceRef 側の取り消しと SinkRef 側の完了が交差しても両端が止まる
    前提 SourceRef と SinkRef は接続して流れている
    もし 下流の取り消しと上流の完了を互いに届く前に起こし、通知・期限・Terminated を順に届ける
    ならば 両端は完了か失敗で止まり、どちらも相手を待ち続けない
