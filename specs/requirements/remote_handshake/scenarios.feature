# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: Artery の基本ハンドシェイク

  @SCN-RHS-001 @EARS-RHS-001 @status:reverse-draft
  シナリオ: 初回の pull で HandshakeReq が先に出る
    前提 相手が既知の接続と UID が未確定の接続がある
    もし それぞれの送信レーンを初めて pull する
    ならば どちらも自分の UniqueAddress と相手の Address を含む HandshakeReq を先に送る

  @SCN-RHS-002 @EARS-RHS-002 @EARS-RHS-006 @EARS-RHS-011 @status:reverse-draft
  シナリオ: 応答を待つ間は再送し通常メッセージを止める
    前提 送信レーンが初回の HandshakeReq を送り、ハンドシェイクの完了を待っており、送信元に通常メッセージがある
    もし 需要がある状態で再送 tick が来て、その後に制御レーンから HandshakeRsp が届く
    ならば 通常メッセージは待機中には送られず、UID 確定とタイマ停止の後に送られる

  @SCN-RHS-003 @EARS-RHS-003 @EARS-RHS-004 @status:reverse-draft
  シナリオ: 自分宛の HandshakeReq に応答する
    前提 相手の UID は未確定で、宛先が違う要求と自分宛の要求を受信する
    もし 宛先を照合し、自分宛の要求の完了通知を処理する
    ならば 宛先の違う要求では確定も応答もせず、自分宛の要求では相手を確定し自分の UniqueAddress を返す

  @SCN-RHS-004 @EARS-RHS-003 @EARS-RHS-008 @status:reverse-draft
  シナリオ: 送信元を確定するまで通常メッセージを落とす
    前提 相手の UID がまだ登録されていない
    もし ハンドシェイクの前後に通常メッセージが届く
    ならば UID 確定前のメッセージは破棄し、確定後はその UID のメッセージを渡す

  @SCN-RHS-005 @EARS-RHS-005 @status:reverse-draft
  シナリオ: 閉じたレーンが保留と再送を残さない
    前提 応答待ちのレーンと、制御フレームの後に通常メッセージを保留しているレーンがある
    もし 待機期限に到達するか、保留中のレーンが停止する
    ならば タイムアウトは失敗になり、両方とも保留状態と再送を残さない

  @SCN-RHS-006 @EARS-RHS-007 @EARS-RHS-008 @EARS-RHS-013 @status:reverse-draft
  シナリオ: 隔離済み UID の要求・遅延応答と通常メッセージを受け取る
    前提 古い相手の UID を隔離し、その後に新 UID とハンドシェイクを完了する
    もし 隔離済みの旧 UID から HandshakeReq、新 UID の完了後に旧 UID の遅延 HandshakeRsp、そして旧 UID の通常メッセージが届く
    ならば 隔離済みの旧 UID の HandshakeReq には HandshakeRsp を返し、遅延 HandshakeRsp では応答の UID を確かめる前に最終利用時刻を更新したうえで旧 UID を新世代として登録し、隔離の記録を保って旧 UID の通常メッセージを破棄する

  @SCN-RHS-015 @EARS-RHS-018 @EARS-RHS-013 @status:reverse-draft
  シナリオ: 別アドレスの相手の UID が自分と一致する
    前提 期待した相手は自分とは別の正規アドレスを持つ
    もし 相手が制御レーンで自分と数値が同じ UID を含む HandshakeRsp を返す
    ならば 最終利用時刻を更新し、応答の相手を登録して送信レーンを完了する

  @SCN-RHS-007 @EARS-RHS-009 @status:reverse-draft
  シナリオ: 定期 HandshakeReq の後で保留メッセージを送る
    前提 送信レーンは完了し、再挿入の間隔が経過した
    もし 通常メッセージを受け取って次の pull が届く
    ならば 定期 HandshakeReq を先に送り、次の pull で保留した通常メッセージを送る

  @SCN-RHS-008 @EARS-RHS-010 @status:reverse-draft
  シナリオ: アイドル中の生存を確認する
    前提 完了済みレーンに保留メッセージがなく、下流に需要がある
    もし 生存確認の間隔が経過する
    ならば 通常メッセージがなくても HandshakeReq を送る

  @SCN-RHS-016 @EARS-RHS-010 @status:reverse-draft
  シナリオ: 制御レーンの生存確認間隔を転送設定から決める
    前提 アイドル隔離時間は 6 時間である
    もし 制御レーンの設定を再送間隔 1 秒と 3000 秒でそれぞれ作る
    ならば 生存確認間隔はそれぞれ 2160 秒と 3000 秒になり、通常レーンと大メッセージレーンには設定されない

  @SCN-RHS-009 @EARS-RHS-005 @EARS-RHS-011 @status:reverse-draft
  シナリオ: 既知の UID と送信レーンの完了を区別する
    前提 最初の pull より前に受信側で相手の UID が登録された
    もし 送信レーンが最初の pull を処理する前か、処理した後に開始時の期限に達する
    ならば pull 前のレーンはタイムアウトし、pull で完了したレーンは期限と再送のタイマを解除している

  @SCN-RHS-010 @EARS-RHS-012 @status:reverse-draft
  シナリオ: 要求で相手の世代が変わったときに利用時刻を更新する
    前提 相手の UID が未登録か隔離済みで、生存確認の間隔が経過している
    もし 初回、同じ UID、別の UID の順に自分宛の HandshakeReq を完了するか、隔離の後に新しい UID の HandshakeReq を完了する
    ならば 初回と同じ UID では最終利用時刻を保ち、別の UID か隔離した UID の後の UID を登録したときに更新する

  @SCN-RHS-011 @EARS-RHS-014 @status:reverse-draft
  シナリオ: 完了前に経過した再挿入の間隔を完了後に生かす
    前提 HandshakeReq を送って応答を待っている
    もし 応答の前か完了の処理の途中に再挿入の間隔が経過し、その後でハンドシェイクが完了する
    ならば 完了後の最初の通常メッセージより先に HandshakeReq を送り、通常メッセージは次の pull で送る

  @SCN-RHS-012 @EARS-RHS-005 @EARS-RHS-015 @status:reverse-draft
  シナリオ: 止まった送信レーンでも受信のハンドシェイクを完了する
    前提 送信レーンが期限に達して止まっている
    もし 相手から自分宛の HandshakeReq が届き、ハンドシェイクを完了する
    ならば 相手の UID を登録して HandshakeRsp を返し、止まったレーンの状態は変えず、再開したレーンは最初の pull で完了する

  @SCN-RHS-013 @EARS-RHS-016 @status:reverse-draft
  シナリオ: 通常レーンで届いた要求にも制御ストリームで応答する
    前提 相手が通常レーンだけで接続を始める
    もし その通常レーンで HandshakeReq が届く
    ならば HandshakeRsp を制御ストリームで送り、相手はその応答でハンドシェイクを完了する

  @SCN-RHS-014 @EARS-RHS-017 @EARS-RHS-012 @status:reverse-draft
  シナリオ: UID 0 も登録と置き換えの対象にする
    前提 相手の UID が未登録である
    もし UID 0 の通常メッセージ、UID 0 の HandshakeRsp、UID 0 の通常メッセージ、別の UID の HandshakeReq の順に届く
    ならば 未登録の間は配送せず、UID 0 を登録した後は配送し、別の UID が UID 0 を置き換えたときに最終利用時刻を更新する

  @SCN-RHS-017 @EARS-RHS-009 @EARS-RHS-010 @status:reverse-draft
  シナリオ: 生存確認が先に送られたとき、届いた通常メッセージを次の pull で送る
    前提 完了済みの送信レーンが生存確認を送り、上流に要求した 1 通がまだ届いていない
    もし 再挿入の期限が経過した状態でその 1 通が届く
    ならば 注入タイマーを再設定してそのメッセージを保留し、次の pull で通常メッセージを送る

  @SCN-RHS-018 @EARS-RHS-005 @EARS-RHS-011 @status:reverse-draft
  シナリオ: 完了通知の処理中に届いた期限と初回 pull を順に適用する
    前提 初回 pull の前に相手の UID が確定し、送信側はその完了通知を処理している
    もし 通知の処理中に初回 pull より早くハンドシェイク期限が届く
    ならば 処理を戻した時点でレーンが期限切れとなり、後続の pull でも要求を送らない。初回 pull が先に届いた場合はハンドシェイクを完了して期限を解除する

  @SCN-RHS-019 @EARS-RHS-008 @EARS-RHS-015 @status:reverse-draft
  シナリオ: 送信レーン停止後も登録済み UID の通常メッセージを受信する
    前提 送信レーンが停止または期限切れになった
    もし 受信側で相手の UID を確定してから通常メッセージを受け取る
    ならば 登録済みで退役していない UID のメッセージを配送し、未知の UID のメッセージは捨てる
