# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: Artery の UID 単位の検疫

  @SCN-RQU-001 @EARS-RQU-001 @EARS-RQU-002 @status:reverse-draft
  シナリオ: 現在の確定 UID をイベント発行前に検疫する
    前提 相手の UID をハンドシェイクで確定できる
    もし 未確定、別 UID、現在の UID の順で検疫を要求し、最後に同じ要求を繰り返す
    ならば 現在の UID の一度目の要求だけが検疫を登録し、登録後に検疫イベントを発行する

  @SCN-RQU-002 @EARS-RQU-003 @EARS-RQU-004 @status:reverse-draft
  シナリオ: 同じ UID への探索は遮断を解除しない
    前提 検疫済みの相手が同じ UID で応答する
    もし 探索用メッセージと制御メッセージを送り、同じ UID のハンドシェイク後に通常送信を試す
    ならば 探索と制御の送信はできるが、通常メッセージは相手に配信されない

  @SCN-RQU-003 @EARS-RQU-005 @EARS-RQU-006 @status:reverse-draft
  シナリオ: 新 UID を通し、検疫済みの旧 UID を各レーンで破棄する
    前提 旧 UID を検疫済みで、同じアドレスの相手が別 UID で立ち上がる
    もし 新 UID のハンドシェイクを完了し、制御・通常・大メッセージのレーンに旧 UID の封筒を受け取る
    ならば 世代を更新して新 UID の通常通信を再開し、旧 UID の3つの封筒をすべて破棄する

  @SCN-RQU-009 @EARS-RQU-011 @status:reverse-draft
  シナリオ: ハンドシェイク前に届いた封筒を転送する
    前提 相手とのハンドシェイクはまだ完了していない
    もし 確定していない UID から制御レーンの封筒を受け取る
    ならば 封筒を転送し、検疫の通知は返さない

  @SCN-RQU-004 @EARS-RQU-001 @EARS-RQU-003 @EARS-RQU-006 @status:reverse-draft
  シナリオ: 検疫通知の前後で処理が割り込んでも通常通信を通さない
    前提 旧 UID の封筒が受信検査を待っている
    もし その UID を検疫し、検疫通知の処理中に同じアドレスへ通常送信が再入する
    ならば 保留されていた封筒と再入した通常送信を破棄する

  @SCN-RQU-005 @EARS-RQU-008 @EARS-RQU-009 @status:reverse-draft
  シナリオ: レーンを停止してから期限後に登録を除去する
    前提 検疫済みの association が未使用になった
    もし アイドル停止の期限と登録除去の期限を順に迎え、除去後にキャッシュした association から送信を試す
    ならば 停止と除去の間は検疫記録を保ち、除去後の旧 association は使えず、別 UID の新しい association は送信できる

  @SCN-RQU-006 @EARS-RQU-001 @EARS-RQU-007 @status:reverse-draft
  シナリオ: harmless の通知設定と返信対象を区別する
    前提 相手の UID は harmless として検疫されている
    もし 通知伝播設定を切り替えて通常封筒を受け、heartbeat と Quarantined も受ける
    ならば どの封筒も破棄し、通常封筒への通知だけを伝播設定に従って送る

  @SCN-RQU-007 @EARS-RQU-006 @EARS-RQU-009 @status:reverse-draft
  シナリオ: 除去された association に届いていた封筒を破棄する
    前提 受信封筒が association を保持したまま受信検査を待っている
    もし その UID を検疫して association を期限後に除去し、新しい association に同じ UID を登録する
    ならば 保留した封筒は除去された association の検疫に従って破棄し、新しい association に届いた封筒は配信する

  @SCN-RQU-008 @EARS-RQU-010 @status:reverse-draft
  シナリオ: 除去された association は新しい受信封筒を保持しない
    前提 検疫済みの association が期限後にレジストリから除去された
    もし 除去された association に同じ UID の封筒が届き、その後に association を作り直して同じ UID とハンドシェイクする
    ならば 除去された association は封筒を保持せず、作り直した association にも受信検査を待つ封筒は残らない

  @SCN-RQU-010 @EARS-RQU-012 @status:reverse-draft
  シナリオ: アイドル状態の送信ストリームを停止し、遅延タイマと再開を扱う
    前提 相手の UID とハンドシェイクを完了し、通常送信を行った
    もし アイドル停止期限および遅延した固定遅延タイマ発火を経たあとに新しい通常送信を行う
    ならば アイドル時は通常ストリームを停止して次回タイマを発火時刻基準で再設定し、再開送信でストリームを再び有効にする

  @SCN-RQU-011 @EARS-RQU-013 @status:reverse-draft
  シナリオ: 検疫または同アドレス再起動の後に受信圧縮テーブルを除去する
    前提 相手の UID とハンドシェイクを完了し、その UID の受信圧縮テーブルが有効である
    もし その UID を検疫するか、検疫後に同じアドレスの別 UID とハンドシェイクを完了する
    ならば 旧 UID の受信圧縮テーブルを除去し、新 UID のハンドシェイク後は新世代の圧縮テーブルだけを残す

  @SCN-RQU-012 @EARS-RQU-014 @status:reverse-draft
  シナリオ: 自システム宛ての Quarantined 通知だけで検疫イベントを発行する
    前提 リモートシステムが制御ストリーム上で Quarantined 通知を送る
    もし 検疫後の応答で停止タイマを再設定しつつ、宛先一致・旧 UID・別アドレスの Quarantined 通知を受信する
    ならば 宛先アドレスと UID が一致する通知だけが ThisActorSystemQuarantinedEvent を発行し、不一致通知は無視される
