# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: Phi Accrual と RemoteWatcher の監視

  @SCN-RFD-001 @EARS-RFD-001 @EARS-RFD-002 @EARS-RFD-003 @status:reverse-draft
  シナリオ: 初回応答が来ないときは猶予後に検知を始める
    前提 新しい監視対象が heartbeat に応答していない
    もし 猶予内で heartbeat を再送し、応答のないまま初回応答の期限を迎える
    ならば 猶予内は到達可能かつ未監視を保ち、期限後の擬似 heartbeat で初期履歴を使って監視を始める

  @SCN-RFD-002 @EARS-RFD-001 @EARS-RFD-005 @status:reverse-draft
  シナリオ: 送信済みで応答がない間も受信からの時間を測る
    前提 一度 heartbeat の応答を受け取り、検知器が監視を開始している
    もし 再送した heartbeat が応答待ちのまま、最後の応答からの経過時間が閾値に達する
    ならば 送信で受信時刻を更新せず、対象を到達不能と判定する

  @SCN-RFD-003 @EARS-RFD-003 @EARS-RFD-004 @status:reverse-draft
  シナリオ: 初回の推定標本を埋めてから最古の間隔を追い出す
    前提 初回 heartbeat の推定標本で履歴窓が埋まっている
    もし 到達可能な対象からさらに heartbeat が届く
    ならば 窓の上限を保ち、最後に受け取った間隔を追加して最古の間隔だけを追い出す

  @SCN-RFD-004 @EARS-RFD-005 @status:reverse-draft
  シナリオ: 許容停止時間と偏差の下限を適用して閾値の直前と一致を分ける
    前提 正常な heartbeat が届き、履歴に同じ間隔が並ぶ場合もある
    もし 許容停止時間と偏差の下限を適用した φ が閾値の直前と一致になる時点で到達性を読む
    ならば 閾値の直前は到達可能で、閾値と一致したときは到達不能とする

  @SCN-RFD-005 @EARS-RFD-004 @EARS-RFD-006 @status:reverse-draft
  シナリオ: 長時間の停止後の応答で復帰し履歴を汚さない
    前提 対象の φ が閾値を超えているが、RemoteWatcher はまだ到達不能を通知していない
    もし 長い無応答の後で heartbeat を受信する
    ならば 検知器は直近の受信時刻を更新して到達可能に戻し、長い間隔を窓に加えない

  @SCN-RFD-006 @EARS-RFD-008 @EARS-RFD-009 @status:reverse-draft
  シナリオ: 解除、リセット、停止で古い監視状態を持ち越さない
    前提 履歴を持つ検知器と初回応答待ちの監視がある
    もし レジストリのリセット、最後の監視解除、RemoteWatcher の停止を順に試す
    ならば 古い履歴を捨て、監視対象外の間と停止後は保留していた heartbeat で監視を開始しない

  @SCN-RFD-007 @EARS-RFD-007 @EARS-RFD-008 @status:reverse-draft
  シナリオ: 到達不能通知中に届く監視の変更を後から処理する
    前提 監視対象への heartbeat が途絶えた
    もし RemoteWatcher が到達不能を通知する途中で、新しい watch または unwatch が届く
    ならば 通知を完了してから監視の変更を処理し、最後の監視を解除した後の再監視は新しい検知器を使う
