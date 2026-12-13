# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: VirtualPublisher（Sink.asPublisher(fanout = false)）の購読・登録・タイムアウト
  Pekko v2.0.0 の VirtualPublisher と PublisherSink から順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-SVP-001 @EARS-SVP-001 @EARS-SVP-003 @EARS-SVP-004 @status:reverse-draft
  シナリオ: 利用者の subscribe が先のとき registerPublisher で 1 回接続し後続購読者を拒否する
    前提 VirtualPublisher は Empty 状態である
    もし 利用者が subscribe した後に実 Publisher が登録されさらに 2 人目が subscribe する
    ならば 1 人目だけが実 Publisher へ接続されて状態が Inert になり 2 人目は拒否される

  @SCN-SVP-002 @EARS-SVP-001 @EARS-SVP-003 @EARS-SVP-004 @status:reverse-draft
  シナリオ: registerPublisher が先のとき利用者の subscribe で 1 回接続し後続購読者を拒否する
    前提 VirtualPublisher は Empty 状態である
    もし 実 Publisher が登録された後に利用者が subscribe しさらに 2 人目が subscribe する
    ならば 1 人目だけが実 Publisher へ接続されて状態が Inert になり 2 人目は拒否される

  @SCN-SVP-003 @EARS-SVP-002 @status:reverse-draft
  シナリオ: 未登録状態で CancelTermination が発火すると後の利用者購読者を拒否する
    前提 VirtualPublisher は Empty 状態である
    もし CancelTermination タイムアウト後に実 Publisher が登録され利用者が subscribe する
    ならば 利用者購読者は接続されず拒否される

  @SCN-SVP-004 @EARS-SVP-002 @status:reverse-draft
  シナリオ: 実 Publisher 登録後に CancelTermination が発火すると後の利用者購読者を拒否する
    前提 VirtualPublisher に実 Publisher が登録済みである
    もし CancelTermination タイムアウト後に利用者が subscribe する
    ならば 利用者購読者は接続されず拒否される

  @SCN-SVP-005 @EARS-SVP-003 @EARS-SVP-004 @status:reverse-draft
  シナリオ: WarnTermination タイムアウトは警告のみで後続の利用者購読を許可する
    前提 VirtualPublisher に実 Publisher が登録済みである
    もし WarnTermination タイムアウト後に利用者が subscribe する
    ならば 警告が記録され利用者は実 Publisher へ 1 回接続される
