# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: stream-typed ActorSource と ActorSink のバッファ・ack 背圧・終了プロトコル
  Pekko v2.0.0 の原典コードとテストから順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-TAS-001 @EARS-TAS-001 @status:reverse-draft
  シナリオ: ActorSource がドレイン完了・ドレイン中失敗・キャンセル時にバッファを破棄し実体化アクターを停止する
    前提 ActorSource はバッファ上限 2 の実行状態である
    もし 要素を投入して completionMatcher でドレイン完了するか failureMatcher・キャンセルを実行する
    ならば 終了状態でバッファと ack 待ちが空になり実体化アクターが停止する

  @SCN-TAS-002 @EARS-TAS-002 @EARS-TAS-003 @EARS-TAS-004 @EARS-TAS-005 @EARS-TAS-006 @status:reverse-draft
  シナリオ: ActorSink が init と ack の背圧プロトコル・再入直列化・終了通知 1 回性・対象アクター終了キャンセルを守る
    前提 ActorSink は未初期化状態である
    もし onInitMessage と ack 応答の後に要素送信・再入 ack 送信・完了または対象アクター終了を実行する
    ならば 初期化前送信や二重終了通知や二重送信は起きず対象アクター終了でキャンセルされる
