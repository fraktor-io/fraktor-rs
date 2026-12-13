# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: Sink.actorRef と Sink.actorRefWithBackpressure（転送順・ack・入力バッファ・終了の通知）
  Pekko v2.0.0 の原典コードとテストから順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-SAK-001 @EARS-SAK-001 @EARS-SAK-002 @status:reverse-draft
  シナリオ: Sink.actorRef が要素を順に転送して完了を送る
    前提 Sink.actorRef は上流から引いている
    もし 上流が 3 つの要素を送ってから完了する
    ならば 対象アクターは 3 つの要素を順に受け取り、最後に完了のメッセージを 1 回受け取る

  @SCN-SAK-002 @EARS-SAK-003 @status:reverse-draft
  シナリオ: 上流の失敗で失敗のメッセージを送る
    前提 Sink.actorRef は要素を 1 つ転送した
    もし 上流が失敗する
    ならば 対象アクターは失敗のメッセージを 1 回受け取り、ステージは失敗する

  @SCN-SAK-003 @EARS-SAK-004 @status:reverse-draft
  シナリオ: 対象アクターの終了でストリームを取り消す
    前提 Sink.actorRef は対象アクターを監視している
    もし 対象アクターが終了し、その通知が処理される前に要素が 1 つ届く
    ならば 通知の処理でステージが完了し、以後は何も転送しない

  @SCN-SAK-004 @EARS-SAK-005 @EARS-SAK-007 @status:reverse-draft
  シナリオ: 背圧つきの Sink が ack ごとに 1 要素を送り、バッファを流してから完了する
    前提 Sink.actorRefWithBackpressure は onInitMessage を送った
    もし 要素を送り、ack と ack に当たらないメッセージを返し、上流が完了する（ackMessage を指定しない設定ではどのメッセージも ack になる）
    ならば 要素は ack 1 つにつき 1 つ送られ、バッファが空になって ack を受けてから完了のメッセージが送られる

  @SCN-SAK-005 @EARS-SAK-006 @status:reverse-draft
  シナリオ: 入力バッファが満杯のときに ack で上流から引き直す
    前提 Sink.actorRefWithBackpressure は大きさ 1 の入力バッファが満杯で上流から引いていない
    もし ack を返す
    ならば 上流から引き直してから要素を送り、以後も要素を送り続ける

  @SCN-SAK-006 @EARS-SAK-008 @status:reverse-draft
  シナリオ: 大きさ 0 の入力バッファを拒む
    前提 Sink.actorRefWithBackpressure に大きさ 0 の入力バッファを与える
    もし 実体化する
    ならば IllegalArgumentException で実体化が失敗する

  @SCN-SAK-007 @EARS-SAK-009 @status:reverse-draft
  シナリオ: 突然の停止で AbruptStageTerminationException の失敗を 1 回送る
    前提 Sink.actorRefWithBackpressure は処理待ちの ack と入力バッファの要素を持つ
    もし マテリアライザが止まる
    ならば 処理待ちの ack と入力バッファは捨てられ、失敗のメッセージが 1 回だけ送られる
