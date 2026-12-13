# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: Source.actorRefWithBackpressure（保留 1 要素・push 後の ack・ack 前の次要素での失敗）
  Pekko v2.0.0 の原典コードとテストから順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-SAP-001 @EARS-SAP-001 @EARS-SAP-003 @status:reverse-draft
  シナリオ: 要素を放出するたびに ack を返し、Draining で保留を流してから完了する
    前提 Source.actorRefWithBackpressure は下流の要求を持つ
    もし 要素を 1 つずつ送り、Draining の完了メッセージを送る
    ならば 各要素は保留を空にしてから 1 回だけ ack され、ack に応じて直ちに届いた次の要素は受け付けられ、保留が空になってから完了し、完了後の要素は dead letters に回る

  @SCN-SAP-002 @EARS-SAP-002 @status:reverse-draft
  シナリオ: ack 前の次の要素でステージを失敗させる
    前提 Source.actorRefWithBackpressure は下流の要求を持たない
    もし ack を待たずに 2 つの要素を送る
    ならば 2 つ目の要素で IllegalStateException によりステージが失敗し、ack は送られない

  @SCN-SAP-003 @EARS-SAP-004 @status:reverse-draft
  シナリオ: Immediately の完了と failureMatcher の失敗
    前提 Source.actorRefWithBackpressure は保留中の要素か放出済みの要素を持つ
    もし Immediately の完了メッセージか Status.Failure を送る
    ならば 保留を放出せずに直ちに完了するか失敗する

  @SCN-SAP-004 @EARS-SAP-005 @status:reverse-draft
  シナリオ: 取り消しで保留と処理前のメッセージを ack なしで捨てる
    前提 Source.actorRefWithBackpressure は保留中の要素と処理中のメッセージを持つ
    もし 下流が取り消す
    ならば 保留と処理中のメッセージは ack なしで捨てられる

  @SCN-SAP-005 @EARS-SAP-001 @status:reverse-draft
  シナリオ: 型を指定しない下流が型外のデータを元の型で読む
    前提 Source.actorRefWithBackpressure は型を指定しない下流へ接続されている
    もし 型外の単独所有値または共有値を送り、下流が要求する
    ならば 元の型の値が放出され、読み出す時点で単独所有の値は grab_any で回収でき、共有中の値は grab_with で借りて読める。背圧付き Source は各配送後に ack を1件返す
