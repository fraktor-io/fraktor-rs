# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: StageActor（ステージごとの単一 ActorRef・become・監視・PoisonPill・遅延ドレイン）
  Pekko v2.0.0 の原典コードとテストから順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-SSA-001 @EARS-SSA-002 @EARS-SSA-008 @status:reverse-draft
  シナリオ: メッセージを届いた順に 1 つずつ処理し、自分へのメッセージはキューに入れる
    前提 StageActor は SumTestStage の振る舞いを持つ
    もし 加算と返信のメッセージ、自分へ送るメッセージを送る
    ならば メッセージは届いた順に入れ子なく処理され、キューが空になってから IDLE に戻る

  @SCN-SSA-002 @EARS-SSA-001 @EARS-SSA-003 @status:reverse-draft
  シナリオ: getStageActor の再呼び出しで同じ ActorRef を返し、become で振る舞いを替える
    前提 StageActor はハンドラの中で getStageActor を呼ぶ振る舞いを持つ
    もし getStageActor を呼ばせるメッセージと become のメッセージを送る
    ならば ActorRef は 1 つのままで、以後のメッセージは新しい振る舞いで処理される

  @SCN-SSA-003 @EARS-SSA-004 @EARS-SSA-005 @status:reverse-draft
  シナリオ: 停止で処理前のメッセージを捨て、監視者へ Terminated を送る
    前提 StageActor は監視されているか、監視をやめられている
    もし ステージが停止し、その後に監視が始まるかメッセージが届く
    ならば 監視者は Terminated を 1 回受け取り、監視をやめた者は受け取らず、処理前と停止後のメッセージは処理されない

  @SCN-SSA-004 @EARS-SSA-006 @status:reverse-draft
  シナリオ: PoisonPill と Kill を警告して無視する
    前提 StageActor は動いている
    もし PoisonPill と Kill を送ってから加算のメッセージを送る
    ならば 警告が 2 回記録され、ステージは止まらずに加算を処理する

  @SCN-SSA-005 @EARS-SSA-007 @status:reverse-draft
  シナリオ: 監視している相手の Terminated を 1 回だけ振る舞いへ渡す
    前提 StageActor は相手を監視している
    もし 相手が終了し、その Terminated が処理される
    ならば 監視中の Terminated は監視を外してから今の振る舞い（become 後の ECHO を含む）へ 1 回だけ渡され、監視していない相手の Terminated は捨てられる

  @SCN-SSA-006 @EARS-SSA-009 @status:reverse-draft
  シナリオ: StageActor をストリーム監督者の子として作り、先行実体化した StageActor を要求の前から使う
    前提 ストリームを実体化する
    もし StageActor の親と処理するインタプリタを問い合わせる
    ならば 親はストリーム監督者で、先行実体化した StageActor は下流の要求の前からメッセージを処理する
