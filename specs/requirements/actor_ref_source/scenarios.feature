# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: Source.actorRef（バッファ・オーバーフロー戦略・完了と失敗の照合・FunctionRef の寿命）
  Pekko v2.0.0 の原典コードとテストから順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-SAS-001 @EARS-SAS-001 @EARS-SAS-004 @status:reverse-draft
  シナリオ: 受け取った要素を要求の範囲で順に放出し、再入する pull でも二重に放出しない
    前提 Source.actorRef は maxBuffer 2 と Fail 戦略で実体化されている
    もし 要求を出しながら要素を送り、バッファが空で要求があるときに直接放出させ、push の途中に pull を再入させる
    ならば 要素は送った順に要求の数だけ放出され、再入した pull でも各要素は 1 回だけ放出され、残りはバッファに入る

  @SCN-SAS-002 @EARS-SAS-002 @status:reverse-draft
  シナリオ: バッファが満杯のときにオーバーフロー戦略に従う
    前提 Source.actorRef は Backpressure 以外の各 OverflowStrategy と maxBuffer 2 で生成されている
    もし 要求なしで 3 つ目の要素を送る
    ならば DropHead・DropTail・DropBuffer は要素を捨てて新しい要素を入れ、Fail はステージを失敗させる

  @SCN-SAS-003 @EARS-SAS-003 @status:reverse-draft
  シナリオ: バッファ 0 で要求の無い要素を捨てて動き続ける
    前提 Source.actorRef は maxBuffer 0 で実体化されている
    もし 要求の無いときに要素を送り、その後に要求を出して要素を送る
    ならば 最初の要素は捨てられ、2 つ目の要素だけが放出される

  @SCN-SAS-004 @EARS-SAS-005 @status:reverse-draft
  シナリオ: Draining の完了でバッファを流してから完了し、新しい要素を受け付けない
    前提 Source.actorRef はバッファに 2 つの要素を持つ
    もし Draining の完了メッセージと新しい要素を送ってから要求を出す
    ならば 新しい要素は捨てられ、バッファ済みの要素を放出した直後に完了する

  @SCN-SAS-005 @EARS-SAS-006 @EARS-SAS-007 @status:reverse-draft
  シナリオ: Immediately の完了と failureMatcher の失敗
    前提 Source.actorRef はバッファに要素を持つ
    もし Immediately の完了メッセージか failureMatcher に合うメッセージを送る
    ならば バッファを放出せずに直ちに完了するか、その例外で失敗する

  @SCN-SAS-006 @EARS-SAS-008 @status:reverse-draft
  シナリオ: PoisonPill と Kill を無視して要素として放出しない
    前提 Source.actorRef は要求を持つ
    もし PoisonPill を送ってから要素と Draining の完了を送る
    ならば PoisonPill は警告だけで放出されず、後の要素が放出されて完了する

  @SCN-SAS-007 @EARS-SAS-009 @status:reverse-draft
  シナリオ: 取り消しで処理前のメッセージを捨て、停止後のメッセージを dead letters に回す
    前提 Source.actorRef は処理待ちと処理中のメッセージを持つ
    もし 下流が取り消してから要素を送る
    ならば 処理待ちと処理中のメッセージは捨てられ、停止後の要素は dead letters に回る

  @SCN-SAS-008 @EARS-SAS-010 @status:reverse-draft
  シナリオ: 名前の付いた ActorRef を監督者の起動前でも実体化する
    前提 Source.actorRef に Attributes.name を付ける
    もし 新しい ActorSystem で直ちに実体化する
    ならば ActorRef のパス名に名前が入り、実体化が失敗しない

  @SCN-SAS-009 @EARS-SAS-011 @status:reverse-draft
  シナリオ: Backpressure を指定した Source.actorRef の生成を拒否する
    前提 バッファの大きさは 0 または正の値
    もし Backpressure を指定して Source.actorRef を生成する
    ならば 実体化前に生成が拒否される

  @SCN-SAS-010 @EARS-SAS-001 @status:reverse-draft
  シナリオ: 型を指定しない下流が型外のデータを元の型で読む
    前提 Source.actorRef は型を指定しない下流へ接続されている
    もし 型外の単独所有値または共有値を送り、下流が要求する
    ならば 元の型の値が放出され、読み出す時点で単独所有の値は grab_any で回収でき、共有中の値は grab_with で借りて読める
