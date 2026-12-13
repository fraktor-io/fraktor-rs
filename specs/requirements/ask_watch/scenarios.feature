# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: Flow.ask と Flow.watch（順序つき応答待ち・監督・対象の終了・取り消し）
  Pekko v2.0.0 の原典コードとテストから順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-SAW-001 @EARS-SAW-001 @EARS-SAW-002 @status:reverse-draft
  シナリオ: 応答を上流の順に要求の範囲で放出する
    前提 Flow.ask は parallelism 2 で 2 つの要素の応答を待っている
    もし 2 つ目の応答が先に届き、要求と 1 つ目の応答が届く
    ならば 応答は上流の順に要求の数だけ放出され、上流の完了後に残りを放出して完了する

  @SCN-SAW-002 @EARS-SAW-003 @EARS-SAW-004 @status:reverse-draft
  シナリオ: Stop の監督で応答の失敗・タイムアウト・型違いがステージを失敗させる
    前提 Flow.ask は Stop の監督で応答を待っている
    もし Status.Failure かタイムアウトか期待と違う型の応答が届き、型違いの応答は先頭に来て下流の要求で引かれる
    ならば ステージはその例外で失敗し、応答待ちは捨てられる

  @SCN-SAW-003 @EARS-SAW-005 @status:reverse-draft
  シナリオ: Resume の監督で失敗した応答だけを飛ばす
    前提 Flow.ask は Resume の監督で 2 つの要素の応答を待っている
    もし 2 つ目の応答が成功し、1 つ目の応答が失敗する
    ならば 1 つ目は飛ばされ、2 つ目以降は上流の順に放出される

  @SCN-SAW-004 @EARS-SAW-006 @EARS-SAW-007 @status:reverse-draft
  シナリオ: 対象の終了で名前つきの例外により失敗する
    前提 Flow.ask か Flow.watch が対象アクターを監視している
    もし 対象アクターが終了し、その通知が処理される
    ならば Flow.watch は Watch の名前で、Flow.ask は ask() の名前で失敗し、要求のある Flow.watch では通知の前に届いた要素が通り、Flow.ask の未放出の応答は捨てられる。上流の完了後に Flow.ask の監視は止まる

  @SCN-SAW-005 @EARS-SAW-008 @status:reverse-draft
  シナリオ: 取り消しで応答待ちを捨て、後から届いた応答を放出しない
    前提 Flow.ask は応答を待っているか Flow.watch が流れている
    もし 下流が取り消し、その後に応答が届く
    ならば 応答待ちは捨てられ、後から届いた応答は放出されない
