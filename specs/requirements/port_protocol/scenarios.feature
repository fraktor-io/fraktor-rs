# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: GraphInterpreter 単一接続のポートプロトコル
  Pekko v2.0.0 の GraphInterpreter と GraphStage のポート状態遷移から順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-SPP-001 @EARS-SPP-001 @EARS-SPP-002 @EARS-SPP-004 @EARS-SPP-005 @status:reverse-draft
  シナリオ: 下流の pull 後に上流が push と complete を続けると要素が先に届き完了が 1 回だけ届く
    前提 接続は InReady 状態で未閉鎖である
    もし 下流が pull し上流へ配送された後に上流が push と complete を行う
    ならば 下流は先に push を 1 回受け取りその後に complete を 1 回だけ受け取る
    かつ ポートの活性相は常に高々 1 つである

  @SCN-SPP-002 @EARS-SPP-004 @EARS-SPP-005 @EARS-SPP-006 @status:reverse-draft
  シナリオ: 未配送の push の直後に上流が fail すると保留要素が先に届き失敗が 1 回だけ届く
    前提 接続は pull 配送後の OutReady 状態である
    もし 上流が push の直後に fail を呼ぶ
    ならば OutClosed と InFailed が同時に立ち保留中の push が先に配送された後に fail が 1 回だけ届く

  @SCN-SPP-003 @EARS-SPP-003 @EARS-SPP-005 @status:reverse-draft
  シナリオ: 下流が cancel した接続では push が配送されず cancel が 1 回だけ上流へ届く
    前提 接続は未閉鎖である
    もし 下流が cancel を呼び上流へ配送される
    ならば 上流へ cancel が 1 回だけ届き下流へ push や complete は配送されない

  @SCN-SPP-004 @EARS-SPP-007 @status:reverse-draft
  シナリオ: chasedPush の直後に complete または fail が呼ばれると追従を中止してキューへ戻し保留要素の後に終端信号が届く
    前提 接続が pull 配送後の OutReady 状態で chasedPush が使用可能である
    もし 上流が chasing 経路で push した直後に complete または fail を呼ぶ
    ならば chasedPush は空になり接続はイベントキューへ戻され保留 push の後に終端信号が 1 回届く

  @SCN-SPP-005 @EARS-SPP-008 @status:reverse-draft
  シナリオ: chasedPull の直後に cancel が呼ばれると追従を中止してキューへ戻し上流へ cancel が届く
    前提 接続が InReady 状態で chasedPull が使用可能である
    もし 下流が chasing 経路で pull した直後に cancel を呼ぶ
    ならば chasedPull は空になり接続はイベントキューへ戻され上流へ cancel が 1 回届く

  @SCN-SPP-006 @EARS-SPP-009 @status:reverse-draft
  シナリオ: cancel が上流へ届く前の push は要素を捨てて出口の需要を使う
    前提 接続は pull 配送後の OutReady 状態で下流が cancel を呼んだがまだ上流へ届いていない
    もし 上流が push する
    ならば 要素は配送されず OutReady が下りて次の push は拒否される
    かつ 上流へ cancel が 1 回だけ届く

  @SCN-SPP-007 @EARS-SPP-010 @status:reverse-draft
  シナリオ: cancel は上流が開いていれば未取得の要素を捨て上流が閉じていれば残す
    前提 下流へ配送された要素がまだ grab されていない
    もし 下流が cancel を呼ぶ
    ならば 上流が開いていれば要素は捨てられ grab できない
    かつ 上流が既に complete または fail していれば要素は残り grab できる

  @SCN-SPP-008 @EARS-SPP-011 @status:reverse-draft
  シナリオ: 遅延中のキャンセルでは届いた要素が onPush を呼ばずに残りタイマーで捨てられる
    前提 下流が AfterDelay で cancel を呼びタイマーを待っている
    もし 上流が要素を push する
    ならば 下流の onPush は呼ばれず要素は grab できる
    かつ タイマーが発火すると残った要素は捨てられ上流へ cancel が 1 回だけ届く
