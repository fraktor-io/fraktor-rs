# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: Classic アクターの Stash
  bounded_stash.qnt の不変条件・遷移・証人からリバースで起こした受け入れの具体例（reverse-draft）。
  壊した版で不変条件が破れる run（負の対照）はシナリオにせず、links.yaml の negative_control_runs で EARS に結ぶ。

  @SCN-STASH-001 @EARS-STASH-001 @EARS-STASH-002 @status:reverse-draft
  シナリオ: unstashAll で有界メールボックスが溢れると古い側の退避メッセージが DeadLetters へ送られる
    前提 容量 3 の Stash と容量 3 のメールボックスを持つアクターが生存している
    もし アクターがメッセージ 0・1・2 を順に退避し、その後メッセージ 3・4 がメールボックスに積まれた状態で unstashAll を呼ぶ
    ならば メールボックスの先頭から 2・3・4 が並び、Stash は空になる
    かつ 溢れた最古側のメッセージが 1・0 の順で DeadLetters へ配送される

  @SCN-STASH-002 @EARS-STASH-003 @status:reverse-draft
  シナリオ: メールボックスが空のアクターが停止すると退避メッセージが退避順に DeadLetters へ送られる
    前提 容量 3 の Stash を持つアクターがメッセージ 0・1 を順に退避している
    かつ 容量 3 のメールボックスは空である
    もし アクターが停止する
    ならば 退避済みメッセージは失われず 0・1 の順で DeadLetters へ配送される

  @SCN-STASH-003 @EARS-STASH-004 @status:reverse-draft
  シナリオ: 退避した Terminated が unstashAll の溢れで DeadLetters に出ても再送時に 1 回だけ受信できる
    前提 アクターが Terminated メッセージを退避しており、メールボックスが通常メッセージ 3 件で満杯である
    もし アクターが unstashAll を呼んで Terminated が DeadLetters へ溢れ、通常メッセージ 3 件を処理した後に Terminated を 2 回再送する
    ならば 再送された Terminated は 1 回だけ受信され、2 回目は受信されない

  @SCN-STASH-004 @EARS-STASH-001 @EARS-STASH-005 @status:reverse-draft
  シナリオ: 満杯の Stash に退避しようとすると容量超過エラーになる
    前提 容量 3 の Stash にメッセージ 0・1・2 が順に退避されている
    もし アクターが受信したメッセージ 3 を退避しようとする
    ならば 退避は容量超過エラーで拒否される
    かつ Stash にはメッセージ 0・1・2 がこの順で残る

  @SCN-STASH-005 @EARS-STASH-006 @status:reverse-draft
  シナリオ: 同じ受信メッセージの二度目の退避はエラーになる
    前提 アクターがメッセージ 0 を受信して退避した
    もし 同じ受信処理中にアクターがメッセージ 0 をもう一度退避しようとする
    ならば 二度目の退避は二重退避エラーで拒否される
    かつ Stash にはメッセージ 0 が 1 件だけ入っている

  @SCN-STASH-006 @EARS-STASH-007 @status:reverse-draft
  シナリオ: 再起動後に退避したメッセージを先に処理する
    前提 アクターはメッセージ 0・1 を順に退避しており、メールボックスにはメッセージ 2 が待っている
    かつ メールボックスには退避した 2 件を戻す空きがある
    もし アクターの再起動時に preRestart が呼ばれる
    ならば Stash は空になる
    かつ 再起動後のアクターはメッセージ 0・1・2 をこの順で処理する

  @SCN-STASH-007 @EARS-STASH-008 @status:reverse-draft
  シナリオ: hello で振る舞いを切り替えてから退避した bye を処理する
    前提 アクターが挨拶を待っている
    もし bye・hello を順に送る
    ならば 挨拶を待つ振る舞いは bye を退避し、hello で退避を解除して振る舞いを切り替える
    かつ 切り替え後の振る舞いが bye を処理する

  @SCN-STASH-008 @EARS-STASH-009 @status:reverse-draft
  シナリオ: close から戻した open が次の write より先に処理される
    前提 アクターが閉じた振る舞いで待っている
    もし open・write・open・close・write・close・done を順に送る
    ならば 1 回目の close で閉じた振る舞いに戻り、退避した open が待機中の write に先立って処理される
    かつ 2 回目の write は開いた振る舞いで処理され、2 回目の close の後に閉じた振る舞いで done が処理される
