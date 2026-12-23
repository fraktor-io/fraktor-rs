# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: GroupBy・SplitWhen・SplitAfter（サブストリーム上限・背圧・再生成・分割・キャンセル）
  Pekko v2.0.0 の原典コードとテストから順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-SGS-001 @EARS-SGS-001 @EARS-SGS-002 @EARS-SGS-004 @status:reverse-draft
  シナリオ: GroupBy で別サブストリーム B のキャンセル時も A の背圧保持要素を維持し全配送後に完了する
    前提 GroupBy は maxSubstreams=2 で初期状態である
    もし A を開いて初回配送し B を開いて A の背圧要素を保持した状態で B をキャンセルし、監督スキップと上流完了後に A へ配送する
    ならば B キャンセル時に A の保持要素は維持され全配送後にのみ完了し重複 pull は起きない

  @SCN-SGS-002 @EARS-SGS-001 @EARS-SGS-003 @status:reverse-draft
  シナリオ: allowClosedSubstreamRecreation 有効時は閉鎖済みキーを再利用しマスターキャンセル後に全サブストリーム終了で完了する
    前提 GroupBy は初期状態である
    もし 再生成モード有効化・サブストリーム開閉・再オープン・マスターキャンセル・残サブストリームキャンセルを実行する
    ならば closedSubstreams は増加せず最終サブストリーム閉鎖時にステージが完了する

  @SCN-SGS-003 @EARS-SGS-003 @status:reverse-draft
  シナリオ: Split の eagerCancel 有効時はサブストリームキャンセルでマスターステージも即座に終了する
    前提 Split は eagerCancel 有効で初期状態である
    もし サブストリームを開きキャンセルまたはタイムアウトを実行する
    ならば 稼働サブストリームは 0 となりマスターステージも終了する

  @SCN-SGS-004 @EARS-SGS-001 @EARS-SGS-003 @status:reverse-draft
  シナリオ: GroupBy で maxSubstreams を超過すると Stop 監督で全サブストリームを解放して失敗する
    前提 GroupBy は maxSubstreams=2 で初期状態である
    もし 2 サブストリームを開いた状態で上限超過の Stop 拒否を実行する
    ならば ステージは失敗し稼働サブストリームは 0 となる

  @SCN-SGS-005 @EARS-SGS-003 @status:reverse-draft
  シナリオ: 上流失敗時は全稼働サブストリームと保持要素を解放して失敗する
    前提 GroupBy に稼働中サブストリームが 1 件存在する
    もし 上流失敗アボートを実行する
    ならば 稼働サブストリームと未配送初回要素は 0 となりステージが失敗する

  @SCN-SGS-006 @EARS-SGS-002 @EARS-SGS-004 @status:reverse-draft
  シナリオ: SplitAfter は GroupBy の累積上限に縛られず通常分割ロールオーバーを繰り返して完了する
    前提 SplitAfter は eagerCancel 無効で初期状態である
    もし 初回サブストリームを開いた後に 3 回の通常分割ロールオーバー・初回配送・上流完了を実行する
    ならば closedSubstreams は増えず 3 回以上の分割後に正常完了する

  @SCN-SGS-007 @EARS-SGS-005 @EARS-SGS-004 @status:reverse-draft
  シナリオ: 使われないサブストリームは購読タイムアウトで GroupBy から忘れられるが、保持要素は残る
    前提 GroupBy が開いたサブストリームの取っ手を下流へ渡し、そのサブストリームの要素を保持している
    もし 取っ手が一度も pull されないまま購読タイムアウトになる
    ならば そのサブストリームだけが稼働中の表から外れ、保持要素は遅れて来た消費者が受け取るか取り消すまで上流を待たせ、pull 済みのサブストリームにタイムアウトは働かない

  @SCN-SGS-008 @EARS-SGS-002 @EARS-SGS-003 @EARS-SGS-005 @status:reverse-draft
  シナリオ: 使われないサブストリームは終わったストリームのステージを待たせ続けない
    前提 上流が完了したかマスターがキャンセルされ、サブストリームが残っている
    もし 残ったサブストリームが購読タイムアウトになる
    ならば 上流が完了していて残りが無ければステージは完了し、マスターのキャンセルだけのときは上流の完了までステージが残る
