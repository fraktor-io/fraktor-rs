# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: 島境界のバックプレッシャ・入力バッファ・出力要求数管理
  Pekko v2.0.0 の BatchingActorInputBoundary・ActorOutputBoundary・SourceSpec・StreamTestKit から順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-SBD-001 @EARS-SBD-003 @status:reverse-draft
  シナリオ: 単一要素ソースで request(1) を送ると 1 件配送の後に完了する
    前提 出力境界は未要求かつ未終了状態である
    もし 下流が 1 件を要求し出力境界が 1 件配送した後に上流が完了する
    ならば 配送件数は 1 で残要求数は 0 となり要求前に要素は配送されない

  @SCN-SBD-002 @EARS-SBD-001 @EARS-SBD-002 @status:reverse-draft
  シナリオ: 入力境界は購読時に容量分を先行要求し半量取り出しごとに補充する
    前提 入力境界のバッファ容量は 4 で補充束は 2 である
    もし 上流購読後に 2 件受信して 2 件取り出しその後上流完了と下流キャンセルが起きる
    ならば 累計要求数は 6 となり保持数と未到着要求の合計は常に 4 以下に保たれる

  @SCN-SBD-003 @EARS-SBD-004 @EARS-SBD-005 @status:reverse-draft
  シナリオ: 出力境界の要求数が加算上限で飽和し配送ごとに 1 減算されキャンセル後は配送しない
    前提 出力境界は未終了状態である
    もし 合計が上限以上になる要求を 2 回送り上限で飽和した後に 1 件配送して下流がキャンセルする
    ならば 要求数は負にならず飽和後に 1 減算されキャンセル後に要素は配送されない

  @SCN-SBD-004 @EARS-SBD-006 @status:reverse-draft
  シナリオ: 出力境界に 1 未満の要求が届くと上流をキャンセルし下流を失敗終了させる
    前提 出力境界は未終了状態である
    もし 下流から 1 未満の要求が送られる
    ならば 出力境界は失敗状態となり上流キャンセル済みかつ上流終了済みへ遷移する

  @SCN-SBD-005 @EARS-SBD-007 @status:reverse-draft
  シナリオ: Probe の期待は一致する要素・失敗・完了を消費して通る
    前提 Probe は上流から届いた信号をまだ消費していない
    もし 要素 1 と 2 の後に完了が届き要素の並びと完了を期待する、または失敗が届き要素か失敗・失敗を期待する
    ならば 期待はすべて通り信号は届いた順に消費される

  @SCN-SBD-006 @EARS-SBD-008 @status:reverse-draft
  シナリオ: Probe の期待は異なる要素や終端信号で失敗する
    前提 Probe に要素 1 または失敗が届いている
    もし 要素 2 か失敗、失敗、完了、要素 2 だけに定義された部分関数のいずれかを期待する
    ならば Probe は AssertionError で試験を失敗させる

  @SCN-SBD-007 @EARS-SBD-009 @status:reverse-draft
  シナリオ: 時間指定つきの部分関数の期待は時間内に要素が届かないと timeout で失敗する
    前提 上流の要素は期待の時間より後に届く
    もし Probe が時間指定つきで部分関数に合う次の要素を期待する
    ならば Probe は timeout を含む AssertionError で試験を失敗させる

  @SCN-SBD-008 @EARS-SBD-010 @status:reverse-draft
  シナリオ: toStrict は完了前の失敗で集めた要素を添えて失敗する
    前提 上流は要素 1 と 2 の後に失敗を送る
    もし Probe が toStrict で上流を最後まで集める
    ならば Probe は要素 1 と 2 を添えた AssertionError で試験を失敗させる

  @SCN-SBD-009 @EARS-SBD-011 @EARS-SBD-012 @status:reverse-draft
  シナリオ: TestPublisher の Probe は合わないイベントを退け、expectRequest の要求だけを数える
    前提 Probe に購読と要求が届いている
    もし 購読だけに定義された部分関数で要求を期待する、または expectRequest で要求を期待する
    ならば 前者は AssertionError で失敗して要求数を変えず、後者は届いた要素数を返して要求数に加える
