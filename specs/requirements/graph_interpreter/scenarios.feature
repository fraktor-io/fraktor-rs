# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: GraphInterpreter の実行ループ・event chasing・失敗/監督・ライフサイクル
  Pekko v2.0.0 の GraphInterpreter および Stage 2 対象 Spec から順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-SGI-001 @EARS-SGI-001 @EARS-SGI-002 @status:reverse-draft
  シナリオ: execute はキュー取り出し数を eventLimit 以下に抑え取り出し直後の追従予算 min(ChaseLimit, eventsRemaining) 以内で配送し残余があれば isSuspended を真に保つ
    前提 GraphInterpreter が初期化済みで複数のイベントがキューまたは追従対象として存在する
    もし 指定された eventLimit で execute を呼び出す
    ならば キュー取り出し数は eventLimit 以下であり各イベント取り出し直後の追従予算は min(ChaseLimit, eventsRemaining) で制限され追従配送自体は取り出し回数を消費せず独立スロットと push→pull 順で配送され残余があれば isSuspended が真になる

  @SCN-SGI-002 @EARS-SGI-003 @status:reverse-draft
  シナリオ: 追従中の push または pull に終端信号が重なると追従が中止され接続がキューへ戻って信号が失われない
    前提 GraphInterpreter が chasing モードで push または pull を追従している
    もし 追従中の push に complete または fail が呼ばれるか追従中の pull に cancel が呼ばれる
    ならば 追従スロットは空になり接続はイベントキューへ戻されて終端信号が正しく配送される

  @SCN-SGI-003 @EARS-SGI-004 @EARS-SGI-006 @status:reverse-draft
  シナリオ: 実行中ハンドラ失敗は reportStageError で追従回収と失敗伝搬を行い init 中の preStart 失敗は後続ステージの初期化を継続する
    前提 単一島の GraphInterpreter でステージが初期化または実行中である
    もし 実行中ハンドラが失敗するか init 中の preStart が失敗する
    ならば ハンドラ失敗時は追従スロットをキューへ戻して上流キャンセルと下流失敗が直列に伝搬し preStart 失敗時は当該ステージを failStage して後続ステージの初期化が進む

  @SCN-SGI-004 @EARS-SGI-005 @status:reverse-draft
  シナリオ: 監督対応ステージの失敗は Decider の Resume・Restart・Stop に従って要素破棄継続・再初期化・停止へ分岐する
    前提 監督 Decider を備えたステージが要素を処理している
    もし 要素処理で失敗が発生する
    ならば Resume は要素を破棄して継続し Restart は状態を初期化して継続し Stop は上流をキャンセルして下流へ失敗を伝搬する

  @SCN-SGI-005 @EARS-SGI-007 @EARS-SGI-009 @status:reverse-draft
  シナリオ: init は全ステージの preStart を順に実行しゼロポートやカスケード完了でも開始済みステージのみ postStop を 1 回実行する
    前提 複数ステージが接続された GraphInterpreter が未開始状態である
    もし init を実行した後に上流完了または下流キャンセルで全ステージが閉じる
    ならば 未開始ステージが誤終了せず各ステージの postStop が 1 回ずつ実行されキュー空かつ全終了で isCompleted が真になる

  @SCN-SGI-006 @EARS-SGI-008 @EARS-SGI-009 @status:reverse-draft
  シナリオ: postStop の失敗は終了条件を満たすステージ処理のみ継続して隔離し明示的な finish が全ステージ停止と全接続ペイロード消去を行う
    前提 実行中または終了途中の GraphInterpreter が存在する
    もし 終了中ステージの postStop が失敗しその後に明示的な finish が呼ばれる
    ならば postStop 失敗だけでは未終了ステージを強制停止せず例外を隔離し明示的な finish により残余ステージ終了と全接続ペイロードを含む参照解放が完了する
