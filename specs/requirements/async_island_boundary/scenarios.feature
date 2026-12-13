# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: 島追跡・同島融合と異島境界・ActorGraphInterpreter 実行寿命・Materializer shutdown・Detacher
  Pekko v2.0.0 の PhasedFusingActorMaterializer・ActorGraphInterpreter・GraphStages から順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-SAI-001 @EARS-SAI-001 @EARS-SAI-002 @EARS-SAI-003 @status:reverse-draft
  シナリオ: 子島の出入り後も親島のスロット連番が保たれ同島は融合・異島は非同期境界で配線される
    前提 IslandTracking が親島の走査を開始している
    もし 親島で配線した後に子島へ入り異島配線して親島へ戻り島アクターを起動する
    ならば 親島の skippedSlots に子島消費分が加算され同島は融合・異島は非同期境界として起動する

  @SCN-SAI-002 @EARS-SAI-004 @EARS-SAI-005 @EARS-SAI-006 @status:reverse-draft
  シナリオ: subfused shell 稼働中に SyncProcessingLimit 消費とバッチ配送を処理し全 shell 終了で停止する
    前提 ActorGraphInterpreter が初期 shell で稼働している
    もし subfused shell を登録し SyncProcessingLimit 消費から Resume とバッチ配送・失敗を処理した後に全 shell を完了する
    ならば limit 0 で Resume が予定され失敗後に要素放出せず最後の shell 完了時点で初めてアクターが停止する

  @SCN-SAI-003 @EARS-SAI-007 @EARS-SAI-008 @EARS-SAI-009 @status:reverse-draft
  シナリオ: Detacher は末尾要素を配送後に完了し postStop は全 shell を abort し shutdown 後 materialize は拒否される
    前提 Detacher と ActorGraphInterpreter と Materializer が稼働している
    もし Detacher が要素保持中に上流完了を受けてから下流 pull で完了し、アクターが postStop され Materializer が shutdown 後に materialize を受ける
    ならば 保持要素が配送されてから完了し全残存 shell が abort され shutdown 後の materialize は拒否される
