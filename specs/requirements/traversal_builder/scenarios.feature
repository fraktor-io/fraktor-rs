# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: TraversalBuilder の配線完了・materialized value 合成・非同期島入れ子構築
  Pekko v2.0.0 の TraversalBuilder・Materialization・PhasedFusingActorMaterializer から順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-STB-001 @EARS-STB-001 @EARS-STB-002 @EARS-STB-003 @EARS-STB-004 @EARS-STB-005 @status:reverse-draft
  シナリオ: 未配線出力がある間の traversal 取得は拒否され全配線後に Keep.left で 1 値へ収束する
    前提 TraversalBuilder に未配線出力ポートが 2 本ある
    もし 未配線状態で traversal を取得しようとした後に全出力を配線し composite 再配線と Keep.left を適用する
    ならば 未配線時の取得は拒否され完了後にスタック頂上へ左側の materialized value 1 つだけが残る

  @SCN-STB-002 @EARS-STB-004 @EARS-STB-005 @EARS-STB-006 @status:reverse-draft
  シナリオ: Keep.right・Keep.both・Keep.none の連続合成でも Transform の副作用が保持される
    前提 全出力ポートが配線され TraversalBuilder が完了している
    もし Transform 適用後に Keep.right・Keep.both・Keep.none を順に合成して materialize を完了する
    ならば 最終値が NotUsed に置き換わっても Transform 副作用実行回数が保持されスタック長は 1 で終了する

  @SCN-STB-003 @EARS-STB-005 @EARS-STB-007 @status:reverse-draft
  シナリオ: isAsync 属性付与時に EnterIsland と ExitIsland が PushAttributes と PopAttributes の内側に収まる
    前提 TraversalBuilder が完了している
    もし isAsync 属性で非同期島へ入りステージを materialize してから島を抜ける
    ならば 常に islandDepth <= attrDepth が保たれ完了時に両深度が 0 へ戻る

  @SCN-STB-004 @EARS-STB-005 @status:reverse-draft
  シナリオ: Fraktor は未合成の materialized value が複数残るプランを拒否する
    前提 materialized value を積むステージが 2 つあり、値を合成する命令がない
    もし プランを materialize する
    ならば スタック長の不一致がエラーとして返る
