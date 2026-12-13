# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: 合流演算子 Merge・MergePreferred・MergePrioritized・MergeLatest・MergeSequence・MergeSorted
  Pekko v2.0.0 原典コードと原典 Spec から順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-FMV-001 @EARS-FMV-001 @EARS-FMV-002 @status:reverse-draft
  シナリオ: Merge 系が eagerComplete・preferred 優先・利用可能重み選択を守る
    前提 2 入力の Merge 系ステージが稼働している
    もし 入力要素が到着し Merge・MergePreferred・MergePrioritized で選択放出する
    ならば preferred 優先と利用可能入力選択が保たれる

  @SCN-FMV-002 @EARS-FMV-003 @EARS-FMV-004 @status:reverse-draft
  シナリオ: MergeLatest・MergeSequence・MergeSorted が揃い条件と整列・異常失敗を守る
    前提 MergeLatest・MergeSequence・MergeSorted が稼働している
    もし 全入力到着後に放出し MergeSequence で異常時に失敗終了する
    ならば 初回未揃い放出がなく連番単調性が保たれる
