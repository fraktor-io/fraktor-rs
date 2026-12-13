# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: SourceWithContext・FlowWithContext 文脈伝播
  Pekko v2.0.0 の原典コードとテストから順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-SWC-001 @EARS-SWC-001 @EARS-SWC-002 @EARS-SWC-003 @EARS-SWC-004 @EARS-SWC-005 @status:reverse-draft
  シナリオ: WithContext の変換・展開・グルーピング・分岐・unsafeDataVia で文脈対応が保たれる
    前提 WithContext ストリームは初期状態である
    もし map/filter・mapConcat・grouped・alsoTo 要素側・alsoTo 文脈側・unsafeDataVia を順に実行する
    ならば 全演算子で文脈の入れ替え・欠落・長さ不一致・混入が起きない
