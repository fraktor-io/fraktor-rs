# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: Attributes 優先解決・スコープスタック復元・fromMaterializer 属性継承
  Pekko v2.0.0 の Attributes・PhasedFusingActorMaterializer・fromMaterializer から順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-SAR-001 @EARS-SAR-001 @EARS-SAR-002 @EARS-SAR-004 @EARS-SAR-006 @EARS-SAR-007 @EARS-SAR-008 @status:reverse-draft
  シナリオ: 既定・グラフ・ステージ・fromMaterializer 内側属性の入れ子 push と pop で優先順と復元が保たれる
    前提 マテリアライザ既定属性の Dispatcher と InputBuffer が設定されている
    もし グラフ属性・ステージ属性・fromMaterializer 内側属性を順に push してから順に pop する
    ならば get は常に最内側の値を返し getFirst は既定属性を返し nameLifted は外側優先順を保ち pop で親スコープへ戻る

  @SCN-SAR-002 @EARS-SAR-003 @EARS-SAR-005 @status:reverse-draft
  シナリオ: AsyncBoundary のみを持つセクションでも isAsync が真になり未登録必須属性参照は既定属性を壊さず失敗する
    前提 マテリアライザ既定属性のみが積まれている
    もし Dispatcher を含まない AsyncBoundary 属性を push し未登録の必須属性を参照する
    ならば isAsync は真となり必須属性参照失敗後も既定の InputBuffer 必須属性が維持される
