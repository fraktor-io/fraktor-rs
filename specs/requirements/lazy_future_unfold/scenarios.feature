# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: Future・Lazy 系と Unfold・Resource・AggregateWithBoundary
  Pekko v2.0.0 の原典コードとテストから順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-SLF-001 @EARS-SLF-001 @EARS-SLF-003 @EARS-SLF-004 @EARS-SLF-005 @status:reverse-draft
  シナリオ: Lazy 生成・EagerFutureSink・2 世代リソース読取後 close・AggregateWithBoundary 境界放出が順に成立する
    前提 Lazy ステージは Idle、リソースは NotCreated 状態である
    もし トリガ生成・EagerFutureSink 解決・第 1 世代リソース生成と非同期読取完了後 close・Restart 監督による第 2 世代リソース生成と close・境界フラッシュ・完了を実行する
    ならば ファクトリは 1 回だけ呼ばれ各世代で非同期読取完了後に close が高々 1 回（2 世代計 2 回）実行される

  @SCN-SLF-002 @EARS-SLF-001 @EARS-SLF-002 @status:reverse-draft
  シナリオ: トリガ前のキャンセルでファクトリを呼ばずに NeverMaterialized へ遷移する
    前提 Lazy ステージは Idle 状態である
    もし 初回トリガ前にキャンセルを実行する
    ならば ファクトリ呼出回数は 0 回のまま NeverMaterialized 状態になる
