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

  @SCN-SLF-003 @EARS-SLF-006 @status:reverse-draft
  シナリオ: Future の値と要求がどちらの順で届いても一度だけ出力する
    前提 購読者が Future のソースを購読している
    もし Future の成功と購読者の要求が両方そろう
    ならば 値が一つ届いてストリームが完了する

  @SCN-SLF-004 @EARS-SLF-007 @status:reverse-draft
  シナリオ: 要求前の失敗と空の完了
    前提 購読者はまだ要素を要求していない
    もし Future が失敗するか null を返す
    ならば 要求を待たずに同じ失敗が届くか要素なしで完了する

  @SCN-SLF-005 @EARS-SLF-008 @status:reverse-draft
  シナリオ: 通知の処理前にキャンセルする
    前提 購読者はまだ要素を受け取っていない
    もし 購読者がキャンセルする
    ならば 以後は値も終了通知も届かない
