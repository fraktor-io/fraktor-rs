# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: PrefixAndTail・FlatMapPrefix（先頭蓄積・tail 購読タイムアウト・早期キャンセル伝播・matPromise）
  Pekko v2.0.0 の原典コードとテストから順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-SPT-001 @EARS-SPT-001 @EARS-SPT-004 @EARS-SPT-005 @status:reverse-draft
  シナリオ: PrefixAndTail で先頭 2 件を蓄積し tail 購読と tail への要素の後に上流完了で終了する
    前提 PrefixAndTail は n=2 で初期状態である
    もし 先頭 2 要素の蓄積・tail 購読 pull・tail への要素・上流完了を順に実行する
    ならば materialize 回数は 1 に保たれ購読タイムアウト解除後に正常完了する

  @SCN-SPT-002 @EARS-SPT-004 @status:reverse-draft
  シナリオ: PrefixAndTail の tail が未購読のままタイムアウトすると tail とステージを閉じて完了する
    前提 PrefixAndTail は n=2 で初期状態である
    もし 先頭 2 要素の蓄積の後に CancelTermination 購読タイムアウトを実行する
    ならば tail とタイマーが閉鎖されステージが完了する

  @SCN-SPT-003 @EARS-SPT-002 @EARS-SPT-003 @EARS-SPT-005 @status:reverse-draft
  シナリオ: FlatMapPrefix の伝播有効モードでは保留キャンセルを出力側のみへ適用し入力側完了後に終了する
    前提 FlatMapPrefix は NestedMaterializationCancellationPolicy.PropagateToNested で初期状態である
    もし 1 要素蓄積・早期下流キャンセル保留・2 要素目蓄積による materializeFlow・入れ子入力側終了を順に実行する
    ならば 出力側のみキャンセルされ入力側は稼働継続した後にステージが完了する

  @SCN-SPT-004 @EARS-SPT-003 @status:reverse-draft
  シナリオ: FlatMapPrefix の伝播無効モードでは早期下流キャンセルで即座に NeverMaterialized 失敗となる
    前提 FlatMapPrefix は NestedMaterializationCancellationPolicy.EagerCancellation で初期状態である
    もし 早期下流キャンセルを実行する
    ならば matPromise は NeverMaterializedException で解決しステージが終了する

  @SCN-SPT-005 @EARS-SPT-003 @status:reverse-draft
  シナリオ: FlatMapPrefix が materialize 前に postStop の突然終了を迎えたとき matPromise は AbruptStageTerminationException で失敗する
    前提 FlatMapPrefix は NestedMaterializationCancellationPolicy.PropagateToNested で初期状態である
    もし materialize 前の postStop 突然終了を実行する
    ならば matPromise は AbruptStageTerminationExceptionで解決する

  @SCN-SPT-006 @EARS-SPT-003 @status:reverse-draft
  シナリオ: FlatMapPrefix が materialize 前に上流失敗を迎えたとき matPromise は NeverMaterializedException で失敗する
    前提 FlatMapPrefix は NestedMaterializationCancellationPolicy.PropagateToNested で初期状態である
    もし materialize 前の onUpstreamFailure を実行する
    ならば matPromise は NeverMaterializedExceptionで解決する

  @SCN-SPT-007 @EARS-SPT-003 @EARS-SPT-005 @status:reverse-draft
  シナリオ: FlatMapPrefix で空入力のまま上流完了したとき入れ子フローを materialize し出力完了まで稼働を保つ
    前提 FlatMapPrefix は NestedMaterializationCancellationPolicy.PropagateToNested で初期状態である
    もし 空入力で上流完了した後にテスト側の入れ子出力完了を実行する
    ならば 上流完了直後は入れ子出力が開いたまま維持され出力終了後にステージが完了する

  @SCN-SPT-008 @EARS-SPT-006 @status:reverse-draft
  シナリオ: FlatMapPrefix の入れ子フローは入力側と出力側を別々に終える
    前提 FlatMapPrefix は入れ子フローを materialize 済みである
    もし 下流取り消し・入れ子入力の取り消し・入れ子出力の完了のどれか一つを実行する
    ならば 残る側は動き続け両側が終わったときにステージが終了する

  @SCN-SPT-009 @EARS-SPT-001 @EARS-SPT-005 @status:reverse-draft
  シナリオ: PrefixAndTail は先頭の途中と引き渡し後で上流の終わりと取り消しを別々に扱う
    前提 PrefixAndTail は n=2 で初期状態である
    もし 先頭の途中または tail の引き渡し後に上流完了・上流失敗・取り消しを実行する
    ならば 引き渡し前は下流へ引き渡し後は tail だけへ伝わりステージが終了する
