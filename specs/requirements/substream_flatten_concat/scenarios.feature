# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: FlattenMerge・FlattenConcat・concatAllLazy・mergeAll（上限・順序・null 完了・停止解放）
  Pekko v2.0.0 の原典コードとテストから順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-SFC-001 @EARS-SFC-001 @EARS-SFC-004 @EARS-SFC-005 @status:reverse-draft
  シナリオ: FlattenMerge で上限 2 のソースを接続し上流完了後に全ソースを掃き出してから完了する
    前提 FlattenMerge は breadth=2 で初期状態である
    もし 下流 pull・2 ソース接続・上流完了・2 回の送出と再 pull を順に実行する
    ならば 稼働ソース総数は 2 以下を保ち全ソース掃き出し直後にのみステージが完了する

  @SCN-SFC-002 @EARS-SFC-002 @EARS-SFC-003 @EARS-SFC-005 @status:reverse-draft
  シナリオ: FlattenConcat で F1 の Success(null) 完了後も F2 が先頭を保ち F2 完了後に S3 を送出する
    前提 FlattenConcat は parallelism=2 で初期状態である
    もし F1 と F2 を追加し F1 が Success(null) 完了した後に S3 を接続し F2 完了後に S3 を送出して上流完了する
    ならば null は送出されず F2 が先頭を保持し S3 が F2 を追い越さずに完了する

  @SCN-SFC-003 @EARS-SFC-004 @status:reverse-draft
  シナリオ: 上流またはサブストリーム失敗時に全稼働 SubSinkInlet と滞留 FutureSource をキャンセルする
    前提 滞留 FutureSource と稼働 SubSinkInlet が各 1 件存在する
    もし 失敗による全滞留キャンセルを実行する
    ならば 稼働スロットは 0 となりステージが失敗終了する

  @SCN-SFC-004 @EARS-SFC-004 @status:reverse-draft
  シナリオ: 未実行の滞留ソースが存在する状態で下流キャンセル Drop が起きたとき全スロットを解放する
    前提 滞留 FutureSource と稼働 SubSinkInlet が各 1 件存在する
    もし 未実行 Drop による全滞留解放を実行する
    ならば droppedBeforeExecution が記録され全スロットが 0 となる
