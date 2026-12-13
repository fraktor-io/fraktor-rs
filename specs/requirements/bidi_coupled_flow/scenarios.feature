# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: 双方向フロー BidiFlow・Flow.join・CoupledTerminationFlow
  Pekko v2.0.0 原典コードと原典 Spec から順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-BCF-001 @EARS-BCF-001 @status:reverse-draft
  シナリオ: 標準 BidiFlow の往路と復路は独立して終端する
    前提 非結合の BidiFlow の両チャネルが開いている
    もし 往路が完了した後に復路が完了するまたは往路キャンセル後に復路が失敗する
    ならば 一方の終端で他方が強制終了せず独立性が保たれる

  @SCN-BCF-002 @EARS-BCF-002 @EARS-BCF-003 @status:reverse-draft
  シナリオ: CoupledTerminationBidi は一方の完了・失敗を伝播し通常下流キャンセル時は残る出力を完了する
    前提 結合モードの CoupledTerminationBidi の両チャネルが開いている
    もし 一方のチャネルが完了・失敗・キャンセルする
    ならば 失敗は両チャネルへ伝播し通常キャンセル時は残る出力が完了してステージ全体が終了する
