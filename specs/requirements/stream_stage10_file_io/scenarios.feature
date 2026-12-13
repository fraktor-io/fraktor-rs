# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: FileIO（FileSink・FileSource・IOResult）
  Pekko v2.0.0 の原典コードとテストから順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-SFI-001 @EARS-SFI-001 @EARS-SFI-008 @status:reverse-draft
  シナリオ: FileSink は書いたバイト数の IOResult で成功する
    前提 FileSink はファイルのチャネルを開いている
    もし 2つの要素を書いて上流を完了させる
    ならば チャネルを閉じて書いたバイト数の IOResult で成功し、既定では blocking-io の dispatcher を使う

  @SCN-SFI-002 @EARS-SFI-002 @EARS-SFI-003 @status:reverse-draft
  シナリオ: FileSink は失敗と途中停止でチャネルを1回閉じて書けたバイト数つきで失敗する
    前提 FileSink はファイルを開こうとしている
    もし 開けない・書き込みが失敗する・上流が失敗する・書き込み前に止まる
    ならば 取得済みのチャネルがあれば1回閉じ（開けなかったときは閉じるチャネルが無い）、開けない・書き込み・上流の失敗では書けたバイト数つきの失敗で、書き込み前の途中停止ではバイト数の無い AbruptStageTerminationException で IOResult を完了する

  @SCN-SFI-003 @EARS-SFI-004 @EARS-SFI-005 @status:reverse-draft
  シナリオ: FileSource は先読みのチャンクを全部送ってから完了する
    前提 FileSource はファイルを開いている
    もし 先読みしたチャンクを emitMultiple で送る間に pull が届き、ファイルの終わりに達する
    ならば 次の先読みは送り終えるまで待ち、全チャンクを送ってから IOResult を1回成功させる

  @SCN-SFI-004 @EARS-SFI-006 @EARS-SFI-007 @status:reverse-draft
  シナリオ: FileSource は取り消しと失敗でチャネルを閉じ IOResult を1回完了する
    前提 FileSource はファイルを開こうとしている
    もし 開けない・読み込みが失敗する・下流が取り消す
    ならば 取得済みのチャネルがあれば1回閉じ、取り消しの種類と失敗に応じて IOResult を成功か失敗で1回完了する
