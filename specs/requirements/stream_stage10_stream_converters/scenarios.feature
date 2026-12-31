# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: StreamConverters（asInputStream・asOutputStream・fromInputStream・fromOutputStream）
  Pekko v2.0.0 の原典コードとテストから順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-SSC-001 @EARS-SSC-001 @EARS-SSC-002 @EARS-SSC-004 @status:reverse-draft
  シナリオ: asInputStream は待ち行列を maxBuffer 以下に保ち読み切ったチャンクだけを知らせる
    前提 asInputStream のステージは最初の要素を pull している
    もし 要素が届き、読み手がチャンクを途中まで読んでから読み切り、上流が完了する
    ならば 読み切ったときにだけ知らせて pull を重ねず、残りの後に -1 を返す

  @SCN-SSC-002 @EARS-SSC-002 @EARS-SSC-003 @EARS-SSC-010 @status:reverse-draft
  シナリオ: asInputStream のステージが止まると読み手は失敗で起こされる
    前提 asInputStream の読み手がデータを待っている
    もし ステージが合図なしに止まるか、読み手が close する
    ならば 読み手は IOException で起こされ、close はステージを完了させて途中まで読んだチャンクを知らせずに捨てる

  @SCN-SSC-003 @EARS-SSC-005 @EARS-SSC-006 @status:reverse-draft
  シナリオ: asOutputStream は許可で書き込みを抑え停止では書き手を起こさない
    前提 asOutputStream の書き手は maxBuffer 個の許可を持つ
    もし 許可を使い切って書き手が待ち、ステージが放出するか止まる
    ならば 放出のたびに許可が返って待っている書き手が起こされ、ステージが止まっても待っている書き手は書き込みの時間切れまで待って IOException を受ける

  @SCN-SSC-004 @EARS-SSC-007 @EARS-SSC-008 @EARS-SSC-011 @status:reverse-draft
  シナリオ: fromInputStream と fromOutputStream は資源を1回閉じ先の IOResult を保つ
    前提 資源のストリームが開いている
    もし 読み終わり・失敗・取り消し・途中停止・postStop が起きる
    ならば 資源は1回だけ閉じられ、先に決まった IOResult は上書きされず、最後の flush が失敗した資源は閉じられない

  @SCN-SSC-005 @EARS-SSC-009 @status:reverse-draft
  シナリオ: asOutputStream は配列の範囲を切り詰めて1つのチャンクとして送る
    前提 asOutputStream のストリームが動いている
    もし 空の配列か、空の範囲か、配列の外に出る範囲を書き込む
    ならば 空の配列は許可を取らずに戻り、それ以外は配列の中の部分が1つのチャンクとして届く
