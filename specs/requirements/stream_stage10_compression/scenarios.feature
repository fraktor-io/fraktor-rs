# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: Compression（gzip・deflate・zstd の圧縮と復号）
  Pekko v2.0.0 の原典コードとテストから順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-SCO-001 @EARS-SCO-001 @EARS-SCO-002 @status:reverse-draft
  シナリオ: 圧縮ステージは finish の出力を放出してから完了し放出待ちの pull で圧縮器を呼ばない
    前提 圧縮ステージは要素を圧縮している
    もし 上流が完了し、最後のブロックの放出待ちの間に pull が届く
    ならば 圧縮器は再び呼ばれず、最後のブロックを放出してから完了し、停止で文脈を1回閉じる

  @SCN-SCO-002 @EARS-SCO-003 @EARS-SCO-004 @status:reverse-draft
  シナリオ: 停止や準備の失敗で native の文脈と辞書をちょうど1回閉じる
    前提 zstd の圧縮器は文脈と辞書を開いている
    もし 最後のブロックの放出前に止まるか、準備または圧縮中に失敗する
    ならば 文脈と辞書はちょうど1回閉じられる

  @SCN-SCO-003 @EARS-SCO-005 @EARS-SCO-007 @EARS-SCO-009 @status:reverse-draft
  シナリオ: gzip の復号は連結した member を続けて復号し途中の打ち切りで失敗し deflate は打ち切りでも完了する
    前提 gzip の復号ステージはヘッダを待っている
    もし 2つの member を続けて送るか、member の途中で上流を完了させる
    ならば gzip は両方の member を復号して完了するか打ち切りとして失敗し、deflate は打ち切りでも完了する

  @SCN-SCO-004 @EARS-SCO-006 @status:reverse-draft
  シナリオ: 壊れたヘッダや trailer で復号ステージは失敗する
    前提 gzip の復号ステージはヘッダを待っている
    もし 壊れたヘッダか壊れた trailer を受け取る
    ならば ステージは本体を待たずに失敗する

  @SCN-SCO-005 @EARS-SCO-008 @status:reverse-draft
  シナリオ: zstd の設定と辞書の切り出しを原典と同じ範囲で検証する
    前提 zstd の設定と辞書がある
    もし 範囲の外の level・windowLog・辞書の切り出しを渡す
    ならば 設定は拒まれ、範囲の中の値だけが受け付けられる

  @SCN-SCO-006 @EARS-SCO-010 @status:reverse-draft
  シナリオ: 圧縮器が要素をすべて溜めたとき圧縮ステージは上流へ pull する
    前提 圧縮ステージは要素を待っている
    もし 圧縮器が空の出力を返す要素が届く
    ならば ステージは何も push せずに次の要素を pull し、出力のある要素は push する

  @SCN-SCO-007 @EARS-SCO-011 @EARS-SCO-012 @status:reverse-draft
  シナリオ: gzip の trailer の検証と停止時の inflater の解放
    前提 gzip の復号ステージは member を展開し終えて trailer を待っている
    もし CRC-32 か ISIZE の食い違う trailer が届く
    ならば ステージは失敗する
    かつ ステージが止まるときは、キャンセルでも失敗でも inflater をちょうど1回終了させる

  @SCN-SCO-008 @EARS-SCO-013 @EARS-SCO-014 @status:reverse-draft
  シナリオ: zstd の復号は frame の境界でだけ完了し途中の終わりで失敗し文脈を1回閉じる
    前提 zstd の復号ステージは frame を復号している
    もし 出力の buffer が埋まって zstd が出力を抱えたまま上流が完了するか、frame の途中で上流が完了する
    ならば 需要があれば保留出力をすぐ展開し、需要がなければ次の pull を待つ
    かつ 保留出力を出し切ると frame の境界で完了するか「Truncated zstd stream」で失敗し、停止時に文脈をちょうど1回閉じる

  @SCN-SCO-009 @EARS-SCO-015 @EARS-SCO-008 @status:reverse-draft
  シナリオ: zstd の圧縮と復号の設定と辞書を原典と同じ範囲で受け付ける
    前提 zstd の圧縮と復号の設定がある
    もし level・windowLog・maxBytesPerChunk・windowLogMax・辞書の offset と length を渡す
    ならば 範囲の中の値と揃った offset と length だけでステージが作られる

  @SCN-SCO-010 @EARS-SCO-016 @status:reverse-draft
  シナリオ: ByteReader は分割された入力から値を読み、不足時には未読部分を保つ
    前提 gzip のフィールドを含むバイト列を任意の位置で分割して連結した
    もし 1 バイト値とリトルエンディアンの 2 バイト値、4 バイト値を読む
    ならば 読めた場合は値を返してその幅だけ進み、足りない場合は NeedMoreData を返して位置と未読部分を保つ
