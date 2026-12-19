# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: Framing（delimiter・lengthField・JsonFraming・ByteStringParser）
  Pekko v2.0.0 の原典コードとテストから順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-SFR-001 @EARS-SFR-001 @EARS-SFR-002 @EARS-SFR-004 @status:reverse-draft
  シナリオ: delimiter framing は最大長・打ち切り・emitMultiple の後始末を守って放出し完了する
    前提 delimiter framing のステージは空のバッファを持つ
    もし 区切りつきのフレームと未完のバイトを送り、上流を完了させてから pull する
    ならば allowTruncation が偽なら FramingException で失敗し、真なら最後のフレームを放出してから完了する

  @SCN-SFR-002 @EARS-SFR-001 @EARS-SFR-003 @EARS-SFR-010 @status:reverse-draft
  シナリオ: lengthField framing はヘッダの長さを検証して不正なフレームを失敗させる
    前提 lengthField framing のステージは最大フレーム長を持つ
    もし 最大長を超えるヘッダや負の長さや最小チャンク長未満のヘッダを受け取る
    ならば ステージは FramingException で失敗し、正しい長さのフレームだけを放出する

  @SCN-SFR-003 @EARS-SFR-008 @EARS-SFR-009 @status:reverse-draft
  シナリオ: JsonFraming は最外のオブジェクトだけを放出しオブジェクト途中の完了で失敗する
    前提 JsonFraming の objectScanner は空のバッファを持つ
    もし 入れ子のオブジェクトを送り、閉じる前に上流を完了させる
    ならば 閉じたオブジェクトだけを放出し、閉じていなければ PartialObjectException で失敗する

  @SCN-SFR-004 @EARS-SFR-006 @EARS-SFR-007 @status:reverse-draft
  シナリオ: ByteStringParser は要素を出さない段を上限で止め pull を入れ子にしない
    前提 ByteStringParser の解析ループが動いている
    もし 要素を出さない段が続き、ループの最中に pull が届く
    ならば 上限で IllegalStateException により失敗し、pull はループの後で扱われる

  @SCN-SFR-005 @EARS-SFR-005 @status:reverse-draft
  シナリオ: 下流の取り消しで待っているフレームは放出されずに捨てられる
    前提 framing ステージは放出待ちのフレームを持つ
    もし emitMultiple の途中で下流が取り消す
    ならば 待っているフレームは放出されず、ステージは完了ではなく取り消しで止まる

  @SCN-SFR-006 @EARS-SFR-011 @status:reverse-draft
  シナリオ: ByteReader は skip に失敗しても読み取り済みの範囲を変えない
    前提 ByteReader の読み取り位置は入力の先頭にある
    もし 4 バイトの入力に対して順に 2、3、2 バイトの skip を呼ぶ
    ならば 2 回目だけ NeedMoreData が返り、読み取り済みの範囲は先頭から順に 2、2、4 バイトになる
