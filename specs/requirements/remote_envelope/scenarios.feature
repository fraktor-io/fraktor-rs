# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: Artery のエンベロープと制御メッセージ

  @SCN-REN-001 @EARS-REN-001 @status:reverse-draft
  シナリオ: 28バイトを同じフィールドに読み戻す
    前提 originUid の上位と下位が異なり、2種類の圧縮テーブル版を持つ固定部がある
    もし 送信側の固定部を受信側で読み取る
    ならば 64ビットの UID と serializer ID、両方の版、3つのタグが所定のオフセットから戻る

  @SCN-REN-002 @EARS-REN-001 @EARS-REN-003 @status:reverse-draft
  シナリオ: 圧縮タグと literal を混在させる
    前提 圧縮 ID か literal を持つ sender、recipient、manifest と、続くペイロードがある
    もし タグを読み、必要な分の可変部を読み進める
    ならば 圧縮欄では下位16ビットを ID に使い、literal の後ろをペイロードの先頭とする

  @SCN-REN-003 @EARS-REN-002 @status:reverse-draft
  シナリオ: 短い固定部と未対応版を拒否する
    前提 27バイトの入力と、対応上限 0 を超える version 1 の入力がある
    もし それぞれの固定部をデコードする
    ならば どちらも失敗し、エンベロープを渡さない

  @SCN-REN-004 @EARS-REN-004 @EARS-REN-005 @status:reverse-draft
  シナリオ: 基本の制御ペイロードを識別する
    前提 serializer ID 17 と制御 manifest がヘッダに入っている
    もし HandshakeReq、HandshakeRsp、圧縮広告、圧縮 ACK の Protobuf wire key を読む
    ならば 定義されたフィールドを受理し、宛先欄の wire type が違う HandshakeReq は拒否する
    かつ HandshakeRsp の冗長なタグと長さは下位 32 ビットで読み、相手の UID は 64 ビットを保つ

  @SCN-REN-005 @EARS-REN-006 @status:reverse-draft
  シナリオ: エンベロープの複製がバイト列と位置を保つ
    前提 固定部に続けて literal とペイロードが書かれたバッファがある
    もし バッファを複製する
    ならば 複製から同じヘッダとペイロードを読めて、複製前と同じ位置を指している

  @SCN-REN-006 @EARS-REN-007 @status:reverse-draft
  シナリオ: 停止時に処理中のバッファを解放する
    前提 エンベロープを取得し、デコード中または受け渡し中である
    もし エンベロープを処理しているステージが停止する
    ならば バッファの保持を解き、保留中の処理を終了する

  @SCN-REN-007 @EARS-REN-003 @EARS-REN-008 @status:reverse-draft
  シナリオ: 処理中のエンベロープを置き換えない
    前提 メタデータ付きエンベロープを受け渡している
    もし 受け渡し中に次の入力を要求する
    ならば 処理中のバッファを保持し、コールバック終了時に手放す

  @SCN-REN-008 @EARS-REN-009 @status:reverse-draft
  シナリオ: 符号つきの長さで読めないリテラルを拒否する
    前提 長さ 32767 のリテラルを持つエンベロープと、長さ 32768 のリテラルを持つエンベロープがある
    もし 順にデコードする
    ならば 32767 のものは読み、32768 のものはバッファを手放して拒否する

  @SCN-REN-009 @EARS-REN-010 @status:reverse-draft
  シナリオ: デコードできないエンベロープだけを捨てて読み続ける
    前提 ハンドシェイクを終えた接続に、正常、壊れたエンベロープ、正常の順でフレームが届く
    もし 同じチャンクか別々のチャンクで受け取る
    ならば 正常の 2 通を渡し、捨てた 1 通を通知し、接続を切らない
