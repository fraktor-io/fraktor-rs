# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: Artery TCP の接続ヘッダとフレーム

  @SCN-RFR-001 @EARS-RFR-001 @EARS-RFR-002 @status:reverse-draft
  シナリオ: 設定済みの接続 magic を受理する
    前提 既定の tcp-magic が PEKK と AKKA で、別の接続では TEST を設定している
    もし 既定設定で PEKK または AKKA、カスタム設定で TEST または PEKK を受信する
    ならば 設定に含まれる magic の3つの接続がヘッダを受理し、カスタム設定で PEKK を受けた接続は失敗し、送信側の既定の magic は PEKK になる

  @SCN-RFR-002 @EARS-RFR-003 @EARS-RFR-004 @status:reverse-draft
  シナリオ: 接続ヘッダからレーンを選ぶ
    前提 接続の magic は設定に合っている
    もし streamId 1 を受け取り、その接続から長さ 0 のフレームを受信する
    ならば 制御レーンに空フレームを1件渡し、同じ接続の後続フレームにも同じ streamId を付ける

  @SCN-RFR-003 @EARS-RFR-002 @EARS-RFR-003 @status:reverse-draft
  シナリオ: 未知の magic と streamId を拒否する
    前提 設定外の magic または streamId 4 を持つ接続がある
    もし TCP 入力を処理する
    ならば 設定外の magic を読んだ時点で失敗する。streamId 4 ではヘッダだけの EOF を正常終了、本体途中の EOF を切断、完成フレームを未知レーンとして区別し、どのレーンにも配送しない

  @SCN-RFR-004 @EARS-RFR-004 @status:reverse-draft
  シナリオ: レーン別の最大長を適用する
    前提 通常レーンと大メッセージレーンは異なる上限を持つ
    もし 負数、上限ちょうど、上限を1だけ超えた長さを4バイトの長さ欄で受け取る
    ならば 負数と該当レーンの上限超過を本体の前に拒否し、上限ちょうどの本体は受理する

  @SCN-RFR-005 @EARS-RFR-003 @EARS-RFR-005 @status:reverse-draft
  シナリオ: 分割入力からフレームを順に渡す
    前提 大メッセージレーンの長さ欄と本体が複数のチャンクに分かれている
    もし 長さ 5 の本体と、続く長さ 1 の本体が順にそろう
    ならば 途中のチャンクは渡さず、長さ 5 と長さ 1 のフレームを同じ streamId で順に渡す

  @SCN-RFR-006 @EARS-RFR-005 @EARS-RFR-006 @status:reverse-draft
  シナリオ: 未完成の入力を接続終了で解放する
    前提 空の接続、magic だけを読み切った接続、magic や長さ欄や本体の途中まで読んだ接続がある
    もし 入力が完了するか、途中で受信をキャンセルする
    ならば 空の接続と magic だけの接続は正常終了し、途中のデータがある接続では EOF を失敗として扱い、いずれも未完成のフレームを残さない

  @SCN-RFR-008 @EARS-RFR-006 @status:reverse-draft
  シナリオ: EOF までに届いた完全なフレームを受信順に渡す
    前提 完成した A と、完全な B または B の途中までが同じチャンクにある
    もし A を渡す前か受け渡し中に入力が終わる
    ならば 完全な B があれば A、B の順に一度ずつ渡して正常終了する。B の長さ欄か本体が途中なら A を渡してから切り詰めを報告する

  @SCN-RFR-007 @EARS-RFR-005 @EARS-RFR-007 @status:reverse-draft
  シナリオ: 受け渡し中の読み直しを保留する
    前提 最初のフレームの受け渡しが処理中である
    もし 受け渡しのコールバックから次の読み取りが要求される
    ならば 受け渡しが終わるまで次の長さ欄を消費しない

  @SCN-RFR-009 @EARS-RFR-001 @EARS-RFR-008 @status:reverse-draft
  シナリオ: レーンの上限を超えた封筒を捨て、次の封筒を送る
    前提 tcp-magic を ["TEST", "PEKK"] の順に設定し、制御、通常、大容量の各レーンで送信接続を開く
    もし 上限を超える通常メッセージと上限ちょうどの通常メッセージを順に渡す
    ならば 超過した 1 通を数え、最初に送る封筒の直前にだけ TEST と1バイトの streamId を接続ヘッダとして書き、以後は受理した封筒を順に送る

  @SCN-RFR-010 @EARS-RFR-001 @EARS-RFR-009 @status:reverse-draft
  シナリオ: tcp-magic を切り詰めて設定順に重複なく受理する
    前提 tcp-magic に AKKA と PEKK、または PEKK と AKKA と PEKK、または PEKKO と PEKK と ÄÖ を設定する
    もし 設定を読み込む
    ならば 先頭要素の4バイトを送信側の magic とし、各要素の UTF-8 先頭4バイトを設定順に、重複は最初の出現だけ残して受理する

  @SCN-RFR-011 @EARS-RFR-010 @status:reverse-draft
  シナリオ: 空の tcp-magic と4バイトに満たない値を拒否する
    前提 tcp-magic が空か、PEK のように UTF-8 で4バイトに満たない値を含む
    もし 設定を読み込む
    ならば 読み込みは失敗し、4バイトに満たない値ではその値と実際のバイト数を示す

  @SCN-RFR-012 @EARS-RFR-001 @EARS-RFR-009 @status:reverse-draft
  シナリオ: 既定の tcp-magic は PEKK と AKKA の順になる
    前提 tcp-magic を設定しない
    もし 既定の設定を使う
    ならば 送信側の magic は PEKK になり、受理する magic は PEKK と AKKA をこの順に持ち、設定 ["PEKK", "AKKA"] を読み込んだ結果と一致する
