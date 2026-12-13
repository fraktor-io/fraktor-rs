# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: TLS（TlsGraphStage の closing・取り消し・打ち切りの報告・バッファ）
  Pekko v2.0.0 の原典コードとテストから順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-STL-001 @EARS-STL-001 @status:reverse-draft
  シナリオ: 平文出力の取り消しで受け付け済みの平文を暗号化してから送信側を閉じる
    前提 TLS ステージは確立したセッションで平文を受け付けている
    もし 受け付けた平文が残ったまま平文出力が取り消される
    ならば EagerClose では平文を暗号化してから close_notify を送り、IgnoreCancel では送信を続ける

  @SCN-STL-002 @EARS-STL-002 @status:reverse-draft
  シナリオ: 平文入力の完了で送信側を閉じ IgnoreComplete では相手の close_notify まで送信側を保つ
    前提 TLS ステージは確立したセッションを持つ
    もし 平文入力が完了し、その後に相手から close_notify が届く
    ならば EagerClose では送信側を閉じて完了し、IgnoreComplete では close_notify を受けるまで送信側を開いたままにし、受けた後は close_notify を flush して完了する

  @SCN-STL-003 @EARS-STL-003 @EARS-STL-007 @status:reverse-draft
  シナリオ: 転送出力の取り消しで確立済みセッションの打ち切りを報告してから完了する
    前提 TLS ステージはセッションを確立しているか、まだ握手の前である
    もし 転送出力が取り消される
    ならば 確立済みなら SessionTruncated を届けてから完了し、握手の前なら報告せずに完了する

  @SCN-STL-004 @EARS-STL-004 @EARS-STL-005 @status:reverse-draft
  シナリオ: unwrap の再入は上限で止まり停止でバッファを1回返す
    前提 TLS ステージは unwrap を繰り返している
    もし unwrap が wrap を求め続けるか、平文を届けて再入の数が戻る
    ならば 上限を超えると失敗してバッファを1回返し、平文を届けると再入の数は 0 に戻る

  @SCN-STL-005 @EARS-STL-006 @status:reverse-draft
  シナリオ: 空白でないシステムプロパティが TLS の実装の設定値より優先される
    前提 TLS の実装の設定値とシステムプロパティがある
    もし システムプロパティが空白か空白でない
    ならば 空白でなければシステムプロパティが、空白なら設定値が選ばれる
