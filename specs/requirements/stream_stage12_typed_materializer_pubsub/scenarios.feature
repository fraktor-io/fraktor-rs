# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: typed Materializer 寿命束縛と stream-typed PubSub の購読・発行・後始末
  Pekko v2.0.0 の原典コードとテストから順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-TMP-001 @EARS-TMP-001 @EARS-TMP-004 @status:reverse-draft
  シナリオ: アクター束縛 Materializer が所有アクター停止時にストリームを強制終了し再入停止も冪等に保つ
    前提 typed ActorContext に束縛された Materializer 上でストリームが実行中である
    もし 所有アクターが停止し続けて再入的な停止通知が届く
    ならば Materializer と実行中ストリームは停止し強制終了は 1 回だけ記録される

  @SCN-TMP-002 @EARS-TMP-002 @EARS-TMP-003 @status:reverse-draft
  シナリオ: PubSub.source と PubSub.sink が購読前 dead letters・購読後配送・キャンセル破棄・トピック停止を保存則付きで処理する
    前提 PubSub.source が Topic への購読を開始している
    もし 購読確定前後の発行・下流配送・ソースキャンセル・トピック停止後発行を順に実行する
    ならば キャンセル時にバッファは 0 になり全発行メッセージが配送・破棄・dead letters に過不足なく計上される

  @SCN-TMP-003 @EARS-TMP-005 @status:reverse-draft
  シナリオ: 所有アクターの動作中に shutdown したアクター束縛 Materializer が寿命管理用の子アクターを停止する
    前提 typed ActorContext に束縛された Materializer 上でストリームが実行中である
    もし 所有アクターを動かしたまま Materializer の shutdown を呼び、続けて再び shutdown を呼ぶ
    ならば 実行中ストリームは 1 回だけ強制終了され、寿命管理用の子アクターは停止し、所有アクターは動作を続ける

  @SCN-TMP-004 @EARS-TMP-006 @status:reverse-draft
  シナリオ: shutdown 中に下流の on_error が panic してもほかのストリームはすべて強制終了される
    前提 typed ActorContext に束縛された Materializer 上でストリームが 2 本実行中である
    もし 下流の on_error が panic する状態で Materializer の shutdown を呼び、続けて再び shutdown を呼んで所有アクターを止める
    ならば 2 本とも 1 回ずつ強制終了され、寿命管理用の子アクターは停止し、shutdown は panic を返さずに戻る
