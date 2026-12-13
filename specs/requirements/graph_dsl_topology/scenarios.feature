# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: GraphDSL トポロジ配線・逆向き矢印・部分グラフ・SourceSink
  Pekko v2.0.0 原典コードと原典 Spec から順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-GDT-001 @EARS-GDT-001 @EARS-GDT-002 @status:reverse-draft
  シナリオ: 内部ポートを接続して部分グラフを構築し二重配線を拒否する
    前提 Builder が未接続ポートを保持している
    もし 内部ポートを接続して構築完了または二重接続を試みる
    ならば 非公開未接続ポートが残らず二重接続は拒否される

  @SCN-GDT-002 @EARS-GDT-003 @status:reverse-draft
  シナリオ: 暗黙配線で未接続ポートを順次割り当て枯渇後に拒否する
    前提 UniformFanInShape に 2 本の未接続入力がある
    もし 暗黙配線を 2 回行いさらに 3 回目を試みる
    ならば 最小未接続ポートが順に割り当てられ 3 回目は拒否される

  @SCN-GDT-003 @EARS-GDT-004 @status:reverse-draft
  シナリオ: SourceSink は Warn 後の購読を許し Cancel タイムアウトで終了する
    前提 SourceSink が購読待ち状態である
    もし Warn タイムアウト後に購読するか Cancel タイムアウトが満了する
    ならば 購読後はタイムアウト終了せず Cancel 満了時は終了する
