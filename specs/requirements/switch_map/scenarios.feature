# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: Flow.switchMap（impl.fusing.Switch）
  Pekko v2.0.0 の原典コードとテストから順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-SSM-001 @EARS-SSM-003 @EARS-SSM-005 @status:reverse-draft
  シナリオ: 上流の完了の後も最後の部分ストリームを渡し終えてから完了する
    前提 switchMap が部分ストリームに切り替えて要素を流している
    もし 上流が完了した後に部分ストリームが要素を出して完了し、下流が pull する
    ならば 最後の要素が届いてから switchMap が完了する

  @SCN-SSM-002 @EARS-SSM-001 @EARS-SSM-002 @status:reverse-draft
  シナリオ: 新しい Source で前の部分ストリームを取り消し、遅れた要素は捨てる
    前提 switchMap の部分ストリームが要素を1つ出して下流を待っている
    もし 上流が新しい Source を出し、前の部分ストリームの遅れた要素が届き、下流が pull する
    ならば 前の部分ストリームは取り消され、遅れた要素は捨てられ、新しい部分ストリームの要素だけが届く

  @SCN-SSM-003 @EARS-SSM-001 @EARS-SSM-003 @EARS-SSM-008 @status:reverse-draft
  シナリオ: 空の Source への切り替えで前を取り消し、上流の完了で完了する
    前提 switchMap の部分ストリームが活動中である
    もし 上流が空の Source を出してから完了する
    ならば 前の部分ストリームは取り消され、空の Source は実体化されず、switchMap は上流の完了と同じ段で完了する

  @SCN-SSM-004 @EARS-SSM-004 @status:reverse-draft
  シナリオ: 失敗と取り消しで現在の部分ストリームが取り消される
    前提 switchMap の部分ストリームが活動中である
    もし 上流が失敗するか、部分ストリームが失敗するか、下流が取り消す
    ならば switchMap は止まり、現在の部分ストリームは取り消される

  @SCN-SSM-005 @EARS-SSM-006 @status:reverse-draft
  シナリオ: 前の部分ストリームの遅れた完了は現在の部分ストリームを外さない
    前提 switchMap が2つ目の部分ストリームへ切り替えた
    もし 前の部分ストリームの完了の知らせが届き、上流が完了してから現在の部分ストリームが完了する
    ならば 遅れた知らせは捨てられ、現在の部分ストリームの完了で switchMap が完了する

  @SCN-SSM-006 @EARS-SSM-007 @EARS-SSM-004 @status:reverse-draft
  シナリオ: 実体化できない Source で switchMap が失敗する
    前提 switchMap の部分ストリームが要素を待っている
    もし 上流が実体化に失敗する Source を出す
    ならば switchMap はその失敗で止まり、待っていた部分ストリームは取り消される

  @SCN-SSM-007 @EARS-SSM-009 @status:reverse-draft
  シナリオ: Source.empty から作った別の Source は実体化する
    前提 switchMap の部分ストリームが要素を待っている
    もし 上流が属性を加えた空の Source を出してから完了する
    ならば その Source は実体化され、switchMap はその完了の後に完了する
