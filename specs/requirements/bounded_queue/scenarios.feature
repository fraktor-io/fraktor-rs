# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: Source.queue（BoundedSourceQueue・QueueSource）
  Pekko v2.0.0 の原典コードとテストから順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-SBQ-001 @EARS-SBQ-001 @EARS-SBQ-002 @status:reverse-draft
  シナリオ: BoundedSourceQueue が待機中のステージを起こして要素を渡し、満杯で Dropped を返す
    前提 下流が pull して BoundedSourceQueue のステージが待機している
    もし offer で要素を積み、callback が走って要素が渡った後に容量まで積み、さらに offer する
    ならば 最初の要素は下流へ届き、容量を超える offer は Dropped になる

  @SCN-SBQ-002 @EARS-SBQ-003 @EARS-SBQ-005 @status:reverse-draft
  シナリオ: complete の後も Enqueued の要素は届き、2度目の complete は例外になる
    前提 BoundedSourceQueue に要素が1つ積まれている
    もし complete を2度呼び、offer してから下流が pull する
    ならば 2度目は IllegalStateException になり、後の offer は QueueClosed を返し、積まれた要素が届いてから完了する

  @SCN-SBQ-003 @EARS-SBQ-004 @status:reverse-draft
  シナリオ: 失敗か取り消しで止まった BoundedSourceQueue は残った要素を捨てる
    前提 BoundedSourceQueue に要素が積まれている
    もし fail を呼ぶか、complete の後に下流が取り消す
    ならば ステージは止まり、積まれた要素は捨てられる

  @SCN-SBQ-004 @EARS-SBQ-006 @status:reverse-draft
  シナリオ: Backpressure の Source.queue は満杯のとき1つだけ保留にし、2つ目を失敗させる
    前提 Source.queue（maxBuffer 1、Backpressure、maxConcurrentOffers 1）の buffer が満杯である
    もし offer を2つ処理させてから下流が2回 pull する
    ならば 1つ目は保留になって後で Enqueued になり、2つ目は IllegalStateException で失敗する

  @SCN-SBQ-005 @EARS-SBQ-007 @EARS-SBQ-010 @status:reverse-draft
  シナリオ: callback の中の offer は入れ子にならず次の入力として処理されて保留になり、complete は buffer と保留を渡し終えてから完了する
    前提 Source.queue（maxBuffer 1、Backpressure、maxConcurrentOffers 1）が空で、下流の需要が無い
    もし 1つ目の offer を処理している間にその結果の callback の中で offer し、続けてそれを処理し、complete を呼んでから下流が2回 pull する
    ならば 1つ目は buffer に入り、callback の中の offer は、ステージの中から呼ばれたので待っている入力より先に、次の入力として処理されて保留になり、2つの要素が届いてから完了する

  @SCN-SBQ-006 @EARS-SBQ-009 @status:reverse-draft
  シナリオ: 失敗・Fail の溢れ・materializer の停止で watchCompletion が失敗する
    前提 Source.queue が稼働している
    もし Fail の溢れ、fail、materializer の停止のどれかが起きる
    ならば ステージは失敗し、watchCompletion も失敗し、未処理の offer は解決される

  @SCN-SBQ-007 @EARS-SBQ-008 @EARS-SBQ-009 @status:reverse-draft
  シナリオ: 下流の取り消しで保留と未処理の offer が解決され watchCompletion が完了する
    前提 Source.queue に保留の offer と未処理の offer がある
    もし 下流が取り消す
    ならば 保留は QueueClosed、未処理は StreamDetachedException で解決され、watchCompletion は Done になる

  @SCN-SBQ-008 @EARS-SBQ-011 @status:reverse-draft
  シナリオ: 終了処理中に処理した offer は Dropped で解決される
    前提 Source.queue の buffer に要素が1つあり、下流の需要が無い
    もし ステージが Completion を処理して終了処理中になった後に offer を処理し、その後に下流が pull する
    ならば 後の offer は Dropped で解決され、buffer の要素が届いてから完了する

  @SCN-SBQ-009 @EARS-SBQ-012 @status:reverse-draft
  シナリオ: 下流の失敗・取り消し・materializer の停止の後の offer は、その原因を返す
    前提 BoundedSourceQueue が稼働している
    もし 後ろのステージが ex で失敗するか、下流が理由なしで取り消すか、materializer が停止し、その後に offer する
    ならば offer はそれぞれ Failure(ex)、Failure(NoMoreElementsNeeded)、Failure(StreamDetachedException) を返す
