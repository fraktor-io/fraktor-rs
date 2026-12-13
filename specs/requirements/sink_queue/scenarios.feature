# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: Sink.queue（QueueSink・SinkQueueWithCancel）
  Pekko v2.0.0 の原典コードとテストから順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-SSQ-001 @EARS-SSQ-001 @EARS-SSQ-003 @status:reverse-draft
  シナリオ: 待っている pull は次の要素で完了し、buffer の要素は次の pull で渡る
    前提 Sink.queue（buffer 1、maxConcurrentPulls 1）が稼働している
    もし 要素の無いうちに pull し、上流が2つの要素を出してから再び pull する
    ならば 1つ目の pull は届いた要素で完了し、2つ目は buffer の要素で完了し、上流は再び pull される

  @SCN-SSQ-002 @EARS-SSQ-002 @status:reverse-draft
  シナリオ: 同時の pull の上限を超えた pull は失敗する
    前提 Sink.queue（maxConcurrentPulls 1）に pull が1つ待っている
    もし もう1つ pull する
    ならば 2つ目の pull は IllegalStateException で失敗する

  @SCN-SSQ-003 @EARS-SSQ-004 @status:reverse-draft
  シナリオ: 上流の完了で待っていた pull が None になる
    前提 Sink.queue に pull が1つ待っている
    もし 上流が完了し、続けて pull する
    ならば 待っていた pull は None で完了し、止まった後の pull は即座に失敗する

  @SCN-SSQ-006 @EARS-SSQ-004 @status:reverse-draft
  シナリオ: 上流の失敗は buffer の要素を渡し終えた後の pull に届く
    前提 Sink.queue の buffer に要素が1つある
    もし 上流が失敗し、続けて2回 pull する
    ならば 1回目の pull は buffer の要素で、2回目はその失敗で完了する

  @SCN-SSQ-004 @EARS-SSQ-005 @status:reverse-draft
  シナリオ: 取り消しで待っている pull と未処理の pull が失敗する
    前提 Sink.queue に待っている pull と未処理の pull がある
    もし cancel を呼ぶ
    ならば どちらの pull も失敗で解決される

  @SCN-SSQ-005 @EARS-SSQ-001 @EARS-SSQ-006 @status:reverse-draft
  シナリオ: pull の結果の callback の中で呼んだ pull は後で処理される
    前提 Sink.queue の buffer に要素がある
    もし pull の結果の callback の中で pull し、上流が次の要素を出す
    ならば callback の中の pull は後で処理されて次の要素で完了する
