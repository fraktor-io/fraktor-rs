# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: Flow.monitor と Flow.watchTermination
  Pekko v2.0.0 の原典コードとテストから順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-SMW-001 @EARS-SMW-001 @EARS-SMW-002 @EARS-SMW-005 @EARS-SMW-006 @status:reverse-draft
  シナリオ: 空の流れは Initialized で、要素を受け取って完了すると Finished と Done になる
    前提 monitor と watchTermination を挟んだ流れが稼働している
    もし 要素を2つ受け取ってから上流が完了し、future の callback が走る
    ならば 要素が無い間は Initialized、受け取ると Received、完了で Finished になり、future は Done で callback はその後に走る

  @SCN-SMW-002 @EARS-SMW-002 @EARS-SMW-006 @EARS-SMW-008 @status:reverse-draft
  シナリオ: 下流の取り消しは Finished になり、原因の型で future の結果が分かれる
    前提 monitor と watchTermination を挟んだ流れが稼働している
    もし 下流が NonFailureCancellation の原因で取り消すか、それ以外の原因で取り消す
    ならば monitor はどちらも Finished で、future は NonFailureCancellation なら Done、それ以外なら失敗する

  @SCN-SMW-003 @EARS-SMW-004 @EARS-SMW-007 @EARS-SMW-008 @status:reverse-draft
  シナリオ: 上流の失敗で Failed になり future は1度だけ失敗する
    前提 monitor と watchTermination を挟んだ流れが要素を受け取っている
    もし 上流が失敗し、callback が走り、postStop が走る
    ならば monitor は Failed、future はその例外で1度だけ失敗し、postStop は結果を変えない

  @SCN-SMW-004 @EARS-SMW-003 @status:reverse-draft
  シナリオ: 異常な終わりで future と monitor が失敗する
    前提 monitor と watchTermination を挟んだ流れが要素を受け取っている
    もし 終わりの信号の無いままステージが止まる
    ならば monitor は Failed、future は AbruptStageTerminationException で失敗する
