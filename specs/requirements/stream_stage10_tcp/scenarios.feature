# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: Tcp（接続ステージの書き込み・half-close・full-close・失敗）
  Pekko v2.0.0 の原典コードとテストから順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-STC-001 @EARS-STC-001 @EARS-STC-002 @EARS-STC-003 @status:reverse-draft
  シナリオ: half-close の接続は WriteAck を待ってから ConfirmedClose を送る
    前提 half-close の接続ステージは接続している
    もし 書き込み中にさらに要素が届き、上流が完了する
    ならば Write は1つずつ送られ、最後の WriteAck の後に ConfirmedClose を送る

  @SCN-STC-002 @EARS-STC-003 @EARS-STC-004 @status:reverse-draft
  シナリオ: full-close と接続前の上流完了で Close を送る
    前提 full-close の接続ステージが接続を待っている
    もし 接続の前に上流が完了し、その後に接続が届く
    ならば 接続が届いてから Close を送り、それまでは何も送らない

  @SCN-STC-003 @EARS-STC-005 @EARS-STC-006 @status:reverse-draft
  シナリオ: 接続の失敗と流れの失敗でステージは失敗する
    前提 接続ステージが接続を待っているか接続している
    もし 接続が失敗するか、上流や下流が失敗するか、接続が相手から切られる
    ならば 接続前の失敗では Future を失敗で完了し、接続後の失敗では成功済みの Future を保ったまま、流れの失敗なら Abort を送ってステージを失敗させる
