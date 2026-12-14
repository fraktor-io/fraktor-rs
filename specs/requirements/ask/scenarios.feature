# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: ask・ActorSelection ask・一時返信アドレス・pipeTo の振る舞い
  ask_start.qnt・ask_pipe_timeout.qnt・actor_selection_ask.qnt・temporary_reply.qnt・
  pipe_to_and_forward.qnt・temp_container.qnt の不変条件・遷移・証人から起こした受け入れ例（reverse-draft）。

  @SCN-ASK-001 @EARS-ASK-001 @status:reverse-draft
  シナリオ: 生存アクターへ正のタイムアウトで ask すると応答または期限切れで1回完了する
    前提 宛先アクターが生存している
    もし 正のタイムアウトで ask を開始する
    ならば 質問は1回だけ配送され、応答があれば Replied で完了し、応答が無ければ TimedOut で完了する

  @SCN-ASK-002 @EARS-ASK-002 @status:reverse-draft
  シナリオ: deadLetters・空の参照・停止済みアクターへの ask はタイムアウト検証より先に即座に失敗する
    前提 宛先が deadLetters・空の ActorRef・または停止済みアクターである
    もし ask を開始する（停止済み ActorRef に期限0を指定した場合も含む）
    ならば 質問は deadLetters へ送られ、即座に RecipientTerminated で失敗する

  @SCN-ASK-003 @EARS-ASK-003 @status:reverse-draft
  シナリオ: 0 または負のタイムアウトの ask と ActorSelection ask は質問を送らず即座に失敗する
    前提 宛先が生存中の InternalActorRef または有効な InternalActorRef をアンカーとする ActorSelection である
    もし 0 または負のタイムアウトで ask を開始する
    ならば 質問は配送されず deadLetters にも送られず NotSent で失敗する

  @SCN-ASK-004 @EARS-ASK-004 @status:reverse-draft
  シナリオ: 未対応の ActorRef や未対応アンカーの ActorSelection への ask は配送せず即座に失敗する
    前提 宛先が未対応の ActorRef または未対応アンカーの ActorSelection である
    もし ask を開始する
    ならば 質問は配送されず deadLetters にも送られず UnsupportedRecipient で失敗する

  @SCN-ASK-005 @EARS-ASK-005 @status:reverse-draft
  シナリオ: 終了済みスケジューラでは ActorSelection への ask は予約に失敗する
    前提 ActorSelection が使うスケジューラが終了している
    もし 正のタイムアウトで ActorSelection への ask を開始する
    ならば 質問を送信する前にタイムアウトの予約に失敗する

  @SCN-ASK-006 @EARS-ASK-006 @status:reverse-draft
  シナリオ: 生存中のアクターを指す ActorSelection に Identify を ask すると対象の参照が返る
    前提 ActorSelection が生存中のアクターを指している
    もし 正のタイムアウトで Identify を ask する
    ならば 対象の ActorRef を含む ActorIdentity が返る

  @SCN-ASK-007 @EARS-ASK-007 @status:reverse-draft
  シナリオ: 進行中 ask の一時返信アドレス名へ /temp 直下から選択返信すると完了し登録解除される
    前提 ask が開始され一時返信アドレスが /temp に登録されている
    もし /temp の直下に登録済み名を指定して選択返信を送る
    ならば 返信は該当 ask へ届いて完了し、以降の同じ選択は deadLetters へ送られる

  @SCN-ASK-008 @EARS-ASK-008 @status:reverse-draft
  シナリオ: /temp 配下のワイルドカード・親参照・不在の子・孫パスは deadLetters になりコンテナ自身は破棄される
    前提 ask が進行中である
    もし /temp/*・/temp/../temp/<name>・/temp/missing・/temp/<name>/missing・/temp を選択する
    ならば ワイルドカード・親参照・不在の子・孫パスは deadLetters へ送られ /temp 自身は破棄される

  @SCN-ASK-009 @EARS-ASK-009 @status:reverse-draft
  シナリオ: ask 一時返信アドレスを監視すると応答または停止で1回だけ終了通知が届き解除後は届かない
    前提 ask の一時返信アドレスが生成されている
    もし 監視者が監視登録した後に応答または stop でアドレスが完了する
    ならば 監視者へ終了通知が1回だけ届き、完了前の監視解除後は通知が届かない

  @SCN-ASK-010 @EARS-ASK-010 @status:reverse-draft
  シナリオ: 完了済みまたは停止済みの ask 一時返信アドレスへの遅延応答は1件ずつ deadLetters へ送られる
    前提 ask の一時返信アドレスが応答または停止により既に完了している
    もし 同じ一時返信アドレスへ追加の応答を送る
    ならば ask の結果は変わらず遅延応答ごとに deadLetters が1件増える

  @SCN-ASK-011 @EARS-ASK-011 @status:reverse-draft
  シナリオ: 通常の ask に期限前に応答すると終了通知は1回で応答が残る
    前提 期限付き ask の一時返信参照に監視者がいる
    もし 期限前に応答が届き、その後で元の期限を過ぎる
    ならば 監視者が受け取る終了通知は1回で、ask の結果は最初の応答のままである

  @SCN-ASK-012 @EARS-ASK-012 @status:reverse-draft
  シナリオ: ask への複数 pipeTo は完了前後の登録順によらず成功値または期限切れ失敗を各1回届ける
    前提 期限付き ask に対して2つの宛先へ pipeTo を登録する
    もし 応答または期限切れが pipeTo の前後で発生する
    ならば 各宛先は確定した成功値または期限切れの失敗をちょうど1回ずつ受け取る

  @SCN-ASK-013 @EARS-ASK-013 @status:reverse-draft
  シナリオ: ask 先のシステムが終了すると未発火の期限タイマーは破棄され後続の応答で完了できる
    前提 ask 先が標準スケジューラを使い、終了後も一時返信参照を使え、pipeTo 宛先は別の稼働中の系にいる
    もし 期限が発火する前に ask 先の系が終了し、元の期限を過ぎてから一時返信参照に応答が届く
    ならば 未発火の予約は破棄され、後続の応答で ask が完了して pipeTo 宛先へ結果が1回届く

  @SCN-ASK-014 @EARS-ASK-014 @status:reverse-draft
  シナリオ: ActorRef への pipeTo は成功値と指定送信者を宛先へ配送し停止宛先は deadLetters へ送る
    前提 Future が成功値で完了する
    もし 既定または明示の送信者付きで ActorRef へ pipeTo する
    ならば 生存宛先には成功値と指定送信者が届き、停止済み宛先では同じ送信者で deadLetters になる

  @SCN-ASK-015 @EARS-ASK-015 @status:reverse-draft
  シナリオ: ActorRef への pipeTo は失敗を Status.Failure で包んで指定送信者付きで配送する
    前提 Future が失敗で完了する
    もし 送信者付きで ActorRef へ pipeTo する
    ならば 宛先には Status.Failure で包まれた失敗と指定送信者が届く

  @SCN-ASK-016 @EARS-ASK-014 @EARS-ASK-015 @status:reverse-draft
  シナリオ: ActorSelection への pipeToSelection は成功値および Status.Failure を送信者付きで配送する
    前提 Future が成功または失敗で完了する
    もし 送信者付きで ActorSelection へ pipeToSelection する
    ならば 宛先には成功値または Status.Failure が指定送信者付きで届く

  @SCN-ASK-017 @EARS-ASK-016 @status:reverse-draft
  シナリオ: 多段 forward 連鎖は tell・ask の元送信者を保持して応答し ask 応答の pipeTo は送信者無しで届ける
    前提 3段の forward 連鎖と応答アクターが稼働している
    もし tell または ask を連鎖へ送り中継先が応答する（または途中の中継アクターが停止する）
    ならば 元送信者が保持されて応答が届き、ask の pipeTo は送信者無しで届き、途中停止時は元送信者で deadLetters になる

  @SCN-ASK-018 @EARS-ASK-017 @status:reverse-draft
  シナリオ: 予約のある ScatterGather の返信参照が完了すると期限予約を解放する
    前提 ScatterGather の1つの返信参照に期限が予約されている
    もし 応答・期限切れ・明示的な停止のいずれかで結果が完了する
    ならば timerKey は0となり、元の期限を過ぎても結果は1回だけである

  @SCN-ASK-019 @EARS-ASK-018 @status:reverse-draft
  シナリオ: ScatterGather は勝った routee の結果を維持する
    前提 ScatterGather に2つの routee がいる
    もし routee が異なる順序で応答し、停止や期限到達も起きる
    ならば 最初の完了で結果が決まり、敗者は結果を上書きせず、完了した返信参照への追加応答は deadLetters に届く

  @SCN-ASK-020 @EARS-ASK-017 @status:reverse-draft
  シナリオ: 空の ScatterGather は問い合わせを始めず即時に失敗する
    前提 ScatterGather の routee リストが空である
    もし 問い合わせを送る
    ならば routee の返信参照も期限予約も作らず、元の要求を deadLetters に送らずに Timeout due to no routees の失敗を1件返す

  @SCN-ASK-021 @EARS-ASK-009 @status:reverse-draft
  シナリオ: ScatterGather の返信参照の終了通知は監視登録に従う
    前提 期限付きの ScatterGather の返信参照を監視する
    もし 返信または期限切れで完了する
    ならば 監視中の相手に終了通知が1回届き、完了前に監視を外した相手には届かない

  @SCN-ASK-022 @EARS-ASK-017 @status:reverse-draft
  シナリオ: routee 側の系を終了すると予約を捨てても返信参照は保留される
    前提 集約側と routee は別の系にあり、routee 側の標準スケジューラが期限を持ち、依頼元と監視者は集約側にいる
    かつ 返信参照は Pending で期限予約があり、集約側の監視者は監視を登録済みで通知は0件である
    もし 期限が発火する前に routee 側の系を終了する
    ならば 未発火の予約は消え、返信参照は Pending のままである
    もし 返信を届けないまま元の期限を過ぎる
    ならば この時点で返信参照は Pending、結果と通知は0件である
    もし 有効な返信参照へ通常の成功返信を1回届ける
    ならば 直後に成功結果と終了通知が各1件届く

    前提 別の実行で同じ初期状態を用意する
    もし 返信を届けず routee 側の系が稼働したまま期限が切れる
    ならば 期限切れ結果と終了通知が各1件届く
    もし その後で routee 側の系を終了する
    ならば 期限切れ結果と終了通知は各1件のままである

  @SCN-ASK-023 @EARS-ASK-017 @status:reverse-draft
  シナリオ: 非空リストに問い合わせ可能な routee がなければ予約なしで未完了のままにする
    前提 ScatterGather のリストに Several または NoRoutee が1要素だけ含まれる
    もし 問い合わせを開始して元の期限を過ぎる
    ならば 期限予約は0件で、開始時も元の期限を過ぎた後も結果配送は0件である

  @SCN-ASK-024 @EARS-ASK-017 @status:reverse-draft
  シナリオ: 集約側を終了しても routee 側の期限は残る
    前提 集約側と routee は別の系にあり、routee 側に期限予約、依頼元、監視者がいる
    もし 集約側だけが終了する
    ならば 返信参照が保留中なら期限予約を維持し、応答か期限切れで結果が一度だけ確定する
    かつ 応答が集約側の終了より先の場合は確定済みの結果と通知を保つ

  @SCN-ASK-025 @EARS-ASK-019 @status:reverse-draft
  シナリオ: 送り手を指定した ask の失敗は文面にその送り手を入れる
    前提 呼び出し側が送り手を指定する
    もし ActorRef または ActorSelection に ask を開始し、期限切れ・終了済みの宛先・0 のタイムアウト・未対応の宛先のどれかで失敗する
    ならば 失敗の文面は質問の型の後に送り手を ` was sent by [<送り手>]` の形で入れる
    かつ 応答で完了した ask と、終了した系のスケジューラが断った ask の結果は送り手を入れない
  @SCN-ASK-026 @EARS-ASK-001 @status:reverse-draft
  シナリオ: AskTimeoutException diagnostic includes the target actor path
    前提 a named silent actor is running
    もし an ask to that actor expires without a reply
    ならば the AskTimeoutException message includes that target actor path and no timeout diagnostic is produced on reply

  @SCN-ASK-027 @EARS-ASK-001 @status:reverse-draft
  シナリオ: AskTimeoutException diagnostic includes the timeout duration in milliseconds
    前提 a silent actor is running
    もし an ask with a specific positive timeout expires without a reply
    ならば the AskTimeoutException message includes that requested timeout duration in milliseconds

  @SCN-ASK-028 @EARS-ASK-001 @status:reverse-draft
  シナリオ: AskTimeoutException diagnostic includes the sent message type
    前提 a silent actor is running
    もし an ask carrying a typed message expires without a reply
    ならば the AskTimeoutException message includes the sent message type name

  @SCN-ASK-029 @EARS-ASK-020 @status:reverse-draft
  シナリオ: ActorRef と ActorSelection への ask はそれぞれの一時返信アドレス名に宛先名をエンコードする
    前提 名前付きの宛先アクターが生存している
    もし ActorRef と ActorSelection のそれぞれから ask を開始する
    ならば ActorRef 経由の一時返信アドレス名は宛先アクター名で始まり、ActorSelection 経由の一時返信アドレス名は `/` を `_` に置換した選択パスで始まる

  @SCN-ASK-030 @EARS-ASK-021 @status:reverse-draft
  シナリオ: ask が完了して一時返信アドレスが終了した後にパスを読んでも宛先名が残る
    前提 名前付きの宛先アクターへの ask が進行中である
    もし 応答が届いて一時返信アドレスが終了・登録解除された後にそのパスを読む
    ならば 一時返信アドレスのパスにはエンコードされた宛先名が含まれ続ける
