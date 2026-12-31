# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: Actor と ActorSystem のライフサイクル・終了・CoordinatedShutdown

  @SCN-LC-001 @EARS-LC-001 @status:reverse-draft
  シナリオ: 終了後も ActorContext が非 null で継続処理から参照できる
    前提 アクターが自分自身を停止し終了後に継続処理を実行する
    もし アクターが終了したあとに継続処理が ActorContext を参照する
    ならば ActorContext は非 null を保ち継続処理が成功する

  @SCN-LC-002 @EARS-LC-002 @status:reverse-draft
  シナリオ: isTerminated と whenTerminated がルートガーディアンの終了と同期して遷移する
    前提 稼働中の ActorSystem がある
    もし terminate を呼び終了が完了する
    ならば 要求前は未終了であり、完了後に isTerminated が true を返し whenTerminated が同期してルートガーディアンの Terminated ペイロードで完了する

  @SCN-LC-003 @EARS-LC-003 @status:reverse-draft
  シナリオ: Settings.toString が username と user home を秘匿する
    前提 Settings の設定に username と user home が含まれる
    もし Settings.toString を生成する
    ならば 出力文字列に username と user home が含まれない

  @SCN-LC-004 @EARS-LC-004 @status:reverse-draft
  シナリオ: 終了コールバックが登録の逆順で実行され封鎖後および終了後の登録は拒否される
    前提 ActorSystem に複数の終了コールバックが登録されている
    もし システムが終了し、コールバック連鎖の封鎖前後および終了後に追加登録を試みる
    ならば 封鎖前に受理されたコールバックは登録の逆順で一度だけ実行され、封鎖後および終了後の登録は拒否されてロック外で破棄される

  @SCN-LC-005 @EARS-LC-005 @status:reverse-draft
  シナリオ: whenTerminated はすべての終了コールバックが戻ったあとに完了する
    前提 ActorSystem の終了コールバック内で停止やネストした駆動が起きる
    もし 終了コールバックの実行を経てシステム終了が完了する
    ならば コールバックの実行中は whenTerminated が完了せず、すべてのコールバックが戻ったあとに完了する

  @SCN-LC-006 @EARS-LC-006 @status:reverse-draft
  シナリオ: receive 内の terminate 要求と終了後遅延応答の順序および sender が保たれる
    前提 アクターの receive 内でシステム終了または終了後遅延応答を要求する
    もし receive から戻り終了フックおよび遅延応答の送出が進む
    ならば receive から戻るまで終了は完了せず、遅延応答の sender は停止したアクターになる

  @SCN-LC-007 @EARS-LC-007 @status:reverse-draft
  シナリオ: トップレベルおよびシステムアクターの接続とキュー構築がガーディアンのターンで行われる
    前提 稼働中の ActorSystem に通常アクター、プール、またはシステムアクターを接続する
    もし ガーディアンのターンで接続とキュー構築を駆動する
    ならば キューはガーディアンのターンで構築され健全なアクターは一度だけ起動する

  @SCN-LC-008 @EARS-LC-007 @status:reverse-draft
  シナリオ: キュー生成失敗や routee 拒否がハンドル返却後に初期化失敗として扱われる
    前提 トップレベルまたはシステムアクターのキュー生成失敗または routee 拒否が起きる
    もし ガーディアンのターンで接続の初期化を進める
    ならば 呼び出し元へハンドルが返ったうえで初期化失敗またはガーディアン失敗として処理される

  @SCN-LC-009 @EARS-LC-008 @status:reverse-draft
  シナリオ: 不正名・重複名およびガーディアン終了中・終了後の actorOf が拒否される
    前提 ActorSystem が不正名、重複名、またはガーディアンが終了中・終了済みの子管理状態に入った後に actorOf を受ける
    もし actorOf を試行しシステム終了を完了させる
    ならば 対象生成は拒否され、終了完了時に保留中の接続は dead letters へ排出される

  @SCN-LC-010 @EARS-LC-006 @status:reverse-draft
  シナリオ: user・system・root ガーディアン障害や終了フック経由でシステムが順序どおり終了する
    前提 ユーザーガーディアン、システムガーディアン、ルートガーディアン、または終了フックが停止・失敗する
    もし システム終了のシーケンスを駆動する
    ならば 終了フックとガーディアンが順序どおり終了してシステム終了が完了する

  @SCN-LC-011 @EARS-LC-009 @status:reverse-draft
  シナリオ: ActorSystem.close が終了完了または期限切れまで駆動し再呼び出しが冪等である
    前提 稼働中の ActorSystem に対して close を呼び出す
    もし close ループが終了完了または期限切れに到達し、完了後に再度 close を呼ぶ
    ならば 初回は完了または期限切れまで駆動し、完了後の再度の close はフック再通知や状態巻き戻しなしに成功する

  @SCN-LC-012 @EARS-LC-010 @status:reverse-draft
  シナリオ: カスタムユーザーガーディアンが外部生成を拒否し、どのガーディアンが先に終わってもシステムを順序終了する
    前提 カスタムユーザーガーディアンを持つ ActorSystem が稼働している
    もし 外部からトップレベル生成を試みるか、カスタムユーザーガーディアンが自発停止・PoisonPill・失敗・terminate で終了するか、システムガーディアンまたはルートガーディアンが停止・PoisonPill・Kill で終了する
    ならば 外部生成はシステムを終了せず常に拒否（UnsupportedOperationException）され、ガーディアンの終了に対してはカスタムユーザーガーディアンが処理中のメッセージを終えてから子とともに停止し、ルートガーディアン自身の失敗を除いて失敗させずに順序どおりシステムが終了する

  @SCN-LC-013 @EARS-LC-011 @status:reverse-draft
  シナリオ: CoordinatedShutdown がフェーズの DAG をトポロジカル整列し循環を拒否する
    前提 依存関係を持つフェーズグラフまたは自己・2節・3節の循環グラフが与えられる
    もし フェーズのトポロジカル整列を実行する
    ならば 非巡回グラフは依存順に整列され、循環グラフは拒否される

  @SCN-LC-014 @EARS-LC-011 @status:reverse-draft
  シナリオ: CoordinatedShutdown が既定フェーズ・既定設定・終了理由別終了コードを解決する
    前提 既定設定または ClusterDowning 等の終了理由が与えられる
    もし 既定フェーズ読み込み、設定解釈、終了コード解決を行う
    ならば 既定フェーズと設定既定値が適用され、通常は 0、ClusterDowning は -1 が選ばれる

  @SCN-LC-015 @EARS-LC-012 @status:reverse-draft
  シナリオ: CoordinatedShutdown がフェーズ順に一度だけ実行しスレッド横断のキャンセルを反映する
    前提 複数フェーズにタスクが登録され開始前後にキャンセルや再実行が起きる
    もし CoordinatedShutdown を開始しフェーズ進行とスレッド横断キャンセルを駆動する
    ならば 各フェーズは依存順に一度だけ開き、キャンセル済みタスクは実行されず結果と理由が確定する

  @SCN-LC-016 @EARS-LC-012 @status:reverse-draft
  シナリオ: CoordinatedShutdown が無効フェーズをスキップし recover 設定に従って失敗・期限切れを扱う
    前提 recover=on/off、無効フェーズ、期限超過、または失敗タスクを含む設定がある
    もし フェーズ実行を駆動する
    ならば 無効フェーズはスキップされ、recover=on なら継続、recover=off なら失敗または期限切れで中断する

  @SCN-LC-017 @EARS-LC-013 @status:reverse-draft
  シナリオ: CoordinatedShutdown と ActorSystem.terminate の連動および生成時の矛盾設定拒否
    前提 terminate-actor-system と run-by-actor-system-terminate の有効または矛盾する組み合わせが設定されている
    もし 矛盾設定で ActorSystem を生成するか、有効設定のシステムで CoordinatedShutdown.run または ActorSystem.terminate を実行する
    ならば terminate-actor-system=off かつ run-by-actor-system-terminate=on はシステム生成時に ConfigurationException で拒否され、有効設定では設定どおりに連動または非連動となる

  @SCN-LC-018 @EARS-LC-014 @status:reverse-draft
  シナリオ: 同名タスク再登録・終了後拡張参照・アクター終了監視タスクが正しく動く
    前提 同名タスクの再登録、終了後の拡張取得、または停止メッセージ有無のアクター終了監視が登録される
    もし 監視フェーズと対象アクター停止を実行する
    ならば 未キャンセル数だけ実行され、終了後も拡張が取得でき、同一・異フェーズの重複監視が対象停止後に完了する

  @SCN-LC-019 @EARS-LC-015 @status:reverse-draft
  シナリオ: コンストラクタ内の子登録と失敗時のフック抑止・孤児回収後の名前再利用
    前提 親アクターのコンストラクタが子を予約し成功またはクラッシュする
    もし 初期化成功後に preStart へ進むか、初期化失敗後にクリーンアップして同名で再生成する
    ならば 成功時は preStart 前に子を参照でき、失敗時はフックを呼ばず孤児を回収してから名前を再利用できる

  @SCN-LC-020 @EARS-LC-016 @status:reverse-draft
  シナリオ: 子アクター終了時の handleChildTerminated が実行中および終了通知待機中の兄弟をすべて見せる
    前提 親アクターに複数の子があり、他方の兄弟が receive 実行中または終了通知のキュー待機中である
    もし 1 体の子の終了通知に対して親が handleChildTerminated を処理する
    ならば 現在処理中の終了した子のみが除かれ、receive 実行中または終了通知がキュー待機中の兄弟アクターは children に残り参照できる

  @SCN-LC-021 @EARS-LC-017 @status:reverse-draft
  シナリオ: CoordinatedShutdown の OS および JVM 終了フック登録と解除
    前提 run-by-jvm-shutdown-hook と jvm-shutdown-hooks の各組み合わせで CoordinatedShutdown が初期化される
    もし ユーザー終了フックを登録して解除しシステムを終了する
    ならば 設定に応じたフック数が登録され、解除とシステム終了後にフックが残らない

  @SCN-LC-022 @EARS-LC-018 @status:reverse-draft
  シナリオ: 構成されたユーザーガーディアン監視戦略で停止とエスカレートが分岐する
    前提 ユーザーガーディアンに停止戦略、エスカレート戦略、または再起動戦略が構成されている
    もし トップレベルアクターが失敗してユーザーガーディアンのターンで監視戦略が適用される
    ならば 停止戦略では対象アクターのみが停止し監視者が existenceConfirmed=true・addressTerminated=false の Terminated を観測してシステムは稼働を維持し、エスカレート戦略では失敗がルートガーディアンへ伝播してシステム全体が終了する

  @SCN-LC-023 @EARS-LC-019 @status:reverse-draft
  シナリオ: Unix のシグナル監視を再試行し終了後にアプリケーションへ制御を返す
    前提 SIGINT が無視され、最初の終了フック登録時にパイプを作成できない
    もし 次の登録で監視を開始し、アプリケーションが SIGINT の設定を変更してから SIGTERM を受け取る
    ならば 両フックの実行後に元の SIGTERM ハンドラーが呼ばれ、変更後の SIGINT 設定が残り、追加登録を試みても監視は再開しない

  @SCN-LC-024 @EARS-LC-020 @status:reverse-draft
  シナリオ: 不正な名前では ActorSystem を作成できない
    前提 名前が空、先頭が記号、または途中に使用できない文字が含まれている
    もし その名前で ActorSystem を作成しようとする
    ならば 名前が拒否され ActorSystem は作成されない

  @SCN-LC-025 @EARS-LC-020 @status:reverse-draft
  シナリオ: 先頭の英数字に続けてハイフンやアンダースコアを使える
    前提 名前が ASCII 英数字 1 文字だけか、その後に ASCII 英数字やハイフン、アンダースコアが続く
    もし その名前で ActorSystem を作成する
    ならば 名前が受理され ActorSystem が作成される

  @SCN-LC-026 @EARS-LC-021 @status:reverse-draft
  シナリオ: スコープを抜けると ActorSystem の終了が完了する
    前提 ActorSystem が未使用か、アクターが存在し処理が保留されている
    もし 明示的に close を呼ばずに所有元のスコープを抜ける
    ならば whenTerminated が完了しアクターも保留中の処理も残らない
    かつ 終了後に送信しても新たな処理は保留されない

  @SCN-LC-027 @EARS-LC-022 @status:reverse-draft
  シナリオ: 生成したばかりの子をパスの選択で見つけられる
    前提 親アクターが、最初の実行登録を待たせるディスパッチャーの上で初期化中である
    もし 親が子を生成し、直後にその子のパスへの ActorSelection で Identify を送る
    ならば ActorIdentity がその子の参照を返す
    かつ 停止を頼まれた子も、親がその終了を処理するまでは見つかる

  @SCN-LC-028 @EARS-LC-023 @status:reverse-draft
  シナリオ: 2つのメッセージの間にいるアクターは終了と見なされない
    前提 スレッドプールの上で動くアクターが1つ目のメッセージを処理し終え、次のメッセージを取り出そうとしている
    もし ほかのスレッドやほかのアクターが、そのアクターが終了したかを尋ね、パスで探し、終了を監視し、ActorEventBus に登録する
    ならば アクターは終了していないと答えられ、パスから見つかり、終了の知らせは届かず、登録は残る
    かつ CoordinatedShutdown は次のフェーズへ進まずにアクターの終了を待つ
    かつ メールボックスが閉じた後は、終了したと答えられる

  @SCN-LC-029 @EARS-LC-024 @status:reverse-draft
  シナリオ: ルートガーディアンが失敗すると全員が止まるが終了は完了しない
    前提 終了コールバックを登録した ActorSystem が稼働している
    もし ルートガーディアンに Kill を送る
    ならば /system と /user の配下のアクターがすべて止まる
    かつ whenTerminated は完了せず、登録した終了コールバックは実行されない
    かつ その後の登録も受理されるが、そのコールバックも実行されない

  @SCN-LC-030 @EARS-LC-025 @status:reverse-draft
  シナリオ: 自身の ActorSystem を手放したアクターの中では他のアクターが動かない
    前提 境界だけが実行コンテキストを名乗る ActorSystem でアクターがメッセージを処理している
    もし そのアクターが ActorSystem か、それを引き継いだ SystemDriver を手放す
    ならば 手放した呼び出しは、他のアクターの postStop を実行せずに戻る
    かつ 処理の途中のアクターが尋ねると、自身がシステムの仕事の中にいると答えられる
