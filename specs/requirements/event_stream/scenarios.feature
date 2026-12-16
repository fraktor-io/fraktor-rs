# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: EventStream・EventBus・DeadLetterListener・TestEventListener の購読・配信・解除・ログ制御・抑止
  event_stream 領域の 10 本の .qnt の不変条件・遷移・証人からリバースで起こした受け入れの具体例（reverse-draft）。
  壊した版で不変条件が破れる run（負の対照）はシナリオにせず、links.yaml の negative_control_runs で EARS に結ぶ。

  @SCN-ES-001 @EARS-ES-001 @status:reverse-draft
  シナリオ: 後から継承関係を宣言しても親チャネルの購読者が子孫チャネルのイベントを受け取る
    前提 EventStream で購読者 "First" が "Parent" を購読し購読者 "Second" が "Child" を購読している
    もし "Leaf -> Child" と "Child -> Parent" の継承関係を宣言して "Child" と "Leaf" へ発行する
    ならば "First" と "Second" の両方が "Child" と "Leaf" のイベントを受け取る

  @SCN-ES-002 @EARS-ES-002 @status:reverse-draft
  シナリオ: ロガーを低いログレベルで再起動すると許容レベル以下のログだけを受け取る
    前提 ロガーが Debug レベルで開始されている
    もし ロガーを Error レベルで再起動して Debug・Info・Warning・Error のログを発行する
    ならば ロガーは Error のログだけを受け取る

  @SCN-ES-003 @EARS-ES-003 @status:reverse-draft
  シナリオ: EventStream から購読者とロガーへ配信されるイベントの送り手は常に Actor.noSender である
    前提 EventStream に購読者と Info レベルのロガーが登録されている
    もし 通常チャネルと Info ログチャネルへイベントを発行する
    ならば 購読者もロガーも送り手が Actor.noSender のイベントを受け取る

  @SCN-ES-004 @EARS-ES-004 @status:reverse-draft
  シナリオ: ロガー開始時の InitializeLogger 問い合わせは一時応答先を送り手にして送られる
    前提 EventStream が稼働している
    もし Info レベルでロガーを開始する
    ならば InitializeLogger の問い合わせ元は一時応答先でありロガー自身ではない

  @SCN-ES-005 @EARS-ES-005 @status:reverse-draft
  シナリオ: 複数文脈からのログレベル変更は直列化され完了後にロガー購読と保存レベルが一致する
    前提 EventStream のログレベルが 2 でロガーがレベル 1 と 2 を購読している
    もし 文脈 1 がレベル 4 への変更を完了した後に文脈 2 がレベル 1 へ変更する
    ならば 文脈 1 の実行中は文脈 2 が入れず完了後は保存レベル 1 とロガー購読が一致する

  @SCN-ES-006 @EARS-ES-006 @status:reverse-draft
  シナリオ: ログレベル変更中の同一文脈から再び setLogLevel を呼ぶと自己待機せず再入できる
    前提 文脈 1 がログレベル 3 への変更ガードを保持している
    もし 文脈 1 の内側で再びログレベル 2 への変更を呼び両方を完了させる
    ならば 自己待機は起きずガードの深さは 0 に戻る

  @SCN-ES-007 @EARS-ES-007 @status:reverse-draft
  シナリオ: 複数の呼び出し元が UnhandledMessageForwarder を起動しても 1 つしか起動しない
    前提 UnhandledMessageForwarder がまだ起動していない
    もし 2 つの呼び出し元が UnhandledMessageForwarder の起動を呼ぶ
    ならば 起動された UnhandledMessageForwarder は 1 つだけである

  @SCN-ES-008 @EARS-ES-008 @status:reverse-draft
  シナリオ: 複数の呼び出し元が EventStreamUnsubscriber の初期化を競合すると先着 1 件だけが勝つ
    前提 debug が有効で境界を持つ EventStream に既存購読者が 1 件登録されている
    もし 3 つの呼び出し元が unsubscriber の初期化を競合する
    ならば 先着 1 件だけが登録されて初期化 Debug が 1 件、拒否 Debug が 2 件出て既存購読者が勝者に登録される

  @SCN-ES-009 @EARS-ES-009 @status:reverse-draft
  シナリオ: unsubscriber の初期化途中に並行して追加された購読者も取りこぼさず登録される
    前提 境界を持つ EventStream で呼び出し元 1 が unsubscriber を配置した直後である
    もし 初期購読者のスナップショット前後に購読者 1 と 2 が並行追加される
    ならば 静止後に購読者 1 と 2 の両方が勝者の unsubscriber に登録されている

  @SCN-ES-010 @EARS-ES-010 @status:reverse-draft
  シナリオ: 境界を持たない EventStream では unsubscriber の初期化が登録もログ出力もせず拒否される
    前提 境界を持たない EventStream が存在する
    もし 呼び出し元が unsubscriber の初期化を呼ぶ
    ならば スロットは空のままで初期化 Debug も拒否 Debug も出ない

  @SCN-ES-011 @EARS-ES-011 @status:reverse-draft
  シナリオ: Debug 受信側が失敗しても最後のチャネル解除と全解除で購読者の監視が止まる
    前提 購読者が 2 チャネルを購読し監視されており Debug 受信側が失敗する設定である
    もし 個別解除で全チャネルを空にするか一括解除を呼ぶ
    ならば Debug 発行より先に解除通知が届き購読者の監視が止まる

  @SCN-ES-012 @EARS-ES-012 @status:reverse-draft
  シナリオ: システム起動時に unsubscriber と設定に応じた DeadLetterListener が開始され停止購読者を解除する
    前提 アクターシステムが初期状態にある
    もし log-dead-letters のオン・オフそれぞれの設定でシステムと unsubscriber を開始し購読者を停止させる
    ならば 設定に応じて DeadLetterListener が監視され停止した購読者は購読一覧から除かれる

  @SCN-ES-013 @EARS-ES-013 @status:reverse-draft
  シナリオ: 停止した購読者・停止済み購読登録・登録配送前停止・別系購読者のいずれも終了時に解除される
    前提 EventStreamUnsubscriber が稼働している
    もし 同一系・別系の購読者が停止するか停止済みアクターが購読登録される
    ならば 終了通知の処理後にそのアクターは購読一覧から除かれる

  @SCN-ES-014 @EARS-ES-014 @status:reverse-draft
  シナリオ: 並行する購読と解除の通知が交差して届いても最新の購読表を再確認して監視を保つ
    前提 EventStreamUnsubscriber が購読者 1 を監視している
    もし 解除の後に再購読が行われ解除通知が再購読通知より後に届く
    ならば unsubscriber は最新の購読表を再確認して購読者 1 の監視を保つ

  @SCN-ES-015 @EARS-ES-015 @status:reverse-draft
  シナリオ: ActorEventBus は登録順によらず ActorRef.compareTo 順で重複なく分類子ごとに配信する
    前提 ManagedActorClassification のイベントバスが空である
    もし 購読者を逆順かつ重複を含めて 2 つの分類子に登録し一部を解除する
    ならば 各分類子の配信順序は常に ActorRef.compareTo の昇順で独立している

  @SCN-ES-016 @EARS-ES-016 @status:reverse-draft
  シナリオ: 分類子でもある監視中の購読者が停止すると購読者側と分類子側の両方から解除される
    前提 アクター 3 が購読者かつ分類子 2 としてイベントバスに登録されている
    もし アクター 3 が停止するか停止済みのアクター 3 の Register が処理される
    ならば アクター 3 は購読者側と分類子側の両方から除かれ未監視アクターの停止は表を変えない
    かつ 分類子 2 の削除で通番が欠けると、以降の Register と Unregister は保留され、監視の登録・解除の Debug は出ない

  @SCN-ES-017 @EARS-ES-017 @EARS-ES-033 @status:reverse-draft
  シナリオ: ActorEventBus で複数分類子を購読中の購読者から 1 件解除すると監視が外れる
    前提 購読者 0 が分類子 1 と分類子 2 を購読している
    もし 購読者 0 を分類子 1 から解除する
    ならば 分類子 2 の組が残っていても購読者 0 の監視は解除される
    かつ 分類子 2 のイベントはその組も解除されるまで購読者 0 に届く

  @SCN-ES-018 @EARS-ES-018 @status:reverse-draft
  シナリオ: ActorEventBus から分類子の購読者へ配信されるイベントの送り手は Actor.noSender である
    前提 分類子 1 と分類子 2 に生存中の購読者が登録されている
    もし 分類子 1 と分類子 2 へイベントを発行する
    ならば 配信を受けたすべての購読者の送り手は Actor.noSender である

  @SCN-ES-019 @EARS-ES-019 @status:reverse-draft
  シナリオ: ActorEventBus や EventStream の所有権を破棄すると登録表とフォワーダの強参照が解放される
    前提 ActorEventBus の登録と EventStream の UnhandledMessageForwarder が稼働している
    もし ActorEventBus 本体と EventStream のシステム所有権を破棄する
    ならば 登録表と強参照が解放される

  @SCN-ES-020 @EARS-ES-020 @status:reverse-draft
  シナリオ: DeadLetterListener は件数上限で一時停止し期限経過後の最初の非抑止イベントで未出力件数を報告して再開する
    前提 DeadLetterListener が上限設定または無制限設定で稼働している
    もし 非抑止および抑止のデッドレターを受け取り上限到達後に期限を経過させる
    ならば 上限到達で一時停止し期限後の最初の非抑止イベントで未出力件数を報告して再開し無制限では停止しない

  @SCN-ES-021 @EARS-ES-021 @status:reverse-draft
  シナリオ: 無制限モードの停止済み Info 購読者やリスナー差し替え時の旧停止通知でも循環や誤停止が起きない
    前提 DeadLetterListener が無制限モードまたは件数制限モードで稼働している
    もし 停止済み Info 購読者へ配信するか上限到達後にリスナーを差し替えて旧停止通知を処理する
    ならば 無限循環は起きず差し替え後の新リスナーは生存し続ける

  @SCN-ES-022 @EARS-ES-022 @status:reverse-draft
  シナリオ: log-dead-letters-during-shutdown がオフで終了シャットダウン中はデッドレターログが抑止される
    前提 log-dead-letters-during-shutdown がオフで DeadLetterListener が稼働している
    もし 終了を伴うシャットダウンに入ってからデッドレターを受け取る
    ならば 新たなログ行は出力されずシャットダウン抑止として扱われる

  @SCN-ES-023 @EARS-ES-023 @status:reverse-draft
  シナリオ: log-dead-letters-during-shutdown がオンまたは非終了シャットダウン中はデッドレターログを継続する
    前提 DeadLetterListener が稼働している
    もし 終了時ログオンでの終了シャットダウン、または非終了・理由上書きのシャットダウン中にデッドレターを受け取る
    ならば デッドレターログは抑止されず出力される

  @SCN-ES-024 @EARS-ES-024 @status:reverse-draft
  シナリオ: TestEventListener は稼働中の直接・経路経由の DeadLetter を警告し停止後は購読を解除する
    前提 EventFilter 未設定の TestEventListener が開始されている
    もし 稼働中に通常メッセージの直接と経路経由の DeadLetter を送りその後停止してさらに DeadLetter を送る
    ならば 稼働中の 2 件には警告が出て停止後は購読が解除され警告は増えない

  @SCN-ES-025 @EARS-ES-025 @status:reverse-draft
  シナリオ: InitializeLogger に応答しないロガーや誤応答のロガーは開始されず無応答時のみ警告が出る
    前提 EventStream が稼働している
    もし 正常応答・無応答・誤応答それぞれのロガーで開始を試みる
    ならば 正常応答のロガーだけが開始され無応答時は警告が出て既存ログレベルが保たれ誤応答時は警告なしで開始されない

  @SCN-ES-026 @EARS-ES-026 @status:reverse-draft
  シナリオ: ロガーが正常に開始されると logger started と Default Loggers started の Debug が出る
    前提 EventStream が稼働している
    もし Debug レベルまたは Info レベルで正常応答のロガーを開始する
    ならば logger started と Default Loggers started の Debug イベントが発行される

  @SCN-ES-027 @EARS-ES-027 @status:reverse-draft
  シナリオ: EventStream の debug が無効なときは unsubscriber 初期化の成功・拒否 Debug を出さない
    前提 debug が無効で境界を持つ EventStream に既存購読者が 1 件登録されている
    もし 3 つの呼び出し元が unsubscriber の初期化を競合する
    ならば 先着 1 件だけが勝って既存購読者を登録し初期化 Debug も拒否 Debug も出ない

  @SCN-ES-028 @EARS-ES-028 @status:reverse-draft
  シナリオ: TestEventListener の EventFilter はエラー・警告・原因型の組み合わせどおりに一致と通過を振り分ける
    前提 TestEventListener が開始されている
    もし ClassicError・TypedAnError・NoCauseError・ClassicWarning の各フィルタを設定してログイベントを送る
    ならば 各フィルタの一致規則どおりに一致件数と通過件数が記録される

  @SCN-ES-029 @EARS-ES-029 @status:reverse-draft
  シナリオ: null 購読者による subscribe は購読表を変更せず拒否される
    前提 EventStream で購読者 A1 が Cc チャネルを購読している
    もし null 購読者で Cc チャネルへの subscribe を呼ぶ
    ならば subscribe は拒否され購読表は変わらず Cc への発行は A1 へ届く

  @SCN-ES-030 @EARS-ES-029 @status:reverse-draft
  シナリオ: null 購読者による個別解除と全解除は購読表を変更せず拒否される
    前提 EventStream で購読者 A1 が Cc チャネルを購読している
    もし null 購読者で Cc チャネルの unsubscribe と全解除の unsubscribe を呼ぶ
    ならば いずれの解除も拒否され購読表は変わらず Cc と CcAtBt への発行は A1 へ届く

  @SCN-ES-031 @EARS-ES-030 @status:reverse-draft
  シナリオ: サブチャネルの親チャネルを個別解除すると該当親枝の子チャネル購読も外れ他の親枝の購読は残る
    前提 購読者 A1・A2・A3・A4 がそれぞれ At・Bt・Cc・CcAtBt を購読している
    もし A3 を Cc から個別解除して Cc と CcAtBt へ発行する
    ならば Cc へは誰も受け取らず CcAtBt へは A1・A2・A4 が受け取る

  @SCN-ES-032 @EARS-ES-030 @status:reverse-draft
  シナリオ: サブチャネルの全解除を行うと親チャネルと配下サブチャネルの両方から外れる
    前提 購読者 A1・A2・A3・A4 がそれぞれ At・Bt・Cc・CcAtBt を購読している
    もし A3 に対して全解除の unsubscribe を呼んで Cc と CcAtBt へ発行する
    ならば Cc へは誰も受け取らず CcAtBt へは A1・A2・A4 が受け取る

  @SCN-ES-033 @EARS-ES-030 @status:reverse-draft
  シナリオ: クラスとトレイトの複数継承サブチャネルで一方の親枝や子チャネルだけを解除しても無関係な親枝と親チャネル購読は保たれる
    前提 複数継承の CcAtBt を子に持つ At・Bt・Cc に対して A1・A2・A3 がクラスとトレイトを組み合わせて購読している
    もし A2 を Cc から解除し A3 を CcAtBt から解除し未購読親の解除や再購読による枝分離を検証する
    ならば A2 は Bt 経由で CcAtBt を受け取り続け A3 は Cc の購読を保ったまま CcAtBt から外れ別枝は干渉しない

  @SCN-ES-034 @EARS-ES-031 @status:reverse-draft
  シナリオ: ManagedActorClassification の 1 引数 unsubscribe は購読表から両側の登録を削除し、通番に従って監視を解除する
    前提 複数の分類子へ購読している購読者、および分類子自身でもある購読者が登録されている
    もし 対象購読者に対して 1 引数 unsubscribeAll を呼ぶ
    ならば 対象購読者は全分類子および自身の分類子登録から外れ、Unregister が処理された場合だけ監視が解除され、デバッグが有効なら Debug が出る
    かつ 空の登録を含む分類子の削除で通番が欠けると、以降の Register と Unregister は保留され、監視状態は変わらない

  @SCN-ES-035 @EARS-ES-032 @status:reverse-draft
  シナリオ: 購読と解除は対象の組を追加または削除した場合にだけ成功を返す
    前提 Lookup・Scanning・ManagedActorClassification のバスに購読がない
    もし 複数の組を登録し、重複登録と組ごとの解除を試す
    ならば 新規登録と既存の組の解除は true を返し、重複登録と未登録の組の解除は false を返す
    かつ Lookup と Scanning の試験用購読者の破棄には個別の終了操作を要しない

  @SCN-ES-036 @EARS-ES-033 @status:reverse-draft
  シナリオ: 一致する購読の組だけが発行されたイベントを受け取る
    前提 Lookup・Scanning・ManagedActorClassification のバスに複数の分類子と購読者がある
    もし 同じイベントを繰り返し発行し、購読の組を 1 つ解除してから再び発行する
    ならば 発行ごとに一致する組へ 1 回ずつ届き、解除した組と一致しない組には届かない
    かつ 一致する組がない場合には誰にも届かない
