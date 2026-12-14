# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: Routing の Pool 監督・Resizer・起動ハンドオフ・選択再入・メールボックス選択・Listeners 順序
  routing 領域の 6 本の Quint 仕様（pool_routee_supervision・resizable_pool・routed_startup・router_select_reentry・router_mailbox_selection・listeners_order）の不変条件・遷移・証人からリバースで起こした受け入れの具体例（reverse-draft）。
  壊した版で不変条件が破れる run（負の対照）はシナリオにせず、links.yaml の negative_control_runs で EARS に結ぶ。

  @SCN-ROU-001 @EARS-ROU-001 @EARS-ROU-002 @status:reverse-draft
  シナリオ: 既定監督の Pool では初期 routee も増員した routee も失敗を親へエスカレートし全 routee が再起動される
    前提 初期 routee 3 体を持つ既定監督戦略の Pool が稼働している
    もし 初期 routee が失敗する
    ならば 失敗は親へエスカレートされ全 3 体の routee が再起動される
    もし AdjustPoolSize で routee を 1 体増員したあとに増員 routee が失敗する
    ならば 失敗は親へエスカレートされ全 4 体の routee が再起動される

  @SCN-ROU-002 @EARS-ROU-003 @EARS-ROU-004 @EARS-ROU-005 @status:reverse-draft
  シナリオ: Resizer 付き Pool は初期リサイズで下限を揃え通常メッセージのみで周期リサイズし管理メッセージを数えない
    前提 下限 2・上限 4・2 通ごとにリサイズする Resizer 付き Pool が起動している
    ならば 初期リサイズにより routee 数は 2 である
    もし 通常メッセージを 2 通送りヘッドが Resize を処理する
    ならば routee 数は 3 に増えリサイズ進行中フラグが解除される
    もし 管理メッセージを送ったあとに通常メッセージを 1 通送る
    ならば 管理メッセージはカウンタに含まれずリサイズは起動しない
    もし さらに通常メッセージを 1 通送りヘッドが Resize を処理する
    ならば routee 数は 4 に増える

  @SCN-ROU-003 @EARS-ROU-006 @status:reverse-draft
  シナリオ: Resizer 付き Pool への AdjustPoolSize は上限と下限の範囲にクランプされる
    前提 下限 2・上限 4 の Resizer 付き Pool が routee 数 2 で稼働している
    もし 上限を超える増員 AdjustPoolSize を送る
    ならば routee 数は上限 4 にクランプされる
    もし 下限を下回る減員 AdjustPoolSize を送る
    ならば routee 数は下限 2 にクランプされる

  @SCN-ROU-004 @EARS-ROU-007 @status:reverse-draft
  シナリオ: Resizer 付き Pool は全 routee が停止してもヘッドが自動停止せず次のリサイズで復旧する
    前提 下限 2・上限 4 の Resizer 付き Pool が稼働している
    もし 全ての routee が停止する
    ならば Pool のヘッドは生存を維持する
    もし 通常メッセージを 2 通送りヘッドが Resize を処理する
    ならば routee 数は下限 2 まで再び生成される

  @SCN-ROU-005 @EARS-ROU-008 @EARS-ROU-009 @status:reverse-draft
  シナリオ: ルータは起動キューを排出し終えてから経路配送へ切り替わり送信順序を保つ
    前提 ルータ参照がまだ起動中で経路配送が解放されていない
    もし 起動完了前にメッセージ 1 を送り、ヘッドが起動キューを排出して経路配送へ切り替えたあとにメッセージ 2 と遅延送信 3 を送る
    ならば 起動キューは空になりメッセージ 1・2・3 がこの順で配送される

  @SCN-ROU-006 @EARS-ROU-010 @status:reverse-draft
  シナリオ: 選択ロジックが同じルータへ再入送信してもロックを保持せず両方のメッセージが配送される
    前提 選択時に同じルータへもう 1 通送るカスタムルータが稼働している
    もし ルータへメッセージを 1 通送る
    ならば ロックを保持したまま選択ロジックは実行されず内側の送信と外側の送信の 2 通とも配送される

  @SCN-ROU-007 @EARS-ROU-011 @status:reverse-draft
  シナリオ: routee 一覧をクリアするとロックを外した状態で各 routee が解放される
    前提 ルータに利用者の routee が 2 体登録されている
    もし routee 一覧をクリアする
    ならば ロックを保持したまま解放は実行されず 2 体の routee がすべて解放される

  @SCN-ROU-008 @EARS-ROU-012 @EARS-ROU-013 @status:reverse-draft
  シナリオ: Pool と Group のメールボックス選択と生成時・増員時の routee 拒否が仕様どおりに動作する
    前提 ヘッド・routee の dispatcher 要件とメールボックス構成の組み合わせが与えられている
    もし 各構成で Pool または Group を生成し、必要に応じて動的増員を実行する
    ならば 適合する構成では期待のメールボックス容量・スタッシュ容量・配送順序が選ばれる
    かつ 要件不適合または生成失敗の routee は Pool 全体を拒否し動的増員時の失敗はヘッドを失敗させる

  @SCN-ROU-009 @EARS-ROU-014 @status:reverse-draft
  シナリオ: Listeners は登録順に依らず ActorRef 比較昇順かつ重複なしで購読者を走査し Deafen で外す
    前提 Listeners ブロードキャスタの購読集合が空である
    もし 順位 3・0・4・1・0 の順で Listen し、その後 3 を Deafen して 2 を Listen する
    ならば 重複登録は抑止され購読者は常に 0・1・2・4 の昇順で走査される

  @SCN-ROU-010 @EARS-ROU-015 @EARS-ROU-016 @status:reverse-draft
  シナリオ: カスタム監督戦略の Pool では Restart で失敗 routee のみ再起動し Stop で除去して全滅時にルータを停止する
    前提 カスタム監督戦略を持つ Pool が初期 routee 3 体で稼働している
    もし Restart 戦略の Pool で routee が失敗する
    ならば 失敗は親へエスカレートせず失敗した routee 1 体のみが再起動される
    もし Stop 戦略の Pool で routee が順次失敗して残り 0 体になる
    ならば 失敗した routee が除去され全 routee が失われた時点でルータ自身も停止する

  @SCN-ROU-011 @EARS-ROU-017 @EARS-ROU-018 @EARS-ROU-019 @status:reverse-draft
  シナリオ: Resizer 付き Pool は起動中メッセージを保持し初期リサイズ拒否で生成中止し満杯時の Resize 拒否で進行中フラグを維持する
    前提 Resizer 付き Pool の起動・実行環境が与えられている
    もし 初期リサイズが拒否されるか Resizer が起動時に例外を送出する
    ならば ヘッドは生存せず routee 数 0 のまま Pool 生成が中止される
    もし 起動中に到着したメッセージを保持したまま初期リサイズが完了する
    ならば 保持されたメッセージを含めすべての通常メッセージが routee へ配送される
    もし ヘッドのメールボックスが満杯の状態で Resize メッセージが拒否される
    ならば リサイズ進行中フラグは解除されず維持される

  @SCN-ROU-012 @EARS-ROU-020 @status:reverse-draft
  シナリオ: 選択結果が NoRoutee の通常メッセージは dead letters に届く
    前提 NoRoutee を返すルータがあり、送り手の ActorRef から dead letters を取得できる
    もし 送り手が通常メッセージを送る
    ならば dead letters への配送は1件で、routee への配送は0件となる

  @SCN-ROU-013 @EARS-ROU-021 @status:reverse-draft
  シナリオ: Broadcast は現在の全 routee に同じメッセージを届ける
    前提 routee がいないルータがある
    もし ルータに Broadcast を送る
    ならば routee にも dead letters にも配送されない
    もし routee を2体追加し、再び Broadcast を送る
    ならば 2体とも中身のメッセージを受け取り、dead letters への配送は0件となる

  @SCN-ROU-014 @EARS-ROU-022 @status:reverse-draft
  シナリオ: routee を1体削除するとその参照をロック外で解放し、残った routee に配送する
    前提 ルータに routee が2体登録されている
    もし 片方の routee を削除する
    ならば ルータに残る routee は1体で、削除した参照はロックの外で解放される
    もし ルータに Broadcast を送る
    ならば 残った1体だけが中身のメッセージを受け取る

  @SCN-ROU-015 @EARS-ROU-023 @status:reverse-draft
  シナリオ: コードの Deploy は Props の router・dispatcher・mailbox・path・scope・config に種類ごとの規則で重なる
    前提 戦略と resizer を持つ Pool か FromConfig を router に持つ Props がある
    もし 戦略も resizer も持たない Pool を router に持つ Deploy を与える
    ならば Props の router は与えた Pool で、戦略と resizer は Props の側から補われる
    もし FromConfig・Group・利用者の router を持つ Deploy を与える
    ならば Props の router はそれに置き換わる
    もし dispatcher を持つ Deploy のあとに mailbox だけを持つ Deploy と何も持たない Deploy を与える
    ならば dispatcher と mailbox はそれぞれ最後に与えたものが残る

  @SCN-ROU-016 @EARS-ROU-024 @status:reverse-draft
  シナリオ: 生成時は節の router がコードの Deploy で与えた router より優先される
    前提 FromConfig に RoundRobinPool(12) の Deploy を重ねた Props がある
    もし 節の無いパスで生成する
    ならば routee 12 体の RoundRobinPool が作られる
    もし RandomPool(4) の節があるパスで生成する
    ならば 節の RandomPool(4) が作られる

  @SCN-ROU-017 @EARS-ROU-025 @status:reverse-draft
  シナリオ: 書いた節の resizer は有効にして router を作り、保存する節はそのまま残す
    前提 resizer に lower-bound だけを書いた節がある
    もし Deployer がその節を読む
    ならば Pool にも利用者の router の factory にも resizer.enabled が on の節が渡り、保存する節の resizer.enabled は既定の off のまま
    もし resizer と enabled on の optimal-size-exploring-resizer を両方書いた節を読む
    ならば 生成を拒否する

  @SCN-ROU-018 @EARS-ROU-026 @status:reverse-draft
  シナリオ: 直接渡した戦略が先頭 routee の Kill を親へ伝える
    前提 ActorKilledException を試験アクターへ送り Escalate を返す戦略を直接設定した Round Robin Pool がある
    もし GetRoutees を送る
    ならば routee が1体返る
    もし 先頭 routee に Kill を送る
    ならば 試験アクターがその routee の ActorKilledException を戦略から1回受け取る
    かつ ヘッドの親がヘッドを発生元とする ActorKilledException を1件記録する

  @SCN-ROU-019 @EARS-ROU-027 @status:reverse-draft
  シナリオ: FromConfig に渡した戦略が先頭 routee の Kill を親へ伝える
    前提 ActorKilledException を試験アクターへ送り Escalate を返す戦略を FromConfig に指定し /router1 を Round Robin Pool として設定する
    もし GetRoutees を送る
    ならば routee が3体返る
    もし 先頭 routee に Kill を送る
    ならば 試験アクターがその routee の ActorKilledException を戦略から1回受け取る
    かつ ヘッドの親がヘッドを発生元とする ActorKilledException を1件記録する

  @SCN-ROU-020 @EARS-ROU-028 @status:reverse-draft
  シナリオ: 停止済み routee を含む ScatterGather グループへの Broadcast ask は生存 routee の応答を返す
    前提 routee 1 と routee 14 を持つ ScatterGatherFirstCompleted グループが稼働している
    もし Broadcast で routee 1 を停止したあとに Broadcast を ask で送る
    ならば routee 1 は停止し、生存している routee 14 からの応答 14 が返る

  @SCN-ROU-021 @EARS-ROU-029 @status:reverse-draft
  シナリオ: NoRouter 接続へ送ったメッセージは送信順に routee アクターへ届く
    前提 NoRouter.props で生成したアクターがある
    もし hello と end をこの順に送る
    ならば routee アクターへ hello・end がこの順に届く
