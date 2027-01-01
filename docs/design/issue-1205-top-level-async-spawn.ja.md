# #1205 top-level の生成を原典どおり非同期にする

[English](./issue-1205-top-level-async-spawn.md) | 日本語

固定の版：main `26e8f7b94`、Pekko v2.0.0（`git -C "$PEKKO_REPO" show v2.0.0:<path>`）。

## 1. 原典の流れ

`system.actorOf` は user guardian の `attachChild` で子を `async = true` で作る（`ActorSystem.scala:944-958`、`dungeon/Children.scala:63-66`）。

1. `makeChild` が名前を予約し、`provider.actorOf(..., async = true)` を呼ぶ（`Children.scala:279-330`）。
2. `LocalActorRefProvider.actorOf` は呼び出し元のスレッドで設定を検査する（`ActorRefProvider.scala:690-762`）。dispatcher があるか、`getMailboxType` が引けるか。ルーターなら router と routee の dispatcher と mailbox の型（routee の path の deployment は当てない）。ここで投げた値は `ConfigurationException` に包まれて `system.actorOf` の呼び出し元へ届き、`makeChild` は名前の予約を外す。
3. 検査が通ると `RepointableActorRef.initialize(async = true)` が `UnstartedCell` を置き、guardian へ `Supervise(child, async = true)` を送って ref を返す（`RepointableActorRef.scala:95-104`）。`UnstartedCell` は届いた通常のメッセージと system message をためる。
4. guardian が `Supervise` を処理する番に `handleSupervise` → `point(catchFailures = true)` が走る（`ActorCell.scala:730-733`、`RepointableActorRef.scala:112-131`）。
   - `newCell` がセルを作る。`init` で mailbox のキューを作る（`MailboxType.create`）。ここで投げた値は `catchFailures` で受け、`initWithFailure(ex)` になる。UnboundedMailbox のセルが `Create(Some(ActorInitializationException(self, "failure while creating ActorCell", ex)))` を持ち、子の初期化の失敗として guardian に監督される（既定の decider で Stop、log は1回）。
   - `cell.start()` は `catchFailures` に包まれない。Pool の `RoutedActorCell.start` は routee を head の `context.actorOf`（`async = false`）で作る（`routing/RoutedActorCell.scala:114-128`）。routee の path の deployment を当てた設定の拒否や routee のキューの失敗はここで投げ、guardian の `systemInvoke` の失敗になる（`ActorCell.scala:542-544`）。guardian の監督者は root で、`rootGuardianStrategy`（`ActorRefProvider.scala:525-529`）が「guardian failed, shutting down system」を log して Stop するので系が止まる。
   - `replaceWith` がためたメッセージを本物のセルへ流す。

SupervisorSpec の「log pre-creation check failures」（L510-546）は、top-level（ケース 19・21）で ref が返り、`ActorInitializationException` が1回 log され、ref が終わることを確かめる。子（ケース 20・22）は原因つきの `ConfigurationException` が親の監督へ届く。

## 2. fraktor の今

> この節とそのあとの節は、固定したリビジョンの fraktor について書いている。[#2446](https://github.com/fraktor-io/fraktor-rs/issues/2446) のあと、user guardian はセルとメールボックスを持つアクターである。メッセージも、`Supervise` も、子の失敗も、そのメールボックスで受ける。`ManualTask::Envelope`、`UserGuardianSupervise`、`UserTurn` はなくなった。

`ActorSystem::actor_of`・`try_actor_of`・`actor_of_named` は `Executor::try_spawn_user` を呼ぶ。`try_spawn_user` は同期に作る。キューを作り（`try_spawn_at_reporting`・`try_spawn_router`）、`install_actor` で登録し、すぐ `Create` を積む。キューの失敗（#722、PR #1244）も Pool の routee の拒否（#1186、PR #1245）も、`Err(ActorCreationError::Configuration)` で返す。

user guardian はセルも mailbox も持たない。guardian 宛ての通常のメッセージは `ManualTask::Envelope` として executor の作業の列に入り、`deliver` → `handle_guardian_message` で処理される。子の失敗は `ManualTask::UserGuardianFailure` として guardian の番に入る。guardian の番は `ManualTask::is_user_turn` が決め、`UserTurn` が同時に2つ走らないようにする。

遅延の開始の仕組みはすでにある。`SpawnOrigin::External`（`WeakActorSystem::try_spawn_child`）は mailbox を `with_deferred_start(true)` で作り、`Supervise` を受けた親が `point_child` → `Mailbox::point_and_enqueue_create` で `Create` を先頭に積む。開始前に届いたメッセージは mailbox がためる。親が止まっていれば `abort_unstarted_child` が子を片付ける。ただし親が guardian のときは mailbox が無いので、その場で `point_child` を呼ぶ（同期）。

## 3. 失敗の原因と見え方

| 原因 | 原典の場所 | 原典の見え方 | 今の fraktor | 直したあと |
|---|---|---|---|---|
| 名前が不正・重複 | `makeChild`（`checkName`・`reserveChild`） | 呼び出し元へ投げる | `Err` | 変えない |
| 系や guardian が止まっている | `makeChild`（`isTerminating`） | 呼び出し元へ投げる | `Err` | 変えない |
| dispatcher が無い、mailbox の型が引けない・要件に合わない、ルーターの router と routee の設定（routee の deployment は当てない） | `LocalActorRefProvider.actorOf` | `ConfigurationException` を呼び出し元へ投げる | `verify_configuration` が `Err` | 変えない |
| アクター（Pool の head を含む）のキューの生成が投げる | `newCell` → `init` | ref が返り、子の初期化の失敗（`ActorInitializationException`「failure while creating ActorCell」、原因は投げた値） | `Err`（#722） | 段1で原典どおり |
| Pool の routee の path の deployment を当てた設定の拒否、routee のキューの失敗 | `cell.start()` → `RoutedActorCell.start` | ref が返り、guardian の `systemInvoke` の失敗（系が止まる） | `Err`（#1186） | 段2で原典どおり |
| guardian が `Supervise` を処理する前に止まった | `Supervise` が dead letters へ | 子は始まらない | （同期なので起きない） | 段1で `abort_unstarted_child` |

後始末：原典で `cell.start()` が投げると `replaceWith` に届かない。先に作られた routee は head の子のまま残り、guardian の停止で系ごと止まる。fraktor では `guardian_failed(user_guardian)` が guardian の子をすべて止める。段2では、途中まで作った routee と未開始の head が残らずに止まることを試験で見る。

## 4. 設計

### 4.1 入口を分ける

- `ActorSystem::actor_of`・`try_actor_of`・`actor_of_named` は新しい非同期の入口（`Executor::try_attach_user`）を呼ぶ。原典の `attachChild` に当たる。
- `spawn_named_child`（guardian 自身の文脈、終了フックなど）は原典では guardian の `context.actorOf`（`async = false`）なので、今の同期の `try_spawn_user` のまま残す。

### 4.2 ref を返し、guardian の番でセルを用意する

`try_attach_user` は、名前と状態と `verify_configuration` を今と同じく同期に検査する。そのあと mailbox を `with_deferred_start(true)` で作って `install_actor` で登録し（名前の予約）、`Create` を積まずに ref を返す。同時に、guardian の番の作業 `ManualTask::UserGuardianSupervise(child)` を作業の列に入れる。

順序：原典の `Supervise` は system message なので、guardian にたまっている通常のメッセージより先に処理される。`UserGuardianSupervise` は、guardian 宛ての最初の `Envelope` の前（無ければ末尾）に入れる。`UserGuardianFailure` との順は入れた順のまま。

guardian の番で `UserGuardianSupervise` を処理する：

- guardian が止まっている、系が終わっている → `abort_unstarted_child`。
- そうでなければ `point_child` → `Mailbox::point_and_enqueue_create`。段2では Pool の routee の用意もここで行う。

### 4.3 キューの失敗を子の初期化の失敗にする（段1）

原典はキューの生成を guardian の番に行う。fraktor の mailbox はキューを作るときに受け取り、あとで差し替える仕組みを持たない。キューの生成だけを guardian の番へ遅らせる案（ためる用のキューを置き、point で本物に差し替える）と、生成は呼び出し元で行い、失敗を初期化の失敗として guardian の番で表す案を比べた。

- 案 A（採る）：呼び出し元でキューを作る。`create_queue` が panic したら、その値を受け、Unbounded のキューで mailbox を作る（原典の `initWithFailure` が `UnboundedMailbox` を使うのと同じ）。セルに「作成の失敗」（投げた値）を持たせる。`Create` を処理するとき、それがあれば `ActorInitializationException`「failure while creating ActorCell」（原因は投げた値）の初期化の失敗として監督へ渡す。ref は返り、log は1回、ref は終わる。ためたメッセージは停止で dead letters へ行く。
- 案 B：`MessageQueue` を包む「未開始のキュー」を置き、point でキューを作って中身を移す。原典と同じく factory が guardian の番に走る。`MessageQueue` の全メソッド（`classify`・`wait_for_room`・`enqueue_first` など）を、ためる間と差し替えたあとの両方で正しく委ねる必要があり、境界付きのキューへ移すときのあふれの扱いも決める必要がある。

案 A と原典の違いは2つある。`create_queue` を呼ぶスレッドと時点（呼び出し元で、ref を返す前）と、初期化の失敗の包みの文面（原典の「failure while creating ActorCell」でなく、構築子の失敗と同じ「exception during creation, root cause message: [...]」。`Failure` と `RestartCause` が包みの文面を持たないため）。SupervisorSpec のケース 19・21 の観測（ref が返る、`ActorInitializationException` の log が1回、ref が終わる）は同じになる。2つの違いは差異表に「一時的」の行として残し、#1292 で案 B に戻す（運用判断）。

`create_queue` の投げた値は、セルに持たせ（`ActorCell::fail_creation`）、`Create` のときに catcher の中で投げ直す。構築子が投げたときと同じ初期化の失敗として監督へ届く。

### 4.3.1 router の head の開始

top-level の router は、`/user` が開始するまで、届いた通常のメッセージをすべて `RoutedEndpoint::starting` に保留し、head の mailbox には入れない。原典の `UnstartedCell` と同じである（`RepointableActorRef.scala:267-290`）。`point_child` はまず head を開始し、続けて `/user` のスレッドで `RoutedEndpoint::finish_start` を呼ぶ。ここで直接のルーティングに切り替え、保留したメッセージを1件ずつ順にルーティングする（`RepointableActorRef.scala:129-131`、`:242-246`、`RoutedActorCell.scala:145-150`、#4034）。`/user` が router を開始する前に止まると、保留したメッセージは dead letters へ行く。executor が開始を拒否したときは、始まっていない head に残る（4.4）。

### 4.4 Pool の routee の拒否を guardian の失敗にする（段2）

top-level の Pool では、`prepare_pool_routees`（routee の path の deployment を当てた検査とキューの用意）を `UserGuardianSupervise` の処理まで遅らせる。拒否は `guardian_failed(user_guardian, ...)` で guardian の失敗にする（原典の `systemInvoke` の失敗。root が Stop して系が止まる）。`prepare_pool_routees` は routee を登録する前に失敗するので、作りかけの routee は残らない。head は原典の `UnstartedCell` と同じく始まらないまま残る（`RepointableActorRef.scala:112-135`）。guardian は止まるとき、始まっていない子を待たない（`dungeon/Children.scala:132-146`）。head にためたメッセージは head に残り、dead letters には行かない（#3039）。子の入口（`ActorContext::actor_of`、`async = false`）は #1186 のとおり生成の拒否のまま。

### 4.5 範囲の外

`WeakActorSystem::try_spawn_child` で guardian を親にした生成と、`system_actor_of`（原典の `systemActorOf` も `attachChild` で `async = true`）は、guardian に mailbox が無いのでその場で point し、キューの失敗を `Err` で返す。同じずれなので #1291 に切り出した。

## 5. 段と検証

- 段1：§4.1〜4.3。Pool の routee は今の同期の拒否のまま。
  - 回帰：SupervisorSpec のケース 19・21 に当たる試験（top-level のアクターと top-level の Pool の head のキューが投げると、ref が返り、`ActorInitializationException` が1回 log され、ref が終わる）。`actor_creation_configuration_test.rs` の top-level のキューの試験は期待を逆にする。ref を返してから guardian の番までに送ったメッセージが `Create` のあとに届くこと、guardian が先に止まったら子が始まらないことも見る。
  - MBT：新しい `top_level_attach.qnt`。状態は子の段（予約済み・開始待ち・開始・初期化の失敗・片付け）と guardian の段と作業の列。不変条件は「`Create` の前に通常のメッセージを処理しない」「guardian の番より前に開始しない」「止まった guardian の下で開始しない」「キューの失敗は初期化の失敗にだけなる」。Rust の再生と、修正前の振る舞い（同期に開始する）を表す壊した版を退ける負の対照を入れる。`ledger/mbt-targets.json` と `mbt-replays.json` に登録する。
- 段2：§4.4。
  - トップレベルのプールでルーティーのデプロイが拒否された時点で、呼び出し元はすでにアクター参照を受け取っている。ガーディアンの失敗でシステムが終了し、ヘッドも作成途中のルーティーも残らない。[`a_top_level_pool_whose_routee_is_refused_fails_the_user_guardian`](../../crates/actor/bundle/tests/deployment_wiring_test.rs) を参照。
  - MBT：段1の `.qnt` に routee の用意と guardian の失敗を足す。
- `Closes #1205` と差異表の行の更新は段2の PR に付け、段1は `Refs #1205` にする。

## 6. #1186 と #722 との関係

- #1186（PR #1245）は Pool の routee の拒否を、top-level でも生成の拒否として返した。top-level を同期に作る今の形に合わせた判断で、段2で原典の見え方（guardian の失敗）に戻す。子の入口の見え方は原典どおりなので変えない。
- #722 の PR-A（PR #1244）は子の入口のキューの失敗を原因つきの `ConfigurationException` にした。PR-B（トップレベルのキューの失敗を初期化の失敗にする）は、非同期の生成が前提で、段1そのものになる。段1の PR は #722 の top-level の完了の条件を満たす。
- 案 A を採るので、差異表には「`create_queue` を呼び出し元で ref を返す前に呼ぶ」違いが残る。区分は「一時的」で、戻す issue は #1292（運用判断）。
- `try_attach_user` は、guardian が止まり始めたあと（`user_guardian_stopping`）の生成を拒む。原典の guardian は `Terminate` を処理すると `isTerminating` になり、`makeChild` が投げる。fraktor の `stop_user_guardian` はその場で止める処理なので、その時点で拒む。止まり始める前に付けた子は、止める指示（`Terminate`）をためたまま guardian の番で開始し、そのまま止まる（原典の system message の順と同じ）。
