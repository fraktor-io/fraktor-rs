# 設計：#201 ActorSystemSpec（対応表と移せるまとまり）

状態：第1段（読み取りと文書、未コンパイルの RED 試験）。容量対応で Rust のビルドを止めている間に書いた。cargo は動かしていない。§9 の論点は Home が判断した（2026-12-04）。結果と、起票した子 issue（#729〜#735）は §12 にまとめた。子 B（#730）の実装は §12 の末尾に書いた。§3〜§5 の「案」「提案」は、§12 の判断で読み替える。

[Issue #201](https://github.com/fraktor-io/fraktor-rs/issues/201) の設計の記録である。Pekko v2.0.0 の actor-tests にある `ActorSystemSpec` を Rust へ移すため、ケースごとの対応表と、移せるまとまり（子 issue の案）を書く。

固定した版：

- fraktor-rs：`main` の `37a7d86d03d5ee39628cdc282977521a7ff100e2`（#702 のマージ。#688 の受信中の同じスレッドからの再入を含む）
- Pekko：`v2.0.0` の `9fbd2283b1cf701c90a1223bf621942c191db61f`

原典（読み方は `git -C ~/Sources/github.com/j5ik2o/pekko show v2.0.0:<path>`）：

- `actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala`（431 行）
- 系の名前の検査は `actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:837-840`
- 外からのトップレベル生成の拒否は `ActorSystem.scala:945-967`
- 設定の文字列化は `ActorSystem.scala:491` と `actor/src/main/scala/org/apache/pekko/util/Helpers.scala:190-194`
- dead letter の警告は `testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:572-580`

ファイル名を付けずに `:138` のように書いた行番号は、`ActorSystemSpec.scala` の行である。

## 結論

- 原典は 20 件である。台帳の `cases.total: 20` と一致する（`test_cases_approx: 18` は変換時の概数）。
- **すでに 8 件が移されている。** 7 件は `crates/fraktor-actor/tests/actor_system_spec.rs`、1 件は `actor_system_scala213_plus_spec.rs` にある。台帳は部分引き継ぎの規則で、Using の 1 件だけを数えている（`ledger/nodes.yaml:1144-1198`）。移した 8 件のうち 4 件は、今の main で見直すと原典との差が残る（§3-2）。
- 残る 12 件の内訳は次のとおり。
  - 今の公開面で移せるもの：2 件（8、11）。ケース 11 は #688 の再入が入って書けるようになった。
  - 公開面を足せば移せるもの：6 件（1、2、3、4、5、15）。
  - Home の裁定が要るもの：1 件（13）。並行を同じスレッドで写すと弱めることになる。
  - 前提が足りず、除外の提案になりうるもの：3 件（12、19、20）。除外は人間だけが決める。
- このため、この issue だけではノードを green にできない。#200 の前例（後続の issue に分けて、ノードは red のまま完了にする）に倣う案を §4 に書く。
- #211 の指摘 2 点への答えは §6 に書いた。ActorSystemSpec には、ラッチの時間切れを確かめるケースは無い。アクターの中でラッチを待つ使い方は、ケース 12（dispatcher の中）にしか無い。

## 1. 件数の数え直し

原典の `" in {"` を数えた。20 件で、`ignore` と `pending` は無い。ケース 2 は ScalaCheck の `forAll` による性質試験で、件数は 1 と数える。ケース 1 は `Table` の 9 行を 1 件として数える。

## 2. 公開面の現状（`37a7d86d0` の時点）

| 対象 | 現状 |
|:---|:---|
| 系の名前の検査 | 無い。`ActorSystem::new` ほか生成の口はどれも `Self` を返し、名前を検査しない。`crates/` の試験に書かれた系の名前の文字列は、どれも原典の正規表現 `^[a-zA-Z0-9][a-zA-Z0-9-_]*$` を満たしている（`format!` で作る名前は確かめていない） |
| 系の起動時の dead letter のリスナー | ある。`ActorSystem::with_setup` が起動時に始める（#431、#472）。文言は `Message [<型名>] from <送り手> to <宛先> was not delivered. ...`（`kernel/event/dead_letter_listener.rs:180`） |
| testkit の dead letter の警告（`TestEventListener` の `received dead letter ...`） | 無い。`crates/` に `received dead letter` は 0 件（#731 で足した。§13） |
| `EventFilter` の正規表現 `pattern` | 無い。代わりに `with_message`（全文）、`start`（前方一致）、`contains`（部分一致）がある（`fraktor-testkit/src/event_filter/event_filter_value.rs:25-45`、`:236-245`） |
| `&str` のメッセージの文字列化 | `Message` の `Debug` は `&str` を引用符つき（`"boom"`）で書く（`kernel/message/message_value.rs:237-245`）。原典の `boom` とは違う |
| `ActorRef` の表示 | `Actor[<path>#<uid>]`（`kernel/actor_ref/actor_ref_value.rs:598-606`）。TestProbe の ref は `function_ref` で、パスは `<root>/system/testProbe...` |
| 終了の future | ある。`when_terminated()`、`terminate() -> TerminationFuture`、`TerminationFuture::result()`、std の `await_result`（`adaptor/termination_wait_error.rs:110`） |
| `close()`（`AutoCloseable`） | 無い。`Drop` は `terminate()` を呼ぶ（Using の 1 件はこれで移されている） |
| 終了 callback | ある。`register_on_termination`、`RejectedExecutionException`（文言 `ActorSystem already terminated.`） |
| 受信の中からの系の呼び出し | #688（#702）で std の同じスレッドからは許された。`context.system()` の `WeakActorSystem` から `run_one`、`stop`、`watch`、`try_spawn_child`、`resolve_actor_ref`、`register_on_termination` を呼べる。別のスレッドからの同時の駆動は、段 5（#256）まで `already borrowed` の panic で拒まれる。no_std の再入は #689 |
| 受信の中からのトップレベルの生成（`context.system.actorOf`） | 専用の口は無い。`WeakActorSystem::try_spawn_child` の親に `/user` の guardian を渡すと、トップレベルの生成になる（`weak_actor_system.rs` の `spawn_child` の文書「When `parent` is the user guardian, the top-level parent's order applies」） |
| 受信の中からの `actorSelection` | 無い。`ActorSelection` を作る口は `ActorSystem::actor_selection` だけで、`ActorContext` と `WeakActorSystem` には無い |
| `WeakActorSystem::terminate` | 無い。スケジューラのタスクや受信の中から系を止める口が無い（`/user` の guardian を `stop` する経路はある） |
| 終了後の生成 | `try_actor_of` は `Err(ActorCreationError)` を返し、`actor_of` は panic する（原典の `IllegalStateException` に当たる。`actor_system_value.rs:336-347`） |
| dispatcher の差し替え（`MessageDispatcherConfigurator`、`registerForExecution` の上書き） | 無い。dispatcher は型付きの `DispatchSettings` で選ぶだけで、実行の登録に手を入れる口は無い |
| 利用者の guardian を差し替えた系（`ActorSystemImpl` の `guardianProps`） | 無い |
| 設定の文字列化（`settings.toString`） | 無い。HOCON の設定体系そのものを作らない決まりである（`docs/decisions/scala-java-to-rust-correspondence.md:18-22`） |
| `TestLatch` | ある（#180）。`ready(&ActorSystem, Duration)` は時間切れで panic する。`try_ready` は無い |
| 性質試験の道具 | proptest は依存に無い。既存の性質試験は `tests/support/split_mix64.rs` の `SplitMix64` で入力を作る（`tests/actor_ref_property_test.rs:17-34`） |

## 3. 対応表

移す先はすべて `crates/fraktor-actor/tests/actor_system_spec.rs` とする（ノード 1 件＝ファイル 1 件）。ケース 16 だけは、台帳の `carried` で `actor_system_scala213_plus_spec.rs` に置くと決まっている。まとまりは §4 の A〜E である。

### 3-1. 一覧

| # | 原典のケース（行） | Rust のテスト名 | 使う口・足す口 | まとまり | 区分 |
|:-:|:---|:---|:---|:-:|:---|
| 1 | reject common invalid names（`:138`） | `rejects_common_invalid_names` | 足す：`ActorSystem::try_new`、`InvalidActorSystemNameException` | B | #730 で移した（未コンパイル） |
| 2 | reject all invalid names（`:155`） | `rejects_all_invalid_names` | 同上と `SplitMix64` | B | 同上（注 1） |
| 3 | allow valid names（`:163`） | `allows_valid_names` | 同上 | B | 同上 |
| 4 | log dead letters（`:167`） | `logs_dead_letters` | 既存の `FraktorSpec::intercept`、`EventFilter`。testkit に dead letter の警告を足す | C | 公開面を足せば移せる（RED を書いた。注 2） |
| 5 | log dead letters sent without sender reference（`:191`） | `logs_dead_letters_sent_without_sender_reference` | 同上 | C | 同上（RED を書いた。注 2） |
| 6 | run termination callbacks in order（`:215`） | `runs_termination_callbacks_in_order` | 既存 | 移植済み | 移植済み。差は小さい（§3-2） |
| 7 | awaitTermination after termination callbacks（`:237`） | `completes_termination_after_termination_callbacks` | 既存 | 移植済み → A | 移植済み。見直しを勧める（§3-2） |
| 8 | return isTerminated status correctly（`:253`） | `returns_is_terminated_status_correctly` | 既存の `when_terminated`、`terminate`、`TerminationFuture::result` | A | 今の公開面で移せる（試験を書いた。注 3） |
| 9 | throw RejectedExecutionException when shutdown（`:266`） | `rejects_termination_callback_when_already_terminated` | 既存と `close()` | 移植済み → B | 移植済み。#730 で原典どおり `close()` の後の登録に替えた（§3-2） |
| 10 | throw RejectedExecutionException or run termination callback when shutting down（`:275`） | `runs_or_rejects_termination_callback_when_shutting_down` | 既存 | 移植済み → A | 移植済み。場面が原典と違う（§3-2） |
| 11 | reliably create waves of actors（`:291`） | `reliably_creates_waves_of_actors` | 既存の `try_spawn_child`（親は `/user`）、`ActorRef::ask_with_timeout`、`AskFuture::try_await_result` | A | 今の公開面で移せる（試験を書いた。注 4） |
| 12 | find actors that just have been created（`:298`） | （名前を付けない） | 足りない：dispatcher の差し替え、受信の中の `actorSelection` | E | 前提不足。除外の提案になりうる（§5-1） |
| 13 | reliable deny creation of actors while shutting down（`:303`） | `reliably_denies_creation_of_actors_while_shutting_down` | 既存の `try_actor_of` と、写し方しだいで `WeakActorSystem::terminate` を足す | D | Home の裁定が要る（§5-2） |
| 14 | shut down when /user fails（`:331`） | `shuts_down_when_user_fails` | 既存 | 移植済み → A | 移植済み。`is_terminated` で読んでいる（§3-2） |
| 15 | close method terminates ActorSystem（`:339`） | `close_method_terminates_actor_system` | 足す：`close()`（§9 Q3） | B | #730 で移した（未コンパイル） |
| 16 | Scala's Using automatically terminates ActorSystem（`:345`） | `leaving_scope_terminates_the_actor_system`（別ファイル） | 既存の `Drop` | 移植済み | 移植済み（`carried`） |
| 17 | allow configuration of guardian supervisor strategy（`:353`） | `allows_configuration_of_the_guardian_supervisor_strategy` | 既存 | 移植済み | 移植済み。差は無い |
| 18 | shut down when /user escalates（`:376`） | `shuts_down_when_user_escalates` | 既存 | 移植済み → A | 移植済み。`is_terminated` で読んでいる（§3-2） |
| 19 | not allow top-level actor creation with custom guardian（`:394`） | （名前を付けない） | 足りない：利用者の guardian を差し替えた系 | E | 前提不足。除外の提案になりうる（§5-3） |
| 20 | not include username in toString（`:412`） | （名前を付けない） | 足りない：設定の文字列化 | E | 作らない区分の提案（§5-4） |

注 1：原典は ScalaCheck の任意の文字列で、正規表現に合わない名前がどれも拒まれることを確かめる。proptest は依存に無いので、既存の性質試験と同じく `SplitMix64` で文字列を作る。ScalaCheck の文字列は Unicode の文字を含むので、生成する文字は ASCII に限らず、制御文字・空白・多バイトの文字を混ぜる。試行の数は ScalaCheck の既定の 100 件より少なくしない。合う名前は検査の対象外（`whenever`）なので、作った名前が正規表現に合うときは数えずに捨てる。

注 2：原典は `pekko.loglevel=INFO` で、2 つのログを確かめる。1 つは系の dead letter のリスナーが出す INFO（`from Actor[pekko://LogDeadLetters/system/testProbe.*not delivered`）。もう 1 つは testkit の `TestEventListener` が dead letter を見て出す WARNING（`received dead letter from Actor[...]` と `received dead letter: boom`）である。fraktor には後者が無い。INFO の正規表現は、`ActorRef` の表示が分かっているので、`start` で全文の前半（`Message [&str] from <probe> to <a> was not delivered.`）を確かめる形にした。原典より強い（弱めてはいない）。WARNING の `boom` は、原典では `String.toString` で引用符が付かない。fraktor の `Message` の `Debug` は引用符を付ける。警告の文言は原典どおり `received dead letter: boom` を期待値にし、写し方（`&str` を引用符なしで書く）は testkit を足す段で決める（§9 Q4）。

注 3：ケース 8 と同じ観察は `tests/when_terminated_test.rs:117-135` がすでに確かめている。ノード 1 件＝ファイル 1 件なので、`actor_system_spec.rs` に置く。`when_terminated_test.rs` の試験を移すか、両方に残すかは Home が決める（§9 Q6）。原典の「`f` の結果と同じインスタンス」（`theSameInstanceAs`）は、`Terminated` の等しさで写す。

注 4：原典は `Waves` を 3 つ作り、それぞれが受信の中で `context.system.actorOf` を 50000 回呼んでトップレベルのアクターを作る。#688 より前は受信の中から系を呼ぶと panic したので書けなかった。今は `context.system().try_spawn_child(&user_guardian, ..)` で書ける。`/user` の guardian は `context.system().resolve_actor_ref(&context.self_ref().path().parent())` で引く（`tests/system_reentry_test.rs:240-241` と同じ形）。数（3 × 50000）は原典のまま使う。単一のスレッドで 15 万のアクターを作るので、実行の時間はビルドの再開後に測る。時間が長すぎても数は減らさず、Home に上げる。原典の `ask`（`?`）は `ActorRef::ask_with_timeout`、`Future.sequence` は 3 つの `AskFuture` を順に待つ形にした。待ちの上限は原典どおり 25 秒（`timeout.duration + 5.seconds`）。

### 既存の試験との対応（未移植の 12 件）

| # | 近い既存の試験 | 関係 |
|:-:|:---|:---|
| 1〜3 | 無い | 系の名前の検査そのものが無い |
| 4、5 | `tests/system_start.rs`（起動時のリスナーの INFO の全文）、`tests/dead_letter_suspension_spec.rs:100-160`（`EventFilter::info().start(..)` で dead letter の INFO を確かめる形） | INFO の側は同じ観察を別の場面でしている。WARNING の側は無い |
| 8 | `tests/when_terminated_test.rs:117-135` | 同じ観察（注 3） |
| 11 | `tests/system_reentry_test.rs:126-151`（受信の中から `try_spawn_child` と `watch` と `stop`） | 受信の中の生成の前例。ただし親は自分で、名前つき。親を `/user`、名前を `None` にすると自動の名前のトップレベルのアクターになることは、`Executor::try_spawn_child_from_weak`（`kernel/executor/executor_value.rs:4177-4241`）を読んで確かめた |
| 12 | 無い | |
| 13 | `tests/actor_creation_configuration_test.rs:620-645`（終了後の `try_actor_of` が `cannot create children while terminating or terminated` で拒まれる） | 終了の後の拒否は確かめてある。終了の途中に作り続ける場面は無い |
| 15 | 無い | `close()` が無い |
| 19 | 無い | |
| 20 | 無い | |

### 3-2. 移植済みの 8 件の見直し（今の main で）

| # | 今の写し | 原典との差 | 勧め |
|:-:|:---|:---|:---|
| 6 | 10 個の callback を登録し、`terminate` の後に順を見る | 原典は callback の中で `Thread.sleep(i % 3)` し、ラッチで待つ。fraktor では callback が `terminate` の中で同じスレッドで走るので、眠りもラッチも要らない | このままでよい |
| 7 | callback の中で 20ms 眠り、`terminate` が戻った後に旗を見る | 原典は、スケジューラが 200ms 後に別のスレッドで `terminate` を呼び、`whenTerminated` の完了を待つ。今の写しは future を見ない。ファイルの冒頭の注釈「the port has no such value」は、`when_terminated` が入った今は誤りである | callback の中で `when_terminated().is_completed()` が偽であることを確かめ、`terminate` の後に future が完了していることを確かめる（`tests/system_reentry_test.rs:221-260` の形）。スケジューラから止める部分は `WeakActorSystem::terminate` が無いので写せない。写さないことを差として書く。20ms の眠りは観察に効かないので外す |
| 9 | `terminate` の後に登録して拒まれる | 原典は `close()` の後に登録する | B で `close()` が入ったら `close()` に替える（#730 で替えた） |
| 10 | `/user` を `PoisonPill` で止め、1 歩だけ回してから登録し、その後 `terminate` する | 原典は `terminate()` の直後に登録する（終了の途中と競う）。テストのスレッドから呼んだ `terminate` は、既存の試験（`tests/when_terminated_test.rs:117-135`、本ファイルの `completes_termination_after_termination_callbacks`）では戻った時点で終了が完了している。その場合、原典の並びをそのまま書くと登録は必ず拒まれる。ただし #702 では、キューに仕事が残っているときと受信の中から呼んだときは、終了の確定が次の run の終わりまで待つ。作っただけで一度も回していないアクターがあるときにどちらになるかは、読み取りでは確かめきれなかった（ビルドの再開後に確かめる）。「終了の途中」に登録する場面は、#702 で `post_stop` から登録できるようになった（`tests/system_reentry_test.rs:383-408`） | 原典の並び（`terminate` の直後に登録）を主にし、終了の途中の場面として `post_stop` からの登録を足す。今の `PoisonPill` の場面は原典に無いので外す。どれにするかは Home が決める（§9 Q6） |
| 14 | `Kill` を `/user` へ送り、`is_terminated()` を見る | 原典は `whenTerminated` を待つ。冒頭の注釈は `when_terminated` が無かった頃のもの | `when_terminated().result()` で、正常な終了で完了したことを確かめる |
| 16 | 別ファイル（`carried`） | 無い | このまま |
| 17 | `GuardianSupervisorStrategy` の型付きの設定 | 無い（`docs/pekko-differences.md:42` の #630 の残りは送り手の互換） | このまま |
| 18 | `is_terminated()` を見る | 14 と同じ | 14 と同じ |

## 4. 移せるまとまり（子 issue の案）

起票は Home が判断する。

### A：今の公開面で移せるものと、移植済みの直し（ケース 8、11 と、7・10・14・18 の見直し）

- 足す公開面：無い
- 試験：8 と 11 を書いた（未コンパイル。通る見込み）。7・10・14・18 の直しは Home の裁定（Q6）の後に行う
- 依存：無い。#702 の後ならすぐ着手できる
- 台帳：`tests_not_counted` の 7 件の扱いは、ノードが揃うまで今の部分引き継ぎの規則のまま

### B：系の名前の検査と `close()`（ケース 1、2、3、15）

- 足す公開面：`ActorSystem::try_new`（推奨。`actor_of` と `try_actor_of` の組と同じ形）、`InvalidActorSystemNameException`（文言は原典の `invalid ActorSystem name [<name>], must contain only word characters (i.e. [a-zA-Z0-9] plus non-leading '-' or '_')`）、`close()`
- 既存の生成の口（`new`、`with_setup` ほか）にも検査を入れて、原典どおり不正な名前で panic させるかどうかは §9 Q1 で上げる。入れると既存の試験への影響がある（`format!` で作る系の名前が規則に合うかは未確認）
- 試験：1〜3 を書いた（未コンパイル。`try_new` が無いのでコンパイルで落ちる）
- 依存：無い

### C：dead letter の警告（ケース 4、5）

- 足すもの（testkit）：`TestEventListener` の dead letter の警告に当たるもの。`EventSinkRegistry`（または FraktorSpec）が、dead letter の出来事を見たときに、警告 `received dead letter from <送り手>: <メッセージ>`、送り手が dead letters なら `received dead letter: <メッセージ>`、システムメッセージなら `received dead system message: <メッセージ>` を出す
- 試験：4 と 5 を書いた（未コンパイル。今の公開面でコンパイルは通り、警告が出ないので実行で落ちる見込み）
- 依存：無い。ほかの群でも、dead letter を出す試験でこの警告が増える。既存の試験で `EventFilter::warning()` の数が変わるものが無いかを、足す段で確かめる

### D：終了中の生成の拒否（ケース 13）

- 写し方の裁定（§5-2、§9 Q5）の後に分ける

### E：前提不足と除外の提案（ケース 12、19、20）

- §5-1〜§5-4。除外にするか、前提を作る issue を起こすかは人間が決める

### ノードの完了の形

A〜D が入っても、E の 3 件が残る限りノードは green にならない。#200 の前例（ReceiveTimeoutSpec。ケース 9 を後の issue に分け、ノードは red のまま完了にした）に倣い、E を除外の承認か後続の issue に分けたうえで、#201 は red のまま閉じる案を勧める（§9 Q7）。

## 5. 前提が足りないケースと、裁定が要るケース

### 5-1. ケース 12：作った直後のアクターを見つける

原典は `slow` という dispatcher の型を設定で差し替え、その dispatcher の `registerForExecution` の最初の呼び出しで、アクターのコンストラクタが終わるまでラッチで待たせる（`:91-122`）。`FastActor` はコンストラクタの中で子を作り、その子のパスへ `actorSelection` で `Identify` を送る。確かめるのは、複数のスレッドの dispatcher で、作った直後の子が `actorSelection` から見えることである。

足りないもの：

- dispatcher の実行の登録に手を入れる口（`MessageDispatcherConfigurator` と `registerForExecution` の上書き）。関係：#258（段 7a、Balancing の dispatcher）、#259（段 7b、CallingThreadDispatcher）
- 受信の中（コンストラクタに当たる `pre_start`）からの `actorSelection`
- 原典が確かめる競合は、別のスレッドの dispatcher でしか起きない。fraktor は段 5（#256）まで系を 1 つのスレッドで回す
- ラッチを dispatcher の中で待つこと（#211 の指摘 1。§6）

案：(a) #256 と dispatcher の差し替えが入るまで後に回す。(b) 競合が起こりえない今の実行器では観察の意味が無いので、除外を提案する。どちらも人間の判断である。

### 5-2. ケース 13：終了の途中の生成の拒否（裁定が要る）

原典は、スケジューラが 100ms 後に別のスレッドで `terminate()` を呼ぶ間、テストのスレッドがトップレベルのアクターを作り続ける。確かめるのは、(1) 一度拒まれたらその後はずっと拒まれること、(2) 作れたアクターは、まだ始まっていない（`UnstartedCell`）ものを除いて、どれも最後には止まっていることである。

- 写し方 (i)：原典どおり別のスレッドから止める。今は段 5（#256）の早期拒否で、別のスレッドからの `terminate` が `already borrowed` で panic する。#256 の後に回す
- 写し方 (ii)：同じスレッドで決定的に写す。作る繰り返しの途中で `terminate()` を呼び（またはスケジューラのタスクから止める。その場合は `WeakActorSystem::terminate` を足す）、(1) と (2) を確かめる。並行の競合を確かめないので、原典より弱い。決まり（数から外す・弱めるときだけ伺う）により、Home の裁定が要る

推奨は (i)（#256 の後）である。(ii) は弱めになる。そのうえ、テストのスレッドから呼んだ `terminate` が戻った時点で終了が完了しているなら（§3-2 のケース 10 の行。作っただけのアクターがあるときは未確認）、(1) と (2) は実装を見れば明らかで、捕まえる誤りが少ない。

### 5-3. ケース 19：利用者の guardian を差し替えた系

原典は `ActorSystemImpl` を `guardianProps = Some(Props.empty)` で直接作る（`:395-401`）。これは typed の `ActorSystem` が使う経路で、外からのトップレベルの生成は `UnsupportedOperationException` で拒まれる。fraktor には guardian を差し替えた系も typed の系も無い。案：(a) typed の系の土台を作る issue の後に回す。(b) 作らない区分として除外を提案する。人間の判断である。関係する既存の issue は見つからなかった。

### 5-4. ケース 20：設定の文字列に利用者の名前を出さない

原典は HOCON の設定に `${user.home}` を書き、`settings.toString`（`config.renderWithRedactions()`）が、環境変数の値を出さず、利用者の名前を `<username>` に置き換えることを確かめる。fraktor は HOCON の設定体系を作らない決まりで（`scala-java-to-rust-correspondence.md:18-22`）、設定の文字列化も、環境変数の置き換えも無い。型付きの設定の `Debug` は利用者の名前を含みえない。ExtensionSpec のケース 4・8 と同じく、作らない区分（`cases.not_built`）として人間に提案する案である（`scala-java-to-rust-correspondence.md:17` の前例）。

## 6. #211 の指摘 2 点への答え

issue の本文は、#211 の独立レビューの指摘 1・2 をこの issue でどう扱うかを決めるよう求めている。

- 指摘 2（ラッチの時間切れが panic でしか表せない）：ActorSystemSpec でラッチを待つのは `:110`（`Await.ready(latch, 1.second)`）と `:230`（`Await.ready(latch, 5.seconds)`）の 2 か所だけで、どちらも時間切れはテストの失敗である。時間切れを確かめて続けるケースは無い。したがって #201 には `try_ready` は要らない。`try_ready` を足すかどうかは、時間切れを確かめるケースを持つ issue（#200 の ReceiveTimeoutSpec ほか）で決める
- 指摘 1（アクターや監督の判断の中で `ready` を呼べない）：ActorSystemSpec で、テストのスレッドの外でラッチを待つのは `:110` だけで、場所はアクターではなく dispatcher の `registerForExecution` の中である。fraktor にはその場所が無い（§5-1）。#702 で受信の中から `WeakActorSystem::run_one` を呼べるようになったので、`TestLatch::ready` が `WeakActorSystem` も受け取れるようにすれば、アクターの中で待つことは std では書けるようになる。ただし今の `ready` は `&ActorSystem`（強い参照）を取るので、アクターの中では呼べないままである。#201 ではこの変更は要らない。ケース 12 を移す issue か、監督の判断の中で待つ #197（SupervisorHierarchySpec）で扱う案である
- ケース 6 の `:230` は、fraktor では callback が `terminate` の中で走るので、ラッチを使わずに写してある（§3-2）

## 7. #688（#702）の影響

- 書けるようになったもの：ケース 11（受信の中からのトップレベルの生成と `watch`）。ケース 10 の「終了の途中の登録」を `post_stop` から行う場面（`tests/system_reentry_test.rs:383-408`）
- 変わったもの：`terminate` を受信の中から呼ぶと、終了は外側の run の終わりで確定し、future は callback の後に一度だけ完了する。ケース 7 の見直し（§3-2）はこの順序を確かめる形にする
- 変わらないもの：別のスレッドからの同時の駆動は、段 5（#256）まで `already borrowed` で拒まれる。ケース 13 の原典どおりの写し方と、ケース 12 の競合はこれに当たる。no_std の再入（#689）はこの試験の範囲の外である
- 残る口の不足：`WeakActorSystem` に `terminate`、トップレベルの `actor_of`、`actor_selection` が無い。ケース 11 は `try_spawn_child` で代わりができる。ケース 7 と 13 のスケジューラから止める部分には `terminate` が要る

## 8. Quint で確かめたい不変条件

既存の仕様は `crates/fraktor-actor/specs/` の `system_termination.qnt`（終了の順序）と `execution_permit.qnt`（実行の許可）である。この issue で新しい仕様が要りそうなのは、ケース 13 を (i) で移す場合だけである。

- 生成の拒否の単調性：系が生成を一度拒んだら、その後の生成もすべて拒む
- 取り残しが無いこと：系の終了が完了したとき、作れたアクターはどれも止まっている（始まっていないものを除く）
- 終了の future（ケース 7・8）：callback がすべて走ってから一度だけ完了する。これは `system_termination.qnt` と `tests/system_reentry_test.rs` の範囲で、#702 で確かめてある

系の名前の検査（B）と dead letter の警告（C）は状態遷移を持たないので、Quint は要らない。

## 9. 判断を仰ぐ点（Home へ）

- Q1：系の名前の検査を入れる口。推奨は `ActorSystem::try_new(name, boundary) -> Result<ActorSystem, InvalidActorSystemNameException>` を足し、既存の `new` ほかは原典どおり不正な名前で panic させる形である。既存の生成の口を変えると、既存の試験の系の名前が規則に合うかの確認が要る
- Q2：`InvalidActorSystemNameException` の置き場所（`kernel::actor_system`）と、`Display` の文言を原典どおりにすること
- Q3：`close()` を足すか。足すなら、`terminate()` の後に終了を待つ形にする。std の待ちを使うなら adaptor に置く。足さないなら、ケース 15 を `Drop` と同じ観察とみなす扱いは、ケース 16 と重なるので勧めない
- Q4：testkit の dead letter の警告で、`&str` のメッセージを引用符なしで書くか（原典の `boom`）。`Message` の `Debug` を変えると影響が広いので、警告の文言を作るところだけで `&str` を引用符なしにする案を勧める
- Q5：ケース 13 の写し方（§5-2 の (i) か (ii)）
- Q6：移植済みの見直し。ケース 7・14・18 を future で読む形に直すこと、ケース 10 の場面を原典の並びに替えること、ケース 8 の試験を `when_terminated_test.rs` から移すか両方に残すか
- Q7：ケース 12・19・20 の扱い（除外の提案か、前提を作る issue に回すか）と、ノードを red のまま #201 を閉じる形（#200 の前例）
- Q8：主ファイルに足した RED の 7 件を、台帳の `tests_not_counted` に `deferred` で足してよいか（§11。足さないと軽量ゲートが落ちる）

## 10. RED の試験とブランチ

どれも未コンパイルである（rustfmt だけかけた）。ブランチは子 issue ごとに分け、A のブランチだけでコンパイルできる形にした（Home の指示、2026-12-04）。

| ブランチ | 基点 | 中身 | コンパイル |
|:---|:---|:---|:---|
| `j5ik2o/auk-201` | main `37a7d86d0` | 本書、子 A（#729）のケース 8・11、移植済みのケース 7・10・14・18 の原典どおりの直し、台帳の `deferred` 2 件 | 今の公開面だけを使う |
| `j5ik2o/auk-201-c` | `j5ik2o/auk-201` | 子 C（#731）のケース 4・5、台帳の `deferred` 2 件 | 今の公開面でコンパイルは通り、警告が無いので実行で落ちる見込み |
| `j5ik2o/auk-201-b` | `j5ik2o/auk-201` | 子 B（#730）のケース 1・2・3、台帳の `deferred` 3 件 | まだ無い `ActorSystem::try_new` と `InvalidActorSystemNameException` を使うので、ファイル全体がコンパイルできない（`expected_compile_error`） |

`j5ik2o/auk-201-draft` は、組み直す前のブランチの控えである（ケース 1〜5・8・11 を 1 本に積んでいた）。

書いていないもの：ケース 12・13・19・20（それぞれ #733、#732、#734、#735 で移す）、ケース 15（B で `close()` と一緒に書く）。

## 11. 本書でしなかったこと

- cargo、syn checker、aislop は動かしていない（ビルド停止中。aislop は `node_modules` が無い）。動かしたのは rustfmt だけである。試験はどれも未コンパイルで、名前の衝突や借用の誤りが残っているかもしれない
- push はしていない

## 12. 判断の結果と起票（Home、2026-12-04）

原典の意味論を優先する決まりに沿って、Home が §9 の論点を次のように決めた。

| 論点 | 判断 | 反映 |
|:---|:---|:---|
| Q1〜Q3 | `ActorSystem::try_new`、`InvalidActorSystemNameException`、`close()` は原典と一対一の公開面なので、伺わずに足す。既存の生成の口にも、原典どおり名前の検査を入れる。既存の呼び出しが壊れる場合は範囲を報告する | 子 B（#730）。既存の呼び出しへの影響は下に書いた |
| Q4 | 警告の文言は原典の文字列どおりにする（引用符の有無も原典に合わせる） | 子 C（#731）。`received dead letter: boom` は引用符なし |
| Q5 | ケース 13 は弱めずに、原典どおり別スレッドで写す。#256 を待って red のまま残す。同じスレッドで写す案は弱めにあたり、オーナーの裁定が要るので採らない | 子 D（#732） |
| Q6 | 移植済みのうち原典とずれているケース 7・10・14・18 を原典どおりに直す。`when_terminated` で読む形にし、ケース 10 は場面を原典に合わせる | 子 A（#729）。`j5ik2o/auk-201` で直した（未コンパイル） |
| Q7 | ケース 12・19・20 は除外にしない。12 は #256 待ち。19 と 20 は移すための issue を立てて red のまま残す。ノードは #200 の前例どおり red のまま閉じてよい | 子 E1（#733）、E2（#734）、E3（#735） |
| Q8 | 足した 7 件は `tests_not_counted` に `deferred` で記録してよい。理由の欄には移す先の子 issue の番号を書く | 各ブランチで、そのブランチに足した試験の分だけ記録した（A：#729 の 2 件、C：#731 の 2 件、B：#730 の 3 件） |

起票した子 issue（どれも #201 の sub-issue にした）：

| 子 | issue | ケース | 依存 |
|:-:|:-:|:---|:---|
| A | #729 | 8、11 と、7・10・14・18 の直し。11 は #753 の後（下の注） | なし |
| B | #730 | 1、2、3、15 | #729 |
| C | #731 | 4、5 | #729 |
| D | #732 | 13 | #256 |
| E1 | #733 | 12 | #256 |
| E2 | #734 | 19 | なし（設計の判断が要る） |
| E3 | #735 | 20 | なし（設計の判断が要る） |

### ケース 11 を #741 から外したこと（Home の判断、2026-12-04）

PR #741 の CI（debug ビルド、単一スレッド）で、ケース 11 を原典どおり 3 × 50000 のアクターで流すと、ask が 20 秒で `AskTimedOut` になり、試験のバイナリ全体で 574 秒かかった。数と待ちは原典どおりのまま残して弱めず、#741 からケース 11 を外した。原因（性能の問題か、原典と振る舞いが違うのか）は #753（#729 の sub-issue）で調べる。移した試験のコードは `f685cbfd3` にある。#729 はケース 11 が入るまで OPEN のまま。

#753 の調べでは、原因は性能の問題だった。アクターが 1 つ止まるたびに、実行キューと `/user` の子の表を子の数に比例して走査していた。直したうえで、ケース 11 を原典どおりの数と待ちで戻した（`docs/design/issue-753-top-level-actor-waves.md`）。

### ケース 7 に残る差

原典のケース 7 は、スケジューラが 200ms 後に別のスレッドで `terminate()` を呼ぶ。系を別のスレッドから駆動できるのは段 5（#256）の後なので、`j5ik2o/auk-201` の直しでは、テストが自分で `terminate()` を呼び、原典が確かめる順序（callback が走ってから `whenTerminated` が完了する）を確かめる形にした。別スレッドから止める部分は、#256 の後に #729 で原典どおりに戻すかを決める。

### 既存の生成の口に名前の検査を入れたときの影響（Q1 の報告）

`crates/` の系の生成の呼び出し（`ActorSystem::new`、`with_setup`、`with_failure_catcher`、`without_failure_catcher`、`with_extensions`、`with_setup_and_failure_catcher`、`with_dead_letter_trampoline`、`FraktorSpec::new` ほか）を、読み取りのスクリプトで調べた。

- 名前を直書きした呼び出し：404 件。規則に合わないものは 0 件
- 名前を定数で渡す呼び出し：44 件（同じファイルの定数）。ほかの定数（`SPEC_SYSTEM_NAME`、`SYSTEM_NAME`、`CUSTOM_SPEC_SYSTEM_NAME` ほか）も、`crates/` の `*NAME` の定数をすべて調べ、規則に合わないものは 0 件
- 補助関数の引数で名前を渡す呼び出し：補助関数の呼び出しの直書き 379 件。規則に合わないものは 0 件
- 残り（ループの配列、`format!("SystemDownActive{name}")` など）は 1 件ずつ読んだ。どれも英数字だけでできている
- 文書の例（`///` の中）と、`pekko://<name>` のパスの文字列にも、規則に合わない名前は無い

したがって、既存の呼び出しが壊れる見込みは無い。ただし読み取りの調べなので、B の実装の後に全試験で確かめる。

### 子 B（#730）の実装

ブランチは `j5ik2o/issue-730-system-name-close`（基点は main `2e1786860`）である。Rust のビルドを止めている間に書いたので、未コンパイルで、試験も流していない。流したのは rustfmt（stable）と、cargo を呼ばない検査だけである。コンパイルと試験は PR の CI で確かめる。`j5ik2o/auk-201-b` の RED はそのまま積まず、ケース 1〜3 と補助関数を今の main の試験ファイルへ手で写した。

足した公開面：

- `InvalidActorSystemNameException`（`kernel/actor_system/invalid_actor_system_name_exception.rs`）。拒んだ名前を `name()` で返す。`Display` は原典の文言（`ActorSystem.scala:837-840`）である。判定は原典の正規表現 `^[a-zA-Z0-9][a-zA-Z0-9-_]*$` を ASCII の文字の判定で書いた（Java の文字クラスは ASCII だけ）。no_std のまま使える。
- `ActorSystem::try_new(name, boundary) -> Result<ActorSystem, InvalidActorSystemNameException>`。名前を検査してから `new` を呼ぶ。
- 既存の生成の口は、どれも `with_setup` を通る。`with_setup` の先頭（executor を作る前）で名前を検査し、不正なら原典の文言で panic する。`new`、`with_failure_catcher`、`without_failure_catcher`、`with_extensions`、`with_setup_and_failure_catcher`、`with_dead_letter_trampoline` は、`new` か `with_setup` を呼ぶので、同じように拒む。`FraktorSpec` も `with_setup_and_failure_catcher` を通る。
- `ActorSystem::close(&mut self) -> Result<(), TerminationWaitError>`（std だけ。`adaptor/termination_wait_error.rs` に置いた）。原典（`ActorSystem.scala:1137-1141`）どおり、`terminate()` の後に `whenTerminated` を待つ。待ちは `TerminationFuture::try_await_result` と同じもので、上限は原典の `pekko.coordinated-shutdown.close-actor-system-timeout` の既定値の 60 秒（`reference.conf:1309`）に固定した。時間切れの形は、panic する `await_result` ではなく、`Result` を返す `try_await_result` に合わせた。原典は `TimeoutException` を投げる。root guardian の失敗で終わった系も「終わった」ので `Ok` を返す（原典の `whenTerminated` はどちらでも完了する）。

原典との差（オーナー判断、2026-12-04）：

- `close()` の待ちの上限は、原典の既定値の 60 秒に固定したままにする。原典の `close-actor-system-timeout` に当たる設定は無い。
- `terminate()` の中で終わり切らない系では、`close()` の待ちは自分では駆動しない。wait driver が無いと、60 秒待って `Err` を返す。
  - テストのスレッドから呼んだ `terminate()` は、`/user` と `/system` の枝を同期で駆動する（`executor_value.rs` の `terminate_system`、`drive_branch`）。
  - ただし、終了のフックが残っていて実行できる仕事が無いと、`drive_termination_hooks` はそこで戻り、future は完了しない（フックがあとから届くメッセージを待つときなど）。
  - 原典では別のスレッドが終了を進めるので、`close()` は普通に戻る。`attach_wait_driver` を付けた系なら、待ちが系を駆動する（`try_await_result` と同じ）。
  - CI が見るのは、空の系を閉じる場面（ケース 9・15、`allows_valid_names`）だけである。
- 上の 2 つは、差の一覧（`docs/pekko-differences.md`）に std の一時的な差として 2 行で載せた。追うのは #849 である。
  - #730 の作業の中で、2 つとも直す形を試作した。1 つは型付きの設定 `CoordinatedShutdownSettings` から上限を読む形、もう 1 つは `close()` が待つ間に `run_one` で系を駆動する形である。
  - オーナー指示で、#730 には入れなかった。試作の中身は #849 の「直すこと」に書いた。
- `close()` は std の口で、no_std の kernel には無い（no_std には止まって待つ手段が無い）。この扱いはオーナー承認 で追う。回答が出るまでは一時的な差とする。

試験：

- `tests/actor_system_spec.rs` にケース 1・2・3・15 を足した。ケース 2 は `SplitMix64`（種は固定）で 1000 個の不正な名前を作る。ASCII の英数字、区切りの 2 文字、記号、空白、制御文字、ASCII の外の文字（アラビア数字の `١` を含む）を混ぜ、合う名前は数えずに捨てる。ケース 15 の原典の `ActorSystem()` は、名前が `default`（`ActorSystem.scala:262`）である。
- ケース 9 は、原典どおり `close()` の後に登録する形に替えた。
- `kernel/actor_system/actor_system_value_test.rs` に、5 つの生成の口が不正な名前を原典の文言の panic で拒むことを確かめる試験を足した。
- 台帳の `tests_not_counted` に、足した 4 件を `deferred` で記録した。部分引き継ぎの規則で、ノードの数え方（`ported: 1`）は変えていない。

既存の呼び出しへの影響（今の main `2e1786860` で調べ直した）：`crates/` の生成の呼び出しで、名前を直書きしたもの 449 件に、規則に合わない名前は 0 件だった。`*NAME` の定数、補助関数に渡す直書き、MBT の試行の名前（`individualTest` など）、`format!` で作る名前（`{name}Outside` など）も、どれも規則に合う。

状態遷移との関係：名前の検査は系の状態を作る前に終わり、`close()` は既存の `terminate()` と終了の future の待ちを通るだけである。新しい状態や遷移は無いので、既存の `.qnt`（`system_termination.qnt` ほか）と MBT は変えていない。

## 13. 子 C（#731）の実装：dead letter の警告

原典の `TestEventListener` が dead letter を見て出す警告（`TestEventListener.scala:570-580`）を、testkit の `EventSinkRegistry` に足した。ケース 4・5 は `crates/fraktor-actor/tests/actor_system_spec.rs` に移した。どちらも未コンパイルで、試験は CI で確かめる（ビルドの停止中）。

カーネルとの接続の形は、設計裁定（案 A）に従う。分類はカーネルの中に置き、crate をまたぐ口は既存の `test-support` の feature の下だけに置く。

### 警告を registry に届ける口

原典の `TestEventListener` は、ロガーのアクターとして event stream の `DeadLetter` を購読する（`:564-565`）。同じ形として、`FraktorSpec` が系を作るときに `function_ref` を `DeadLetter` に購読させる案を読んだ。採らなかった理由は次の 2 つである。

- `EventStream::subscribe` は、unsubscriber が動いていれば登録のメッセージを unsubscriber の宛先に投函する（`event_stream.rs:183-194`、`:509-532`）。`FraktorSpec` で作る系すべてで、作った直後にキューが 1 件増える
- `function_ref` は `/system` の子として木に入る（`executor_value.rs:2210-2225`）。`/system` の子を数えたり並べたりする試験に影響しうる

どちらも、`FraktorSpec` を使う既存の試験すべての手順を変えうる。ビルドの停止中は全試験で確かめられないので、カーネルから port に渡す形にした。

- `EventSink` に `publish_dead_letter(&DeadLetter, DeadLetterKind)` を足した。既定の実装は何もしない。`#[cfg(feature = "test-support")]` と `#[doc(hidden)]` の下にあり、feature なしでは存在しない
- `DeadLettersShared` が `DeadLetter` を event stream に出すとき、同じジョブ（同じ trampoline）の中で、stream の直後に sink に渡す。カーネルが `DeadLetter` を出す経路は `DeadLettersShared` の 6 か所だけなので、カーネルの出す dead letter は stream と sink の両方に届く。`Terminate` は原典どおり渡さない（`:571`）
- `ActorSystem::set_event_sink` は、executor の sink に加えて `DeadLettersShared` にも同じ sink を入れる。この 1 行と、`DeadLettersShared` の sink の欄・入れる関数・渡す分岐は、どれも `test-support` の下にある

警告の文言と、フィルタとの突き合わせは testkit が持つ（`event_sink_registry.rs`）。カーネルが持つのは、分類と渡す口だけである。

### 分類はカーネルの中に置く

原典は、system message かどうか（`:575`）と、送り手が自分の系の `deadLetters` かどうか（`:576`）で前置きを選ぶ。どちらもカーネルの中の事実なので、カーネルが分類して、結果だけを渡す。

- `DeadLetterKind`（`kernel/actor/test_support/dead_letter_kind.rs`）：`SystemMessage`・`WithoutSender`・`WithSender` の 3 つ。`DeadLetterKind::of(&DeadLetter)` は `pub(crate)` で、system message を先に見る（原典と同じ順）
- `DeadLetter::carries_system_message()`：`pub(crate)`。`DeadLetterKind::of` だけが使うので、`test-support` の下に置いた（feature なしでは使われず、clippy の `dead_code` に当たるため）
- `ActorRef::is_dead_letters()`：`pub(crate)` のまま（前のコミットで `pub` にしたのを戻した）

testkit は `DeadLetterKind` を `match` して前置きを選ぶ。カーネルの判定そのものは testkit から見えない。

### feature なしの公開面と、既存の EventSink の実装

`pub_api_diff` はビルドの停止中は流せないので、`git diff` で `crates/fraktor-actor/src` の `pub` の増減を読んだ。

- feature なしの公開面は変わらない。`actor_ref_value.rs` と `actor_system_value.rs` は、このブランチの元（`2e1786860`）と差分が無い。足した `pub` は `DeadLetterKind` と、その `pub use` の 2 つだけで、どちらも `#[cfg(feature = "test-support")] #[doc(hidden)] pub mod test_support` の中にある。`EventSink::publish_dead_letter` も `test-support` と `#[doc(hidden)]` の下にある
- feature なしの dead letter の経路は、元のコードと同じである。`DeadLettersShared::publish` は元のまま。feature なしの `publish_dead_letter` は `publish` を呼ぶだけである
- 既存の `EventSink` の実装（`crates/` に `EventSinkRegistry` のほか 23 個。どれも試験の中の `RecordingSink`・`ErrorSink` など）は変えなくてよい。feature なしでは trait が元と同じで、feature ありでも足したのは既定の実装を持つメソッドだけである

`DeadLettersShared` は sink を強い参照で持つ。sink はもともと executor の欄（`SharedTables::event_sink`）も強い参照で持っているので、所有の向きは変わらない。dead letters の handle の clone が系より長く残ると、sink もそれだけ長く残る。`crates/` の sink（`EventSinkRegistry` と試験の 23 個）は、どれも `ActorRef`・`ActorSystem`・`Weak` を持たないので、循環にはならない。AGENTS.md の Arc の行が求める試験は、`dead_letters_shared_test.rs` に 2 つ足した（`test-support` の下。未コンパイル）。`dropping_the_system_and_its_handles_releases_the_event_sink` は、sink を入れた系で dead letter を 1 件流し、系と dead letters の handle を drop したあと、sink の `Weak::upgrade()` が `None` になることを確かめる（executor の欄、`DeadLettersShared` の欄、ジョブのクロージャの 3 つを通る）。`replacing_the_event_sink_drops_the_old_one_outside_the_lock` は、差し替えで落ちる sink の `Drop` から dead letter を流し、固まらずに新しい sink と event stream に届くことを確かめる。なお、`ActorSystem::set_event_sink` の executor の欄（`executor_value.rs` の `*self.event_sink.lock() = Some(sink)`）は、#731 の前から、差し替えた sink をロックの中で drop していた。実際の経路で前の sink が最後に落ちるのはここなので、`DeadLettersShared` の側の試験はこの箇所を確かめない。#868 で、ロックを放してから drop する形に直した。`tests/event_sink_replacement_replay_test.rs` が、差し替えで落ちる sink の `Drop` から系の sink を読み返しても止まらないことを、`specs/event_sink_replacement.qnt` の再生で確かめる。

feature を有効にしたときに見える `EventSink::publish_dead_letter` と `kernel::actor::test_support::DeadLetterKind` は、testkit のための接続である。通常の利用者向けの API としては扱わない（rustdoc にも出さない）。testkit は `fraktor-actor` を `test-support` つきで使う（`fraktor-testkit/Cargo.toml`）ので、testkit に依存する試験の系では、この口が有効になる。

### 警告の作り方

原典どおり 2 段で突き合わせる。

1. 文面がメッセージそのものの `Warning(<宛先のパス>, <class>, <msg>)` をフィルタに当てる。どれかに当たれば、そこで数えて終わる
2. 当たらなければ、`<前置き>: <msg>` の `Warning` を当てる。前置きは、`DeadLetterKind` が `SystemMessage` なら `received dead system message`、`WithoutSender` なら `received dead letter`、`WithSender` なら `received dead letter from <送り手>` である

`<msg>` は `Message::display_text()`（原典の `toString` にあたる。`&str` と `String` は引用符なし）で書く（§12 の Q4）。送り手の表示は `ActorRef` の `Display`（`Actor[<パス>#<uid>]`）で、原典の `ActorRef.toString` と同じ形である。

### ケース 4・5

原典どおり、次のとおりにした。

- 送り手あり（ケース 4）：`probe.ref` から送る。Info は `Message [&str] from <probe> to <a> was not delivered.` で始まる 1 件、Warning は `received dead letter from <probe>` で始まる 1 件
- 送り手なし（ケース 5）：`ActorRef.noSender` の代わりに、系の dead letters の handle から送る（原典でも、送り手なしの `DeadLetter` の送り手は `deadLetters` になる）。Info は `Message [&str] to <a> was not delivered.` で始まる 1 件（送り手を書かない）、Warning は全文が `received dead letter: boom` の 1 件（引用符なし）

Info を出すリスナーは、`FraktorSpec` が使う `ActorSystem::with_setup` が、既定の設定（上限 10 件）で系の起動のときに始める（`actor_system_value.rs:199-204`）。リスナーの Info は event stream と sink の両方に出る。文面の形は、`dead_letter_suspension_spec.rs:116-120` が同じ書き方（`FraktorSpec` と `EventFilter::info().start`）で確かめている（ただしこの試験はリスナーを自分で始め直す）。`[&str]` は `Message::payload_type_name`（`core::any::type_name::<M>()`）なので、試験の `core::any::type_name::<&str>()` と同じ文字列になる。送り手を書かないのは、リスナーの `is_real`（`dead_letter_listener.rs:159`・`:192-194`）が dead letters の handle を外すためである。

### 原典との差（一時的な行を差の一覧に足した）

- 送り手の判定：原典は自分の系の `deadLetters` と比べる。`DeadLetterKind::of` が使う `is_dead_letters()` は、ほかの系の dead letters の handle でも真になる。1 つの系の中では違いは出ない。ケース 4 の送り手は probe、ケース 5 の送り手は自分の系の dead letters なので、どちらも原典と同じ前置きになる
- 試験のコードが出した `DeadLetter`：原典の購読者は、試験のコードが `eventStream.publish` で直に出した `DeadLetter` にも警告を出す。port の sink に渡るのはカーネルが出したものだけである。ケース 4・5 の dead letter はカーネルが出すので、影響しない
- システムメッセージの `<msg>`：原典は case class の `toString`（例：`Create(None)`）で書く。port のシステムメッセージは `display_text` に自分の文字列を持たないので、型の名前になる。ケース 4・5 はシステムメッセージを使わない
- 警告の log class：原典は宛先の参照のクラス（`rcp.getClass`、`:572・578`）である。registry は `DEAD_LETTER_LOG_CLASS`（`3`）に固定する。port は参照のクラスを参照の種別の整数（`ActorRef::unhandled_log_class`）で表し、dead letter の Info はそれを使う（#458）。#703 はアクターのクラス（`DiagnosticActorLogging`）の差なので、別の issue にした。宛先の log class を照らすフィルタは無い
- どのフィルタにも当たらない警告：原典は `print` で出力する（`:579`）。registry は捨てる。フィルタの数には響かない。registry は #731 の前から、どのフィルタにも当たらないほかのイベントも捨てている（原典は `:569` で出力する）

最初の 3 件は設計裁定で、後の 2 件はその外で見つけた。5 件とも既存の issue は無かった（2026-12-04 に照合）。起票した issue と、`docs/pekko-differences.md` の一時的な行の対応は次のとおり。

| 差 | issue |
|:---|:---|
| 送り手の判定（ほかの系の dead letters） | #863 |
| システムメッセージの `<msg>` | #864 |
| 試験のコードが出した `DeadLetter` | #865 |
| 警告の log class | #866 |
| どのフィルタにも当たらない警告 | #867 |

#### #731 のあとに戻した警告

#863 では、送り手を受信側の系の dead letters 参照と比べる。同じ名前の系が二つあっても、参照の識別子は異なる。
#864 では、配送できなかった `SystemMessage` を `Create(None)` のように原典のコンストラクタ形式で表示する。例外名と文面には Rust 側が持つ値を使う。`Supervise` は表示に必要な子の参照を持ち、配送処理はその参照のキーを使う。
#866 では、警告の二段とも宛先の参照種別を log class として使う。
#867 では、どのフィルタにも当たらなかった通常ログと二段目の警告を標準出力に書く。レベル、送信元、本文を出し、出力時はフィルタのロックを解放している。

### 警告の数を確かめる既存の試験

`crates/` の `EventFilter::warning()` で数を確かめる試験を、すべて読んだ。

- 文面が `unhandled message from ...` のもの（`local_actor_ref_provider_spec.rs:103`、`actor_configuration_verification_property_test.rs:143`）と、FSM の `unhandled event ...` のもの（`fsm_timing_spec.rs:518-526`）：1 段目の文面はメッセージそのもの（`hello` など）、2 段目は `received dead ...` で始まるので、どちらにも当たらない
- 文面の無いもの（`unhandled_notification_spec.rs:425`、`event_filter_occurrences_test.rs:118-152`）：本体は生きている `Props::empty()` のアクターへ送り、unhandled になる。dead letter は出ない
- `actor_timeout_spec.rs:72` の文面の無いフィルタは数を確かめない
- registry の数を直接読む試験（`actor_ref_spec.rs:645`、`supervisor_tree_spec.rs:127`、`ticket669_spec.rs:155`、`event_filter_subclass_test.rs:247`）は error のフィルタなので、警告は当たらない
- `EventFilter::typed` は error のフィルタ、`EventFilter::info` は info のフィルタなので、警告は当たらない

`EventSinkRegistry` を系に入れるのは、`FraktorSpec`（`fraktor_spec.rs:132`）と `actor_system_spec.rs:120` の `kit` だけである。`kit` を使うケースのフィルタは `EventFilter::typed` だけなので、結論は変わらない。

### Quint と MBT

`crates/*/specs/` に、`EventSinkRegistry` や `DeadLettersShared` から sink に渡す流れを表す `.qnt` は無い。`dead_letter_listener.qnt` はリスナーの数え方と停止、`event_stream_unsubscriber.qnt` と `unsubscriber_delivery_order.qnt` は unsubscriber を表す。今回の変更は、リスナーにも unsubscriber にも触れない（購読を足す案を採らなかったのは、このためでもある）。状態遷移は足していないので、MBT の対応は変わらない。

### #865 で追加した購読

`FraktorSpec` は `/system/TestkitDeadLetterListener` を作り、event stream の `DeadLetter` を購読する。unsubscriber への登録を起動フックの前に処理する。リスナーを止めると unsubscriber が購読を外す。リスナーから registry への参照は弱参照にし、系が終わった後にリスナーの参照だけが残っても registry を解放できるようにした。

直接発行した dead letter も、カーネルが発行した dead letter も、`FraktorSpec` の警告は購読先で一度だけ処理する。単体で系に取り付けた `EventSinkRegistry` には、従来どおりカーネルから配送経由の dead letter が届く。

`dead_letter_warning_subscription.qnt` の Rust 再生では、`/system` の子の生存、二つの発行経路の警告数、停止後の購読解除を調べる。負の対照は直接発行の警告を数えない修正前の遷移で再生する。
