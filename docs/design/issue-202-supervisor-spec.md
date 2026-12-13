# 設計：#202 SupervisorSpec（対応表と移す順）

状態：設計案。ビルドを止めている期間に、読み取りだけで書いた。ケース2（近似 K1）だけはオーナーが採用し、その試験と台帳の記録をこの文書と同じ PR に入れた（#747）。ケース1、3、4、17、23 は #720 で移した（コンパイルと実行は CI で確かめる）。ほかのケースの試験は、まだ main に入っていない。

Home の決定（2026-12-03）：
- 17 件は案R2 とする。`postRestart(reason)` は原典の公開面なので、テストの補助で文言を受け渡す形（案R1）は採らず、#714 を先に作る。案R1 の形で置いた 17 件の試験（コミット `c21923af0`）は外した。#714 の口ができてから、その形で書き直す。
- ケース2は、除外か弱めることになるため、オーナーに 1 件ずつ伺う決まりに従い、オーナー承認経由で伺った。オーナーは近似の案 K1 を採用した（オーナー承認）。子 issue C は #747 で起票した。
- 子 issue は §8 の案のうち A、B、D、E1、E2、F を #202 の sub-issue として起票した。A は #720、B は #721、D は #724、E1 は #722、E2 は #723、F は #725 である。

[Issue #202](https://github.com/fraktor-io/fraktor-rs/issues/202) の対応表と設計の記録である。Pekko v2.0.0 の `actor-tests` にある `SupervisorSpec` を `crates/fraktor-actor` へ移植する。進め方は #197（`docs/design/issue-197-supervisor-hierarchy.md`、ブランチ `j5ik2o/urchin`）と同じである。

固定した版：

- fraktor-rs：main `37a7d86d03d5ee39628cdc282977521a7ff100e2`（#702 の後。本書の作業ブランチ `j5ik2o/issue-202-supervisor-spec` の起点）
- Pekko：`v2.0.0`（`9fbd2283b1cf701c90a1223bf621942c191db61f`）
- 原典：`actor-tests/src/test/scala/org/apache/pekko/actor/SupervisorSpec.scala`（642 行）。行番号は v2.0.0 のもの

結論を先に書く。原典は 28 件である。今の公開面だけで書けるのは 5 件（ケース1、3、4、17、23）である。17 件（ケース5〜16、24〜28）は、`postRestart(reason)` が原因を受け取れないことだけが穴で、Home の決定（案R2）により #714 の後に移す（#721）。ケース2は、原典の題（同じ個体を返す）が Rust では作れないため、近似の案 K1 をオーナー承認経由でオーナーに諮っている（§4）。前提が足りないのは 5 件である。ケース18は #256、#714、#715 と testkit の正規表現が要り、ケース19〜22は mailbox の生成が失敗する経路が無い。

## 1. 件数

原典の `" in {"` と `" in EventFilter..."` を数えると 28 件である（L234〜L629、`"log pre-creation check failures" when` の下の 4 件を含む）。issue 本文の目安 28 件と一致する。台帳の `test_cases_approx: 26` は概数で、実数ではない。移植の PR で `cases.total` に 28 を記録する。`ignore` と `pending` は無い。

## 2. 対応表

移す先は `crates/fraktor-actor/tests/supervisor_spec.rs`（ノード 1 件＝ファイル 1 件）。「移せる」は、今の main の公開 API だけで書けることを意味する。コンパイルと実行はまだ確かめていない。「#714 の後」は §3 のとおり `postRestart(reason)` を待つ行である（#721）。重なる既存の試験は、本文を読んだものと名前だけで選んだもの（「名前のみ」）がある。

| 番号 | 原典のケース（行） | Rust のテスト名 | 区分 | 重なる既存の試験（回帰。移植ではない） |
|:---:|:---|:---|:---|:---|
| 1 | not restart child more times than permitted（L234） | `not_restart_child_more_times_than_permitted` | 移した（#720） | `restart_limit_zero_no_clock.rs`（上限 0） |
| 2 | restart properly when same instance is returned（L242） | `restart_properly_when_same_instance_is_returned` | 移した（近似 K1。オーナー採用、#747。§4） | — |
| 3 | not restart temporary actor（L294） | `not_restart_temporary_actor` | 移した（#720） | `supervision_all_for_one_regression.rs`（名前のみ） |
| 4 | start server for nested supervisor hierarchy（L302） | `start_server_for_nested_supervisor_hierarchy` | 移した（#720） | — |
| 5 | kill single actor OneForOne（L308） | `kill_single_actor_one_for_one` | #714 の後（#721） | `restart_strategy_spec.rs`（名前のみ） |
| 6 | call-kill-call single actor OneForOne（L313） | `call_kill_call_single_actor_one_for_one` | #714 の後（#721） | 同上 |
| 7 | kill single actor AllForOne（L320） | `kill_single_actor_all_for_one` | #714 の後（#721） | `supervision_all_for_one_regression.rs`（名前のみ） |
| 8 | call-kill-call single actor AllForOne（L325） | `call_kill_call_single_actor_all_for_one` | #714 の後（#721） | 同上 |
| 9 | kill multiple actors OneForOne 1（L332） | `kill_multiple_actors_one_for_one_1` | #714 の後（#721） | — |
| 10 | kill multiple actors OneForOne 2（L337） | `kill_multiple_actors_one_for_one_2` | #714 の後（#721） | — |
| 11 | call-kill-call multiple actors OneForOne（L342） | `call_kill_call_multiple_actors_one_for_one` | #714 の後（#721） | — |
| 12 | kill multiple actors AllForOne（L356） | `kill_multiple_actors_all_for_one` | #714 の後（#721） | `supervision_all_for_one_regression.rs` の `all_siblings_restart_and_only_the_failed_child_inherits_the_message_sender`（名前のみ） |
| 13 | call-kill-call multiple actors AllForOne（L366） | `call_kill_call_multiple_actors_all_for_one` | #714 の後（#721） | 同上 |
| 14 | one-way kill single actor OneForOne（L384） | `one_way_kill_single_actor_one_for_one` | #714 の後（#721） | — |
| 15 | one-way call-kill-call single actor OneForOne（L391） | `one_way_call_kill_call_single_actor_one_for_one` | #714 の後（#721） | — |
| 16 | restart killed actors in nested supervisor hierarchy（L403） | `restart_killed_actors_in_nested_supervisor_hierarchy` | #714 の後（#721） | `supervisor_tree_spec.rs`（子を残す親の再起動） |
| 17 | attempt restart when exception during restart（L421） | `attempt_restart_when_exception_during_restart` | 移した（#720） | `pre_restart_exception_spec.rs`、`docs/design/issue-301-post-restart-supervision.md`（このケースを補強に使うと書いている） |
| 18 | not lose system messages when a NonFatal exception occurs when processing a system message（L462） | （名前を付けない） | 前提不足（§5） | — |
| 19 | log pre-creation check failures when creating a top-level actor（L512） | （名前を付けない） | 前提不足（§6） | `actor_creation_configuration_test.rs`（構成の拒否。mailbox の生成の失敗ではない） |
| 20 | 同 creating a normal child actor（L518） | （名前を付けない） | 前提不足（§6） | 同上 |
| 21 | 同 creating a top-level router（L529） | （名前を付けない） | 前提不足（§6） | 同上 |
| 22 | 同 creating a router（L535） | （名前を付けない） | 前提不足（§6） | 同上 |
| 23 | supervise exceptions on child actor initialize（L548） | `supervise_exceptions_on_child_actor_initialize` | 移した（#720） | `supervision_resume_spec.rs` の `recreate_on_failed_start_publishes_changing_recreate_into_create_error` |
| 24 | restarts a child infinitely if maxNrOfRetries = -1 and withinTimeRange = Duration.Inf（L574） | `restarts_a_child_infinitely_without_limit_or_window` | #714 の後（#721） | `restart_strategy_spec.rs`（名前のみ） |
| 25 | treats maxNrOfRetries = -1 as maxNrOfRetries = 1 if withinTimeRange is non-infinite Duration（L591） | `treats_an_omitted_maximum_as_one_within_a_finite_window` | #714 の後（#721） | `restart_window_precision_test.rs` |
| 26 | treats withinTimeRange = Duration.Inf as a single infinite restart window（L603） | `treats_an_infinite_window_as_a_single_window` | #714 の後（#721） | 同上 |
| 27 | respects maxNrOfRetries with withinTimeRange whose toMillis exceeds Int.MaxValue (OneForOneStrategy)（L616） | `respects_max_retries_with_a_window_beyond_int_max_millis_one_for_one` | #714 の後（#721） | `restart_window_precision_test.rs`（冒頭で SupervisorSpec L616-639 を引いている） |
| 28 | 同 (AllForOneStrategy)（L629） | `respects_max_retries_with_a_window_beyond_int_max_millis_all_for_one` | #714 の後（#721） | 同上 |

### 写し方の注

- `pekko.{Die, Ping}` と `DieReply` は、テストファイルの中の型にする。`Status.Failure(e)` は `Status::failure(RuntimeException(..))` で返し、`intercept[RuntimeException] { Await.result(ask) }` は `try_await_result` が `AskError::Failed` を返し、その原因が `RuntimeException` に downcast できることで写す（`actor_status_ask_spec.rs` の前例）。
- 戦略の写し：`OneForOneStrategy(maxNrOfRetries = n, withinTimeRange = t)(List(classOf[Exception]))` は `one_for_one_with_window(RestartLimit::new(n), RestartWindow::Within(t)).with_decider(|_, _| Directive::Restart)`。`-1` は `RestartLimit::unlimited()`、`Duration.Inf` は `RestartWindow::Unbounded`。`AllForOneStrategy(..)(List(classOf[Exception]))` は `all_for_one_with_window(..)`（既定の decider が Restart）、`(Nil)` は `with_decider(|_, _| Directive::Escalate)`（#197 の設計 §2 と同じ。`makeDecider` が空の一覧で Escalate を返す）。30 日の窓は `RestartWindow::Within(30 日)` で書き、上限（`i32::MAX` ミリ秒）で切る挙動は今の実装に任せる。
- `DilatedTimeout`（5 秒）は `test_kit_settings().dilated(5s)` で写す。待ちの値は原典のままにする。
- 名前の無い子（`context.actorOf(p)`）は、#197 と同じく親が数で名前を振る。
- 原典の `atStartup` の `Mute(EventFilter[RuntimeException](ExceptionMessage))` はログを黙らせるだけで、判定に関わらない。写さない。
- `EventFilter[RuntimeException]("Expected", occurrences = n)` は、前例（`actor_life_cycle_spec.rs`）どおり `EventFilter::typed(core::any::type_name::<&str>()).with_message("Expected").with_occurrences(n)` で写す。panic の文言は書式を使わない文字列リテラルにする（書式を使うと `String` になり、型の名前が変わる）。
- ケース17のコンストラクタの失敗は、`Props::new` の工場の panic で写す。工場の panic は初期化の失敗になり、再起動の中では `PostRestartException` になる（`finish_recreate` が工場を catcher の中で呼ぶ）。`preRestart` の失敗は `pre_restart` の panic で写す（`PreRestartException` を publish して再起動を続ける。#336）。2 回目の失敗の後は `failedFatally` で `preRestart` を飛ばすので、試行は 3 回になる。
- ケース23は、`Props::new(move || Child { cnt: counter.fetch_add(1) })` で、原典の名前渡しの `new Child(cnt.getAndIncrement())` と同じく試行のたびに数を進める。`TestProbe::send` で送り手を probe にする。親の decider の `case _: ActorInitializationException => Restart` は、`FailureKind::Initialization` と `FailureKind::PostRestart` の両方を Restart にして写す（`PostRestartException` は `ActorInitializationException` の下位の型である）。

## 3. `postRestart(reason)` の写し方（17 件に効く）

`PingPongActor` は `postRestart(reason)` で `reason.getMessage` を `sendTo` へ送る（L68-70）。`kill` の補助（L220-224）とケース14・15は、この文言（`ExceptionMessage`）が届くのを待つ。fraktor の `Actor::post_restart` は context しか受け取らない（#714 の P6）。

`pre_restart` には原因が `reason` として渡る。`fault_recreate` は `RestartCause` から `Logging::Error` を組み、その `message` は失敗の文言（panic の文言）である（`executor_value.rs` の `failure_reason`）。all-for-one の兄弟にも、再起動した親の生き残りの子にも、同じ `RestartCause` を載せた `Recreate` が届く（`finish_recreate` は `cause.clone()` を送る）。そのため 3 つの場合のどれでも、`reason` の文言は失敗した子の文言になる（読みから。実行では確かめていない）。

- 案R1（採らない。Home の決定）：`pre_restart` で `reason` を `Logging::Error` に downcast して文言を共有の欄に置き、新しい個体の `post_restart` がそれを読んで送る。受け渡しは 1 つの補助（`RestartReasonRelay`）にまとめ、#714 が入ったら補助を消して `post_restart` の引数に置き換える。原典の `PingPongActor` は `preRestart` を上書きしていないが、既定の `preRestart` がすること（子を止めて `postStop`）は、子も `postStop` も無いこのアクターでは何も観察を生まない。文言は実際の失敗から来るので、観察は弱まらない。
- 案R2（採る）：#714 を待ち、`post_restart` が原因を受け取れるようになってから 17 件を移す。

#720 で移したケース3、4も `PingPongActor` を使い、最後の `expectNoMessage(1.second)` で、再起動が起きない（`postRestart` の通知が来ない）ことを確かめる。原因の文言は比べないので、移植の `PingPongActor` の `post_restart` は原因を受け取らずに固定の文言（`"restarted"`）を送る。これは #714（decider と `post_restart` に原因を渡す口）を待つあいだの近似である。文言を受け渡す補助は無く、案R1 には当たらない。`post_restart` を上書きしないと、誤って再起動しても `expectNoMessage` が通ってしまい、観測が弱まる。#714 の後は、この文言を原因の文言に置き換える（#721）。

## 4. ケース2：原典の題が Rust では作れない（近似 K1 をオーナーが採用）

原典は `lazy val childInstance` を `Props(childInstance)` に渡し、工場が毎回同じ個体を返す（L243-266）。Pekko は再起動のたびに同じ個体で `preRestart`、`postRestart` を呼び、数（`preRestarts` など）が個体の中で続く。

### 所有の制約

fraktor の `Props` の工場は `Fn() -> Box<dyn Actor>` で、所有した値を返す（`props.rs` の `factory`）。`ActorCell::restart`（`actor_cell.rs` L486-493）は、`props.create_actor()` で新しい値を作ってから `self.behavior` に入れ、そのとき古い値を捨てる。工場が呼ばれる時点では古い値はまだセルが持っているので、工場が同じ値をもう一度差し出すことはできない。原典も、古い個体の `preRestart` の後に `newActor()` を呼ぶ順で（`dungeon/FaultHandling.scala` L100-110、L286-288）、古い個体をセルから外してから作るわけではない。

原典が実際に通しているのは、`newActor()` がすでに作られた個体を受け取る経路である（`ActorCell.scala` L640-657）。個体の `context` はコンストラクタで `contextStack` の先頭から取られ、そのとき null の印が積まれる（`Actor.scala` L499-508）。同じ個体を返すとコンストラクタが走らないので印が積まれず、`newActor` の `finally` は自分の context だけを外す。振る舞いのスタックは `clearActorFields`（L737-740）で空にされ、同じ個体の `receive` が積み直される。fraktor には個体に context を持たせる仕組みも `contextStack` も無く、context は呼び出しごとに渡すので、この経路に当たるものは無い。

### 原典の観測

| 番号 | 観測（原典の行） |
|:---:|:---|
| O1 | 初回の開始で `preStart1` が 1 回だけ届く（L270） |
| O2 | crash の前の `ping` に `pong` が返る（L272-273） |
| O3 | crash を 3 回繰り返し、毎回 `crashed`、`preRestart` i、`postRestart` i の i が 1→2→3 と進み、その後の `ping` に `pong` が返る（L275-284） |
| O4 | 4 回目の crash で `crashed` と `postStop1` が届いて止まる（`maxNrOfRetries = 3`。L285-287） |
| O5 | `RuntimeException("Expected")` の事象がちょうど 4 件（L275 の `occurrences = restarts + 1`） |
| O6 | 最後の 1 秒に余分な通知が無い（L290） |

### 案と観測

| 案 | 中身 | O1 | O2 | O3 | O4 | O5 | O6 | 原典との差 |
|:---|:---|:---:|:---:|:---:|:---:|:---:|:---:|:---|
| K0 | 今のまま。毎回新しい個体で、数は個体の中 | 満たす | 満たす | 満たさない（毎回 `preRestart1` と `postRestart1`） | 満たす | 満たす | 満たす | 原典のケースが個体の使い回しを見分けていることの裏づけになる |
| K1（推奨） | 工場が `Arc<Mutex<Body>>` を 1 つ持ち、毎回ちがう薄い Actor を返す。薄い Actor はすべてのフックと受信を同じ本体に任せる | 満たす | 満たす | 満たす | 満たす | 満たす | 満たす | セルに入る Actor の値は毎回新しい。上の「すでに作られた個体を受け取る経路」は確かめない（Rust に対応物が無い） |
| K2 | 古い個体の `pre_restart` が本体を共有の欄へ移し、工場がそれを新しい個体に渡す | 満たす | 満たす | 満たす | 満たす | 満たす | 満たす | 原典の `preRestart` に無い受け渡しを足す。`preRestart` を飛ばす経路（再起動の失敗の後）では本体が渡らない |
| K3 | 古い値を工場へ返してから作り直す口を `Props` に足す（kernel の変更） | 満たす | 満たす | 満たす | 満たす | 満たす | 満たす | 原典に無い公開の口を足し、再起動の順も変える。推さない |
| S1 | 数だけを共有の状態に置く（保留） | 満たす | 満たす | 満たす | 満たす | 満たす | 満たす | 受信と停止の振る舞いを個体側に残し、数だけを共有する。K1 より原典の形から離れる |

K1 は、観測 O1〜O6 をすべて写せる。ただし「同じ個体を返しても壊れない」という題の性質そのものは確かめられないので、近似になる。オーナーはこの近似を採用した（オーナー承認）。試験は `crates/fraktor-actor/tests/supervisor_spec.rs` の `restart_properly_when_same_instance_is_returned` で、手順を O1〜O6 と 1 対 1 に対応させ、冒頭に近似であることと理由を書いた。近似であることの記録は、試験の冒頭、追跡の issue #747、台帳のノードの `triage.reason` の 3 か所にある。ケースの完了件数は台帳の決まり（主ファイルの `#[test]` の数）どおり、移した 1 件として数える。

## 5. ケース18：前提不足

原典の子は、`TestLatch` を受けると `Await.ready(l, 5.seconds)` で受信の中に止まり、その後 `IllegalStateException("OHNOES")` を投げる（L470-473）。親の decider は、その値の文言を見て投げ直し（L465-466）、親は自分の親（ガーディアン）に再起動される。親の `preRestart` は `context.children.foreach(context.stop)` で子を止め、unwatch しない（L480-483）。子に積まれていた `"test"` は dead letters に行き、`EventFilter.warning(pattern = "dead.*test")` が数える（L494-497）。

足りないもの：

1. 受信の中で待つ間に、テストのスレッドが進むこと。#702（main `37a7d86`）で受信の中から同じスレッドで系に再入できるようになったが、テストの手順（`expectMsg("ack")` の後に `latch.countDown()`）は受信の待ちの外にあり、待ちの中から進める者がいない。別のスレッドから系を回すのは段5まで拒まれる。#256 が要る。#713 のコメント（https://github.com/fraktor-io/fraktor-rs/issues/713#issuecomment-7382132284 ）と同じ理由である。
2. decider が投げた値を見る（#714）。単一の失敗しか起きないので `FailureKind` で分けることもできるが、文言での分岐（`e.getMessage == "OHNOES"`）は写せない。
3. `context.children`（#715）。
4. testkit の正規表現の照合。`EventFilter` には完全一致、前方一致、部分一致しかない（`event_filter_value.rs` の `EventFilterText`。`contains` の文書が「本物の正規表現は後の移植」と書いている）。`"dead.*test"` は部分一致では写せない。新しい issue が要る。

## 6. ケース19〜22：前提不足（mailbox の生成が失敗する経路）

原典は `MailboxType.create` が `AssertionError` を投げる mailbox（L112-117）を使う。v2.0.0 の `LocalActorRefProvider.actorOf` は、dispatcher と mailbox の取り出しと `LocalActorRef` の生成を `try` で包み、失敗を `ConfigurationException("configuration problem while creating ...", e)` で投げ直す（`ActorRefProvider.scala` L711-725）。子の生成（ケース20、22）では、この例外が `context.actorOf` を呼んだ親の受信から投げられ、その親の親の decider が受け取る。テストは decider が受け取った値の `getCause` が元の `AssertionError` であることを確かめる。トップレベル（ケース19、21）は非同期の生成で、`ActorInitializationException` が 1 回 log され、アクターは止まる。

fraktor の今：

- `MailboxKind::Custom(Arc<dyn MessageQueueFactory>, ..)` で利用者の mailbox を置けるが、`MessageQueueFactory::create_queue` は失敗を返せない。生成は呼び手のスレッドで catcher の外で行われる（`executor_value.rs` の `MailboxKind::Custom(factory, _) => factory.create_queue(..)`）。panic すると、トップレベルではテストのスレッドがそのまま落ちる。
- `ActorContext::actor_of` は構成の拒否を `Err(ActorCreationError::Configuration)` で返す（#247）が、mailbox の生成の失敗はそこに入らない。#247 の設計は「原因の連鎖を構造化しない」としている。
- ケース20、22の `ex.getCause === failure` は、decider が値を見る口（#714）と、`ConfigurationException` が原因を持つことが要る。

新しい issue の案：mailbox の生成の失敗を、子では `ConfigurationException`（原因つき）、トップレベルでは初期化の失敗として扱う。

## 7. Quint で確かめたい不変条件

状態遷移に関わるのは、再起動の許可の数え方と、失敗と system message の順である。

| 原典の確かめ | 既存の不変条件・試験 |
|:---|:---|
| `preRestart` の失敗で再起動を止めない（ケース17） | `actor_termination.qnt` の `preRestartPanicIsNotFatal`（MBT は `stage4a/actor_termination_mbt_test.rs`） |
| 再起動に失敗した個体は次の再起動で `preRestart` を飛ばす（ケース17の 3 回目） | `post_restart_supervision.qnt` の `fatalStillSkipsPreRestart`（MBT は `stage4a/post_restart_supervision_mbt_test.rs`） |
| 窓の端と上限（ケース25〜28） | `restart_window_precision_test.rs`（実行の試験。Quint は無い） |

足す案：

- `restartPermissionCounted`：窓の中の再起動の数が上限を超えない。上限なし・窓なしは数えない。上限なし・有限の窓は 1 回と数える（ケース24〜26）。今は実行の試験だけで、仕様が無い。
- `allForOneAllOrNothing`：all-for-one では、兄弟がすべて再起動するか、すべて止まるかのどちらかである（ケース3、7、12）。
- `noSystemMessageLostOnDeciderFailure`：decider が投げても、親と子に積まれた system message（`Terminate`、`Terminated` の通知）は失われない（ケース18）。#256 の後、ケース18を移すときに足す。

## 8. 子 issue に切り出す案

Home の決定により起票した（A #720、B #721、C #747、D #724、E1 #722、E2 #723、F #725）。C はオーナーが近似 K1 を採用した後に起票した。

| 案 | 中身 | 前提 | 大きさの見込み |
|:---|:---|:---|:---|
| A | ケース1、3、4、17、23 を移す | 無い | 小 |
| B | ケース5〜16、24〜28（17 件）を移す | #714 | 中 |
| C | ケース2（#747） | 無い（近似 K1 をオーナーが採用） | 小 |
| D | ケース18 | #256、#714、#715、E2 | 小（前提の後） |
| E1 | mailbox の生成の失敗を原典どおりに扱う（前提の issue） | 無い | 中 |
| E2 | `EventFilter` に正規表現の `pattern` を足す（前提の issue） | 無い | 小 |
| F | ケース19〜22 を移す | E1、#714 | 小（前提の後） |

A の試験は、ブランチ `j5ik2o/issue-202-supervisor-spec` に RED として置いたもの（コンパイル前）を、#720 で `crates/fraktor-actor/tests/supervisor_spec.rs` に足した。C の試験も同じファイルにある。B の 17 件は #714 の口ができてから同じファイルに足す。ノードは、A、B、D、F が終わるか人間が除外を決めるまで red のままになる。

## 9. 守ること

- テストは `crates/fraktor-actor/tests/supervisor_spec.rs` に置き、冒頭に原典のパスと固定の版を書く。
- 待ちを弱めない。原典の 500 ms、1 秒、3 秒、5 秒は、そのままの値で写す。
- 除外、ケースの縮小、抑制は人間が決める。本書は選択肢と推奨だけを書く。
