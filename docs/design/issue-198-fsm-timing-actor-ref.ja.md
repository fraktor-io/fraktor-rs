# 設計：#198 FSMTimingSpec／ActorRefSpec の移植

[English](./issue-198-fsm-timing-actor-ref.md) | 日本語

[Issue #198](https://github.com/fraktor-io/fraktor-rs/issues/198)（[PR #288](https://github.com/fraktor-io/fraktor-rs/pull/288)）の第 1 段（設計と設計に付く Quint 仕様のみ）の記録である。実装とテストは、この設計が独立レビューを通ってから第 2 段で行う。第 2 段では、テストを Claude Opus 5.5 の担当が先に red で書き、実装の担当はそのテストを書き換えずに通す実装だけを書く。この文書と `crates/actor/kernel/specs/interface/fsm_timing_contract.qnt` の段では実装・テスト・台帳を触らない。

対象は Pekko v2.0.0（commit `9fbd2283b1cf701c90a1223bf621942c191db61f`）の actor-tests にある `FSMTimingSpec` と `ActorRefSpec` である。原典の本体は、actor の `FSM.scala`（名前付きタイマ、状態タイムアウト、`onTransition` からのタイマ操作、`stay()`・未処理イベントでの状態タイムアウト張り直し、`whenUnhandled` の動的差し替え）と `ActorRef.scala`／`Actor.scala`／`ActorCell.scala`／`LocalActorRefProvider`（非同期生成と `ActorInitializationException` のパス同梱、入れ子の生成、`context.child`、`EmptyLocalActorRef`、直列化）である。移植先は `crates/actor/bundle`（および不足している `EventFilter` 拡張について `crates/actor-testkit/bundle`）である。依存の [Issue #180](https://github.com/fraktor-io/fraktor-rs/issues/180)（`receiveWhile`、`TestLatch`）および [Issue #200](https://github.com/fraktor-io/fraktor-rs/issues/200)（[PR #283](https://github.com/fraktor-io/fraktor-rs/pull/283)、`Executor` の期限索引と `await_envelope` の期限カット）は `main`（`53014ed`）に入っている。

進め方の規約は `docs/guides/porting-rules.md`、設計文書の前例は `docs/design/issue-181-testfsmref.md`（[PR #275](https://github.com/fraktor-io/fraktor-rs/pull/275)）、`docs/design/issue-200-receive-timeout.md`（[PR #283](https://github.com/fraktor-io/fraktor-rs/pull/283)）、`docs/design/issue-234-multithread-executor.md`（段 6：[Issue #257](https://github.com/fraktor-io/fraktor-rs/issues/257)）に従う。方針は `docs/guides/porting-rules.md`（速さより Pekko の意味論を優先する）と `docs/guides/porting-and-design.md`（§2.3）に従う。新しい Rust・Quint ファイルには Apache-2.0 のヘッダーを付ける。

## 1. 何を移植するか

### 1.1 件数の数え直し

原典を `" in {"` の数で数え直した。`ignore` と `pending` はどちらにも無い。

| 原典 | 目安（issue／台帳） | 数え直し |
|:---|---:|---:|
| `actor-tests/src/test/scala/org/apache/pekko/actor/FSMTimingSpec.scala` | 10／0 | **10** |
| `actor-tests/src/test/scala/org/apache/pekko/actor/ActorRefSpec.scala` | 12／12 | **12** |
| 合計 | 22／12 | **22** |

台帳の対象ノードは次の 2 件で、どちらも `status: unported`、`triage.kind: pending` である。

- `actor-tests/src/test/scala/org/apache/pekko/actor/FSMTimingSpec.scala`（全 10 件に `taggedAs TimingTest`。needs: `extends-pekko-spec`, `pekko-spec`, `test-kit`, `test-actor`, `implicit-sender`, `expect-msg`, `expect-no-message`, `event-filter`, `within`, `await-cond`, `receive-while`, `ignore-msg`。premise_flags: `thread-sleep`）
- `actor-tests/src/test/scala/org/apache/pekko/actor/ActorRefSpec.scala`（needs: `extends-pekko-spec`, `pekko-spec`, `test-actor`, `default-timeout`, `expect-msg`, `expect-terminated`, `event-filter`, `test-latch`。premise_flags: `java-serialization`, `thread-sleep`）

移す先は `crates/actor/bundle/tests/` にノード 1 件＝ファイル 1 件で置き、冒頭に Pekko v2.0.0 の原典パスをコメントで残す。

- `crates/actor/bundle/tests/fsm_timing_spec.rs`
- `crates/actor/bundle/tests/actor_ref_spec.rs`

### 1.2 対応表：FSMTimingSpec（10 件）

原典は 1 つの `StateMachine` インスタンスを 10 ケースで順次使い回すが、Rust の `#[test]` は並列実行されるため、**ケースごとに独立した `FraktorSpec` と `StateMachine` を起動する**構成にする（台帳の件数は原典の 10 件のまま変えない。テストの本数が増えるだけである）。共通ヘルパ `start_fsm(spec)` が次を毎回行う：

1. `spec.test_kit_settings()` を `Props` の factory へ渡し、`StateMachine`（`Fsm<State, i32>`）を起動する。**`initialize()` は呼ばない。** 原典の `StateMachine`（`FSMTimingSpec.scala:198-290`）も `StoppingActor`（`:292-300`）も `initialize()` を呼ばず、最初のイベントを処理する `make_transition` で初めて状態タイマを張る（§3.1(a) の「`initialize()`（`pre_start`）」）。`startWith(Initial, 0)` にタイムアウトが無いので、呼んでも張られるものは無い。どちらにせよ原典に無い呼び出しは足さない。
2. `SubscribeTransitionCallBack(spec.test_actor())` を送り、`expect_msg_within(Duration::from_secs(1), ...)` 相当で `CurrentState { fsm, state: State::Initial }` を受ける（`FSMTimingSpec.scala:26-27`）。
3. `spec.test_kit_mut().ignore_msg(|msg| matches!(msg.downcast_ref::<Transition<State>>(), Some(t) if t.from == State::Initial))` を登録する（`FSMTimingSpec.scala:29-31`）。`FraktorSpec` 自身には `ignore_msg`／`expect_no_message` の直接メソッドが無いため、いずれも `spec.test_kit_mut()` 経由で呼ぶ。`TestKit::expect_no_message(max)` は原典の `expectNoMessage(max)` と同じく `max` を dilate しない。原典の 2 つの形は別の長さを待つので、写し方を分ける：
   - `expectNoMessage(remainingOrDefault)`（ケース 1・2・3）：`within` の中なので `remainingOrDefault` は `remaining` と同じ。`spec.test_kit_mut().expect_no_message(spec.remaining())` と書く。
   - 引数なしの `expectNoMessage()`（ケース 4・5・6）：原典 `TestKit.scala:733-734` は `ExpectNoMessageDefaultTimeout.dilated`（`pekko.test.expect-no-message-default = 100ms`、`testkit/src/main/resources/reference.conf:26`）を待つ。scope の残りは待たない。`let settings = spec.test_kit_settings(); spec.test_kit_mut().expect_no_message(settings.dilated(settings.expect_no_message_default_timeout()))` と書く（`TestProbe::expect_no_message` の doc が示す形。testkit に引数なしの口は足さない）。ケース 4 の待ち時間の差は下表を参照。

時間の扱い（`dilated` と CI 揺れ対策）：

- 原典 `FSMTimingSpec.scala` に合わせ、`StateMachine` の遅延（`800ms`, `500ms`, `100ms`, `1ms`：`FSMTimingSpec.scala:207, 210, 216, 226, 231, 239, 243, 266, 268`）は `TestKitSettings::dilated` で伸ばす。一方 `StoppingActor` の `when(Initial, 200.millis)`（`FSMTimingSpec.scala:295`）は原典どおり dilate しない。
- `FraktorSpec::within_range(min, max)` は `max` のみ dilate し `min` は伸ばさない（原典 `TestKitBase.within(min, max)` と同一）。
- 発火の運搬は §3.1 の案 C（`#200` 型の `Executor` 期限索引＋`Clock`＋`await_envelope` の期限カット）を採る。1ms ポーリングスレッドとスレッド間起床遅延が無いので、実時間テストの CI 揺れを最小限に抑えられる。仮想時間（`ManualScheduler`）への置き換えは行わない（実時間の発火確認は Spec が担い、決定論的な境界・順序の網羅は §5 の PBT が `ActorSystem::set_clock` で担う）。

| # | 原典のケース | Rust のテスト名 | 移す／保留と具体的な写し方 |
|:---:|:---|:---|:---|
| 1 | receive StateTimeout | `receives_a_state_timeout` | 移す（§3.1）。`TestStateTimeout`（`when_with_state_timeout` で 800ms dilated）へ移り、`StateTimeout` で `Initial` へ戻る。`within(2s)` の内側で `within_range(500ms, 2s)` に `Transition(fsm, TestStateTimeout, Initial)` を受け、その後 `expect_no_message(spec.remaining())` |
| 2 | cancel a StateTimeout | `cancels_a_state_timeout` | 移す（§3.1）。`TestStateTimeout` へ移った直後に `Cancel` を送り、`within(1s)` 内で `Cancel` と `Transition(fsm, TestStateTimeout, Initial)` を受け、`expect_no_message(spec.remaining())`。通常メッセージ受信で状態タイマが取り消されること（I1）を見る |
| 3 | cancel a StateTimeout when actor is stopped | `cancels_a_state_timeout_when_the_actor_is_stopped` | 移す（§3.1）。`StoppingActor` は `initialize()` を呼ばず、`when_with_state_timeout(Initial, Some(200ms), ...)` で `context.stop(&context.self_ref()); Some(FsmState::stay())` を返す。`make_transition(stay())` が 200ms の状態タイマを張り、直後の `post_stop_with_context` の `terminate`（§11.3。#357 のあと、`Executor` の停止処理は FSM の期限を消さない）がそれを取り消す原典の構造（`FSMTimingSpec.scala:292-300`）をそのまま写す。`test_actor` が `DeadLetter` を購読し、`within(400ms)` で `expect_no_message(spec.remaining())`（I4） |
| 4 | allow StateTimeout override | `allows_a_state_timeout_override` | 原典は `forMax(Duration.Inf)` で状態タイマ（800ms dilated）を無効にする。最初の `within(400.millis)` はブロックの期限を設定し、無引数の `expectNoMessage()` が待つのは既定の 100ms dilated である（`FSMTimingSpec.scala:64–74,212–218`、`TestKit.scala:414–442,733–734`、`reference.conf:14,26`）。移植テストでは `within` と `expect_no_message` の両方に `state_timeout * 2` を渡す（`fsm_timing_spec.rs:411–425`）。既定の倍率 1 では約 1600ms 待つため、誤って張った 800ms のタイマによる `Initial` への遷移を `Cancel` の前に検出できる。この長い待ちは fraktor 独自の回帰検査で、原典との互換性の根拠からは外す（#326）。続く `within(1s)` では両方とも `Cancel` を送り、`Cancel` と `Transition(fsm, TestStateTimeout, Initial)` を順に受ける |
| 5 | receive single-shot timer | `receives_a_single_shot_timer` | 移す（§3.1）。状態関数内で `view.start_single_timer("tester", Message::new(Tick), dilated(500ms))` を張り、`within(2s)` 内側の `within_range(500ms, 1s)` で `Tick` と `Transition(fsm, TestSingleTimer, Initial)` を受け、既定の長さ（100ms dilated）の `expect_no_message` |
| 6 | resubmit single-shot timer | `resubmits_a_single_shot_timer` | 移す（§3.1）。`on_transition_with_view` の `Initial -> TestSingleTimerResubmit` で `view.start_single_timer("blah", Message::new(Tick), dilated(500ms))` を張り、発火時に同じ名前 `"blah"` で `Tock` を張り直す。`within(2.5s)` の内側で `within_range(500ms, 1s)` に `Tick`、続く `within(1s)` に `Tock` と `Transition(fsm, TestSingleTimerResubmit, Initial)`、最後に既定の長さ（100ms dilated）の `expect_no_message` |
| 7 | correctly cancel a named timer | —（#234 段 6 #257 の後。§1.4） | この issue では移さない（#257 後の後続 issue へ回す）。原典（`FSMTimingSpec.scala:237-251`）は `Tick` 処理の中で 1ms タイマ `"hallo"` を張り、`TestKit.awaitCond(context.asInstanceOf[ActorCell].mailbox.hasMessages, 1.second.dilated)`（`:240`）で印がメールボックスに積まれるのを待ってから取り消す。**この待ちが観察の中心なので、待ちを落として移すと、確かめる中身が別物になる。** アクターが自分のメールボックスを読む口（`mailbox.hasMessages`）が無いので今は写せない。ケース 8 と同じく、除外・作らない区分にはせず台帳は `total: 10, ported: 8, passing: 8, status: unported`（`verified_against` なし）のまま残す。代わりの確かめ（§5 P1 と §6 の Quint）は、正しさを補うための裏付けであって、台帳の件数には数えない（決定：`pr288-decisions.md` の 5・6）。**今の中身（2026-11-28）**：P1 のファイルはまだ無い（#314。§10.2）。今あるのは Quint だけで、不変条件 `staleNamedNeverFires` と、ケース 7 の形の決まった筋書きの run `cancelledTimerQueuedMarkDroppedTest`、再起動の run `restartInstanceIdDropsOldMarksTest` で見る（決定 6 の「裏付けの今の中身」） |
| 8 | not get confused between named and state timers | —（#234 段 6 #257 の後。§1.4） | この issue では移さない（#257 後の後続 issue へ回す）。外からの `suspend`／`resume` と `mailbox.hasMessages` が必要。ケース 7 と同じ扱いにする。除外・作らない区分にはせず、台帳は `total: 10, ported: 8, passing: 8, status: unported`（`verified_against` なし）のまま残す。代わりの確かめ（§5 P2 と §6 の Quint）は件数に数えない。**今の中身（2026-11-28）**：P2 のファイルはまだ無い（#314。§10.2）。Quint の run 2 本（遷移先が張らない原典の形と、張り直す形）と不変条件 `currentGenStateMarkIsLive` で見る（決定 5 の「裏付けの今の中身」） |
| 9 | receive and cancel a repeated timer | `receives_and_cancels_a_repeated_timer` | 移す（§3.1）。`view.start_timer_with_fixed_delay("tester", Message::new(Tick), dilated(100ms))` を張り、データ 4 から数えて 5 回 `Tick` を `FraktorSpec::receive_while`（2s）で受け（長さ 5）、0 で `cancel_timer("tester")` して `Initial` へ戻り、`within(500ms)` で `Transition(fsm, TestRepeatedTimer, Initial)` を受ける |
| 10 | notify unhandled messages | `notifies_unhandled_messages` | 移す（§3.2、§3.5）。`FraktorSpec::filter_events`（§3.5 の (a)。ブロックの中で `spec.within` と `spec.test_kit_mut().expect_msg` を呼ぶ必要があるため、`EventFilter` の関連関数ではなく `FraktorSpec` の口にする）に 2 本の `EventFilter::warning()`（`"unhandled event Tick in state TestUnhandled"` と `"unhandled event Unhandled(test) in state TestUnhandled"`、どちらも `with_source(fsm.path().to_string())`、`with_occurrences(1)`）を同時に張る（`with_source` の値が `publish_warning` の `log_source` と一致することは §3.2(b) に書いた。一致しなければ `occurrences` の照合で落ちるので、この 1 本で確かめられる）、`TestUnhandled`（`State` として送り `TestUnhandled` へ移る。`FSMTimingSpec.scala:149`）→ `within(3s) { Message::with_display(Tick)`（`TestUnhandled` の状態関数が未処理にする）→ `SetHandler`（`FsmState::stay().with_unhandled(...)`）→ `Message::with_display(Tick)`（`Unhandled(Tick)` を受信）→ `Message::with_display(Unhandled("test"))` → `Cancel`（`FsmState::goto(Initial).clear_unhandled()`）→ `expect_msg(Transition(fsm, TestUnhandled, Initial))` }` を実行する。原典の `fsm ! TestUnhandled` は `within` の外（`:149`）、`within(3.second)` の内側は `Tick` から遷移の受信まで（`:150-158`）なので、その順に写す |

### 1.3 対応表：ActorRefSpec（12 件）

原典のアクター群（`ReplyActor`, `WorkerActor`, `SenderActor`, `OuterActor`, `InnerActor` および失敗変種）は通常の `Actor` 実装として書く。HOCON の `pekko.actor.allow-java-serialization = on`（`ActorRefSpec.scala:122-125`）はケース 3〜5 のための設定であり写さない（§2.3）。

現行の `fraktor-rs` の生成モデル（`crates/actor/bundle/src/kernel/executor/executor_value.rs:1236-1330, 1591-1624`）を先に確認しておく：

- `ActorSystem::actor_of`／`actor_of_named`・`ActorContext::actor_of`／`actor_of_with_strategy` は**非同期**であり、即座に `ActorRef` を返して `SystemMessage::Create` を積む。
- `Create` の実行（`Executor::create_now`）は `UnwindCatcher` の下で `Props` factory と `Actor::pre_start` を呼び、panic すれば `FailureKind::Initialization`（原因名 `"ActorInitializationException"`）を発生させ、既定の監督戦略が `Error` ログを発行して `Directive::Stop` で停止・名前解放する。
- **`Props::new` クロージャの中から `system.actor_of`（や `WeakActorSystem::spawn_child`／`try_spawn_child`）を呼ぶと、`Executor::lend` の排他ロックがすでに保持されているため再入 panic（`"already borrowed: re-entrant or concurrent use"`）で壊れる。** したがって、アクターの**実行中**の入れ子生成（`pre_start` から作る子など）は `context.actor_of`／`context.actor_of_with_strategy` を使う。`WeakActorSystem` に `try_actor_of` という口は無い（`weak_actor_system.rs:77, 112` の `spawn_child`／`try_spawn_child`）。
- **外側と内側の監督の形（ケース 1）**：原典 `ActorRefSpec.scala:148-149` の `import system.actorOf` により、外側も内側も `/user` の子（兄弟）として作られる。原典では外側の `Props` の creator を処理するときに `system.actorOf(Props(...))` が呼ばれ、内側の `Create` がそこで積まれる（内側の `Create` が全体の先頭に積まれるわけではない）。Rust では外側の factory の中から `system.actor_of` を呼べない（上の再入 panic）。そこで**テストの本体が先に内側を `system.actor_of_named` で作り、その参照を外側の factory に閉じ込めてから外側を `system.actor_of_named` で作る**。こうすると両方 `/user` の子になり、両方の失敗がそれぞれ親 `/user` の `Create` 処理の中で起きる。積まれる順は原典と変わるが、`occurrences` の数え方には影響しない（失敗の扱いは `Create` ごとに独立している）。
  - レビュー H4 の直し方にある「`pre_start` での入れ子の子の生成」は、ケース 1 では採らない。内側を外側の子として `pre_start` で作ると、外側が失敗して suspend している間に内側の失敗が `entry.held` に保留され、外側の停止で捨てられる（`executor_value.rs:2901-2916`）。双方失敗の `occurrences = 2` が 1 になり、原典の監督の形とも変わる。
- **`pre_start` での入れ子の生成は、親が失敗しないケースだけに使う**：ケース 12（`ActorRefSpec.scala:466-473` の `context.actorOf`）と ActorRefSpec の説明用の親が使う。ケース 6・7（`ActorRefSpec.scala:367-377`、`:379-388`）は原典が**コンストラクタの中で `system.actorOf`** を呼ぶ形（内側は `/user` の兄弟）であり、ケース 1 と同じく「テストの本体が先に `nested`／`inner` を作り、参照を外側の factory に渡す」形で写す。親が失敗しないので、`pre_start` を使う理由が無い。

| # | 原典のケース | Rust のテスト名 | 移す／除外と具体的な写し方 |
|:---:|:---|:---|:---|
| 1 | not allow Actors to be created outside of an actorOf | `does_not_allow_actors_to_be_created_outside_of_an_actor_of` | 移す（13 の小ケースの写し方は下の §1.3.1。**直接の `new Actor` を `ActorCell.contextStack` で禁じる性質は作らない（オーナー決定。§1.5 決定 4）**）。1 つの `FraktorSpec` の中で、原典と同じ順に小ケースを続けて流す |
| 2 | insert its path in a ActorInitializationException | `inserts_its_path_in_an_actor_initialization_exception` | 移す（§3.4、§3.5）。factory が panic するアクターを `system.actor_of_named(props, "failingActor")` で起こし、`EventFilter::typed("ActorInitializationException").contains("/user/failingActor:").with_occurrences(1).intercept(spec.system_mut(), ...)` で包む（フィルタは 1 本だけなので、既存の `EventFilter::intercept`（`&mut ActorSystem` を取る形）で足りる）。原典と同じく、この文字列は原因の文面（`"pekko://ActorRefSpec/user/failingActor: exception during creation, root cause message: [...]"`）に当たる。原典の `intercept[java.lang.IllegalStateException]`（`:279-283`。`Promise` で呼び手まで届くこと）は、§1.3.1 の中4 の `promise_intercept` で写す。原因に文面が無い（`throw new IllegalStateException`。`:282`）ので、届く panic の文面は空であることを確かめる |
| 3 | be serializable using Java Serialization on local node | — | **除外（オーナー決定：直列化の設計まで延ばす。§1.5 決定 1）**。Java Serialization 固有 |
| 4 | throw an exception on deserialize if no system in scope | — | **除外（オーナー決定：直列化の設計まで延ばす。§1.5 決定 2）**。`JavaSerializer.currentSystem` 固有 |
| 5 | return EmptyLocalActorRef on deserialize if not present in actor hierarchy (and remoting is not enabled) | `returns_an_empty_local_actor_ref_for_a_path_that_is_not_in_the_hierarchy` | ケース本体を移す（バイト列往復は**直列化の設計まで延ばす（§1.5 決定 3）**）。`ReplyActor` を `"non-existing"` で作って `PoisonPill` で停止確認（`watch`＋`expect_msg_terminated`）した後、そのパス文字列を `ActorPath::from_string` → `system.resolve_actor_ref` で解決した参照について、`EmptyLocalActorRef` の 4 性質すべてを検証する：① `resolved.path() == stopped.path()`、② `system.is_actor_terminated(&resolved) == true`、③ メッセージ送信で返信が無く `DeadLetter`（`recipient.path() == resolved.path()`）が発行される（受け口は §1.3.2）、④ `watch(&resolved)` で `Terminated { existence_confirmed: false, .. }` が即座に届く（原典 `ActorRefSpec.scala:341-365`）。原典の `==`（`:363`）は、`(id, generation)` の等価の決まり（I8）に写し、上の 4 点を数に入れる（決定：`pr288-decisions.md` の 3）。原典の等価は「パスと uid」の比較（`ActorRef.scala:181-183`）なので、パスの一致（①）が最も近い代わりである |
| 6 | support nested actorOfs | `supports_nested_actor_ofs` | 移す（形を変えない）。原典（`ActorRefSpec.scala:367-377`）はコンストラクタ内で `system.actorOf`（親 `/user`）を呼ぶ。テストの本体が先に `nested` を `system.actor_of` で作り、その参照を外側の factory に渡す（§1.3 の「外側と内側の監督の形」と同じ。親は `/user` のまま）。外側は受けた任意のメッセージに `nested` を返す。`ask` で受けた `nested` が `a` と別参照（`a != nested`）であることを検証する。**この issue で移す。段 7b や後続へは回さない**（`pr288-decisions.md` の 6 件のどれも ActorRefSpec ケース 6 を延ばすとは言っておらず、延ばすと決めたのはケース 3・4・5 のバイト列と FSMTimingSpec のケース 7・8 だけである）。 |
| 7 | support advanced nested actorOfs | `supports_advanced_nested_actor_ofs` | 移す（形を変えない）。原典（`ActorRefSpec.scala:379-388`）は `OuterActor(system.actorOf(Props(new InnerActor)))` なので、ケース 6 と同じくテストの本体が先に `inner` を `/user` の子として作り、外側の factory に渡す。`OuterActor` が `InnerActor` へ `ActorRef::forward(&inner, message, context)`（`actor_ref_value.rs:101`。`ActorContext::forward` は `pub(crate)` なので `ActorRef::forward` を使う）で転送し、`ask` で `"innerself"`（`!= a`）、`a`（`== a`）、`"self"`（`== a`）、`"msg"`（`== "msg"`）を検証する |
| 8 | support reply via sender | `supports_reply_via_sender` | 移す。`SenderActor` が `"complex"`／`"simple"` と `"complex2"`／`"simple"` の 2 巡を送り、`ReplyActor` と `WorkerActor`（`1s` を `TestKitSettings::dilated` で sleep）の応答で `TestLatch(4)` が 2 巡とも満ちることを確認し、最後に `system.stop` する |
| 9 | support actorOfs where the class of the actor isn't public | `supports_actor_ofs_where_the_type_of_the_actor_is_not_public` | 移す（形を変える。対応表 §2.3）。テストファイル内の非公開モジュール `mod non_public` に非公開のアクター型を置き、公開関数 `create_props() -> Props` 経由で `system.actor_of` し、`"pigdog"` を送って同じ文が返ることを確認し `system.stop` する |
| 10 | stop when sent a poison pill | `stops_when_sent_a_poison_pill` | 移す。`ask(5)` と `ask(0)` の後に `"PoisonPill"`（または定数）を送り、`"five"` と `"null"` の 2 返信が届いてから停止することを `watch`＋`TestKit::expect_msg_terminated`（または `TestProbe::expect_msg_terminated_within`）で確認する |
| 11 | restart when Kill:ed | `restarts_when_killed` | 移す。原典（`ActorRefSpec.scala:442-463`）の `filterException[ActorKilledException]`（`testkit/package.scala:50-51`）に合わせ、`EventFilter::typed("ActorKilledException").intercept(spec.system_mut(), ...)` で包む（フィルタ 1 本なので既存の `EventFilter::intercept` を使う）。ブロックの中で `TestLatch` を待つ処理は `spec.system_mut()` を通さないので、借用は衝突しない。親が `OneForOneStrategy(max_nr_of_retries = 2, within = 1s)` を持ち、子へ `Kill` を送って子の `pre_restart`・`post_restart` が `TestLatch(2)` を 5s 以内に満たすことを確認する |
| 12 | be able to check for existence of children | `can_check_for_the_existence_of_children` | 移す（§3.3）。親 `"parent"` が `pre_start` で子 `"child"` を作り、受けた名前に対し `context.child(name).is_some()` を返す。`ask("child") == true`、`ask("whatnot") == false` を確認する |

### 1.3.2 `DeadLetter` をテストから受け取る形（ケース 5 の ③）

ケース 5 の ③ は「メッセージ送信で返信が無く `DeadLetter` が発行される」ことを見るが、受け口を設計に書いていなかった（答え合わせの指摘）。実物に口があるので、次の形で書ける（`crates/actor/bundle/tests/function_ref_spec.rs:265`、`actor_with_bounded_stash_spec.rs:143` と同じ形を使う）。

```rust
// ActorRefSpec ケース 5（crates/actor/bundle/tests/actor_ref_spec.rs）
let test_actor = spec.test_actor();                       // FraktorSpec::test_actor(&self) -> ActorRef
spec.system().event_stream()
  .subscribe(Some(test_actor.clone()), EventClass::of::<DeadLetter>())   // Pekko の eventStream.subscribe(testActor, classOf[DeadLetter])
  .expect("subscribe to DeadLetter");
// … stopped を PoisonPill で止め、resolved を解決する …
resolved.tell("hallo", test_actor.clone());
let dead = spec.expect_msg_type::<DeadLetter>();          // TestKit の expectMsgType[DeadLetter]
assert_eq!(dead.recipient().path(), resolved.path());     // 宛先が解決した参照であること（DeadLetter::recipient() -> &ActorRef、dead_letter.rs:63）
```

- `FraktorSpec::system()`（`fraktor_spec.rs:106`）は `&ActorSystem` を返すので、`system_mut()` を使う前後でも購読を張れる。`EventClass::of::<DeadLetter>()`（`event_class.rs:39`）で型で購読するのは原典の `classOf[DeadLetter]` と同じ。`FraktorSpec::expect_msg_type::<DeadLetter>()`（`fraktor_spec.rs:151`）は `TestKit::expect_msg_type`（`test_kit_value.rs:196`）をそのまま使う。`DeadLetter` は `message()`・`sender()`・`recipient()` を持つ（`dead_letter.rs:53,58,63`）。
- **`DeadLetter` の `recipient()` が `resolved.path()` と等しいこと**を見る。③ の残り（返信が無いこと）は、その後に `spec.test_kit_mut().expect_no_message(spec.remaining())` を置いて確かめる。
- この口は実物にある（`function_ref_model_test.rs:227` など 6 か所で同じ購読をしている）ので、**「確かめない」ではなく書く**。

### 1.3.1 ActorRefSpec ケース 1 の 13 の小ケース

原典の小ケースは 2 つの性質を同時に見ている。

- **Rust で作れない性質**：`trait Actor` のコンストラクタが `ActorCell.contextStack`（`Actor.scala:500-506`、`ActorCell.scala:640-659`）を見て、`actorOf` の外で直接 `new` された `Actor` を `ActorInitializationException` で拒む。小ケース 1 はこれだけを見る。小ケース 2〜12 の `Failing*` の失敗の原因も、すべてコンストラクタの中の `val fail = new InnerActor`（`ActorRefSpec.scala:89, 98, 109, 118`）、または creator の中の 2 回目の `new`（`:259`）である。Rust の `Actor` は構造体に付けるトレイトなので、値を作るときにセルも検査も通らない。この性質は作らない（オーナー決定。§1.5 決定 4）。Pekko がこの禁止で守る「文脈の無いアクターが動かない」は、Rust では `actor_of` を通らないと動けないことで成り立つ。
- **Rust で写せる性質**：初期化に失敗したアクターごとに `ActorInitializationException` のエラーログが 1 件出る（`occurrences = 1`／`2`）。失敗の原因の文面がそのログに残る（小ケース 13）。**失敗そのものが呼び手まで届く**（原典の `promiseIntercept`／`wrap`）。失敗のあとも系は壊れず、次の生成が普通に動く（`contextStackMustBeEmpty()`）。

写し方：失敗の原因は「直接の `new`」の代わりに **`Props` の factory の中の panic** で起こす（オーナー決定：`pr288-decisions.md` の 4。前例：`classOf` → クロージャ）。panic の文面は原典の `contextStack` の文面（`Actor.scala:502-504` の `"You cannot create an instance of [...] explicitly using the constructor (new). ..."`）をテスト側の定数にして使う。Rust には継承が無いので、`FailingOuterActor` と `FailingInheritingOuterActor`、`FailingInnerActor` と `FailingInheritingInnerActor` は同じ形になる。内側と外側の作り方は §1.3 の「外側と内側の監督の形」に従う。各小ケースは `EventFilter::typed("ActorInitializationException").with_occurrences(n).intercept(spec.system_mut(), ...)` で包む。

**失敗を呼び手まで届ける（原典の `Promise` の写し）**：原典は `promiseIntercept(f)(to)`（`ActorRefSpec.scala:128-137`）で creator の中で例外を捕まえて `Promise` を失敗させ、`wrap`（`:139-144`）がテストのスレッドで `Await.result` して受け取り、挙げ直す。Pekko の `actorOf` も参照を先に返すので、「参照を先に返すから呼び手は受け取れない」は原典にも当てはまり、原典は `Promise` で越えている。Rust でも同じことをする。

```rust
// crates/actor/bundle/tests/actor_ref_spec.rs（テスト側のヘルパ）
fn promise_intercept(tx: std::sync::mpsc::Sender<String>, make: impl FnOnce() -> Props) -> Props {
  // 原典 promiseIntercept：creator の中で失敗を捕まえて送り、そのまま投げ直す。
  // 投げ直した panic は今の Create の捕捉（executor_value.rs:1605-1624）にそのまま届き、
  // エラーログの件数も Terminated も今の設計のまま変わらない。
  Props::new(move || {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(make)) {
      | Ok(props) => {
        let _ = tx.send(String::new());
        props
      },
      | Err(payload) => {
        let text = panic_text(&payload); // &str / String を取り出す
        let _ = tx.send(text.clone());
        std::panic::resume_unwind(payload)
      },
    }
  })
}
```

- `FraktorSpec` は `UnwindCatcher` を入れており（`fraktor_spec.rs:87`）、`resume_unwind` で投げ直した panic は今の `Create` の捕捉に届く。エラーログの件数・`Terminated`・名前の解放は、panic を直接上げたときと同じになる。
- テストは `spec.system_mut().run_until_idle()` のあとに `rx.recv_timeout(..)` を読み、失敗が届いたこと（空でない文面）と、小ケース 13・ケース 2 では文面そのものを確かめる。
- 小ケース 2 の「外側の creator の中の入れ子」は、原典では内側の匿名アクターに `Promise` を渡している（`:158` の `wrap(result => ...)` が `result` を束縛し、`:160` の `promiseIntercept(...)(result)` がそれを使う。`:158-162` が 1 つの式）。Rust では外側の factory が内側を作る工程もテスト側にあるので、外側の factory から直接送る。
- **届く失敗の種類**：小ケース 2〜12 では、原典の `intercept[ActorInitializationException]` の代わりに届くのが factory の panic（`ActorInitializationException` ではない）になる。この点だけは写せない（決定 4 の「factory の中の panic に写す」に含まれる）。**それ以外（届くこと自体）は原典どおりに写すので、伺わずに数に入れる。**

| 小ケース | 原典の行 | 原典の形 | 原典の `occurrences` | `Promise` を渡す先（原典） | Rust の形 |
|:---:|:---|:---|:---:|:---|:---|
| 1 | `:150-152` | `actorOf` の外の `new Actor` | （フィルタ無し） | 無し | **作らない**（オーナー決定。§1.5 決定 4） |
| 2 | `:156-166` | 外側のコンストラクタの中の `new Actor` | 1 | 入れ子の匿名のアクター（`wrap(result => actorOf(Props(new Actor { val nested = promiseIntercept(...)(result) ... })))`。`:158-162`。`result` は `:158` の `wrap` が束縛する） | 外側の factory が `promise_intercept` の中で panic。内側は作らない。届いた失敗があることを確かめる |
| 3 | `:168-175` | `FailingOuterActor(actorOf(InnerActor))` | 1 | 外側（`:171`） | 内側は正常、外側の factory が panic。届いた失敗があることを確かめる |
| 4 | `:177-184` | `OuterActor(actorOf(FailingInnerActor))` | 1 | 内側（`:180`） | 内側の factory が panic、外側は正常。届いた失敗があることを確かめる |
| 5 | `:186-193` | `FailingInheritingOuterActor(actorOf(InnerActor))` | 1 | 外側（`:189`） | 小ケース 3 と同じ形 |
| 6 | `:195-203` | `FailingOuterActor(actorOf(FailingInheritingInnerActor))` | 2 | 内側（`:199`） | 内側と外側の両方の factory が panic。届いた失敗があることを確かめる（両方あればよい） |
| 7 | `:205-213` | `FailingInheritingOuterActor(actorOf(FailingInheritingInnerActor))` | 2 | 内側（`:209`） | 小ケース 6 と同じ形 |
| 8 | `:215-223` | `FailingInheritingOuterActor(actorOf(FailingInnerActor))` | 2 | 内側（`:219`） | 小ケース 6 と同じ形 |
| 9 | `:225-234` | `OuterActor(actorOf(new InnerActor { val a = new InnerActor }))` | 1 | 内側の本文（`:229`） | 小ケース 4 と同じ形。届いた失敗があることを確かめる |
| 10 | `:236-244` | 小ケース 6 と同じ式（原典の重複） | 2 | 内側（`:240`） | 小ケース 6 と同じ形（原典に合わせて重複のまま流す） |
| 11 | `:246-253` | `OuterActor(actorOf(FailingInheritingInnerActor))` | 1 | 内側（`:249`） | 小ケース 4 と同じ形。届いた失敗があることを確かめる |
| 12 | `:255-263` | `OuterActor(actorOf({ new InnerActor; new InnerActor }))` | 1 | 内側の本文（`:259`） | 小ケース 4 と同じ形（2 回目の `new` が失敗する形）。届いた失敗があることを確かめる |
| 13 | `:265-274` | `OuterActor(actorOf(throw new IllegalStateException("Ur state be b0rked")))` | 1 | 内側の本文（`:268-270`） | 内側の factory が `panic!("Ur state be b0rked")`。フィルタを `with_message("Ur state be b0rked")` で絞る。原典の `logFailure` の文面は原因の `getMessage` そのもの（§3.4）なので、完全一致で原典の `getMessage should ===("Ur state be b0rked")` と同じことを確かめられる。**届いた panic の文面も `"Ur state be b0rked"` に完全一致すること**を確かめる（原典 `:271`） |

各小ケースのあとに、原典の `intercept[ActorInitializationException]` と `contextStackMustBeEmpty()` の代わりとして次を確かめる。

- **失敗が呼び手まで届いている**：上の `promise_intercept` の受け口が、空でない文面を受け取っている（小ケース 13・ケース 2 は文面の完全一致）。
- 失敗したアクターは監督に止められている：作る前に `watch` しておき、`expect_msg_terminated` で `Terminated` を受ける。失敗しなかった側（小ケース 3 の内側、小ケース 4 の外側など）は止まっていない（`system.is_actor_terminated(&r) == false`）。
- 名前が空いている：失敗したアクターと同じ名前で、正常なアクターを `system.actor_of_named` で作り直せる（`ActorRefSpec` の `ReplyActor` を使い、`ask` に返事が返る）。原典の `contextStackMustBeEmpty()`（`:154`）はこれで代える。

**main と原典での確認（#427、main `c3641762`・Pekko v2.0.0、2026-12-06）**：この節の原典の行は、上の表も含めて `ActorRefSpec.scala`・`Actor.scala:500-506`・`ActorCell.scala:640-659` と合う（2 回目の `new` の行だけ `:257` と書き違えていたので `:259` に直した）。移したテスト（`crates/actor/bundle/tests/actor_ref_spec.rs` の `does_not_allow_actors_to_be_created_outside_of_an_actor_of`）は、小ケース 2〜13 を流す。この節と §1.3 の設計とは、主に次の点で形が違う。確かめる中身（パスごとの失敗の件数、呼び手へ届くこと、停止、名前の解放）は変わらない。

- 小ケース 3〜12 の外側は、内側の参照を持たずに `/user` の下に作る（`make_case_actor`。失敗しない側は `ReplyActor`）。内側の参照を外側に渡すのは小ケース 13 だけ（`forwarding_outer_props`）。
- 形が同じ小ケース 6・7・8・10 をまとめて先に流すので、小ケース 9 は 10 のあとに流れる（原典の順と違うが、どの小ケースも独立している）。
- `promise_intercept` は `Props` ではなくアクターを作る関数を受け、成功した値を包んで返す（`actor_ref_spec.rs` の `promise_intercept<F, A>` と `InterceptedActor`）。
- 件数は `EventFilter::intercept` ではなく、`EventSinkRegistry` の `arm`／`matched` で数える。あわせて `Error` を購読して、失敗したアクターのパスごとに 1 件、失敗しなかった側は 0 件であることも確かめる（`check_initialization_case`）。
- `Terminated` は `expect_msg_terminated` ではなく、`Error` と一緒に `receive_while` で受ける（2 つの順が決まっていないため）。

この節の本番の行（`executor_value.rs:1605-1624`、`fraktor_spec.rs:87`）は `53014ed` のものである。main `c3641762` では、`Create` の捕捉は `crates/actor/kernel/src/kernel/executor/executor_value.rs` の `create_now`（`:5521`）、`UnwindCatcher` は `crates/actor-testkit/bundle/src/fraktorspec/fraktor_spec.rs:140` にある。

### 1.4 `#234` 段 6（`#257`）を前提にするケース（FSMTimingSpec ケース 7・8）

> **2 件とも #2486 で移した。** FSM が名前付きタイマを自分で系のスケジューラへ頼むので、印は Pekko と同じく、状態関数がまだ動いている間にメールボックスへ届く。移した 2 件はスレッドの上で動き、原典の待ちを残している。テストは、`MessageQueueFactory` で FSM へ渡した待ち行列の長さを見る。FSM を止めるときは親を失敗させ、親の監督が `Resume` と答えると動き出す。どちらも公開 API なので、メールボックスを読む口は要らなかった。この節の残り、§1.5 の決定 5・6、§1.2 の 2 件の行は、待っていた理由の記録である。

決定（`pr288-decisions.md` の 5・6）により、FSMTimingSpec のケース 7 とケース 8 は**どちらも `#257` の後へ延ばす**。扱いを両方で同じにする。

- **ケース 8**（`FSMTimingSpec.scala:115-129`、`:262-277`）は、FSM を外部から `suspend` した間に名前付きタイマ（1ms）と状態タイマ（`forMax(1ms)`）の両方の期限が来てメールボックスへ積まれ、`resume` の後に名前付きタイマ `Tock` が先に処理されて状態タイマをキャンセルし、続いて届く古い `StateTimeout` の印が捨てられることを見る。テストが依存する「セルの外からの `suspend`／`resume`」と「`mailbox.hasMessages` の観測口」は [Issue #234](https://github.com/fraktor-io/fraktor-rs/issues/234) 段 6（[Issue #257](https://github.com/fraktor-io/fraktor-rs/issues/257)）の実装範囲である。
- **ケース 7**（`FSMTimingSpec.scala:102-113`、`:237-251`）は、1ms のタイマ `"hallo"` を張り、`TestKit.awaitCond(context.asInstanceOf[ActorCell].mailbox.hasMessages, 1.second.dilated)`（`:240`）で印がメールボックスに積まれるのを待ってから取り消す。この待ちが観察の中心なので、待ちを落として移すと確かめる中身が別物になる。アクターが自分のメールボックスを読む口が無い点がケース 8 と同じである。
- 世代分離そのものは [PR #275](https://github.com/fraktor-io/fraktor-rs/pull/275) および本設計 §3.1（`state_generation` と `named_timer_generation` の分離）で kernel に入る。
- ケース 7・8 は除外（`cases.excluded`）にも作らない区分（`cases.not_built`）にもしない。台帳の `FSMTimingSpec` ノードは `status: unported`、`cases.total: 10, ported: 8, passing: 8`、`verified_against` なしのまま残し、**`#257` 完了後にケース 7・8 を移植する後続 issue を切る**（[Issue #194](https://github.com/fraktor-io/fraktor-rs/issues/194) の `LocalActorRefProviderSpec`・後続 [Issue #265](https://github.com/fraktor-io/fraktor-rs/issues/265) および [Issue #200](https://github.com/fraktor-io/fraktor-rs/issues/200) の `ReceiveTimeoutSpec` ケース 9 と同一の運用）。後続 issue には「`#257` で戻して数に入れる」と書く（決定の「延ばすものは、台帳と PR の本文にどの段で戻すかを書く」）。
- 代わりの裏付け（§5 P1・P2、§6 の Quint `staleNamedNeverFires`・`currentGenStateMarkIsLive` と決まった筋書きの run。今の中身は決定 5・6 の「裏付けの今の中身」）は、`#257` を待つ間に世代分離と印の破棄の正しさを支えるためのもので、**ケース 7・8 の移植の代わりに数には入れない**。
- 残る 20 件は `#234` 段 6 に依存しない。

### 1.5 決定（作れないもの・延ばすもの。オーナーの判断）

`docs/guides/porting-rules.md` の伺う基準（「Pekko どおりに写せるものは伺わずに写す。伺うのは Rust で同じ振る舞いを作れず、数から外す・弱めるときだけ」）に従い、6 件を上長とオーナーへ伺った。**6 件とも答えが出ている**（`pr288-decisions.md`）。以下は決定の内容と、原典・実物で確かめた裏付けである。この設計の段では台帳へは書かない。

| 項 | 決定 | 反映先 |
|:---:|:---|:---|
| 1・2・3 のバイト列往復（ActorRefSpec ケース 3・4・5 の直列化の部分） | **直列化の設計まで延ばす。** #190 の群 7 と同じ扱いで、今は数に入れない。直列化の段で `PrimitivesSerializationSpec` とまとめて設計する | §1.3（ケース 3・4 は除外、ケース 5 はバイト列を延ばして 4 性質を移す）、§8 |
| 3 の `==`（`EmptyLocalActorRef` との等しさ） | **`(id, generation)` の等しさの決まりに写し、代わりの 4 つの確かめで数に入れる** | §1.3 ケース 5、§4 I8 |
| 4 の小ケース 2〜12 | **数に入れる。**構築子の失敗は factory の中の panic に写す（前例：`classOf` → クロージャ の 2 問目でオーナー承認済み） | §1.3.1 |
| 4 の小ケース 1（`ActorRefSpec.scala:150-152`、`actorOf` の外で直接 `new Actor` すると拒む） | **作らない**（JVM 固有の除外。分類は「対象が Rust に無い（言語の違い）」） | §1.3.1 小ケース 1、§8 台帳 |
| 5・6（FSMTimingSpec ケース 8、ケース 7 のメールボックス待ちの省略） | **`#257` の後に延ばす。**`#257` が入ったら戻して数に入れる。台帳と PR の本文に、どの段で戻すかを書く | §1.2 ケース 7・8、§1.4、§8 台帳 |

- 小ケース 1 を作らない理由（決定の文面）：Pekko がこの禁止で守る「文脈の無いアクターが動かない」は、Rust では `actor_of` を通らないと動けないことで成り立つ。「作った時点で失敗」まで写すと、全アクターの書き方が変わる。
- **「届く失敗の種類」**（小ケース 2〜12 で `ActorInitializationException` ではなく factory の panic が届く）は、決定の 4「構築子の失敗は factory の中の panic に写す」に含まれる。**届くこと自体は中4 のとおり原典どおりに写す。**
- **ActorRefSpec ケース 6（`support nested actorOfs`）はこの issue で移す（決定の対象外）。** `pr288-decisions.md` の 6 件はどれもケース 6 を延ばすとは言っていない（延ばすのは 3・4・5 のバイト列と FSMTimingSpec のケース 7・8）。段 7b へ回す決定も記録も無いので、設計の「移す」（§1.3）を正とする。形は §1.3 の「外側と内側の監督の形」で原典どおり（内側は `/user` の兄弟）に写せる。

#### 決定 1：ActorRefSpec ケース 3（`be serializable using Java Serialization on local node`）を直列化の設計まで延ばす

- **原典の行**：`actor-tests/src/test/scala/org/apache/pekko/actor/ActorRefSpec.scala:288-317`
- **作れない理由**：`java.io.ObjectOutputStream`／`ObjectInputStream` と `JavaSerializer`（`ActorRef.writeReplace` → `SerializedActorRef` → `readResolve`）という JVM 固有の直列化機構そのものを検査しており、Rust に対応する仕組みが無い。
- **原典の Serialization 経路の調査結果（grep 実測）**：
  - `actor-tests/src/test/scala/org/apache/pekko/serialization/PrimitivesSerializationSpec.scala`：`ActorRef`／`SerializedActorRef`／`serializedActorPath` の検査は **0 件**（`Long`/`Int`/`Boolean`/`String`/`ByteString` のプリミティブのみ）。
  - `actor-tests/src/test/scala/org/apache/pekko/serialization/SerializeSpec.scala:520-537`：`"serialize DeadLetterActorRef"` があるが、これも同じ `ObjectOutputStream`／`ObjectInputStream`＋`JavaSerializer.currentSystem.withValue` の JVM 固有検査であり、一般の `LocalActorRef` の非 Java 直列化経路ではない。
  - `remote/src/test/scala/org/apache/pekko/remote/serialization/MiscMessageSerializerSpec.scala:91, 112, 152-160` および `SerializationTransportInformationSpec.scala:39-40, 63-64, 115`：protobuf ベースの `MiscMessageSerializer` と `Serialization.serializedActorPath` による `ActorRef` 直列化検査は `pekko-remote` モジュール側に置かれており、`actor-tests`（`pekko-actor`）の範囲外である。
  - なお原典の本体 `actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:445-462` の `SerializedActorRef` の実体は、`Serialization.serializedActorPath(actorRef)` のパス文字列を保存し、`readResolve` で `provider.resolveActorRef(path)` を呼ぶだけである。
- **Rust で代わりに確かめること**：`SerializedActorRef` の非 JVM な本質である「パス文字列を経由した解決（`ref.path().to_string()` → `ActorPath::from_string` → `ActorSystem::resolve_actor_ref`）で同一の生存中 `ActorRef` が返ること」は、既存の `crates/actor/bundle/tests/local_actor_ref_provider_spec.rs:92-95` と `crates/actor/bundle/src/kernel/actor_ref/actor_ref_value_test.rs` で確かめている。
- **扱い**：この issue では数に入れず、直列化の設計の段で戻す。台帳には直列化の設計まで未移植として残す（「直列化が入ったら見直す」の但し書きつき。前例：FunctionRefSpec の「not be found」の Java 直列化による除外、`ledger/nodes.yaml:3008-3011`）。

#### 決定 2：ActorRefSpec ケース 4（`throw an exception on deserialize if no system in scope`）を直列化の設計まで延ばす

- **原典の行**：`actor-tests/src/test/scala/org/apache/pekko/actor/ActorRefSpec.scala:319-339`
- **作れない理由**：`JavaSerializer.currentSystem`（スレッドローカル `DynamicVariable`）を設定せずに `ObjectInputStream.readObject` したときの `IllegalStateException` を検証する JVM 固有のケースである。Rust の `ActorSystem::resolve_actor_ref(&self, path: &ActorPath)` は `&ActorSystem` を型で必須としており、「系がスコープに無い状態で解決する」こと自体が型上作れない。
- **Rust で代わりに確かめること**：型システムにより静的に排除される（動的な代替テストは無い）。
- **扱い**：ケース 3 と同じく、直列化の設計の段で戻す。同じ但し書きを付ける。

#### 決定 3：ActorRefSpec ケース 5 のバイト列往復を直列化の設計まで延ばし、`EmptyLocalActorRef` 同士の等価は `(id, generation)` の決まりに写す

- **原典の行**：`actor-tests/src/test/scala/org/apache/pekko/actor/ActorRefSpec.scala:341-365`（バイト列往復は `:344-354, 361-363`、`EmptyLocalActorRef` の `===` 等価比較は `:363`）
- **作れない理由**：`SerializedActorRef` を `ObjectOutputStream`／`ObjectInputStream` でバイト列化する部分は JVM 固有で作れない。また解決結果同士を `==` で比較する部分は、所有権モデルの決定により `fraktor-rs` の `ActorRef` の等価性が `(id, generation)` で決まり（I8）、未存在パスの解決ごとに別 id が採番される仕様と両立しない。
- **Rust で代わりに確かめること**：ケース本体は移し、停止済みの `"non-existing"` のパスを `ActorPath::from_string` → `ActorSystem::resolve_actor_ref` で解決した参照に対し、`EmptyLocalActorRef` の 4 つの観測可能な振る舞い（① `path` 一致、② `is_actor_terminated == true`、③ メッセージ送信で返信せず `DeadLetter`（`recipient.path() == ref.path()`）を発行、④ `watch` で `Terminated(existence_confirmed = false)` を即時返却）をすべて検証する。
- **扱い**：バイト列往復（`:344-354, 361-363`）は決定 1・2 と同じく直列化の設計の段で戻す。`==`（`:363`）は `(id, generation)` の等価の決まりに写し、上の 4 点を数に入れる。原典の等価（`ActorRef.scala:181-183`）は「パスと uid」の比較なので、①が最も近い代わりである。

#### 決定 4：ActorRefSpec ケース 1 の直接 `new Actor` 禁止（`ActorCell.contextStack` 検査）の小ケース

- **原典の行**：`actor-tests/src/test/scala/org/apache/pekko/actor/ActorRefSpec.scala:148-263`（サブケース 1：`:150-152`、サブケース 2〜12：`:156-263`。原典の検査本体は `Actor.scala:500-506`・`ActorCell.scala:374-376, 640-659` の `ThreadLocal` `contextStack`）
- **作れない理由**：Pekko では `trait Actor` のコンストラクタが `ActorCell.contextStack` を検査し、`actorOf` の外での `new Actor`（サブケース 1）だけでなく、コンストラクタ内で別の `Actor` を直接 `new` する行為（サブケース 2〜12 の `FailingOuterActor`・`FailingInnerActor` 等にある `val fail = new InnerActor` および `{ new InnerActor; new InnerActor }`）もすべて `ActorInitializationException` で禁止する。Rust では `Actor` は通常の構造体に実装するトレイトであり、構造体値の構築時にセルも自己参照も作られず、`contextStack` のようなコンストラクタフックを置けないため、直接値構築そのものを禁止する性質（サブケース 1〜12 の `contextStack` 検査）は作れない。
- **Rust で代わりに確かめること**：小ケース 1 は作らない（決定）。小ケース 2〜12 は、失敗の原因（直接の `new`）を `Props` の factory の中の panic に置き換え、それ以外は原典どおりに写す（§1.3.1 の表）。確かめるのは次のとおり：① 失敗したアクターごとに `ActorInitializationException` のエラーログが出て、監督が止める（`Terminated` を受ける）、② 外側だけ・内側だけの失敗は `occurrences = 1`、両方の失敗（小ケース 6・7・8・10）は `occurrences = 2`、③ 小ケース 13 で根の原因の文面 `"Ur state be b0rked"` がログの文面に完全一致で残る、④ **失敗が呼び手まで届く（`promise_intercept`。中4）**、⑤ 失敗のあとに同じ名前で正常なアクターを作り直せて返事が返る（`contextStackMustBeEmpty()` の代わり）。
- **代わりの失敗の種類**：小ケース 2〜12 で届くのは `ActorInitializationException` ではなく factory の panic である。これは決定の「構築子の失敗は factory の中の panic に写す」に含まれる。それ以外は原典どおりなので、伺いは残っていない。

#### 決定 5：FSMTimingSpec ケース 8 を `#234` 段 6（`#257`）の後へ回す

- **原典の行**：`actor-tests/src/test/scala/org/apache/pekko/actor/FSMTimingSpec.scala:115-129`、`:262-277`
- **今移せない理由**：外からの `ActorRefWithCell.suspend()`／`resume()` と `mailbox.hasMessages` の観測口が未実装であり、それらは [Issue #234](https://github.com/fraktor-io/fraktor-rs/issues/234) 段 6（[Issue #257](https://github.com/fraktor-io/fraktor-rs/issues/257)）の範囲である。
- **決定と扱い**：`#257` の後に延ばす。`#257` が入ったら戻して数に入れる。除外・作らない区分にはせず、台帳 `cases.total: 10, ported: 8, passing: 8, status: unported` のまま残し、#257 完了後の後続 issue で移植する（§1.4）。
- **代わりの裏付け**：名前付きタイマ受信時の状態タイマキャンセルと世代分離は、単体テスト・PBT（P1・P2：手動時計 `ActorSystem::set_clock` でメールボックス滞留順序を確定的に再現）・Quint（`crates/actor/kernel/specs/interface/fsm_timing_contract.qnt`）で先行検証する。ただしこれは裏付けであり、ケース 8 を今数に入れる理由にはしない。
- **裏付けの今の中身（#341、2026-11-28）**：P1・P2 のファイルはまだ無い（#314。§10 の申し送り）。今あるのは Quint だけで、ケース 8 の道は決まった筋書きの run 2 本（`namedTimerMarkCancelsStateTimerTest`：遷移先が張らない原典の形、`namedMarkRearmDropsOldStateMarkTest`：遷移先が張り直す形）と、滞留した印を見る不変条件 `currentGenStateMarkIsLive` で見る。名前付きの印で世代を進め忘れる変異（M05）は、この 3 つのどれでも落ちる（§6.5）。前の版は確率でしか捕まえなかった（1 本の trace あたり 0.02〜0.03%）。本番の `fsm.rs:965` のガードがある形（変異 G1M05）でも、不変条件と run 2 本は M05 を落とす。ただし原典の形の run が落ちるのは、`.expect` に入れた `invariant`（滞留した印を見る `currentGenStateMarkIsLive`）のためで、古い印の受理はガードが落とすので起きない。

#### 決定 6：FSMTimingSpec ケース 7 も `#257` の後へ回す

- **原典の行**：`actor-tests/src/test/scala/org/apache/pekko/actor/FSMTimingSpec.scala:102-113`（テスト本体）、`:237-251`（`when(TestCancelTimer)`、滞留待ちは `:240` の `TestKit.awaitCond(context.asInstanceOf[ActorCell].mailbox.hasMessages, 1.second.dilated)`）
- **同じ形で作れない理由**：原典は状態関数の中で 1ms タイマを張り、その印がメールボックスに入るまで待ってから `cancelTimer` する。fraktor-rs には、アクターが自分のメールボックスの滞留を見る口が無い（`mailbox.hasMessages` は #257 の範囲で、ケース 8 と同じ）。
- **決定と扱い**：待ちを落とした形で今写すと、原典が確かめる「すでに届いた印が捨てられる」を通らないために確かめる中身が別物になる（案 C では、期限の検査は `Executor` の `run_one`／`run_until_idle` の境目と `await_envelope` の前後で走るので、状態関数が走っている間に印がメールボックスへ入ることは無い）。そこでケース 8 と同じく `#257` の後に延ばす。台帳は `ported: 8, passing: 8`（§1.2、§1.4）。
- **代わりの裏付け**：「滞留した古い印は取り消し・張り直しのあとに捨てられる」と「古い印は再起動のあとに捨てられる」は、§5 P1 の決まった手順（手動時計で期限を過ぎさせ、`Cancel` が処理される前に印を積ませる）と §6 の Quint（`staleNamedNeverFires`）で確かめる。ただしこれは裏付けであり、ケース 7 を今数に入れる理由にはしない。
- **裏付けの今の中身（2026-11-28）**：P1 のファイルはまだ無い（#314）。Quint には不変条件 `staleNamedNeverFires` に加えて、ケース 7 の形（印が積まれたあとに取り消し、同じ名前で張り直し、古い印が届く）の決まった筋書きの run `cancelledTimerQueuedMarkDroppedTest` と、再起動の run `restartInstanceIdDropsOldMarksTest` がある（§6.3）。

## 2. fraktor-rs の現状（`main` `53014ed` 基準）

[PR #275](https://github.com/fraktor-io/fraktor-rs/pull/275)（#181）および [PR #283](https://github.com/fraktor-io/fraktor-rs/pull/283)（#200 `ReceiveTimeoutSpec`）がマージ済みの `main`（`53014ed`）の実物を確認した。

### 2.1 FSM・タイマ・TestKit 側

| 原典の本体 | fraktor-rs の現状（実物確認済み） |
|:---|:---|
| `FSM` の状態遷移（`goto`, `stay`, `using`, `replying`, 通知, 購読） | ある（`crates/actor/bundle/src/kernel/actor/fsm.rs`、`fsm_state.rs`、`fsm_view.rs`）。ただし `Fsm<S, D>` の境界は `S: Clone + PartialEq + Send + Sync + 'static` で `Display`/`Debug` 境界は無い。`FsmView<S>` は 9 ファイル 27 箇所で型注釈付きで使われている |
| FSM のタイマの表、世代、状態タイマのスロット | **`#[cfg(feature = "test-support")]` の下にだけある**（`fsm.rs:106-111`、`test_support/fsm_handle.rs`、`test_support/fsm_control.rs`）。世代カウンタが `FsmHandle` 側にあり、通常の機械（ハンドルなし）にはタイマ表も状態タイマも無い。また `FsmControl` にテスト制御と発火印（`TimerMark`／`StateTimeoutMark`）が混在している |
| 状態ごとのタイムアウト（`when(state, stateTimeout = …)`）と `forMax` | 無い。さらに現行 `fsm.rs:587-590` は `apply_event` が `None`（未処理）のとき `make_transition` を呼ばないため、未処理イベント後に既定の `stateTimeout` が張り直されない |
| `onTransition` からのタイマ操作 | 無い。`Fsm::on_transition`（`fsm.rs:221`）と `on_transition_with_data`（`fsm.rs:239`）は `&FsmView` を受け取らない |
| 状態関数からのタイマ操作（`startSingleTimer` 等）と `isTimerActive` | 無い。`FsmView<S>` は `listener_count` と `state_name` の読み取り専用 |
| タイマの発火を運ぶ仕組み | **`Executor` に `#200`（[PR #283](https://github.com/fraktor-io/fraktor-rs/pull/283)）の期限索引（`BTreeMap`）＋`Clock`＋`await_envelope` 期限カットがある**（`executor_value.rs:432, 883-1064, 2321-2500`）。一方、`TestFsmRef` は `test_fsm_ref_value.rs:340-394` に独自の 1ms ポーリングスレッド `drive_timers` を持つ。kernel の汎用 `Scheduler` port は `#234` 段 6（[Issue #257](https://github.com/fraktor-io/fraktor-rs/issues/257)）の持ち物 |
| `StateTimeout` のイベント型 | ある（`crates/actor/bundle/src/kernel/actor/state_timeout.rs`、`kernel::actor::StateTimeout` で既公開） |
| `whenUnhandled` と未処理警告 | `Fsm::when_unhandled` の構築時登録のみある。実行中の差し替え・解除が無く、未処理警告も発行していない。`ActorContext` にも任意の `Warning` を `event_stream`/`event_sink` へ出す口が無い（`publish_unhandled` は `UnhandledMessage` と `"unhandled message from ..."` 固定） |
| `Message` の文字列化 | `message_value.rs:43-56, 117-127` の `Payload` トレイトは `Any + Send + Sync` のみで `Display`/`Debug` を保持せず、`Debug for Message` は `&'static str` と `i32` 以外を `"<message of an unknown type>"` と出力する（`unhandled_notification_spec.rs:132` がこの出力を検証している） |
| テストの土台（`within`, `ignoreMsg`, `expectNoMessage`, `receiveWhile`, `EventFilter`） | `FraktorSpec::within`／`within_range`／`remaining`／`receive_while`（`fraktor_spec.rs:196, 235-287`）、`TestKit::ignore_msg`／`expect_no_message`／`expect_msg_terminated`（`test_kit_value.rs:149, 242, 285`）、`TestProbe::expect_msg_terminated_within` がある。**不足**：`EventFilter::Warning` がユニットバリアントで `with_message` を黙殺しており（`event_filter_value.rs:43, 117`）、`source` 照合・`pattern` 部分一致・`occurrences` 指定・複数フィルタ同時登録 `filter_events` がいずれも未実装 |

### 2.2 ActorRef 側

| 原典の本体 | fraktor-rs の現状（実物確認済み） |
|:---|:---|
| `ActorRef`（等価、ハッシュ、パス、`tell`、`forward`） | ある（`actor_ref_value.rs`）。等価・ハッシュは `(id, generation)`。`ActorRef::forward(&self, message, context)` が公開（`actor_ref_value.rs:101`）。`ActorContext::forward` は `pub(crate)`（`actor_context.rs:502`） |
| 生成と初期化失敗（`ActorInitializationException`） | 非同期生成モデル（`executor_value.rs:1236-1330, 1591-1624`）。`actor_of` は即座に `ActorRef` を返し、`SystemMessage::Create`（`create_now`）が `UnwindCatcher` 下で factory＋`pre_start` を呼ぶ。panic 時は `FailureKind::Initialization`（原因名 `"ActorInitializationException"`）となり、既定監督が `Stop` して停止・名前解放する。**不足**：`executor_value.rs:1591-1624, 2872-2891, 1620` はパスを `log_source` にしか入れず `message` には生の panic 文字列しか入っていない（原典 `Actor.scala:203-204` の `enrichedMessage` は `s"${actor.path}: $message"`） |
| `PoisonPill`、`Kill` | ある。通常メッセージ（`&'static str`）として `Executor::invoke`（`executor_value.rs:2408-2470`）で特別扱いし、`PoisonPill` が `SystemMessage::Terminate` を積み、`Kill` が `ActorKilledException` の失敗になる |
| 監督（`OneForOneStrategy`）・`ask`・`TestLatch` | ある（`supervisor_strategy.rs`, `AskFuture`, `TestLatch`） |
| 子の存在確認（`context.child(name)`） | **無い**。`ParentEntry.children: Vec<(String, ActorRef)>`（`executor_value.rs:255`）はすでにあるが `ActorContext` から引く口が無い |
| 階層にいないパスの解決（`EmptyLocalActorRef` 相当） | ある（`executor_value.rs:1146-1164, 2855`、`actor_system_value.rs:397-405`）。未存在パスに返す参照は ① パスを保持、② `is_actor_terminated == true`、③ 送信で `DeadLetter`（`recipient.path() == ref.path()`）を発行、④ `watch` で `Terminated(existence_confirmed = false)` を即時返却、の 4 点を満たす |
| Java Serialization | 無い（§1.5 決定 1〜3） |

### 2.3 対応表（`docs/guides/porting-and-design.md`）を引いた結果

- `Duration.Inf` の汎用代数は作らず、FSM のタイムアウトには `Option<Duration>` を比較に使わない専用 enum `FsmTimeout` を使う（`docs/design/issue-185-util-specs.md:123`）。
- `classOf[…]`／非公開クラスのリフレクション生成は factory 関数が返す `Props` で写す（`docs/design/issue-193-specs.md:46`）。ActorRefSpec ケース 9 が従う。
- HOCON の設定文字列は写さない（`docs/goals/issue-154-id-generator-and-dns-settings.md:26`）。
- 伺う基準：Pekko どおりに写せるものは伺わずに写し、作れない／弱める／保留する §1.5 の 6 件だけを伺った（答えは §1.5 に書いた）。

## 3. 新しく足すものと、公開 API の形

新しい型は syn-check の 1 ファイル 1 型・平坦モジュール規則に従い、`crates/actor/bundle/src/kernel/actor/` 直下に置く（入れ子のサブディレクトリは作らない）。追加は `crates/actor/bundle` の kernel と `crates/actor-testkit/bundle` の `event_filter`（および `TestFsmRef` の二重ドライバ解消）である。既存の公開 API のシグネチャ・ジェネリック境界は壊さない。

### 3.1 FSM のタイマ・状態タイムアウト・発火運搬（案 C 採用）

> **#2486 からのタイマ。** (c) の期限索引はもう無い。Pekko（`FSM.scala:134-157, 596-618` と `739-741, 901-904`）と同じく、名前つきタイマも状態タイムアウトも、始める呼び出しの中で FSM 自身が系の scheduler に予約し、取り消すための取っ手を持つ。(a) から (c) の `FsmTimerState`・`pending_ops`・`instance_id`・索引の説明と、§11 にあるタイマの記録は、当時の形を書いている。

#### (a) 原典 `FSM.scala:511-513, 615-644, 755-763, 768-772, 817-914` との対応

原典の手順を順に写す。この節の手順の中で原典と違っていた所（状態タイムアウトの印の照合、`terminate` の働く条件、止めたあとの `isStateTimerActive`）は、§11 で原典どおりに戻すと決めた（#356・#357・#361）。各項には直したあとの形を書き、今の本番（`ad9d351`）の形は「直す前」として残した。期限の上限（#362）など手順の外のものも含めた一覧は §6.4 の表にある。

1. **状態登録（`when` / `when_with_state_timeout`、`FSM.scala:475-476, 755-763`）**：
   - 同一状態 `S` に複数回登録した場合、状態関数は登録順に試行し（`orElse`）、状態の既定タイムアウトは **`timeout.or(existing)`** で合成する（新しい登録が `Some(d)` なら上書き、`None` なら既存の既定タイムアウトを保持する）。
2. **`onTransition` からのタイマ操作（`FSMTimingSpec.scala:225-227`）**：
   - 既存の `Fsm::on_transition`（`(&mut ActorContext<'_>, &S, &S)`）と `Fsm::on_transition_with_data`（`(&mut ActorContext<'_>, &S, &S, &D, &D)`）のシグネチャは変えない。
   - 新たに **`Fsm::on_transition_with_view`**（`(&mut ActorContext<'_>, &FsmView<S>, &S, &S)`）を追加し（内部の `TransitionHandler<S, D>` に `&FsmView<S>` を通す）、遷移ハンドラの中から `view.start_single_timer` 等を呼べるようにする。`FSM.scala:893-899` と同じく `handleTransition` は `currentState = nextState` の前に走るため、`view.state_name()` は遷移前の状態名を返し、直後にタイマ操作を `Executor` へ反映する。
3. **`FsmView` のタイマ操作の即時反映（`FSM.scala:596-625`）**：
   - 状態関数のシグネチャ（`&mut ActorContext<'_>, &FsmView<S>, &Message, &D -> Option<FsmState<S, D>>`）は変えない。
   - `Fsm` は名前付きタイマのライブ表を `Arc<spin::Mutex<FsmTimerState>>` で持ち、`FsmView<S>` にその参照を貸す。`FsmTimerState` は「ライブな名前付きタイマ表 `timers`」「名前付きタイマ専用の単調増加カウンタ `named_timer_gen: u64`」「`Executor` 期限索引への同期キュー `pending_ops`」「（`test-support` 時のみ）`FsmHandle` への同期フック」を持つ。
   - 状態関数または `on_transition_with_view` の中で `view.start_single_timer`／`start_timer_with_fixed_delay`／`start_timer_at_fixed_rate`／`cancel_timer` を呼ぶと、**即座に `timers` を更新して `named_timer_gen` を進め、`pending_ops` に積む**。したがって、**同一ハンドラ内で直後に `view.is_timer_active(name)` を呼べば直前の開始・取り消しを即座に反映した真偽値が返る**（原典 `FSM.scala:625` と一致）。複数登録された状態関数が `None` でフォールバックした先や `whenUnhandled` からも同じライブ状態が見える。
   - 状態関数・各遷移ハンドラの終了直後に `Fsm` が `pending_ops` を `context` 経由で `Executor` の期限索引へ反映する（1 ターン中に `start` → `cancel` されたタイマは索引に残らず、最終的にライブ表に存在する行のみ最新世代で期限登録される）。また `test-support` 有効時は `FsmHandle` のタイマ記録へも同期し、`TestFsmRef::is_timer_active` が内側から張ったタイマも見える約束（#181 設計 line 219）を満たす。
4. **`receive` と `make_transition` の完全な手順（`FSM.scala:817-914`）**：
   - `SubscribeTransitionCallBack`／`UnsubscribeTransitionCallBack`／`ListenerTerminated`：状態タイマを取り消さず、`state_generation` も進めない。
   - **通常メッセージ**：
     1. 張ってある状態タイマを取り消し（`Executor` 期限索引から削除する。test-support では `state_timer = None` にして `handle` へ同期）、`state_generation += 1`（本番 `cancel_state_timer_with_context`、`fsm.rs:396-402`。直す前はガードの旗 `state_timer_armed` も `None` にしていた。#356 で旗ごと消す）。
     2. 状態関数を順に試行し、すべて `None` なら `unhandled_function` を試行する。
     3. いずれも `None` の場合（未処理）：§3.2 の警告 `"unhandled event {event} in state {state}"`（`source = self.path()`）を発行し、**`FsmState::stay()` として `make_transition` を通す**（原典 `FSM.scala:768-772, 868-871`）。
     4. `Some(next)` の場合：`pending_ops` を反映し、`next` に載った `whenUnhandled` の差し替え／解除（§3.2）を適用した上で `make_transition` を通す。
   - **名前付きタイマの印（`FsmTimerMark::Named { instance_id, name, generation }`）**：
     1. `instance_id == self.instance_id` かつ `timers` に `name` があり `entry.generation == generation` のときのみ受理（原典 `FSM.scala:823` の `owner eq this` を含む 3 条件）。不一致は黙って破棄する。
     2. 受理した場合：`Single` なら `timers` から削除（`handle` 同期）し、通常メッセージと同じく状態タイマを取り消して `state_generation += 1` したうえで、そのタイマの `message` をイベントとして処理する（状態関数 → 未処理なら警告＋`stay()` → `make_transition`）。
   - **状態タイムアウトの印（`FsmTimerMark::StateTimeout { instance_id, generation }`）**：
     1. 原典 `FSM.scala:818-821` と同じく、`self.state_generation == generation` のときだけ受理する。不一致は黙って破棄する。印は `instance_id` も運ぶが、受理の照合には使わないので、再起動の前の個体の印も世代が合えば受理する（本番 `crates/actor/kernel/src/kernel/actor/fsm.rs:1032-1035`、`fsm_timer_mark.rs` の `StateTimeout`。main `c3641762`）。設計の時点では `instance_id == self.instance_id` も求め、「設計 M1 の意図的な強化で、直さない」としていた。これは原典と違っていた。[#424](https://github.com/fraktor-io/fraktor-rs/issues/424) で世代だけの照合に戻した（PR #604、`673b726`。差の一覧の #424 の行）。
        - **直す前**（本番 `fsm.rs:961-967`）は、さらに `self.state_timer_armed == Some(generation)`（`fsm.rs:965`。ガードの旗で、`fsm.rs:124`）も見ていた。原典に無い照合で、正しい実装では結果を変えない（§6.4 の 1、変異 G1）が、名前付きの印で世代を進め忘れても、ケース 8 の道（遷移先がタイムアウトを張らない）ではこのガードが古い印を落とすので、誤りが見えなくなる（#341。§11.2 で実測した）。Quint はこのガードを持たない（原典どおり）。[#356](https://github.com/fraktor-io/fraktor-rs/issues/356) でガードと旗を消し、世代だけで照合する（§11.2）。
     2. 受理した場合：原典 `FSM.scala:818-821` どおり **`state_generation` は進めない**。`StateTimeout` をイベントとして処理し `make_transition` を通す。次の遷移が新しい状態タイマを張らない場合（例：`for_max(Infinite)` または既定タイムアウト無しの状態への遷移）、`Executor` の期限行は発火時に消費済みのため二度と発火しない一方、`is_state_timer_active`（test-support の `state_timer`、`fsm.rs:129` と一緒に動く `FsmHandle` の `state_timer_active`、`test_support/fsm_handle.rs:124`）は原典どおり次の通常メッセージまで `true` のまま残る（#181 設計 I5 を維持）。次の遷移が新しい状態タイマを張る場合（`for_max(After(d))` または既定タイムアウトありの状態への `stay()`/`goto`）は、現在の `state_generation` のまま `Executor` に新しい期限を登録する。
   - **`make_transition` での状態タイムアウト選択（`FSM.scala:901-912`）**：
     - 遷移先が存在しない状態なら遷移せず、状態タイマも張らない（現行どおり）。さらに、原典 `FSM.scala:886-888` はこのとき `terminate` を呼び、`terminate`（`FSM.scala:933-939`）は**名前付きタイマをすべて取り消して表を空にし、状態タイマも取り消す**。ただし `terminate` は `timeoutFuture` を取り消すだけで `None` に戻さない（`:939`）。`StateTimeout` の印からこの道へ来たときは、`isStateTimerActive`（`:636`）は真のまま残る（通常のメッセージと名前付きの印の道では、受信の時点で `None` にしている）。Quint はこれに合わせた（#344。前の版は偽にしていた）。本番の test-support の `state_timer`（`fsm.rs:129`）と `FsmHandle` の `state_timer_active` はこの道で触らないので、真のまま残ると読める（読んだだけで、走らせていない。確かめるのは [#358](https://github.com/fraktor-io/fraktor-rs/issues/358)。直す前の本番はガードの旗 `state_timer_armed` を `None` にしていた、`fsm.rs:443`。#356 で旗ごと消す）。**`terminate` の働く条件**：原典の `terminate` は `currentState.stopReason` が空のときだけ働く（`:934`）。存在しない状態への遷移は `stopReason` つきの `stay()` を `currentState` に入れる（`:888`、`:940`）ので、遷移が 1 回成功するまでは、次の存在しない状態への遷移も `postStop` の `terminate` もタイマを消さない。直す前の本番と今の Quint はいつも消す（原典より強い。§11.3 で実測した）。[#357](https://github.com/fraktor-io/fraktor-rs/issues/357) で本番を原典に寄せる：`Fsm` が理由の有無（`stop_reason_recorded`）を持ち、`terminate` を 1 つの関数にして理由で止め、遷移が成功したら理由を消す（§11.3）。Quint は #357 を写していない（§6.4 の 3、§11.9）。その後、[#894](https://github.com/fraktor-io/fraktor-rs/issues/894)（PR #1112、`175b495`）で Quint も `stopReason` を持ち、理由が立っていないときだけ後始末する形になった（§6 の冒頭の注）。差が出る列の形は §10.2 の P2 と §11.3 に書いた。通常の機械にも名前付きタイマが入るので、理由が立っていなければ、存在しない状態への遷移で名前付きタイマの表と `Executor` の期限索引の行と `FsmHandle` の記録を空にする（§6 の Quint `gotoNonExistentClearsTimersTest`。直す前の本番は `FsmHandle` の記録を消し忘れていた、§11.3 の実測の 5）。原典はこのとき `logTermination`（`:936`、`:952-956`）でエラーログ（`"Next state X does not exist"`）も出し、`onTermination` を呼ぶ（`:942-944`）。設計の時点の port はログを出さず、タイマと別の話なのでこの issue では足さないとした（§8 の別件）。ログは [#426](https://github.com/fraktor-io/fraktor-rs/issues/426) で出すようにした（PR #656、`a19f3c1`。本番 `crates/actor/kernel/src/kernel/actor/fsm_transition.rs:73-82` が、タイマを取り消す前に原因なしの `Error` を出す。差の一覧の #426 の行）。ハンドラ自身の `stop(Failure(..))` も、[#673](https://github.com/fraktor-io/fraktor-rs/pull/673)（`74ebe2f`）から原典の `logTermination` どおり `Error` を出す（`fsm_transition.rs:65-72`）。`onTermination` は今も無い（`fsm.rs:126` の doc、main `c3641762`）。原典と違う。直すのは [#302](https://github.com/fraktor-io/fraktor-rs/issues/302)（`FSMActorSpec` の移植。原典の `run onTermination upon ActorRef.stop()` などのケースが `onTermination` を使う）で、台帳のノード `actor-tests:FSMActorSpec` は 2026-12-06 の時点で未移植のまま残っている。差の一覧に行は無い。
     - 遷移が成立したら、`replies` 送信 → `onTransition` 実行（直後に `pending_ops` を反映）→ リスナー通知 → `current` 更新（`handle` スナップショット同期）の順で進めた後、`next_state.timeout` に従って状態タイマを張る：
       1. `Some(FsmTimeout::Infinite)` → **張らない**（既定タイムアウトを無効化）。
       2. `Some(FsmTimeout::After(d))` → `d` で張る（`self.state_generation` を載せて `Executor` 期限索引へ登録。test-support では `state_timer` も立てて `handle` 同期）。`d` が `FSM_TIMER_MAX_DELAY` を超えると、張る時点で panic する（#362、§11.5）。
       3. `None`（`goto`／`stay()`／未処理既定のすべてがここに入る）→ `state_timeouts[next_state]` が `Some(d)` なら `d` で張る、`None` なら張らない。
   - **`initialize()`（`pre_start`）**：`initialized == true` なら初期状態への `make_transition` を実行し、初期状態に既定タイムアウトがあれば張る。`StoppingActor` のように `initialize()` を呼ばない機械では `pre_start` で張らず、最初のイベント処理の `make_transition(stay())` で初めて張られる（原典どおり）。
   - **停止と再起動（`post_stop_with_context`）**：原典の `postStop`（`FSM.scala:927-931`。再起動でも `Actor.preRestart` の既定が呼ぶ）と同じく、§11.3 の `terminate` を呼ぶ。その前に、ハンドラが panic して `Executor` へ届かなかった操作（`pending_ops`）を `flush_timer_ops` で届ける（原典の `startTimer`・`cancelTimer` はその場で届く。§11.3、§11.8 の a1〜a6p）。理由が立っていなければ、名前付きタイマ（ライブ表・`Executor` の行・`FsmHandle` の記録）と状態タイマの `Executor` の行を取り消す。理由が立っていれば何もしない（原典 `:934`）ので、張ったタイマは止めたあとに 1 回撃って `DeadLetter` になる（§11.3）。状態タイマの枠（`isStateTimerActive`）には触らない（`:939` は `timeoutFuture` を取り消すだけで `None` に戻さない）。だから状態タイマを張っているあいだ（または `StateTimeout` の印のあとで枠が残っているあいだ）に止めると、機械の中の枠は真のまま残る（#361、§11.4）。止まりきったあとの `TestFsmRef` は、原典の `TestFSMRef` と同じく、どの口も `"underlying actor is terminated"` で panic する（`TestActorRef.scala:126`）ので、この値は `TestFsmRef` からは読めない。再起動は新しい個体が偽から始まる（`FsmHandle::install`）。FSM のタイマの期限を消すのは FSM の `terminate` だけで、`Executor` は停止の始め（`handle_terminate`）・停止の終わり（`finish_terminate`）・開始の失敗で FSM の期限を消さない（§11.3 の muse への申し送りの 13）。開始の失敗のあとは、原典と同じく `post_stop` が走らないので、張ったタイマは残る（§11.3）。`Executor` の名前付きの行のキーは `(ActorKey, instance_id, 名前)` で、再起動のあとに残った古い個体の行は、新しい個体の操作と別に動く（原典の個体ごとの `timers`）。止めたアクター宛ての期限は、1 回だけ、送り手を `dead_letters`（原典の `noSender`）にして送り（`DeadLetter`）、行を消す。`stop_all` は残った行をすべて捨てる（今もそうしている）。**直す前**の本番は、`timers`・`state_timer_armed` をいつも空にし、`FsmHandle::clear` で `state_timer_active = false` にし、`Executor` も停止完了・`faultCreate` で `clear_fsm_timers(key)` を呼んでいた（原典より強い。§11.3・§11.4 で実測した）。

#### (b) 再起動をまたぐ `instance_id` 分離と `test-support` の公開面最小化（レビュー M1）

- `Fsm::new()` ごとに `portable_atomic::AtomicU64` の静的カウンタから一意の `instance_id: u64` を採番する（`no_std` 対応）。
- `state_generation: u64` と `named_timer_gen: u64` を別カウンタにし、名前付きタイマの開始が状態タイマ世代を動かさないことを構造で保証する（[PR #275](https://github.com/fraktor-io/fraktor-rs/pull/275) の I2 をさらに明確化）。
- 再起動で新しい `Fsm` 個体が作られローカル世代が `0` から始まっても、古い個体の名前付きタイマの印は古い `instance_id` を持つため必ず破棄される（原典 `FSM.scala:823` の `owner eq this` に対応）。状態タイムアウトの印は、原典 `FSM.scala:818-821` と同じく世代だけで照合するので、古い個体の印も世代が合えば受理される。設計の時点では状態タイムアウトの印も `instance_id` で捨てるとしていたが、原典と違っていたので #424 で戻した（§3.1(a)）。
- 発火印は **`pub(crate) enum FsmTimerMark`**（`Named { instance_id, name, generation }`／`StateTimeout { instance_id, generation }`）として `crates/actor/bundle/src/kernel/actor/fsm_timer_mark.rs` に独立させ、`test_support::FsmControl`（`SetState`／`StartTimer`／`CancelTimer`／`Sentinel`）は引き続き `#[cfg(feature = "test-support")]` の下に閉じ込める。`FsmTimerKind` は今のまま、非公開のモジュール `test_support/fsm_timer_kind.rs` に `pub enum FsmTimerKind` として置き、`test_support.rs` の `pub use fsm_timer_kind::FsmTimerKind;` で `pub mod test_support`（`#[cfg(feature = "test-support")]` つき）から出す（`crates/actor/bundle/src/kernel/actor/test_support.rs:36`、`actor.rs:60`）。kernel の側では `pub(crate)` として使い、**crate の外の公開面には出さない**（`pub(crate)` の項目は `pub use` で外へ出せず E0364 になる、というのが前の版の誤りだった）。

#### (c) 発火の運搬：案 C（`#200` 型の `Executor` 期限索引＋`Clock`＋`await_envelope` 期限カット）を採る

| 案 | 評価 | 結論 |
|:---|:---|:---|
| 旧案 A（kernel に FSM 専用の共有状態登録 `Scheduler` port＋std タイマスレッド） | `#234` 段 6（[Issue #257](https://github.com/fraktor-io/fraktor-rs/issues/257)）の汎用 `Scheduler` port（`schedule_once(delay, task) -> Cancellable`、`docs/design/issue-234-multithread-executor.md:219`）と形・責務が真っ向から衝突する。`#181` の判断にも反し、`terminate` 時のスレッド停止・`set_clock` 整合・PBT 決定論性・`TestFsmRef::drive_timers` との二重発火（Bugbot 指摘）を破綻させる | **却下** |
| 旧案 B（`#181` の testkit `drive_timers` を汎用化） | 通常の `actor_of` で作る製品 `Fsm` にタイマ発火が無いまま残る | **却下** |
| **案 C（採用：`#200` 型の `Executor` 期限索引＋`Clock`＋`await_envelope` 期限カット）** | `main`（[PR #283](https://github.com/fraktor-io/fraktor-rs/pull/283)）に既に入っている `ReceiveTimeout` の期限索引（`BTreeMap`＋`Clock`＋`await_envelope` 期限カット）と同じ仕組みに FSM タイマの期限を載せる。`#257` の `Scheduler` port を先取り・二重化せず、`no_std` 完全対応、新スレッド不要で CI 揺れ・スレッドリークなし、`ActorSystem::set_clock` で決定論的 PBT が書ける。`TestFsmRef::drive_timers` スレッドを廃止して単一ドライバに統一できるため二重発火も構造上起きない | **採用** |

案 C の具体設計（`executor_value.rs` への追加）：

- `Executor` に FSM タイマの期限索引を置く。**FSM の表は FSM 専用であり、汎用のタイマの表ではない**（`#200` §13-3 の条件 (b)）。
  - `fsm_timers: BTreeMap<(ActorKey, FsmTimerSlot), FsmScheduledTimer>`（`FsmTimerSlot` は `State` または `Named(String)`）
  - `fsm_timer_index: BTreeMap<(Duration, u64), FsmTimerIndexEntry>`。キーは **`(期限, seq)`** である（中3）。
- **同じ期限の撃つ順（中3）**：索引の第 2 のキーは `ActorKey` や `FsmTimerSlot` ではなく、**予約するたびに単調に増える番号 `seq: u64`** にする。
  - 原典 `LightArrayRevolverScheduler` は期限ごとのバケツに入れた順（FIFO）に実行するので、同じ期限なら**予約した順**に撃つ。
  - FSM では、状態関数の中の `startSingleTimer` が先に予約され、状態タイムアウトは `make_transition` の `currentState.timeout match`（`FSM.scala:906-912`）から `scheduleTimeout`（定義は `:901-904`）を呼んで予約される（予約の行は `:908` と `:911`）。手動の時計はハンドラの中で進まないので、同じハンドラの中で張った名前付きタイマと状態タイマは同じ長さなら同じ期限になり、原典では**名前付きタイマが先**である。`(Duration, seq)` のキーはこれをそのまま表す（ケース 8 の「古い `StateTimeout` が捨てられる」道もこの順に頼る）。
  - **受信タイムアウトの索引との間の順**：`Executor` は 1 つの `seq` のカウンタを FSM タイマと受信タイムアウトで共有し、発火の入口（`fire_due_timers`）で**両方の索引を合わせて `(期限, seq)` の小さい順に撃つ**。`#200` の受信タイムアウトの索引（`executor_value.rs:432` の `BTreeMap<(Duration, ActorKey), u32>`）は第 2 のキーが `ActorKey` なので、同じ入口で撃つために受信タイムアウトの側にも `seq` を足す。受信タイムアウトは繰り返さないので、意味は変わらない（同時刻の複数のアクターの間の順だけが予約順になる。原典も同じ）。
  - P1・P2 の参照モデルも同じ規則（同じ期限なら `seq` の順）で発火列を作る、と §5 に書く。
- 登録・置き換え・取り消し・停止のたびに旧行を索引から即時削除し、索引に古い行を残さない（`#200` の `sync_receive_timeout_index` と同じ方針）。
- 期限の計算は `Executor::now_opt()`（`self.clock` 優先、無ければ `boundary.monotonic_time()`）を使う。時計が無い状態で有限の FSM タイマを張ろうとした場合は、FSM タイマ専用の理由を付けて panic する（`#200` と同じ契約）。**期限の上限（#362、§11.5）**：原典の `LightArrayRevolverScheduler.checkMaxDelay`（`LightArrayRevolverScheduler.scala:248-253`）は、`delayNanos / tickNanos > Int.MaxValue`（既定の tick 10ms で、切り上げ（`:93-97`）を含めて `(2^31 − 1) × 10ms` = 21,474,836.47 秒、約 248.55 日）を超える期限を `IllegalArgumentException` で拒む。`startSingleTimer` などの中で投げるので、状態関数の失敗として監督へ渡る。移植は `FSM_TIMER_MAX_DELAY`（10ms × `i32::MAX`）を超える期限を、張る時点で panic する（名前付きは `FsmView` の開始の関数、状態タイマは `arm_state_timer_with_context`、`TestFsmRef` は呼んだ側）。`now.checked_add(delay)` があふれた場合は「発火しない」として索引に積まず panic しない（`#181`・`#200` と同じ。本番 `insert_fsm_timer`、`executor_value.rs:1203-1205`）が、上限の検査を通った期限では起きない（時計の読みが極端に大きいときの守りとして残す）。**直す前**の本番は上限を持たず、あふれない限り受け付け、あふれたら黙って撃たなかった（`Duration::MAX` でも panic せず、`is_timer_active` は真。§11.5 で実測した）。
- **繰り返しタイマの間隔は 0 より大きいこと（中2）**：原典 `LightArrayRevolverScheduler.scala:242-246` の `checkPeriod` は、`delay.length <= 0` の繰り返し（`scheduleWithFixedDelay`・`scheduleAtFixedRate`。呼び出しは `:129, :145`）を `IllegalArgumentException`（「creating an infinite loop」）で拒む。1 回きりの 0 は即時に実行し（`:223-227`）、遅延は tick（既定 10ms）に切り上げる（`:93-97`）。
  - 移植では、`FsmView::start_timer_with_fixed_delay`／`start_timer_at_fixed_rate` に `Duration::ZERO` を渡したら **panic する**。状態関数の中の失敗になるので、原典の例外と同じく監督へ渡る（原典の例外は `startTimer` の中で投げられ、状態関数の失敗として監督に届く）。文面は `"FSM timer {name}: a repeating timer needs a delay greater than zero (Pekko rejects it as creating an infinite loop)"` とする。`start_single_timer`（と `for_max(After(Duration::ZERO))`・既定のタイムアウト 0 の状態タイマ）の `Duration::ZERO` は原典どおり即時に送る。原典の `schedule`（`LightArrayRevolverScheduler.scala:223-227`）は 0 以下の遅延をその場で `ec.execute` し、取り消せない `NotCancellable` を返す。本番 `insert_fsm_timer`（`executor_value.rs:1178-1201`）は、**`Executor` が予約を受けた時点で印をそのアクターのメールボックスの末尾へ送り、索引に行を作らない**（次の発火の入口を待たない）。予約を受けるのは、名前付きなら張ったハンドラが返って `pending_ops` を反映した時点（`flush_timer_ops`、`fsm.rs:360-394`。上の (a) の 3）、状態タイマなら `make_transition` が張る時点である。だから印は、その時点でメールボックスにあるもの（ハンドラの中で自分に送ったものを含む）より後、そのあとに送られたものより先に処理される（読んだだけで、走らせていない）。`Executor` の側では取り消せないが、印を受け取ったときに FSM が照合するので、同じハンドラの中やその後で `cancel_timer` か同じ名前の張り直しをすれば、印は世代が合わずに捨てられる（原典の `timers contains name` の照合と同じ。読んだだけで、走らせていない）。
  - **発火のループは `now` を 1 回だけ読む**。`fire_due_timers` は入口で `now` を 1 回読み、`deadline <= now` の行だけを `(期限, seq)` の順に撃つ。撃った行を「今の `now` で」再登録しても、その回のループでは見ない（`#200` の `fire_due_receive_timeouts` は毎回 `now_opt()` を読み直す作りだが、繰り返さない受信タイムアウトには足りるだけで、繰り返す FSM タイマにそのまま使うと、間隔 0 でループが終わらない。手動の時計でも、実時間の 1ns のような短い間隔でも同じである）。再登録した行は次の発火の入口で見る。
- `await_envelope` の待ち上限は `min(earliest_receive_timeout_deadline, earliest_fsm_timer_deadline)` で切る。期限検査（`fire_due_timers`）は `#200` と同じ 4 入口（`run_one`/`run_until_idle` 先頭、`Run` 後、`await_envelope` 待ち前後）で実行し、期限が来た行を `(期限, seq)` の順に消費して `FsmTimerMark` を対象のメールボックスへ送る。
  - `State`／`Single`：発火時に**`Executor` 側の索引**（と `fsm_timers` の行）から消費する。FSM 側のライブ表 `timers` からは、原典どおり**印を受け取ったときに初めて** `Single` を消す（`FSM.scala:823-831`。それまで `is_timer_active` は真）。
  - `FixedDelay`：発火後に `now.checked_add(delay)` で次期限を索引へ再登録する（原典 `FixedDelayMode`）。
  - `FixedRate`：発火後に `deadline.checked_add(delay)` で次期限を索引へ再登録する（原典 `FixedRateMode`）。**時計を大きく進めると、間に挟まる回数だけ撃つ（追いつく）**。これは原典の `FixedRateMode`（`getAndAdd` で期限を積む、`LightArrayRevolverScheduler.scala` の `schedule` の `getAndAdd`）と同じ振る舞いなので残す。ただし 1 回の発火の入口で撃つ回数は「`now` 以下の期限の数」で決まり、`now` は読み直さない。
  - **自動で受け取るメッセージをタイマで送る場合（低7）**：原典 `FSM.scala:141-145` は、タイマのメッセージが `AutoReceivedMessage`（`PoisonPill`・`Kill` など）のときは `Timer` で包まずにそのまま送る。移植では `Executor::invoke`（`executor_value.rs:2408-2470`）が `"PoisonPill"`／`"Kill"` を自動受信として扱うので、`FsmTimerMark::Named` で包むのは**それ以外のメッセージだけ**にする。`"PoisonPill"`／`"Kill"` をタイマに張った場合は、印を包まずにそのまま送る（原典どおり、`PoisonPill` は止まり、`Kill` は失敗になる）。このとき、FSM のライブ表から `Single` を消すのは送った時点ではなく「印を受け取る」という原典の道が無くなるので、送った時点で消す（`AutoReceivedMessage` は FSM の状態関数に届かないので、原典の「受信時に消す」と観測上同じ）。このテストはケースに無いが、`Message` を `&'static str` で作れるので写せる。
- **単一ドライバ化（Cursor Bugbot「Dual timer drivers would double-fire」への対応）**：`TestFsmRef`（`crates/actor-testkit/bundle/src/test_fsm_ref/test_fsm_ref_value.rs`）の `drive_timers` スレッドを廃止する。`FsmControl::SetState { timeout: Some(d) }` と `FsmControl::StartTimer` も `Fsm::handle_control` から同じ `Executor` 期限索引へ登録する形に統一し、全 FSM（通常機械・`TestFsmRef` 機械）を単一の `Executor` 期限索引が駆動する。`FsmHandle` の既存読み取りメソッド（`is_timer_active`, `is_state_timer_active` 等）は互換のため維持し同期し続ける。`TestFsmRef` の `stop_driver` フィールドも無くなる（低6）。
- **`#200` の条件（`issue-200-receive-timeout.md:364` の §13-3）と食い違わないこと（低8）**：
  - (b)「汎用のタイマの表は作らないこと」：FSM の索引は `FsmTimerSlot`（`State` と `Named(String)`）と `FsmTimerMark` しか持たない FSM 専用の表であり、ほかの用途の予約を載せない。受信タイムアウトの索引（`receive_timeout_index`）はそのまま別に残す。`Scheduler` の port は作らない。
  - (c)「段 5 で `Scheduler` の port へ作り直し、段 5 の複数スレッドの dispatcher では未対応である制約を書く」：**段 5 のプールでは、アイドルの FSM のタイマが撃たれない**（`#200` と同じく、誰も `run_one`／`await_envelope` を回さないアクターの期限は検査されない）。この制約を `#257` だけでなく `#256`（段 5）へも転記する（§8）。
- **`#234` 段 5・段 6（[Issue #257](https://github.com/fraktor-io/fraktor-rs/issues/257)）への引き継ぎ**：`#200` の転記（`#257` コメント）と同じく、この期限索引は段 3〜4 の `ManualExecutor` に限る。段 5〜6 で複数スレッド dispatcher と汎用 `Scheduler` port が入るときに、`ReceiveTimeout` と FSM タイマをまとめて `Scheduler` port へ差し替える。

#### (d) FSM 関連の公開 API（`fraktor-actor`）

```rust
// crates/actor/bundle/src/kernel/actor/fsm_timeout.rs（新規、kernel::actor から pub use）
/// 遷移ごとの状態タイムアウト上書き。無限は専用の値で表す（対応表 Duration.Inf の行）。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FsmTimeout {
  After(Duration),
  Infinite,
}

// crates/actor/bundle/src/kernel/actor/fsm.rs への追加（既存メソッドは変更なし）
impl<S, D> Fsm<S, D>
where
  S: Clone + PartialEq + Send + Sync + 'static,
  D: Send + 'static,
{
  /// 原典 `when(stateName, stateTimeout = ...)`。
  /// 同一状態への複数回登録は状態関数を `orElse` 合成し、タイムアウトは `timeout.or(existing)`。
  pub fn when_with_state_timeout<F>(&mut self, state: S, timeout: Option<Duration>, function: F)
  where
    F: FnMut(&mut ActorContext<'_>, &FsmView<S>, &Message, &D) -> Option<FsmState<S, D>> + Send + 'static;

  /// 原典 `onTransition` のうち、`FsmView` 経由でタイマ操作を行う形。
  /// 既存の `on_transition`／`on_transition_with_data` と同じリストへ追加され登録順に走る。
  pub fn on_transition_with_view<F>(&mut self, handler: F)
  where
    F: FnMut(&mut ActorContext<'_>, &FsmView<S>, &S, &S) + Send + 'static;

  /// 未処理イベントの警告で状態名 `S` を `Display` 表示するための登録。
  /// `Fsm<S, D>` 自体に `Display` 境界を足さないことで既存の `TestFsmRef<S, D>` 等を壊さない。
  pub fn with_state_display(&mut self)
  where
    S: core::fmt::Display;
}

// crates/actor/bundle/src/kernel/actor/fsm_state.rs への追加
impl<S, D> FsmState<S, D> {
  /// 原典 `State.forMax(timeout)`。
  pub fn for_max(self, timeout: FsmTimeout) -> Self;

  /// 原典の状態関数内からの `whenUnhandled { ... }` 差し替え（§3.2、M2）。
  pub fn with_unhandled<F>(self, function: F) -> Self
  where
    F: FnMut(&mut ActorContext<'_>, &FsmView<S>, &Message, &D) -> Option<FsmState<S, D>> + Send + 'static;

  /// 原典の `whenUnhandled(NullFunction)`。既定（警告＋`stay()`）へ戻す（§3.2、M2）。
  pub fn clear_unhandled(self) -> Self;
}

// crates/actor/bundle/src/kernel/actor/fsm_view.rs への追加
impl<S> FsmView<S> {
  /// 原典 `startSingleTimer`。即座にライブ表へ反映し、同一ハンドラ内の `is_timer_active` から見える。
  pub fn start_single_timer(&self, name: &str, message: Message, delay: Duration);
  /// 原典 `startTimerWithFixedDelay`。
  pub fn start_timer_with_fixed_delay(&self, name: &str, message: Message, delay: Duration);
  /// 原典 `startTimerAtFixedRate`。
  pub fn start_timer_at_fixed_rate(&self, name: &str, message: Message, interval: Duration);
  /// 原典 `cancelTimer`。無い名前は何もしない。即座にライブ表へ反映する。
  pub fn cancel_timer(&self, name: &str);
  /// 原典 `isTimerActive`。ライブ表を見て即座に答える。
  pub fn is_timer_active(&self, name: &str) -> bool;
}
```

no_std の観点：追加する型・表・`FsmTimerMark`・`Executor` 期限索引・`portable_atomic::AtomicU64` はすべて `core` と `alloc` と既存依存（`spin`, `portable-atomic`）だけで書ける。kernel に `std` を一切持ち込まない。

### 3.2 未処理イベントの警告・`Message` と状態 `S` の文字列化・`whenUnhandled` の差し替え

#### (a) `Message` と状態 `S` の文字列化（レビュー H2）

- 現行の `Message::new<M: Any + Send + Sync>` と `impl fmt::Debug for Message`（`&'static str` と `i32` 以外は `"<message of an unknown type>"`、`unhandled_notification_spec.rs:132` が検証済み）は**そのまま維持する**。
- 「`Payload` に既定の実装つきの `fmt_display` を足し、`DisplayPayload<M>` だけ上書きする」形は書けない。今の `Payload` は `impl<T: Any + Send + Sync> Payload for T` の包括の実装（`message_value.rs:43-56`）を持ち、`DisplayPayload<M>` もその `T` に入る。2 つ目の実装は衝突する（stable の Rust に specialization は無い）。そこで包括の実装をやめ、`Payload` を 2 つの非公開の包みにだけ実装する：
  - `struct PlainPayload<M>(M)`：`Message::new` が使う。`as_any()` は `&self.0`、`type_name()` は `type_name::<M>()`、`fmt_display()` は `None`。
  - `struct DisplayPayload<M: fmt::Display>(M)`：`Message::with_display` が使う。`as_any()` と `type_name()` は `PlainPayload` と同じ。`fmt_display()` は `Some(fmt::Display::fmt(&self.0, f))`。
  - どちらも `as_any()` が中の値を返すので、`downcast_ref::<M>()`・`is::<M>()`・`payload_type_id()`・`payload_type_name()` は今と同じに動く。`Message::new` の二重の包み防止（`message_value.rs:82`、`Message` を受けたらそのまま返す）は `PlainPayload(m).as_any()` で同じく判定できる。包括の実装が無くなるので、`message_value.rs:38-42` の doc にある「`Arc<dyn Payload>` に直接メソッドを呼ぶと包括の実装に解決される」という落とし穴も消える。
- `Message` に次の公開メソッドを足す：
  ```rust
  impl Message {
    /// `fmt::Display` 表示を保持した `Message` を作る。
    /// `ActorRef::tell(Message::with_display(v), sender)` は既存の `Message::new` の
    /// 二重ラップ防止（message_value.rs:82-83）によりそのまま運ばれる。
    pub fn with_display<M: Any + Send + Sync + core::fmt::Display>(payload: M) -> Self;

    /// Pekko の `value.toString` 相当の文字列表現を返す。
    /// `with_display` で作られた値はその `Display`、既定の `&'static str`/`String`/整数/`bool` は
    /// 引用符なしの `Display`、それ以外は `payload_type_name()` を返す。
    pub fn display_text(&self) -> alloc::string::String;
  }
  ```
- 状態名 `S` の表示は `Fsm::with_state_display(&mut self) where S: fmt::Display` で設定する（未設定時は `core::any::type_name::<S>()` にフォールバック）。これにより `Fsm<S, D>` の型境界を変えず、`TestFsmRef<S, D>` を含む既存の全ジェネリック呼び出しを壊さない。
- Scala の `case class Unhandled(msg: AnyRef)` の `toString` は引用符なしの `Unhandled(test)` である（Rust の `#[derive(Debug)]` だと `Unhandled("test")` になり一致しない）。テスト側の `Tick` と `Unhandled(&'static str)` に `fmt::Display` を実装して `"Tick"`・`"Unhandled(test)"` を出力し、`Message::with_display(...)` で送ることで、原典 `FSMTimingSpec.scala:144-148` の文面 **`"unhandled event Tick in state TestUnhandled"`** と **`"unhandled event Unhandled(test) in state TestUnhandled"`** に文字単位で完全一致させる。

#### (b) 警告の発行経路

- `ActorContext` に `pub(crate) fn publish_warning(&self, message: &str)` を足し、`Executor::publish_warning(&self, source: &ActorRef, message: &str)` へ委譲する。
- `Executor::publish_warning` は `Warning::new(source.path().to_string(), ACTOR_LOG_CLASS, message)` を作り、`event_stream`（あれば）と `event_sink`（あれば）へ発行する。これは原典 `FSM.scala:770` の `log.warning("unhandled event " + value + " in state " + stateName)` と 1 対 1 に対応し、`UnhandledMessage` を発行する `publish_unhandled` とは別経路である。
- **`source` の文字列が `fsm.path().to_string()` と一致すること（答え合わせの指摘。ケース 10 が `with_source(fsm.path().to_string())` を書ける根拠）**：
  - `publish_warning` に渡す `source` は FSM 自身の `ActorRef`（`context.self_ref()`）である。`ActorRef::path()` は `(*self.path).clone()`（`actor_ref_value.rs:69-71`）で、セルと文脈が持つのと同じ `Arc<ActorPath>` を返す。テストが持つ `fsm`（`actor_of` が返した参照）も同じセルを指すので、両方の `path()` は同じ `ActorPath` である。
  - `Warning::new(log_source, ..)` は受け取った `String` をそのまま持ち、`LogEvent::log_source()` がそれを返す（`Logging/warning.rs:37,47,77`）。したがって `with_source` の照合（`event.log_source() == source`。§3.5）は、テスト側の `fsm.path().to_string()` と完全一致する。
  - **確かめ方（赤で書ける形）**：ケース 10 の `filter_events` が 2 本のフィルタの `occurrences = 1` を満たせば、そのこと自体が `source` の一致を確かめている（`source` が違えば 1 件も当たらず、`occurrences` の照合で落ちる）。「`source` が空でないこと」を別に見たい場合の対照（`with_source` なしで 1 本張り、そちらでも当たる）は原典に無いのでテストには加えず、設計の根拠としてだけ書く。

#### (c) `whenUnhandled` の動的差し替え（レビュー M2）

- `FsmView<S>` に型引数 `D` を足す案は既存 9 ファイル 27 箇所を壊すため**採らない**。
- すでに `S` と `D` の両方を型引数に持つ **`FsmState<S, D>`** に `with_unhandled(function)` と `clear_unhandled()` を載せる（§3.1 のシグネチャ）。既存テストの書き換えは 0 件である。原典（`FSM.scala:688-689`）は状態関数の中で `whenUnhandled` を呼んだその場で `handleEvent` を差し替える。port は、状態関数が返した `FsmState` を適用するときに `self.unhandled_function` を差し替える（`clear_unhandled` なら既定に戻す。原典の `whenUnhandled(NullFunction)` は `NullFunction.orElse(handleEventDefault)` なので既定と同じ）。差し替えた関数が効くのは次のイベントからなので、どちらでも観測できる違いは無い。

### 3.3 `ActorContext::child`

```rust
// crates/actor/bundle/src/kernel/actor/actor_context.rs への追加
impl ActorContext<'_> {
  /// 原典 `ActorContext.child(name)`。自分の生きている子がいればその参照を返す。
  pub fn child(&self, name: &str) -> Option<ActorRef>;
}
```

`Executor` がすでに持つ `ParentEntry.children`（`executor_value.rs:255`）から `(self_ref, name)` で引くだけである。停止して `ChildTerminated` を処理済みの子は表から外れているため `None` になる。`core` と `alloc` で完結する。

### 3.4 `ActorInitializationException` へのパス同梱（レビュー H2）

原典で、パスがどこに入るかを先に確かめた。

- `ActorCell.scala:682-700`：creator か `preStart` が投げると、`ActorInitializationException(self, s"exception during creation, root cause message: [$rootCauseMessage]", x)` を投げる（根の原因に文面が無いときは `"No message available"`）。
- `Actor.scala:202-204`：`ActorInitializationException` の `getMessage` は `enrichedMessage` で `s"${actor.path}: $message"` になる。
- `FaultHandling.scala:404-422`：監督の `logFailure` は `Error(cause, child.path.toString, getClass, logMessage)` を出す。`logMessage` は `:406-413` の `cause match` で決まる。**条件付きである**：
  - `ActorInitializationException` に**原因がある**（`e.getCause ne null`）ときは、原因の `getMessage`（`IllegalStateException("Ur state be b0rked")` なら `"Ur state be b0rked"`）であり、パスは入らない。
  - 原因が**無い**ときは `case e => e.getMessage`（`:412`）に落ち、これは `enrichedMessage`（`Actor.scala:202-204`）の**パス入りの文面**（`"pekko://.../user/x: exception during creation, root cause message: [..]"`）である。
  - 今回の port は `:1620` で必ず `x`（panic）を原因として持たせるので、上の第 1 の場合に当たる。だが、原典の `pattern = "/user/failingActor:"`（`ActorRefSpec.scala:278`）は**どちらの場合でも** `cause.getMessage` に当たる（第 1 は `ActorInitializationException` 自身の `getMessage` がパス入り、第 2 も同じ。`TestEventListener.scala:332-339` の `doMatch(src, cause.getMessage)`）。
- `TestEventListener.scala:332-339`：`ErrorFilter` は `doMatch(src, msg) || doMatch(src, cause.getMessage)` で照合する。`ActorRefSpec.scala:278` の `pattern = "/user/failingActor:"` が当たるのは、ログの文面ではなく、原因（`ActorInitializationException`）の `getMessage` の方である。

したがって、パスはログの文面ではなく原因の文面に入れる。レビュー H2 の直し方の「`message` を `format!("{}: {}", path, message)` にする」は採らない。採るとログの文面が原典の `logMessage` と変わるからである。

- `crates/actor/bundle/src/kernel/executor/executor_value.rs:1620` の `FailureKind::Initialization` を発行するとき（`failure_reason`、`executor_value.rs:2872-2891`）、`Error::with_cause_name` ではなく既存の `pub(crate) Error::with_cause_and_message`（`Logging/error.rs`）を使う：
  - `cause_name`：`"ActorInitializationException"`（今と同じ）
  - `cause_message`：`format!("{}: exception during creation, root cause message: [{}]", path, root)`。`root` は panic の文面で、空なら `"No message available"`
  - `log_source`：`path.to_string()`（今と同じ）
  - `message`：panic の文面（今と同じ。原典の `logMessage`）
- `Logging::LogEvent` に `fn cause_message(&self) -> Option<&str> { None }` を既定の実装つきで足し、`Error` は持っている `cause_message` を返す（`Error::cause_message` はすでに `pub` で、同じ値を返す）。既定の実装があるので、既存の `LogEvent` の実装は書き換えない。
- ログの文面（`message`）は変わらないので、既存のテストに影響は無い。`crates/` で初期化の失敗のログを見ているテスト（`executor_value_test.rs:548` など）は原因の名前と `log_source` しか見ておらず、どれも今のまま通る。

### 3.5 `fraktor-testkit` の `EventFilter` 拡張（既存の `pub` と重ねない、レビュー H2）

今の公開面（`crates/actor-testkit/bundle/src/event_filter/event_filter_value.rs`、`event_filter.rs`、`event_sink_registry.rs`）：

- `pub enum EventFilter { Error { cause_name, message }, Warning, Info { start } }`。作る口は `error()`、`warning()`、`info()`、`typed(&str)`。照合は `apply(&dyn LogEvent) -> bool`。絞り込みは `with_message(&str)`（`Error` にだけ効く）と `start(&str)`（`Info` にだけ効く）。検査は `intercept(&self, &mut ActorSystem, impl FnOnce() -> R) -> R`。`intercept` は一致がちょうど 1 件であることを固定で確かめる。
- `pub struct EventSinkRegistry`：`new()`、`arm(EventFilter) -> usize`、`disarm(usize)`、`matched(usize) -> usize`。

**今の不具合（前の担当の気づきを実物で確かめた）**：`EventFilter::Warning` には中身が無い。`with_message` は `if let Self::Error { .. } = self` でしか書き込まないので、`EventFilter::warning().with_message(...)` は引数を黙って捨て、どの文面の警告にも当たる。`crates/actor/bundle/tests/local_actor_ref_provider_spec.rs:105` と `crates/actor/bundle/tests/actor_configuration_verification_property_test.rs:143` は `with_message(&format!("unhandled message from {}", dead_letters.path()))` と書いている。ところが実際の文面は `"unhandled message from <path>: \"hello\""`（`executor_value.rs:3389`）である。この 2 本が通っているのは、引数が捨てられているからにすぎない。

原典の `EventFilter.warning(message, source, start, pattern, occurrences)`（`TestEventListener.scala:235-243`）と `doMatch`（`:150-157`）に合わせ、次のように直す。

```rust
// crates/actor-testkit/bundle/src/event_filter/event_filter_value.rs
// variant を外から見せる enum をやめ、中身を隠した struct にする（公開面を減らす。
// ワークスペースで variant を直接作る・照合する箇所は 0 件を確認済み）。
#[derive(Clone, Debug)]
pub struct EventFilter {
  level: LogLevel,                  // Error / Warning / Info
  cause_name: Option<String>,       // Error のみ。None は Error.NoCause（何の原因でもよい）
  source: Option<String>,           // 原典の source：log_source との完全一致
  text: EventFilterText,            // 下のどれか 1 つ（原典の Either[String, Regex] と complete）
  occurrences: usize,               // 既定 1（今の intercept と同じ）。#425 で原典どおり usize::MAX に戻した（下の注）
}
// 非公開の enum：Any（制限なし）／Exact（原典 message、complete = true）／
// Start（原典 start、complete = false）／Contains（下の contains）

impl EventFilter {
  // 既存の口はシグネチャを変えない：error(), warning(), info(), typed(&str), apply(&dyn LogEvent) -> bool
  /// 既存。Error・Warning・Info のすべてで効くようにする（原典 message：完全一致）。
  pub fn with_message(self, message: &str) -> Self;
  /// 既存。Error・Warning・Info のすべてで効くようにする（原典 start：前方一致）。
  pub fn start(self, prefix: &str) -> Self;
  /// 新規。原典 source：`event.log_source() == source`。
  pub fn with_source(self, source: &str) -> Self;
  /// 新規。文面に `fragment` が含まれるかを見る（正規表現ではない。下の注）。
  pub fn contains(self, fragment: &str) -> Self;
  /// 新規。原典 occurrences。
  pub fn with_occurrences(self, occurrences: usize) -> Self;
}

// crates/actor-testkit/bundle/src/event_filter.rs
impl EventFilter {
  /// 既存。`assert_eq!(matched, self.occurrences)` に変える（既定 1 なので今の動きは変わらない）。
  /// `&mut ActorSystem` を取るので、`body` の中から `spec`（`FraktorSpec`）を通して
  /// `within`／`expect_msg`／`actor_of` を呼ぶことはできない。フィルタ 1 本のケースで使う。
  pub fn intercept<R>(&self, system: &mut ActorSystem, body: impl FnOnce() -> R) -> R;
}

// crates/actor-testkit/bundle/src/fraktor_spec.rs（新規の中1 の口。`FraktorSpec` 自身が `system_mut` を持つので借用が衝突しない）
impl FraktorSpec {
  /// 既存の `EventFilter::intercept` の `FraktorSpec` 版。ブロックの中で
  /// `self.within`／`self.test_kit_mut().expect_msg`／`self.system_mut().actor_of_named` を呼べる。
  pub fn intercept<R>(&mut self, filter: &EventFilter, body: impl FnOnce(&mut Self) -> R) -> R;
  /// 新規。原典 `filterEvents(filters: EventFilter*)(block)`（testkit `package.scala:25-48`）。
  /// implicit の system の上でブロックを回す原典に合わせ、`&mut FraktorSpec` を受ける。
  /// すべてのフィルタを同時に張り、`body` → `run_until_idle()` のあと、
  /// どのフィルタも一致の数がそれぞれの occurrences と等しいことを確かめて、すべて外す。
  pub fn filter_events<R>(&mut self, filters: &[EventFilter], body: impl FnOnce(&mut Self) -> R) -> R;
}
```

- **なぜ `EventFilter` の関連関数にしないか（中1）**：原典は `filterEvents(...) { fsm ! TestUnhandled; within(3.second) { ...; expectMsg(Unhandled(Tick)) ... } }` と、ブロックの中で `within` と `expectMsg` を呼ぶ（`FSMTimingSpec.scala:143-159`）。ActorRefSpec のケース 1・11 もブロックの中で `actorOf` を呼ぶ（`ActorRefSpec.scala:156-283`、`:443`）。実物の `EventFilter::intercept` は `&mut ActorSystem` を取り、`ActorSystem` は `Clone` を持たない（`actor_system_value.rs:89-95`）ので、ブロックの中で `spec.within`／`spec.test_kit_mut()`／`spec.system_mut()` を呼ぶと借用が衝突する。既存のテストはこれを避けるため `registry.arm`／`matched`／`disarm` を手で書いている（`supervisor_tree_spec.rs:101-127`、`ticket669_spec.rs:126-127`、`actor_timeout_spec.rs:72`）。だから、ブロックの中で `spec` を使うケース（FSMTimingSpec ケース 10、ActorRefSpec ケース 1・2・11）は `FraktorSpec` の口を使う。ブロックの中で `spec` を使わないケースは既存の `EventFilter::intercept` で足りる。どちらを使うかは §1.2・§1.3・§1.3.1 の各ケースに書いた。`run_until_idle` のあとで `occurrences` と照合する手順は今の設計のままである。

- **照合の規則**（原典 `doMatch`）：`level` が合うこと、`source` があれば `log_source` と完全一致すること、`text` が `Exact`／`Start`／`Contains` ならそれに合うこと。`Error` はさらに `cause_name` が合うこと。`Error` の文面は、原典 `ErrorFilter.matches`（`TestEventListener.scala:332-339`）と同じく `message()` と `cause_message()`（§3.4）の**どちらかが合えば**当たる。`with_message`・`start`・`contains` は最後に呼んだもの 1 つが効く（原典も `message`／`pattern`／`start` の 1 つしか持たない）。
- **`pattern` の代わりに `contains` にする理由**：原典の `pattern` は正規表現で、`findFirstIn`（部分一致）で照合する。このテストで要るのは `"/user/failingActor:"` だけで、正規表現の特殊文字を含まない。部分一致の結果は原典と同じになる。正規表現を入れるには、外部の crate（`regex`）を testkit に足す判断が要る。これはこの issue の範囲ではない。正規表現でないものを `with_pattern` と呼ぶと、原典の `pattern` と同じだと読み違えられる。そこで、していることのとおり `contains` と名付ける。正規表現の要る移植（例：`ActorTimeoutSpec.scala:30` の `".*unhandled message from.*hallo"`）が来たときに、別の issue で `pattern` を足す。
- **`occurrences` の既定**：原典の既定は `Int.MaxValue`（数を確かめない。`TestEventListener.scala:194-204`、`:107-110`）である。設計の時点の port の `intercept` は 1 件を固定で確かめていて、既存のテストはそれに頼っていたので、既定は 1 のままにするとした。これは原典と違っていた。[#425](https://github.com/fraktor-io/fraktor-rs/issues/425) で既定を `usize::MAX` に戻し、原典どおり数を確かめないようにした（PR #554、`b09f74a`。本番 `crates/actor-testkit/bundle/src/event_filter/event_filter_value.rs:74`・`:87`・`:95`・`:109`、件数の判定は `EventFilter::assert_matched`（`:126`）。main `c3641762`。差の一覧の #425 の行）。原典で `occurrences` を書いているケース（このテストではすべて）は `with_occurrences` で同じ数を書く。
- **一致の数え方**：原典の `TestEventListener.filter`（`TestEventListener.scala:593-597`）は、張った順の新しいものから `exists` で見る。1 つの事象は最初に当たった 1 本のフィルタにしか数えない。設計の時点の `EventSinkRegistry::publish` は、当たったフィルタのすべてに数えていた。この issue で張るフィルタは重ならない（ケース 10 の 2 本は完全一致の文面が違う。ケース 1・2・11 は 1 本だけ）ので、どちらの数え方でも結果は原典と同じになる。数え方を変えると、張ったままにしている `actor_timeout_spec.rs:72` の `EventFilter::warning()` と後から張るフィルタの関係が変わる。そのため、この issue では変えない。別件として上げる（§8）。この差は別件の issue にはならず、[#382](https://github.com/fraktor-io/fraktor-rs/issues/382) で原典どおりに戻した（PR #583、`e6ae767`。本番 `crates/actor-testkit/bundle/src/event_filter/event_sink_registry.rs:209-218`（main `c3641762`）は、張った順の新しいものから見て、最初に当たった 1 本にだけ数える。差の一覧の #382 の行）。
- **`EventSinkRegistry` の中の直し**：`arm` が返す値を、`Vec` の添字から単調に増える ID に変える。`filter_events` で複数を張って外すときや、`intercept` を入れ子にしたときに、`Vec::remove` で添字がずれないようにする。公開のシグネチャは変えない。
- **既存のテスト 2 本（低11）**：`local_actor_ref_provider_spec.rs:105` と `actor_configuration_verification_property_test.rs:143` は、今は `EventFilter::warning().with_message(&format!("unhandled message from {}", dead_letters.path()))` と書き、引数が捨てられていたので通っている。**第 2 段では、いま出る文面の完全一致に書き直しはしない。** そうすると原典と違う今の文面の形（`Actor[...]` の包みと、`"hello"` の引用符）をテストに固めてしまう。次のどちらかにする。
  1. 今は `start(&format!("unhandled message from {}", dead_letters.path()))` に留める（原典の `EventFilter.warning(start = ...)` の形でもあり、元のテストの意図「文面の先頭」を守る）。
  2. この issue で足す `display_text`（§3.2(a)）を使い、`publish_unhandled` の文面を原典の形（`"unhandled message from Actor[{path}]: {msg}"`、`msg` は引用符なし）に直してから完全一致にする。原典 `LocalActorRefProviderSpec.scala:76, 89, 102` の文面は `s"unhandled message from Actor[$deadLettersPath]: $message"`、`TestEventListener.scala:583` も同じ形である。
  - 第 2 段の担当は **1 を既定**とし、2 は実装の担当と相談して文面を直す場合だけ選ぶ。`publish_unhandled` の文面そのものの修正は #198 の前からある別件（§8）であり、この issue の範囲を広げない。テストは変えても「先頭一致」で通り続ける。

## 4. 守る性質（不変条件）

| 番号 | 不変条件 |
|:---:|:---|
| I1 | 状態タイマの選択と張り直し（`FSM.scala:511-513, 755-763, 768-772, 817-914`）：通常メッセージと受理された名前付きタイマ印は、処理前に状態タイマを取り消し `state_generation` を 1 進める。遷移が成立したら、`for_max(Infinite)` なら張らず、`for_max(After(d))` なら `d` で張り、上書き無し（`goto`, `stay()`, 未処理既定の `stay()`）なら遷移先状態の既定タイムアウトがあれば張る（同一状態への `goto` も入り直しとして張り直す）。同一状態への複数回 `when_with_state_timeout` は `timeout.or(existing)` で合成する。`StateTimeout` 印の受信は `state_generation` を進めず、遷移先が新たなタイムアウトを張らない限り `is_state_timer_active` を維持する。購読・購読解除・`ListenerTerminated` は状態タイマを取り消さず世代も進めない |
| I2 | 世代分離と再起動 `instance_id` 分離：`state_generation` と `named_timer_gen` は別カウンタであり、名前付きタイマの開始・取り消しは状態タイマを無効化しない（[PR #275](https://github.com/fraktor-io/fraktor-rs/pull/275)）。また全印は `Fsm` 個体ごとの一意な `instance_id` を運び、再起動で新個体のローカル世代が 0 から始まっても旧個体の名前付きタイマの印は決して受理されない。状態タイムアウトの印は原典 `FSM.scala:818-821` どおり世代だけで照合する（設計の時点は状態タイムアウトの印も受理しないとしていた。#424 で戻した、§3.1(a)） |
| I3 | 名前付きタイマの即時性と一回性：状態関数・`on_transition_with_view` 内の開始・取り消しは即座にライブ表へ反映され、同一ハンドラ内の `is_timer_active` が最新状態を返す。同名の開始は置き換えであり旧印は破棄される。`Single` は高々 1 回だけ発火して表から消え、`FixedDelay`／`FixedRate` は取り消されるまで続く。無い名前の取り消しは何もしない。存在しない状態への `goto` は、状態を変えず、`stopReason` が立っていなければ名前付きタイマをすべて取り消して `stopReason` を立てる。立っていれば何もしない（`FSM.scala:886-888, 933-940`）。`stopReason` は遷移が成功すると消える（`:899`。#357、§11.3） |
| I4 | 停止の後始末：アクターが止まると（正常停止・失敗停止を問わず）、`post_stop` の `terminate` が名前付きタイマ・状態タイマの全期限を `Executor` 期限索引から削除し、**停止の後に新しい期限が撃たれない**（ケース 3。原典 `FSM.scala:924-931, 933-946` の `terminate`）。ただし `stopReason` が立ったまま止めたときは、原典どおり `terminate` が働かず、張ったタイマは止めたあとに 1 回撃って `DeadLetter` になる（#357、§11.3）。止めても状態タイマの枠（機械の中の値）は残る。止まりきったあとの `TestFsmRef` は、原典の `TestFSMRef` と同じく、どの口も `"underlying actor is terminated"` で panic するので、枠は `TestFsmRef` からは読めない（#361、§11.4）。panic で残った `pending_ops` は、後始末が `terminate` の前に `Executor` へ届ける（§11.3）。開始の失敗のあとは、原典と同じく `post_stop` も `terminate` も走らず、張ったタイマは止めたアクターへ 1 回撃つ（§11.3）。システム終了（`stop_all`）は残った期限をすべて捨てる。停止の前にメールボックスへ入った印は、原典と同じく（止めたアクターの郵便受けに届くので）`DeadLetter` として流れることがあり、これは I4 の破れではない。また全 FSM タイマは `Executor` 単一ドライバのみで駆動され、二重発火しない |
| I5 | 未処理イベントの警告とハンドラ差し替え：状態関数もカスタム `whenUnhandled` も `None` を返したイベントは、`log_source = self.path()` で `"unhandled event {event} in state {state}"` の `Warning` を 1 回だけ発行し、`FsmState::stay()` として `make_transition` を通る（状態・データは不変、既定 `stateTimeout` があれば再張り直し）。`FsmState::with_unhandled`／`clear_unhandled` の変更は次のイベントから効く |
| I6 | 子の参照：`ActorContext::child(name)` が `Some(ref)` を返すのはその名前の生存中の子がいるときだけであり、返る参照は生成時の参照と等しい。停止完了後は `None` |
| I7 | 非同期生成の失敗の後始末：factory または `pre_start` の panic は `Create` で捕捉され、`ActorInitializationException` のエラーログ（文面は panic の文面、原因の文面は `"{path}: exception during creation, root cause message: [{reason}]"`）が出て監督が `Stop` する。停止完了（`run_until_idle()`）後に名前が解放されて再利用でき、系は健全なまま後続の生成を受け付ける |
| I8 | `ActorRef` 等価の不変：本 issue は `ActorRef` の等価性 `(id, generation)` を変えない。ケース 5 で未存在パス解決結果の 4 性質を検証し `==` 比較を行わないのはこの帰結である |

## 5. PBT（決定論的実行）

外部クレートは足さず、既存の移植（`receive_timeout_property_test.rs` 等）と同じ固定 seed の SplitMix64 で書く。原典外であり台帳の件数には含めない。置き場所は `crates/actor/bundle/tests/fsm_timing_property_test.rs` と `crates/actor/bundle/tests/actor_ref_property_test.rs` とする。

| 番号 | 性質と決定論的実行の仕組み | 確かめる不変条件 |
|:---:|:---|:---|
| P1 | 名前付きタイマとキュー滞留印のモデル照合（`fsm_timing_property_test.rs`）：案 C＋`ActorSystem::set_clock`（手動時計）を使い、`receive_timeout_property_test.rs` と同じく決定論的にランダム操作列（開始・置き換え・取り消し・`is_timer_active` 同一ハンドラ内検査・時計進め・通常メッセージ送信・再起動・停止。停止の置き方と期待、遅延 0 と `Duration::MAX` の筋書きは §10.2）を流し、Pekko `FSM.scala` の参照モデルと発火イベント列を完全一致比較する。**参照モデルも本実装と同じ規則で発火列を作る**：同じ期限の行は予約した順（`seq`）に撃ち、FSM の索引と受信タイムアウトの索引も `(期限, seq)` の順に合わせて撃つ（§3.1(c)、中3）。**ケース 7 の裏付けとして**「タイマ開始 → `run_until_idle()` → `Cancel` メッセージ送信（未実行） → 時計を期限まで進める → `run_until_idle()`（先頭で期限発火がメールボックス末尾へ印を積み、`Cancel` が先に実行された直後に滞留していた旧印が捨てられる）」の確定的シーケンスと、再起動後に旧 `instance_id` の滞留印が捨てられるシーケンスを明示的に含める。**これはケース 7 の移植の代わりに数えない**（§1.4） | I2、I3、I4 |
| P2 | 状態タイムアウト選択のモデル照合（`fsm_timing_property_test.rs`）：`ActorSystem::set_clock`（手動時計）の下で、状態の既定タイムアウト（なし／有限／複数回 `when_with_state_timeout` 合成）× `for_max` 上書き（なし／`After`／`Infinite`）× 遷移種別（`goto`／同一状態 `goto`／存在しない状態への `goto`／`stay()`／未処理イベント／`StateTimeout` 受信／名前付きタイマ受信）のランダム列を流し、発火時刻・発火回数・**同じ期限の行の撃つ順（予約した順、`seq`）**・古い印の破棄が Pekko 参照モデルと完全一致することを検証する（`stopReason` が残っているあいだの差が出る列の形は、#357 が直るまで外し、直したら戻す。§10.2、§11.3）。P1 と同じく、参照モデルは §3.1(c) の `(期限, seq)` の規則を使う。**ケース 8 の移植の代わりには数えない**（§1.4） | I1、I2、I5 |
| P3 | 初期化失敗の後始末と `child` 一貫性（`actor_ref_property_test.rs`）：factory／`pre_start` で失敗する名前付き生成と成功する名前付き生成・停止のランダムな列について、各生成後に `system.run_until_idle()` で非同期 `Create` → 監督 `Stop` → 終了完了まで進めた後、失敗した名前は必ず再利用でき、成功した生存中の子はすべて相異なる参照を持ち、`context.child(name)` の結果が参照モデル（生存集合）と常に一致することを検証する | I6、I7 |

**P1〜P3 と Quint の分担（#343、2026-11-28）**：P1〜P3 のファイルは PR #288 のマージの時点で無かった（#314）。`fsm_timing.qnt` は P1〜P3 の代わりにならない。Quint が持つのは、時刻を持たない部分だけである。

| 性質 | Quint が持つか | 持たないなら担うもの |
|:---|:---|:---|
| P1：取り消し・置き換え・再起動のあとに滞留した古い名前付きの印が捨てられる | 持つ（`staleNamedNeverFires`、run `cancelledTimerQueuedMarkDroppedTest`・`restartInstanceIdDropsOldMarksTest`） | — |
| P1：`Single` は 1 回、繰り返しは取り消すまで続く | 持つ（`singleFiresOnce`・`singleLeavesTable`・`repeatStaysInTable`、run `repeatedTimerKeepsFiringUntilCancelledTest`） | 回数と間隔は P1 |
| P1：同じハンドラの中の `is_timer_active` の即時性、撃つ順（`(期限, seq)`）、`FixedRate` の追いつき、間隔 0 の panic、`FixedDelay` と `FixedRate` の違い | 持たない（時刻と順を持たない） | P1（#314） |
| P2：状態タイムアウトの選択（既定・`After`・`Infinite`・`stay()`・未処理・同一状態の `goto`・存在しない状態） | 持つ（`armedMatchesSelection`・`infiniteNeverArms`。存在しない状態への遷移は、どの上書きでも新しい期限を張らないことを `armedMatchesSelection` と run `gotoNonExistentUnderForMaxAfterArmsNothingTest` が見る。変異 M29 が両方で落ちる） | 時刻と、張った期限が実際に撃つことは P2（§10.2）。Quint の run も撃てることを見る（M17・M28）が、時刻は持たない |
| P2：名前付きの印を受けて張り直したあとに古い `StateTimeout` の印が捨てられる（ケース 8 の張り直す形） | 持つ（run `namedMarkRearmDropsOldStateMarkTest`、`currentGenStateMarkIsLive`） | 本番の側は P2（#314）。世代の `+= 1` だけを落とし `state_timer_armed` は `None` にする誤りが、直す前の本番の `fsm.rs:965` のガードを通して見えるのはこの道だけなので、P2 に決まった筋書きとして入れる（§10）。#356 でガードを外したあとは、遷移先が張らない形も入れる（§11.2。どちらも試作で実測した） |
| P2：撃つ時刻と回数、`when_with_state_timeout` を複数回呼んだときの `timeout.or(existing)` の合成 | 持たない | P2（#314） |
| P3（I6・I7） | 持たない（このモデルの外） | P3（#314） |
| FSMTimingSpec ケース 2・4 の `Cancel` の返事 | 持たない（§6.6） | `fsm_timing_spec.rs`（#313） |

## 6. 状態遷移と Quint（1 ファイル仕様）

**書く（本設計と同時に作成・検査済み。2026-11-28 に #341〜#344 で直した）。** 既存の `crates/actor/kernel/specs/interface/test_fsm_ref_contract.qnt`（#181）は `TestFsmRef` の外部 `set_state` とハンドル中心であり、通常の `Fsm` の状態タイムアウト選択（既定値・`forMax(Infinite)`・`forMax(After)`・`stay()`・未処理イベント・`StateTimeout` 受信時の再張り直し）と再起動時の `instance_id` 分離を持たない。

`scripts/quint-check-specs.sh` の規約（`crates/*/specs/*.qnt` の各ファイルに `init`/`step`/`val invariant`・`*Test` で終わる `run` が 1 本以上・`quint run --invariant=invariant` で `max > 1`）に従い、本体・不変条件・正のテスト・負の対照を **`crates/actor/kernel/specs/interface/fsm_timing_contract.qnt` の 1 ファイル** にまとめる（レビュー M3）。変異・到達・本数の確かめは `scripts/quint_fsm_timing_mutants.py` で再現できる（§6.5）。

**その後の `.qnt` の変更（#427 で main `c3641762` と照らした。2026-12-06）**：§6.1〜§6.5 は 2026-11-28 の形のまま残している。そのあと `fsm_timing.qnt` の中身は 4 回変わった（ほかに、#777 の注の 1 行と、#1122 の crate 分けがある。#1122 でファイルの場所は変わっていない）。

- [#369](https://github.com/fraktor-io/fraktor-rs/issues/369)（PR #493、`1eddee5`）：名前付きタイマのメッセージを、印の送り手ではなく dead letters から届ける形にした。変数 `namedDispatch`、不変条件 `namedDispatchMatches`、run `namedPayloadOnlyAtMachineTest` を足した。
- [#424](https://github.com/fraktor-io/fraktor-rs/issues/424)（PR #604、`673b726`）：状態タイムアウトの印を、原典どおり世代だけで照合する形にした（`receiveStateMark` は `m.gen == stateGen` で受理する）。`staleStateNeverFires` が見るのは今の個体の印だけになった（`staleStateAccepted` は `m.inst == curInst` のときだけ立つ）。変数 `liveSids`・`lastAcceptedStateInst` を足した。run `restartInstanceIdDropsOldMarksTest` は、`restartDropsOldNamedMarkAndAcceptsMatchingStateMarkTest`・`restartDropsOldStateMarkWhenGenDiffersTest`・`restartAcceptingOldStateMarkKeepsStandingStateDeadlineTest` の 3 本に分けた。
- [#894](https://github.com/fraktor-io/fraktor-rs/issues/894)（PR #1112、`175b495`）：[#357](https://github.com/fraktor-io/fraktor-rs/issues/357) の停止の理由をモデルに写した。変数 `stopReason`（`NoStopReason`・`MissingState`・`Normal`・`Shutdown`）と `canTerminate` を足し、存在しない状態への遷移と停止の後始末は理由が立っていないときだけ働く（`clearsOnMissingState`、`stopWith`）。不変条件 `stoppedNeverArms`・`stoppedNeverFires` は `stopReason != MissingState` のときだけを見る形にした。run `fsmStateStopRecordsNormalTest`・`recordedReasonKeepsTimerUntilItFiresTest`・`stopWithRecordedReasonLeavesDeadlineTest` を足した。§6.2 の表（`stoppedNeverArms`・`stoppedNeverFires` の行）、§6.4 の 3、§11.9 の「モデルは #357 を写していない」は、この変更の前の記録である。
- [#893](https://github.com/fraktor-io/fraktor-rs/issues/893)（PR #1120、`faa190c`）：期限の予約を写す変数 `timing`（tick、今の時刻、予約の表、断った理由）を足し、取消の時点、間隔 0 の反復、tick ごとの期限の上限を見る run を 8 本足した（`cancelBeforePanicDoesNotDeliverTest` など）。
- 今の数：不変条件は 12 個、run は 45 本（正 35 本・負の対照 10 本）。負の対照は §6.3 の 10 本のままである。
- `.qnt` の注は、`restartDropsOldNamedMarkAndAcceptsMatchingStateMarkTest` が変異 G1 も落とすと書いている。§6.4 の 1 の「G1 は等価」と §6.5 の変異の表は #424 の前に測ったもので、測り直していない。

### 6.1 状態と action

- **状態**：
  - 寿命と個体：`alive`、`curInst`／`nextInst`（`instance_id`）。
  - 機械：`state`（既定タイムアウト無しの `SNoTimeout`、既定タイムアウトありの `SWithTimeoutA`／`SWithTimeoutB`、存在しない `SNonExistent`）、`stateGen`、`namedGen`。
  - 状態タイマの枠：`stActive`（原典の `timeoutFuture.isDefined`、つまり `isStateTimerActive`）、`stGen`・`stSid`（最後に張った世代と期限）。
  - `Executor` の状態タイマの行：`liveSid`（取り消されていない期限、無ければ -1）と `stIssued`（その期限はもう撃った）。**`liveSid` はゴーストではない**。`stateTimerDue` はこれで有効になる（#344。前の版は「ゴースト」と書いていた）。
  - 名前付きタイマ表 `timers`（行は世代・繰り返しか・登録の番号 `eid`）。
  - メールボックスに滞留した印：`namedMarks`・`stateMarks`。**どちらも `List`**。同じ印の 2 回目の配送をまとめずに残すため（#342 で `stateMarks` も `Set` から `List` にした）。
  - 不変条件と witness のためのゴースト：`nextEid`、`nextSid`、`deadEids`、`lastOverride`、`lastTarget`、`keptAfterMark`、`staleStateAccepted`、`staleNamedAccepted`、`acceptedSingle`、`acceptedSingles`（`eid` → 受理した回数）、`acceptedRepeat`（最後に受理した繰り返しタイマ）、`stateFires`（期限 → 撃った回数）、`firedAfterStop`、`lastAction`（最後の action とその枝）。
- **action（`step` の 9 つの枝）**：`receiveOrdinary(kind, target, ov)`（`Goto`／`Stay`／`Unhandled` × `NoOverride`／`OverrideAfter`／`OverrideInfinite`）、`startNamedTimer`、`cancelNamedTimer`、`namedTimerDue`、`stateTimerDue`、`restartActor`、`stopActor`、`receiveNamedMark`（受理 `acceptNamedWith`／破棄 `dropNamed`）、`receiveStateMark`（受理 `acceptState`／破棄 `dropState`）。
  - `namedTimerDue` と `stateTimerDue` は `Executor` の行だけで有効になり、`alive` を見ない（`Executor` は行しか知らない）。止めたときに行が残れば撃つので、I4 を振る舞いで確かめられる（#344）。
  - `restartActor` と `stopActor` は 4 回に 1 回だけ選ばれる（`lifecycleDraw`）。止めると trace が終わるので、ほかの枝と同じ重みで選ぶと trace の平均が 6 手ほどになっていた（#344）。選ぶ頻度を変えるだけで、届く状態は変わらない。
- **止めた後の再起動は作らない。** 原典でも止めたアクターは再起動しない。前の版の §6 が「実装の担当と決める」と残していた 2 点のうち、`namedMarks` の `List` 化は前の版でされ、こちらはこの決定で閉じる。

### 6.2 不変条件（`val invariant`、2026-11-28 の 11 個。今は 12 個、§6 の冒頭の注）

| 不変条件 | 設計 | 見るもの | 見ていないもの |
|:---|:---|:---|:---|
| `armedMatchesSelection` | I1 | 枠の張り方が選択の規則と合う（規則は `selectionShouldArm` を使わずに書き下し直す。レビュー低1）。存在しない状態への遷移では、どの上書きでも新しい期限が無い（#359 の読みで足した。変異 M29） | 存在しない状態への遷移のあと枠が残るか落ちるか（`keptAfterMark` が枠と一緒に動くので見られない。run `stateTimeoutToNonExistentKeepsSlotTest` が見る。変異 M25）、張った期限が実際に撃つこと（run が見る。変異 M17） |
| `infiniteNeverArms` | I1 | `forMax(Infinite)` のあとに期限が無い | — |
| `staleStateNeverFires` | I1・I2・M1 | 取り消された期限の印を受理しない | — |
| `currentGenStateMarkIsLive`（#341 で足した） | I1・I2 | 今の個体の印で、今の世代を持つものは、今張っている期限の印である。**受理の時点ではなく滞留した印を見る**ので、世代を進め忘れた遷移はその手で破れる。遷移先が張るかどうかにも、本番のガードにもよらない。これが成り立つことが、原典の世代だけの照合で足りる理由であり、本番のガードが余分である理由でもある | — |
| `staleNamedNeverFires` | I2・I3・M1 | 取り消し・置き換え・再起動・存在しない状態への遷移で死んだ登録の印を受理しない | — |
| `stoppedNeverArms` | I4 | 止めたあとに期限と表が残らない。枠（`stActive`）は求めない：原典は止めたあとも機械の中の `timeoutFuture` が残りうる（§6.4 の 6、#361。`TestFSMRef` からは読めない、§11.4）。前の版は `not(stActive)` も求めていた（原典より強い）。枠が残ることは run `stopKeepsStateTimerSlotTest` が見る（変異 M13） | 理由（`stopReason`）が立ったままの停止で表が残ること（#357。モデルは #357 を写していない。§11.9） |
| `stoppedNeverFires`（#344 で足した） | I4 | 止めたあとに期限が撃たない（`Executor` の行だけで撃つので、止め方の誤りがそのまま振る舞いに出る） | 止める前に積まれた印の `DeadLetter`（I4 の破れではない）。理由（`stopReason`）が立ったままの停止で、残った行が 1 回撃って `DeadLetter` になること（#357。モデルは #357 を写していない。§11.9） |
| `stateTimerFiresOnce`（#342 で足した） | I4 | 1 つの期限を `Executor` が 2 回撃たない | `FixedRate` の追いつき（名前付きタイマは 1 つの行が何度でも撃てる形にしている） |
| `singleLeavesTable` | I3 | 受理した `Single` は表から消える | — |
| `singleFiresOnce` | I3 | 1 つの `Single` の登録を 2 回受理しない | — |
| `repeatStaysInTable`（#343 で足した） | I3 | 受理した繰り返しタイマは、取り消し・置き換えまで表に残る | — |

設計の I5（未処理の警告とハンドラの差し替え）は、未処理のときに既定のタイムアウトを張り直すこと（`Unhandled` の種類、負の対照 3・8）だけを持つ。警告の回数と `with_unhandled`／`clear_unhandled` は持たない。I6・I7・I8 はこのモデルの外である。

### 6.3 run（2026-11-28 の 31 本：正 21 本・負の対照 10 本。今は 45 本、§6 の冒頭の注）

- **正（21 本）**：`defaultTimeoutOnEnterAndStayTest`、`unhandledRearmsDefaultTimeoutTest`、`forMaxInfiniteDisablesDefaultTimeoutTest`、`forMaxAfterOverridesNoDefaultTest`、`sameStateGotoRearmsTimeoutTest`、`stateTimeoutRearmsWhenTargetHasDefaultTest`、`namedTimerDoesNotInvalidateStateTimerTest`、`namedTimerMarkCancelsStateTimerTest`（ケース 8 の原典の形。遷移先は張らない）、`restartInstanceIdDropsOldMarksTest`、`stopClearsAllTimersTest`（止めたあとに撃てないことも見る）、`gotoNonExistentClearsTimersTest`、`duplicateDeliveryStaysQueuedTest`、`singleRestartedUnderSameNameFiresOnceTest`、および今回足した・直したもの：
  - `namedMarkRearmDropsOldStateMarkTest`（#341）：ケース 8 の張り直す形。A へ移る → 名前付き `a` を張る → `a` が撃つ → 状態タイマが撃つ → `a` を受理して既定のタイムアウトのある B へ移る（張り直す）→ 古い状態タイムアウトの印が届いて捨てられる。本番のガードがあっても、ここでは枠がまた立つので、世代だけが古い印と新しい期限を分ける。
  - `stateTimerFiresOnceTest`（#342）：1 回張った状態タイマは 1 回撃つと、もう撃てない（`.fail()`）。
  - `cancelledTimerQueuedMarkDroppedTest`：ケース 7 の形。印が積まれてから取り消し、同じ名前で張り直すと、古い印は捨てられる。
  - `repeatedTimerKeepsFiringUntilCancelledTest`（#343）：ケース 9 の形。繰り返しタイマは受理のたびに表に残り、取り消すと撃てない。
  - `stateTimeoutToNonExistentKeepsSlotTest`（#344。前の名前は `stateTimeoutToNonExistentClearsSlotTest`）：`StateTimeout` の印から存在しない状態へ移ると、状態は変わらず、表は空になり、期限は無いが、`stActive`（`isStateTimerActive`）は原典どおり真のまま残る。
  - `gotoNonExistentUnderForMaxAfterArmsNothingTest`（#359 の読みで足した）：存在しない状態へ `forMax(After)` で移っても期限を張らない。`StateTimeout` の印からの道（枠は残る）と、通常のメッセージの道（枠は落ちる）の両方を見て、最後に `stateTimerDue` が撃てないこと（`.fail()`）を見る。
  - `stopKeepsStateTimerSlotTest`（#361）：状態タイマを張ったまま止めると、期限は消えるが枠（`stActive`、機械の中の `timeoutFuture`）は真のまま残り、もう撃てない（`.fail()`）。止まりきったあとの `TestFSMRef` からは、この値は読めない（§11.4）。変異 M13（止めると枠を落とす、前の版の形）を落とす。
  - `stopAfterUnarmedMessageKeepsEmptySlotTest`（#361）：張らない遷移のあとに止めると、枠は偽のまま。変異 M30（止めると枠を立てる）を落とす。
- **負の対照（10 本。どれも本物の action を別の引数で呼んだもので（再起動は引数 2 つ、ほかは 1 つ）、ゴーストを手で書き換えない）**。番号は `.qnt` の `Defect` の番号と同じである。2・3・4・7・8 は別々のレビューの指摘から来たが、モデルでは同じ 1 手（今の状態へ戻る `NoOverride` の遷移で何も張らない）になる。`kind` が決めるのは実際の遷移先と上書きだけで、`Stay`・`Unhandled`・今の状態への `Goto` ではどちらも同じだからである（run の始まりの状態が A か B かだけが違う）。**区別できる誤りは 6 種類**（1、2〜4・7・8、5、6、9、10）：
  1. `bugForMaxIgnoredTest`（`forMax(Infinite)` を無視して既定タイムアウトを張る）
  2. `bugStayDropsDefaultTimeoutTest`（`stay()` で既定タイムアウトを張り直さない）
  3. `bugUnhandledDoesNotRearmTest`（未処理イベントで `makeTransition(stay())` を通らず既定タイムアウトを落とす）
  4. `bugSameStateGotoDoesNotRearmTest`（同一状態 `goto` で張り直さない）
  5. `bugStayKeepsOldTimerTest`（`stay()` で世代を進めない。`receiveOrdinaryWith(stateGen, …)`。滞留した印がその手で `currentGenStateMarkIsLive` を破り、受理されて `staleStateNeverFires` を破る。#344：前の版は壊した action が自分で `liveSid` を -1 にして違反を作っていた）
  6. `bugRestartReusesInstanceIdTest`（再起動時に `instance_id` を変えず、ローカル世代 0 始まりで旧個体の名前付きタイマの印が誤一致して `staleNamedNeverFires` を破る。状態タイムアウトの印は原典どおり世代だけで照合するので、この対照の対象ではない）
  7. `bugNoOverrideNeverArmsTest`（レビュー低1 の変異 1：`NoOverride` で何も張らない）
  8. `bugUnhandledOnlyNeverArmsTest`（レビュー低1 の変異 2：未処理のときだけ張らない）
  9. `bugNamedMarkKeepsGenerationTest`（#341：名前付きの印を受理しても世代を進めない。`acceptNamedWith(stateGen, …)`。ケース 8 の原典の形の道で `currentGenStateMarkIsLive` が破れ、古い印が受理されて `staleStateNeverFires` が破れる）
  10. `bugStateTimerFiresTwiceTest`（#342：`Executor` が 1 つの期限を 2 回撃つ。`stateTimerDueWith(false)`。`stateTimerFiresOnce` が破れ、2 通目が滞留して、1 通目の受理のあとに `currentGenStateMarkIsLive` が、2 通目の受理で `staleStateNeverFires` が破れる）

### 6.4 原典との差

| # | 差 | 原典の行 | モデル | 本番 | 扱い |
|:---:|:---|:---|:---|:---|:---|
| 1 | 状態タイムアウトの印を、枠が立っていること（`state_timer_armed == Some(generation)`）でも照合する | `FSM.scala:818-819`（`generation == gen` だけ） | 原典どおり持たない | 持つ（`fsm.rs:965`） | **直す（[#356](https://github.com/fraktor-io/fraktor-rs/issues/356)、§11.2）**：本番の `fsm.rs:965` から `state_timer_armed` の照合を外し、旗（`:124`）とその書き込みも消して、原典どおり世代だけ（と設計 M1 の個体。個体の照合はその後 #424 で外した、この表の 2）で照合する。正しい実装では結果を変えない（変異 G1 は正の run と不変条件を 1 つも落とさない。`currentGenStateMarkIsLive` が成り立つので余分）が、世代の進め忘れ（M05）を、遷移先が張らないケース 8 の道で隠す。これは本番に M05 を入れた試作で実測した（§11.2。前の版の「推測、走らせていない」を置き換える）。ガードを外しても既存のテストは 1 つも変わらない（実測）。Quint は変えない。変異 G1 は、外したガードを戻す変異として残す。`stActive` と `state_timer_armed` は `StateTimeout` から存在しない状態へ移る道で値が違う（モデルは真、直す前の本番は `None`。差 4）が、その道では `liveSid = -1` なので今の世代の印は滞留しない。だから G1 を等価とする判定は変わらない |
| 2 | 状態タイムアウトの印も `instance_id` を運び、前の個体の印を捨てる | `FSM.scala:818`（`TimeoutMarker(gen)` は持ち主を運ばない。持ち主の照合は名前付きの `:823` だけ） | 持たない（#424 で原典どおりにした。`receiveStateMark` は `m.gen == stateGen` で受理する） | 持たない（`fsm.rs:1032-1035`、main `c3641762`。印は `instance_id` を運ぶが照合に使わない） | 原典より強かった。設計の時点は「設計 M1 の意図的な強化で、直さない」としたが、**直した（[#424](https://github.com/fraktor-io/fraktor-rs/issues/424)、PR #604、`673b726`）**。差の一覧の #424 の行 |
| 3 | 存在しない状態への遷移と停止のたびにタイマを消す | `FSM.scala:934`（`terminate` は `currentState.stopReason` が空のときだけ働く）、`:888`・`:940`（存在しない状態への遷移が `stopReason` を残す）、`:899`（遷移の成功で消える） | いつも消す（#357 を写していない。§11.9） | いつも消す（`fsm.rs:435-446`、`:990-999`。`Executor` も停止で消す、`executor_value.rs:1113`） | **直す（[#357](https://github.com/fraktor-io/fraktor-rs/issues/357)、§11.3）**：`Fsm` が理由の有無を持ち、`terminate` を 1 つの関数にして理由で止める。後始末は panic で残った操作を届けてから `terminate` し、`Executor` の名前付きの行のキーに個体を入れる。`Executor` は停止で FSM の期限を消さず、止めたアクター宛ての期限は 1 回だけ、送り手を `dead_letters` にして `DeadLetter` へ送って消す（2 回目の試作で決めた。§11.8）。直す前に実測した（§11.3 の表：2 回目の存在しない状態への遷移・止めたあと・再起動で、原典は張ったタイマが残り、本番は消す）。あわせて、存在しない状態への遷移で `FsmHandle` のタイマの記録が残る誤り（`TestFsmRef::is_timer_active` が真を返す。原典より弱い側）も直す。P2 で外していた形は、直したらランダムな列に戻す（§10.2）。Quint のモデルは今回は写さない（§11.9 の残り） |
| 4 | `StateTimeout` の印から存在しない状態へ移ったあとの `isStateTimerActive` | `FSM.scala:939`（`timeoutFuture` を取り消すが `None` に戻さない）、`:636` | 原典どおり真のまま（#344 で直した。前の版は偽） | ガードの旗 `state_timer_armed` は `None`（`fsm.rs:443`。差 1 の旗で、#356 で消す）。`is_state_timer_active` の元の `state_timer`（`fsm.rs:129`）はこの道で触らないので真のまま、と読める（読んだだけで、走らせていない） | 観測できる値は原典どおりと読める。本番で走らせて確かめるのは [#358](https://github.com/fraktor-io/fraktor-rs/issues/358) |
| 5 | `Single` が表にある間は何度でも撃てる | 原典のスケジューラは 1 回だけ撃つ | 何度でも撃てる（2 回目以降の印は 1 回目の受理のあと捨てられる） | 1 回だけ（`Executor` が行を消す） | モデルが原典より広い（安全側の近似）。直さない |
| 6 | 止めたあとの `isStateTimerActive` | `FSM.scala:929`（`postStop` が `terminate` を呼ぶ）、`:939`（`timeoutFuture` を取り消すが `None` に戻さない）、`:636`。`TestFSMRef` からは、止まりきったあとは読めない（`TestActorRef.scala:126` が `IllegalActorStateException` を投げる） | 原典どおり残す（`stopActor` は `stActive` を変えない。`stoppedNeverArms` は枠を求めない。run `stopKeepsStateTimerSlotTest`。2026-11-28 に直した。前の版は偽にしていた） | 偽にする（`FsmHandle::clear`、`test_support/fsm_handle.rs:239-245`。§11.4 で実測した） | **直す（[#361](https://github.com/fraktor-io/fraktor-rs/issues/361)、§11.4）**：止めても状態タイマの枠に触らない（#357 の `terminate` は枠に触らず、`FsmHandle::clear` から枠の書き込みを外す）。状態タイマを張っているあいだ（または `StateTimeout` の印のあとで枠が残っているあいだ）に止めると、機械の中の枠は原典どおり真のまま残る。止まりきったあとの `TestFsmRef` は、原典どおりどの口も `"underlying actor is terminated"` で panic する（2 回目の試作で決めた。前の版は `TestFsmRef` から真が読めるとしていて、原典の読み違いだった。§11.4）。通常のメッセージのあとは原典も `None` なので偽のまま。再起動は新しい個体が `None` から始まるので偽（実測）。Quint は先に直した（変異 M13 は、止めると枠を落とす前の版の形になった） |
| 7 | 期限の上限 | `LightArrayRevolverScheduler.scala:248-253`（`checkMaxDelay`：tick の数が `Int.MaxValue` を超える期限、既定の tick 10ms（`reference.conf:948`）で、切り上げ（`:93-97`）を含めて `(2^31 − 1) × 10ms` = 21,474,836.47 秒、約 248.55 日を超える期限を `IllegalArgumentException` で拒む。状態関数の失敗として監督へ渡る） | 持たない（時刻を持たない） | あふれない限り受け付け、`checked_add` があふれたら黙って撃たない（`executor_value.rs:1164-1166`。§11.5 で実測した：`Duration::MAX` でも panic せず、`is_timer_active` は真） | **直す（[#362](https://github.com/fraktor-io/fraktor-rs/issues/362)、§11.5）**：定数 `FSM_TIMER_MAX_DELAY`（10ms × `i32::MAX`）を足し、それを超える期限は張った時点で panic する（名前付きは `FsmView` の開始の関数、状態タイマは `arm_state_timer_with_context`、`TestFsmRef` は呼んだ側）。原典の順に写す：張り直しは古い行を取り消してから投げ、`TestFsmRef::set_state` は遷移してから呼んだ側で投げる。`for_max`・`set_state` の `i64::MAX` ナノ秒は原典の `SomeMaxFiniteDuration` として張らない。文面の秒は 10ms へ切り上げてから出す（2 回目の試作で決めた。§11.5、§11.8）。`Result` にはしない（原典は例外、同じ口の `checkPeriod` も panic）。シグネチャは変わらない。P1 の `Duration::MAX` の筋書きの期待は「張った時点で panic し、監督へ渡る」にする（§10.2） |

### 6.5 確かめたこと（オーナーの決まりの (a)〜(d)、2026-11-28。#359 の読みのあとで測り直した）

**再現の手順**（リポジトリの根で）：

```sh
npm ci
python3 scripts/quint_fsm_timing_mutants.py          # 元の spec、(a) の期待どおりに落ちるか、(b) の witness
python3 scripts/quint_fsm_timing_mutants.py --full --samples 5000   # (a) の表：全変異 × 全不変条件（数十分かかる）
```

- スクリプトは spec を一時ディレクトリへ写し、写しだけを書き換える（`crates/*/specs/` には何も置かない。CI はそこを glob する）。変異は「名前を挙げた定義の中で、決めた文字列 1 か所だけを置き換える」形で、1 か所でなければ止まる。
- `quint run` は既定の Rust の backend に `--seed=0x1` を渡す。同じ seed なら同じ結果になることを確かめた。標本は既定で 20 手 × 10000 本。
- 期待した検査（不変条件か run）で落ちない変異、等価と書いた変異を落とす正の run か不変条件、どの変異にも期待されない不変条件、届かない witness があれば、終了コードが 0 でなくなる。quint が結果を出さずに終わったとき（異常終了、`quint test` の報告がすべての run を 1 回ずつ挙げない、`quint run` が `[ok]` も `[violation]` も出さない）も、0 でなくなる。quint には `FORCE_COLOR` を渡さず `NO_COLOR=1` で呼び、出力の制御列を消してから読む（#359 のレビューのスレッド。前の版は、異常終了や着色した出力で失敗の run を空集合と読み、baseline と G1 の検査が走らないまま通りえた）。
- 重い検査を同時に 2 本（`--jobs` で 4 本まで）走らせ、load average が 50 を超えているあいだは次を始めない。
- `quint run` は標本の検査で、`quint verify` は使っていない。違反が出ないことは「流した範囲で反例が見つからなかった」という意味で、成り立つことの証明ではない。元の spec の `invariant` は、今の版（#359 の読みで `armedMatchesSelection` を強めたあと）を 40 手 × 30000 本、seed 21・22 で流して違反なし（どちらも trace の長さ max 41、平均 22.70）。#361 の直しのあとの版も、同じ 40 手 × 30000 本、seed 21・22 で違反なし（trace の長さは同じ、2026-11-28）。直す途中の版でも seed 1〜4・11・12 で違反なし。

**(a) 壊した版で違反が出るか**（変異は 30 個：M01〜M17、G1、G1M05、M19〜M22、M24〜M30。M18・M23 は外した番号で、下の注のとおり。表は `--full --samples 5000`、つまり 20 手 × 5000 本、seed `0x1` を、#361 の直し（2026-11-28、§11.9）のあとの spec で全変異について流した結果である（`--only` で 15 個ずつ 2 回に分けた）。既定の 10000 本でも、期待した検査で落ちることを全変異で確かめた。「落とした検査」は、違反になった不変条件と、落ちた run。負の対照の run（`bug*Test`）も数に入れて書く）：

| 変異 | 変えたもの | 違反になった不変条件 | 落ちた run（正） | 落ちた負の対照 | 期待どおりか |
|:---|:---|:---|:---|:---|:---|
| M01 | `selectionShouldArm`：`NoOverride` で既定のタイムアウトを張らない | `armedMatchesSelection` | `defaultTimeoutOnEnterAndStayTest`、`gotoNonExistentUnderForMaxAfterArmsNothingTest`、`namedMarkRearmDropsOldStateMarkTest`、`namedTimerDoesNotInvalidateStateTimerTest`、`namedTimerMarkCancelsStateTimerTest`、`restartInstanceIdDropsOldMarksTest`、`sameStateGotoRearmsTimeoutTest`、`stateTimeoutRearmsWhenTargetHasDefaultTest`、`stateTimeoutToNonExistentKeepsSlotTest`、`stateTimerFiresOnceTest`、`stopKeepsStateTimerSlotTest`、`unhandledRearmsDefaultTimeoutTest` | `bugNamedMarkKeepsGenerationTest`、`bugStateTimerFiresTwiceTest`、`bugStayKeepsOldTimerTest` | はい |
| M02 | `selectionShouldArm`：`forMax(Infinite)` で張る | `armedMatchesSelection`、`infiniteNeverArms` | `forMaxInfiniteDisablesDefaultTimeoutTest`、`namedTimerMarkCancelsStateTimerTest` | `bugNamedMarkKeepsGenerationTest` | はい |
| M03 | `selectionShouldArm`：`forMax(After)` で張らない | `armedMatchesSelection` | `forMaxAfterOverridesNoDefaultTest` | なし | はい |
| M04 | `receiveOrdinary`：通常のメッセージで世代を進めない | `armedMatchesSelection`、`currentGenStateMarkIsLive`、`staleStateNeverFires` | `defaultTimeoutOnEnterAndStayTest`、`forMaxAfterOverridesNoDefaultTest`、`gotoNonExistentUnderForMaxAfterArmsNothingTest`、`namedMarkRearmDropsOldStateMarkTest`、`namedTimerDoesNotInvalidateStateTimerTest`、`namedTimerMarkCancelsStateTimerTest`、`restartInstanceIdDropsOldMarksTest`、`sameStateGotoRearmsTimeoutTest`、`stateTimeoutRearmsWhenTargetHasDefaultTest`、`stateTimeoutToNonExistentKeepsSlotTest`、`unhandledRearmsDefaultTimeoutTest` | `bugNamedMarkKeepsGenerationTest`、`bugStateTimerFiresTwiceTest`、`bugStayKeepsOldTimerTest` | はい |
| M05 | `receiveNamedMark`：名前付きの印を受理しても世代を進めない（#341、ケース 8） | `armedMatchesSelection`、`currentGenStateMarkIsLive`、`staleStateNeverFires` | `namedMarkRearmDropsOldStateMarkTest`、`namedTimerMarkCancelsStateTimerTest` | なし | はい |
| G1 | `receiveStateMark`：本番のガード（`fsm.rs:965` の `state_timer_armed` の照合）を、モデルの `stActive` で足す | なし | なし | `bugNamedMarkKeepsGenerationTest` | はい（等価） |
| G1M05 | G1 と M05 を両方入れる | `currentGenStateMarkIsLive`、`staleStateNeverFires` | `namedMarkRearmDropsOldStateMarkTest`、`namedTimerMarkCancelsStateTimerTest` | `bugNamedMarkKeepsGenerationTest` | はい |
| M06 | `receiveStateMark`：前の個体の状態タイムアウトの印を受理する | `armedMatchesSelection`、`staleStateNeverFires` | `restartInstanceIdDropsOldMarksTest` | なし | はい |
| M07 | `namedMarkMatches`：古い世代の名前付きの印を受理する | `singleFiresOnce`、`staleNamedNeverFires` | `cancelledTimerQueuedMarkDroppedTest` | なし | はい |
| M08 | `namedMarkMatches`：前の個体の名前付きの印を受理する | `staleNamedNeverFires` | `restartInstanceIdDropsOldMarksTest` | なし | はい |
| M09 | `cancelNamedTimer`：取り消しても表に残す | `staleNamedNeverFires` | `repeatedTimerKeepsFiringUntilCancelledTest` | なし | はい |
| M10 | `startNamedTimer`：置き換えで古い世代を使う | `staleNamedNeverFires` | なし | なし | はい |
| M11 | `stopActor`：止めても名前付きタイマを残す | `stoppedNeverArms`、`stoppedNeverFires` | `stopClearsAllTimersTest` | なし | はい |
| M12 | `stopActor`：止めても `Executor` の状態タイマの行を残す | `stateTimerFiresOnce`、`stoppedNeverArms`、`stoppedNeverFires` | `stopClearsAllTimersTest`、`stopKeepsStateTimerSlotTest` | なし | はい |
| M13 | `stopActor`：止めると枠を落とす（#361 の前の形。前の版の M13 は向きが逆で、止めても枠を残す、だった） | なし | `stopKeepsStateTimerSlotTest` | なし | はい |
| M14 | `acceptNamedWith`：受理した `Single` を表に残す | `singleFiresOnce`、`singleLeavesTable`、`staleNamedNeverFires` | `namedMarkRearmDropsOldStateMarkTest`、`namedTimerMarkCancelsStateTimerTest`、`singleRestartedUnderSameNameFiresOnceTest` | なし | はい |
| M15 | `acceptNamedWith`：繰り返しタイマを 1 回目の受理で表から消す（#343） | `repeatStaysInTable` | `duplicateDeliveryStaysQueuedTest`、`repeatedTimerKeepsFiringUntilCancelledTest` | なし | はい |
| M16 | `receiveOrdinaryWith`：存在しない状態への遷移で名前付きタイマを残す | `staleNamedNeverFires` | `gotoNonExistentClearsTimersTest` | なし | はい |
| M17 | `applyTransitionWith`：張っても `Executor` に期限を登録しない | なし | `defaultTimeoutOnEnterAndStayTest`、`forMaxAfterOverridesNoDefaultTest`、`gotoNonExistentUnderForMaxAfterArmsNothingTest`、`namedMarkRearmDropsOldStateMarkTest`、`namedTimerDoesNotInvalidateStateTimerTest`、`namedTimerMarkCancelsStateTimerTest`、`restartInstanceIdDropsOldMarksTest`、`sameStateGotoRearmsTimeoutTest`、`stateTimeoutRearmsWhenTargetHasDefaultTest`、`stateTimeoutToNonExistentKeepsSlotTest`、`stateTimerFiresOnceTest`、`stopKeepsStateTimerSlotTest`、`unhandledRearmsDefaultTimeoutTest` | `bugForMaxIgnoredTest`、`bugNamedMarkKeepsGenerationTest`、`bugStateTimerFiresTwiceTest`、`bugStayKeepsOldTimerTest` | はい |
| M19 | `applyTransitionWith`：状態タイムアウトの印の後で枠を残さない | `armedMatchesSelection` | `forMaxAfterOverridesNoDefaultTest`、`gotoNonExistentUnderForMaxAfterArmsNothingTest`、`namedTimerDoesNotInvalidateStateTimerTest`、`stateTimeoutRearmsWhenTargetHasDefaultTest`、`stateTimeoutToNonExistentKeepsSlotTest` | なし | はい |
| M20 | `restartActor`：再起動で `instance_id` を変えない | `armedMatchesSelection`、`currentGenStateMarkIsLive`、`staleNamedNeverFires`、`staleStateNeverFires` | `restartInstanceIdDropsOldMarksTest` | なし | はい |
| M21 | `stateTimerDue`：1 つの期限を 2 回撃てる（#342） | `currentGenStateMarkIsLive`、`staleStateNeverFires`、`stateTimerFiresOnce` | `stateTimerFiresOnceTest` | なし | はい |
| M22 | `restartWith`：再起動で名前付きタイマを残す | `singleFiresOnce`、`staleNamedNeverFires` | なし | なし | はい |
| M24 | `dropNamed`：捨てた名前付きの印をメールボックスに残す | なし | `cancelledTimerQueuedMarkDroppedTest`、`gotoNonExistentClearsTimersTest` | なし | はい |
| M25 | `applyTransitionWith`：`StateTimeout` から存在しない状態へ移ると枠を落とす（前の版の形、#344） | なし | `gotoNonExistentUnderForMaxAfterArmsNothingTest`、`stateTimeoutToNonExistentKeepsSlotTest` | なし | はい |
| M26 | `dropState`：捨てた状態タイムアウトの印をメールボックスに残す | なし | `namedMarkRearmDropsOldStateMarkTest` | なし | はい |
| M27 | `acceptState`：受理した状態タイムアウトの印をメールボックスに残す | `currentGenStateMarkIsLive`、`staleStateNeverFires` | `forMaxAfterOverridesNoDefaultTest`、`gotoNonExistentUnderForMaxAfterArmsNothingTest`、`namedTimerDoesNotInvalidateStateTimerTest`、`stateTimeoutRearmsWhenTargetHasDefaultTest`、`stateTimeoutToNonExistentKeepsSlotTest` | `bugStateTimerFiresTwiceTest` | はい |
| M28 | `applyTransitionWith`：張った期限を撃ったことにして始める | なし | `stateTimeoutRearmsWhenTargetHasDefaultTest` | なし | はい |
| M29 | `applyTransitionWith`：存在しない状態への遷移でも `forMax(After)` なら張る（#359 の読み） | `armedMatchesSelection` | `gotoNonExistentUnderForMaxAfterArmsNothingTest` | なし | はい |
| M30 | `stopActor`：止めると枠を立てる（#361 で足した） | なし | `stopAfterUnarmedMessageKeepsEmptySlotTest` | なし | はい |

- #361 の直しの前の表と比べて変わった行は 4 つと 1 行の追加だけで、どの行も不変条件の欄は変わらない：M01・M12・M17 の run の欄に `stopKeepsStateTimerSlotTest` が加わった（その run は張ってから止めるので、張らない・行を残す誤りで落ちる）。M13 は向きを替えた（止めると枠を落とす。`stoppedNeverArms` はもう枠を見ないので、落とすのは run だけ）。M30（止めると枠を立てる）を足した。
- 不変条件ごとに、それを期待どおりに落とす変異がある（スクリプトが確かめる）。
- 等価な変異は G1 だけである（正の run と不変条件は 1 つも落ちない。落ちるのは負の対照 `bugNamedMarkKeepsGenerationTest` だけで、これはガードが誤りを隠すことそのもの）。G1 はガードの旗 `state_timer_armed` の代わりにモデルの `stActive` を使う。2 つは `StateTimeout` から存在しない状態へ移る道で値が違うが、その道で今の世代の印は滞留しないので判定は変わらない（§6.4 の 1）。G1M05 で原典の形の run `namedTimerMarkCancelsStateTimerTest` が落ちるのは、その `.expect` に入れた `invariant` のためで、古い印の受理はガードが落とす。前の点検の M18（ガードを外す）は、今の spec ではガードが無い形が元なので、G1 が向きを逆にした同じ変異である。前の点検の M23（`namedTimerDue` から `alive` を外す）も、今の spec の元の形なので外した。
- M17（張っても期限を登録しない）と M28（張った期限が撃てない）は、どの不変条件も落とさない（撃たないことは安全性の破れではない）。どちらも正の run が落とす。
- M25（`StateTimeout` から存在しない状態へ移ると枠を落とす、前の版の形）を落とすのは run `stateTimeoutToNonExistentKeepsSlotTest` と `gotoNonExistentUnderForMaxAfterArmsNothingTest` だけである。`armedMatchesSelection` は存在しない状態への遷移で新しい期限が無いことを見るが、枠が残るか落ちるかは `keptAfterMark` が枠と一緒に動くので見られない。
- M29（存在しない状態への遷移でも `forMax(After)` なら張る）は #359 の読みで足した。前の spec では run 28 本も `invariant` の 20 手 × 10000 本も通っていた（§5 の分担の表が「持つ」と書いていたのに、持っていなかった）。今は `armedMatchesSelection` と run `gotoNonExistentUnderForMaxAfterArmsNothingTest` の両方で落ちる。
- M13 は、前の版では「止めても枠を立てたままにする」で、原典より強い要求（止めたあとに枠を残さない）だけを破っていた。#361 で spec を原典どおり（止めても枠を残す）にしたので、M13 は「止めると枠を落とす」（前の版の形）になり、run `stopKeepsStateTimerSlotTest` が落とす。不変条件は落とさない（枠を残すかどうかを見る不変条件は無い。run が見る）。M30（止めると枠を立てる）は run `stopAfterUnarmedMessageKeepsEmptySlotTest` が落とす。

**(b) 各 action が実行の中で起きるか**（witness 29 個。20 手 × 10000 本、seed `0x1`。trace の長さは max 21、min 2、平均 14.66。前の版は平均 6.0）：

| witness | 届いた trace | witness | 届いた trace |
|:---|---:|:---|---:|
| 通常のメッセージ：`forMax(After)` で張る | 5193 | 通常のメッセージ：`forMax(Infinite)` | 5537 |
| 通常のメッセージ：既定のタイムアウトで張る | 3465 | 通常のメッセージ：張らない | 8105 |
| 通常のメッセージ：存在しない状態へ | 2722 | 名前付きの開始（新規） | 9052 |
| 名前付きの開始（置き換え） | 5937 | 取り消し（ある名前） | 6792 |
| 取り消し（無い名前） | 8474 | 名前付きの期限が撃つ | 6232 |
| 名前付きの印が 2 通以上滞留 | 2273 | 状態タイマの期限が撃つ | 4330 |
| 名前付きの受理（`Single`） | 1534 | 名前付きの受理（繰り返し） | 1525 |
| 名前付きの受理（存在しない状態へ） | 328 | 名前付きの破棄（前の個体） | 474 |
| 名前付きの破棄（表に無い） | 1512 | 名前付きの破棄（古い世代） | 1052 |
| 状態の受理（枠を残す） | 855 | 状態の受理（張り直す） | 1110 |
| 状態の受理（存在しない状態へ） | 208 | 状態の破棄（前の個体） | 267 |
| 状態の破棄（古い世代） | 1384 | 再起動 | 3248 |
| 停止 | 4093 | 再起動の後に前の個体の印が残る | 1029 |
| 停止：枠を残したまま止める（#361 で足した） | 992 | | |
| ケース 8 の道：受理の直前に今の世代だった状態の印が滞留したまま名前付きを受理し、張り直す | 166 | ケース 8 の道：同上で、張らない | 136 |

- `step` の 9 つの枝と、受理・破棄の下の分岐は、すべて 1 回以上起きた。0 の witness は無い。
- ケース 8 の道（受理の直前に今の世代だった、今の個体の状態タイムアウトの印が滞留しているあいだに名前付きの印を受理する）は、張り直す形が 1.66%、張らない形が 1.36% の trace で起きる（前の版では受理・破棄の道が 0.2〜0.3%）。受理は世代を 1 だけ進めるので、数えるのは `gen == stateGen - 1` の印だけである。#359 の読みの前の条件（`gen < stateGen`）は受理の前から古かった印も数え、247・211 と多く出ていた。
- ほかの 26 個の witness の数は、#359 の読みの前と 1 件も違わない（`step` は変えていない）。
- #361 の直し（2026-11-28、`stopActor` が枠を残す）のあとも、ほかの 28 個の witness の数と trace の長さ（max 21、min 2、平均 14.66）は 1 件も変わらない。止めると trace が終わるので、止めたときの枠の値は後の手の選び方に効かない。足した witness「枠を残したまま止める」は 992 本（9.92%）で届く。

**(c) 状態・action と本番（`crates/actor/bundle/src/kernel/actor/fsm.rs`）の対応**：

| モデル | 本番 | 合うか |
|:---|:---|:---|
| `curInst`／`nextInst`、`restartWith` | `instance_id`（`fsm.rs:122`、`:149` の `NEXT_INSTANCE.fetch_add`）。再起動で新しい `Fsm::new()`。古い個体の後始末は `post_stop_with_context`（`pre_restart` の既定が呼ぶ） | 個体の分け方は合う。モデルの `restartWith` は表を空にし、古い個体の行を `deadEids` に入れる（いつも消す）。直す前の本番とは合う。#357 の直しのあと、理由が立ったままの再起動では本番は古い個体の `Executor` の行を残す（原典どおり。§11.3、§11.8 の b3）ので、モデルのほうが**本番より強い**（変異 M22 を落とす `staleNamedNeverFires` の道を含む。§11.9） |
| `stateGen` | `state_generation`（`:123`）。`cancel_state_timer_with_context`（`:396-402`）で +1 | 合う |
| `stActive` | test-support の `state_timer`（`:129`）と、それと一緒に動く `FsmHandle` の `state_timer_active`（`is_state_timer_active` が読む欄、`test_support/fsm_handle.rs:124`。2 つは `cancel_state_timer`／`arm_state_timer`、`fsm.rs:727-745` で一緒に動く）。原典の `timeoutFuture.isDefined` | 合うと読める（§6.4 の 4）。止めたとき、モデルは原典どおり残し、直す前の本番は偽にする（§11.4 で実測）。#361 の直しのあとは合う（§6.4 の 6）。どちらも機械の中の値で、止まりきったあとの `TestFsmRef` からは読めない（§11.4） |
| `stGen`／`stSid` | 張ったときの `state_generation`（`arm_state_timer_with_context`、`:405-412` が `Executor` に渡す世代）。`stSid` はモデルだけの期限の番号 | 世代は合う。直す前の本番の `state_timer_armed: Option<u64>`（`:124`）の照合（`:965`）はモデルに無い。#356 で本番からも消える（§6.4 の 1） |
| `liveSid`／`stIssued`／`stateTimerDue` | `Executor` の状態タイマの行（`executor_value.rs:1182` `schedule_fsm_state_timer`、`:1200` `cancel_fsm_state_timer`、`:1227` `fire_due_timers` が撃つと 1 回で消える） | 合う。ただし遅延 0 の期限は行を作らず、予約を受けた時点で印を送る（`executor_value.rs:1139-1162`、§3.1(c)）。モデルでは張る手のすぐあとに `stateTimerDue` が起きた形にあたり、`liveSid` は「取り消されていない、最後に張った期限」と読む（遅延 0 のときは `Executor` に行が無い）。`checked_add` があふれた期限も行を作らない（§6.4 の 7）が、モデルは長さを持たない |
| `namedGen`／`timers`、`startNamedTimer`／`cancelNamedTimer` | `FsmTimerState` の `named_timer_gen`・`timers`（`fsm_view.rs:65-72`）。開始と取り消しは `pending_ops` に積み、`flush_timer_ops`（`fsm.rs:360-394`）で `Executor` へ送る | 合う。モデルは表と `Executor` への反映を 1 手で済ませる（表への反映が即時であることは同じ） |
| `namedTimerDue` | `executor_value.rs:1177` `schedule_fsm_named_timer` の行を `fire_due_timers` が撃つ | 合う。ただし `Single` を何度でも撃てる（§6.4 の 5） |
| `receiveOrdinary` | `receive` の末尾（`fsm.rs:986-987`）＋`offer_event`＋`apply_next`（`:425-459`） | 合う。購読・購読解除・`ListenerTerminated`（`:910-925`）は世代を進めないが、モデルには無い |
| `receiveNamedMark`／`acceptNamedWith`／`dropNamed` | `FsmTimerMark::Named`（`:928-959`）。個体・名前・世代を照合し、`Single` なら表から消し、状態タイマを取り消して世代を進める | 合う |
| `receiveStateMark`／`acceptState`／`dropState` | `FsmTimerMark::StateTimeout`（`:961-976`） | 個体と世代の照合は合う。直す前の本番はさらに `state_timer_armed` を見る（§6.4 の 1）。#356 のあとは合う |
| 存在しない状態への遷移（`gotoNonExistent`） | `apply_next` の `!moved`（`:435-446`）。表を空にし、`Executor` の名前付きの行と状態タイマを消し、`state_timer_armed = None` | 直す前の本番とは合う（いつも消す）。#357 の直しのあと、本番は理由が立っていれば消さない。モデルはいつも消すので、#357 の直しのあと**本番より強い**（§6.4 の 3、§11.9） |
| `stopActor` | `post_stop_with_context`（`:990-999`）の `clear_fsm_timers`（`executor_value.rs:1119`）＋`post_stop`（`fsm.rs:1001-`）。test-support では `FsmHandle::clear`（`test_support/fsm_handle.rs:239-245`）。#357 のあとは `terminate` | 期限と表を消すのは合う。枠はモデルが残し（#361 で直した）、直す前の本番は偽にする。#361 の直しのあとは合う。#357 の直しのあと、理由が立ったままの停止では本番は表と行を残す。モデルはいつも消すので本番より強い（`stoppedNeverArms`・`stoppedNeverFires`。§11.9） |
| 負の対照の action 10 個 | 本番には無い（壊した版） | `step` に入っていないので正しい |
| 対応の無いもの | `FsmControl`（test-support の操作口、`fsm.rs:775-870`）、`pre_start` が最初の状態のタイムアウトを張ること（`:888-899`）、`when_with_state_timeout` を何回も呼んだときの合成、返事（`replying`）、Transition の通知、`whenUnhandled` の差し替え | どれもモデルの外（(d)） |

**(d) 検査の大きさと見られないもの**：

- 定数：状態は 4 つ（既定のタイムアウトなし 0、ありの 1・2、関数の無い 9）、名前は 2 つ（`"a"`、`"b"`）。上書きは 3 種類で、`After(d)` の長さは持たない。タイマの種類は `Single` と繰り返しの 2 つで、`FixedDelay` と `FixedRate` は区別しない。アクターは 1 本、データは持たない。
- CI（`scripts/quint-check-specs.sh`）は `quint test`（31 本）と、`invariant` の 20 手 × 10000 本（seed は毎回変わる）を流す。今の spec を手元（load average 20〜30）で流すと、`quint test` が 0.8 秒、`quint run` が 6.6 秒だった（CI の上での時間は測っていない）。**CI は変異のスクリプトを流さない**。(a)・(b) は直したときに人か担当が流す。
- これで見られないもの：
  - 実時間、期限の順、`(期限, seq)` の撃つ順、`FixedRate` の追いつきの回数、間隔 0 の panic（P1・P2 の中身）。
  - 返事（`Cancel`）、Transition の通知、警告、購読、`whenUnhandled`、最初の状態のタイムアウト、負の有限の `forMax`（原典 `:908` の `d.length >= 0` に当たらない値は既定のタイムアウトに落ちる）。
  - 止めた後の再起動（作らない。§6.1）。
  - 撃たないこと（生きていること）は不変条件では見ない。run が見る（M17・M28）。撃つ時刻は P2 が見る（§10.2）。
  - 期限の長さ。遅延 0（行を作らずに送る）と、期限の上限（`FSM_TIMER_MAX_DELAY`、§6.4 の 7、#362）は P1 の決まった筋書きが見る（§10.2）。
  - `stopReason`（#357）。モデルは存在しない状態への遷移と停止でいつもタイマを消す。#357 の直しのあとの本番より強い（§11.9）。

### 6.6 `.qnt` が持たないもの（テストが担う）

- **FSMTimingSpec ケース 2・4 の `Cancel` の返事（#313）**：落ちていたのはテストの状態関数の `replying(Cancel)` で、FSM の核の誤りではない。核は返事を送る（`make_transition` が遷移の通知の前に `replies` を送る、`fsm.rs:613-676`。原典 `FSM.scala:890-892`）。テストの状態関数の書き落としは、核のどんなモデルでも捕まえられないので、`.qnt` には返事を入れない。テストが担う（§10）。
- **P1〜P3（#314）**：§5 の「P1〜P3 と Quint の分担」の表のとおり。時刻・順・回数と I6・I7 はテストが担う（§10）。

### 6.7 残る弱点

- `quint run` は標本の検査である。不変条件の破れを捕まえる確率は、決まった筋書きの run で補っている（ケース 7・8・9 の形と、二重発火）。
- 止めると trace が終わる。`lifecycleDraw` で平均は 14.7 手（20 手のうち）になったが、40 手を超える深い組み合わせは見ていない。

## 7. 壊しうる入力

| 入力 | 何が起きうるか | 設計での手当て・確かめ先 |
|:---|:---|:---|
| 同一ハンドラ内で `start_single_timer("x", ...)` の直後に `is_timer_active("x")` や `cancel_timer("x")` | 遅延コマンド表だと `false` を返したり順序が崩れる | `FsmView` がライブ表を即時更新（§3.1(a)、P1） |
| `on_transition_with_view` からタイマを開始 | 従来の `on_transition` には `&FsmView` が無い | `on_transition_with_view` を新設し、遷移ハンドラ終了直後に `pending_ops` を `Executor` へ反映（ケース 6） |
| `initialize()` を呼ばない `Fsm` が `when_with_state_timeout` で `stay()` しつつ `context.stop(self)` | `stay()` で状態タイマが張られ、停止時に消し忘れると `DeadLetter` になる | `stay()` は `make_transition` で既定タイムアウトを張り、`post_stop_with_context` の `terminate` が即時に取り消す（ケース 3、I4。#357 のあと `Executor::clear_fsm_timers` は無くなる。§11.3 の 11・13） |
| 既定 `stateTimeout` ありの状態で未処理イベントを受信 | 現行 `fsm.rs:587-590` のままでは状態タイマが消えて戻らない | 未処理時は警告後に `FsmState::stay()` で `make_transition` を通す（I1、Quint `bugUnhandledDoesNotRearmTest`、P2） |
| 通常 `Fsm` のタイマ印がメールボックスに残ったまま再起動 | 新個体の世代が 0 から始まり旧印と世代 1 が誤一致する | `Fsm::new()` で一意な `instance_id` を採番し全印に載せる（I2、Quint `bugRestartReusesInstanceIdTest`、P1）。照合に使うのは名前付きタイマの印だけで、状態タイムアウトの印は原典どおり世代が合えば受理する（#424、§3.1(a)） |
| `TestFsmRef` の `drive_timers` と `Executor` 期限索引の両方が動く | 二重発火で `TestFSMRefSpec` や繰り返しタイマが壊れる | `TestFsmRef::drive_timers` を廃止し `Executor` 単一ドライバに統一（§3.1(c)） |
| タイマ名が空文字、ワイルドカード文字（`*`）、極端に長い文字列、非 ASCII | 名前の誤解釈や拒否が起きうる | 完全一致の `String` キーとしてそのまま扱う（P1） |
| 期限が `Duration::ZERO`／`Duration::MAX` 近傍、時計なしの境界 | 即時発火の無限ループ、加算あふれ panic、無音無視 | `FSM_TIMER_MAX_DELAY`（10ms × `i32::MAX`、約 248.55 日）を超える期限は、原典の `checkMaxDelay` どおり張った時点で panic する（#362、§6.4 の 7、§11.5）。上限ちょうどは受け付ける。`checked_add` のあふれ（発火なし）は後ろの守りとして残る。時計なしは FSM 専用文面で panic。`Duration::ZERO` は次の 2 行に分ける（§3.1(c)、P1、P2） |
| **繰り返しタイマの間隔が 0、または 1 回の発火ループより短い**（`start_timer_with_fixed_delay(.., Duration::ZERO)`、`FsmControl::StartTimer { kind: FixedRate, delay: 1ns }`、手動の時計） | 次の期限が「今」以下になり、`fire_due_timers` のループが終わらず executor が止まり、メールボックスが際限なく伸びる | 原典 `LightArrayRevolverScheduler.scala:242-246` の `checkPeriod` どおり、間隔 `<= 0` の繰り返しは張る時点で panic する（状態関数の失敗として監督へ渡る）。発火のループは `now` を 1 回だけ読み、その `now` 以下の行だけを撃つ。`FixedRate` が追いつくために複数回撃つのは原典どおり（§3.1(c)、P1） |
| 1 回きりのタイマが `Duration::ZERO` | 即時発火 | 原典 `LightArrayRevolverScheduler.scala:223-227` どおり即時に送る。`Executor` が予約を受けた時点（ハンドラが返って `pending_ops` を反映した時点）でメールボックスの末尾へ入れ、索引に行を作らない。処理中の再入は無く、1 発火＝1 メッセージ（§3.1(c)、P1、P2） |
| 同じ期限の FSM タイマ（名前付きと状態）を受信タイムアウトと同時に張る | 撃つ順が実装によって変わり、P1・P2 の参照モデルの完全一致が崩れる（ケース 8 の「古い印が捨てられる」道も通らない） | 索引のキーを `(期限, seq)` にし、受信タイムアウトの索引とも 1 つの `seq` で合わせて `(期限, seq)` の順に撃つ（§3.1(c)、P1、P2） |
| タイマのメッセージが `"PoisonPill"`／`"Kill"` | `FsmTimerMark` で包むと状態関数に届き、アクターが止まらない | 原典 `FSM.scala:141-145` どおり自動受信のメッセージは包まずに送る（§3.1(c)） |
| `Props::new` クロージャ内からの `system.actor_of` 呼び出し | `Executor::lend` の二重ロックで再入 panic | アクターの中での入れ子の生成は `pre_start` の `context.actor_of`／`actor_of_with_strategy` を使う（ケース 6・12）。ケース 1 は、テストの本体が先に内側を作り、参照を外側の factory に渡す（§1.3、§1.3.1） |
| 失敗する外側の子として失敗する内側を生成 | 外側が suspend → stop すると保留中の子失敗（`entry.held`）が破棄され `occurrences = 1` になる | 原典と同じく、外側も内側も `/user` の子としてテストの本体から作る（§1.3、§1.3.1） |
| `EventFilter::filter_events` で複数フィルタ同時登録・解除 | `EventSinkRegistry::disarm` の `Vec::remove` で添字がずれる | 安定 ID 方式へ変更する（§3.5） |
| `child` へ空文字・未存在名・停止済みの子名を渡す | 停止済みの子が残ると誤って `Some` を返す | `ParentEntry.children` は停止完了で削除済みのため `None`（ケース 12、P3） |

## 8. 影響

- **公開 API（`fraktor-actor`）**：
  - 追加：`FsmTimeout`, `Fsm::when_with_state_timeout`, `Fsm::on_transition_with_view`, `Fsm::with_state_display`, `FsmState::for_max`, `FsmState::with_unhandled`, `FsmState::clear_unhandled`, `FsmView` のタイマ 5 メソッド、`Message::with_display`, `Message::display_text`, `ActorContext::child`、`Logging::LogEvent::cause_message`（既定の実装つきのトレイトのメソッド）。
  - 既存シグネチャ・トレイト境界への破壊的変更：**0 件**（`FsmView<S>` の型引数変更なし、`Fsm<S, D>` の境界変更なし、`Message::new` と `Debug for Message` 変更なし、`LogEvent` の既存の実装は書き換え不要）。
- **公開 API（`fraktor-testkit`）**：
  - 追加：`EventFilter::with_source`, `contains`, `with_occurrences`、`FraktorSpec::filter_events`, `FraktorSpec::intercept`。既存の `with_message`・`start` は `Error`／`Warning`／`Info` のすべてで効くようにする。
  - 形の変更：`EventFilter` を、variant を見せる `pub enum` から中身を隠した `pub struct` に変える。ワークスペースで variant を直接使う箇所は 0 件。作る口と絞り込みの口のシグネチャは変えない。
  - `TestFsmRef` の公開 API は不変（`stop_driver` は `pub(crate)` の内部フィールドであり、公開 API ではない）。内部の `drive_timers` スレッドと `stop_driver` フィールドのみ廃止し `Executor` 期限索引へ統一。
- **既存テストへの影響**：
  - `crates/actor/bundle/tests/unhandled_notification_spec.rs:132`：`Message::new` の `Debug` を変えないため影響なし。
  - `ActorInitializationException` のパス（§3.4）：パスは原因の文面に入れ、ログの文面は変えないので影響なし。
  - `crates/actor/bundle/tests/local_actor_ref_provider_spec.rs:105` と `crates/actor/bundle/tests/actor_configuration_verification_property_test.rs:143`：`EventFilter::warning().with_message("unhandled message from <path>")` は `Warning` が引数を捨てていたので通っていた。第 2 段では `start(...)`（前方一致）に留める。原典と違う今の文面を完全一致で固めない（§3.5、低11）。
  - **`TestFsmRef` の単体テスト 1 本（低6）**：`crates/actor-testkit/bundle/src/test_fsm_ref/test_fsm_ref_value_test.rs:41-55` の `the_timer_driver_ends_when_the_machine_stops_for_good` は `fsm.stop_driver` を読むので、`drive_timers` と `stop_driver` を廃止するとコンパイルできない。**実装の担当はテストを編集できないので、red を書く担当が次を行う**：
    1. このテストを消す（`drive_timers` が無くなれば確かめる対象が無い）。
    2. 代わりに「停止のあと、`Executor` の FSM 期限索引にそのアクターの行が残らない」を確かめるテストを書く（`system.stop(&target)` → `run_until_idle()` → 索引が空。`Executor` の索引を読む口は `pub(crate)` なので、`crates/actor/bundle/src/kernel/executor/` の単体テストに置く）。
    3. `#181` 設計 line 219 の約束（`TestFsmRef::is_timer_active` が内側から張ったタイマも見える）が、`FsmHandle` の同期で保たれることを確かめるテストを足す。
- **別件として上げるもの（この issue では直さない）**：
  - `SharedTables::publish_unhandled` の文面（`"unhandled message from {path}: {message:?}"`）が、原典 `TestEventListener.scala:583`（`s"unhandled message from $sender: $msg"`。`$sender` は `Actor[path]`、文字列は引用符なし）と違う。
  - `EventSinkRegistry::publish` は、1 つの事象を当たったフィルタのすべてに数える。原典は新しいフィルタから順に見て、最初の 1 本にだけ数える（§3.5）。→ #382 で原典どおりに戻した（PR #583、`e6ae767`）。
  - 正規表現の `pattern`（`regex` を testkit に足すかの判断が要る。§3.5）。
  - 存在しない状態への遷移で、原典はエラーログ `"Next state X does not exist"` を出すが、port は出していない（§3.1(a)）。→ #426 で出すようにした（PR #656、`a19f3c1`）。
- **`test-support` の形**：発火印を `pub(crate) enum FsmTimerMark` に分離し、`FsmControl`・`FsmHandle` は引き続き `#[cfg(feature = "test-support")]` の下に閉じ込める。第 2 段では `cargo clippy -p fraktor-actor --lib -- -D warnings`（`test-support` 無効）で公開面漏れが無いことを検証する。
- **`#234` 段 5・段 6（[Issue #256](https://github.com/fraktor-io/fraktor-rs/issues/256)・[Issue #257](https://github.com/fraktor-io/fraktor-rs/issues/257)）への影響（低8）**：`Scheduler` port に衝突しない。段 5〜6 で `ReceiveTimeout` と一緒に `Executor` 期限索引から `Scheduler` port へ一括移行する旨を `#257` へ転記する。さらに `#200` の §13-3 の条件 (c) と同じ制約、**「段 5 の複数スレッドの dispatcher では、アイドルの FSM のタイマが撃たれない（誰も `run_one`／`await_envelope` を回さないアクターの期限は検査されない）」**を `#256` と `#257` の両方へ転記する（`#200` の受信タイムアウトと同じ性質）。
  - `#200` の条件 (b)「汎用のタイマの表は作らない」に反しない理由：FSM の索引は `FsmTimerSlot`（`State` と `Named(String)`）と `FsmTimerMark` しか持たない FSM 専用の表で、ほかの用途の予約を載せない。受信タイムアウトの索引はそのまま別に残す。`Scheduler` の port は作らない。
- **台帳**：第 2 段で更新する。
  - `FSMTimingSpec`：`total: 10, ported: 8, passing: 8, status: unported`（`verified_against` なし）。ケース 7・8 は `#257` の後に延ばし、`#257` が入ったら戻して数に入れる（決定：`pr288-decisions.md` の 5・6。後続 issue を作る）。
  - `ActorRefSpec`：ケース 3・4 は直列化の設計まで延ばす（「直列化が入ったら見直す」の但し書きつき）。ケース 5 はバイト列を延ばして 4 性質を今数に入れる。ケース 1 の小ケース 1 は「作らない」と確定した（分類「対象が Rust に無い（言語の違い）」、`cases.not_built`。`approved_by`・`approved_at` はオーナーの、2026-11-27）。ケース 1 の小ケース 2〜13 とケース 2・5〜12 は今数に入れる。
  - 延ばすもの（ケース 3・4・5 のバイト列、FSMTimingSpec のケース 7・8）は、どの段で戻すかを PR の本文にも書く（決定の文面）。
  - **`ActorRefSpec` の red の内訳（23/20/20）について（#182 から引き継ぐ数字であり、この設計では算出しない）**：`pr287-design-fix-report.md:20,38` の「red（23/20/20）」は [#182](https://github.com/fraktor-io/fraktor-rs/issues/182)（#287）の `testkit:TestActorRefSpec` ノード（前の版は `ActorRefSpecSpec` と書き違えていた）の値である。設計の時点の `ledger/nodes.yaml:846-871` の `actor-tests:ActorRefSpec` は `cases.total: null`（`triage.kind: pending`）だった。main `c3641762` では同じノード（`ledger/nodes.yaml:1037-1057`）は `cases.total: 12`・`ported: 10`・`passing: 10`（`status: red`、`triage.kind: pending`）である。どちらの時点でも、`23/20/20` に当たる数字は設計にも台帳にも無い。**この設計は台帳の値を決めない**（第 2 段で更新する。上の 2 行で、どこを延ばすかを決めただけ）。#182 の段 7b と #198 の関係は、#182 がケース 3・5・6 を段 7b へ回したのに対し、#198 では**ケース 6 を今移し、ケース 3・4・5 のバイト列だけを直列化の設計まで延ばす**という違いである（§1.5）。#182 の red の数え方（ケース 1 の 13 の小ケースを 1 件とするか 13 件とするか）を #198 が引き継ぐかどうかは、第 2 段で #182 のノードの書き方を見て決める。
- **保存済みデータ・上流**：影響なし。

## 9. 変更の記録（独立設計レビュー・Bugbot 指摘への対応）

独立設計レビュー記録（`pr288-design-review.md`、固定 HEAD `4379e3f73ab4df22792fcd4e6228b3033af690f0`、高 4・中 6・低 4）および PR #288 の Cursor Bugbot 指摘（1 件）に対する判断と反映箇所を記録する。15 件すべてを直した。ただし、レビューの「直し方」のうち 3 つは原典を読み直した結果そのままの形では採らず、原典に合う別の形にした（H2 の「ログの文面にパスを入れる」、H2 の「`pattern`」、H4 の「`pre_start` での入れ子の子の生成」。理由は各行）。表の下に、レビューの外で見つけて直したものも記録する。

この節（§9.0〜§9.1 を含む）は PR #288 のときの記録である。本番とテストの行番号は、その時点の基準（`53014ed`）のものである。原典の行は Pekko v2.0.0 と照らして合っていた（#427、2026-12-03）。そのあと main で変わったことは、該当する行の末尾に「その後」として書き足した。

| 指摘 | 扱い | 対応内容と反映箇所 |
|:---:|:---:|:---|
| H1 | 直す | `Fsm::on_transition_with_view` を追加し、`stay()`・未処理イベント（警告＋`FsmState::stay()`）・`TimeoutMarker`・複数回 `when_with_state_timeout`（`timeout.or(existing)`）の規則を `FSM.scala:511-513, 755-763, 768-772, 817-914` と 1 対 1 で明記した。`FsmView` のタイマ操作はライブ表を即時更新し同一ハンドラ内の `is_timer_active` に即時反映する設計へ改めた（§1.2、§3.1(a)、§4 I1/I3、§6、§7） |
| H2 | 直す（直し方の 2 つは別の形） | `Message::with_display`／`display_text`（`Debug for Message` と `unhandled_notification_spec.rs` を壊さない。包括の実装をやめて `PlainPayload`／`DisplayPayload` の 2 つの包みにする）、`Fsm::with_state_display`（`Fsm<S, D>` の境界を壊さない）、`ActorContext::publish_warning`（`pub(crate)`）で、原典の文面 `"unhandled event {event} in state {state}"` を作る。`EventFilter` は中身を隠した struct にし、`with_message`／`start` を全 level で効かせ、`with_source`／`contains`／`with_occurrences`／`filter_events` を足し、`Error` は原典どおり文面と原因の文面のどちらかで当てる。`EventSinkRegistry` は安定 ID にする。**採らない形 1**：レビューの「`ActorInitializationException` の `message` を `"{path}: {message}"` にする」。原典では、パスは原因の `getMessage` にあり、`logFailure` のログの文面は根の原因の文面のまま（`ActorCell.scala:682-700`、`Actor.scala:202-204`、`FaultHandling.scala:404-422`）。そこでログの文面は変えず、`Error::with_cause_and_message` で原因の文面 `"{path}: exception during creation, root cause message: [..]"` を持たせ、`LogEvent::cause_message` で読めるようにした。**採らない形 2**：レビューの「`pattern`」。原典は正規表現だが、要るのは特殊文字の無い `"/user/failingActor:"` だけで、正規表現には外部 crate の判断が要る。していることのとおり `contains` と名付け、正規表現は別件にした。既存のテスト 2 本（`local_actor_ref_provider_spec.rs:105`・`actor_configuration_verification_property_test.rs:143`）が引数の黙殺で通っていた事実と、その直し方も記録した（§2.1、§2.2、§3.2、§3.4、§3.5、§8） |
| H3 | 直す | 旧案 A（FSM 専用 `Scheduler` port＋std スレッド）と旧案 B を却下し、レビュー第一推奨の案 C（`#200` PR #283 と同じ `Executor` の `BTreeMap` 期限索引＋`Clock`＋`await_envelope` 期限カット）を採用した。`#234` 段 6（[Issue #257](https://github.com/fraktor-io/fraktor-rs/issues/257)）の汎用 `Scheduler` port と衝突せず、段 5〜6 で `ReceiveTimeout` と一括移行できる（§2.1、§3.1(c)、§8） |
| H4 | 直す（直し方の 1 つは別の形） | `executor_value.rs:1236-1330, 1591-1624` の非同期 `Create` を本文に書き、「参照を渡さない」の誤りを消した。ケース 1 の 13 の小ケースを §1.3.1 の表に 1 つずつ書き、「作れない：`ActorCell.contextStack` による直接の `new` の禁止（小ケース 1 と、小ケース 2〜12 の失敗の原因）」と「写せる：外側・内側・両方の失敗の `occurrences` 1・2、根の原因の文面の保持（小ケース 13）、失敗のあとの停止・名前の解放・次の生成」に分けた。`Props` の factory の中から `actor_of` を呼ぶ再入の panic は、テストの本体が先に内側を作って参照を外側の factory に渡す形で避けた。**採らない形**：レビューの「`pre_start` での入れ子の子の生成」。原典では外側も内側も `/user` の兄弟で、内側を外側の子にすると、外側の失敗中に内側の失敗が `entry.held` に保留されて捨てられ、`occurrences = 2` が 1 になるため（§1.3、§1.3.1、§1.5 決定 4、§4 I7、§7） |
| M1 | 直す | `Fsm::new()` ごとに `portable_atomic::AtomicU64` から一意の `instance_id` を採番し、`state_generation` と `named_timer_gen` を分離して全印に `instance_id` を載せる設計にした。発火印は `pub(crate) enum FsmTimerMark` へ分離して `FsmControl` を `test-support` に留め、`FsmView` からのタイマ操作も `FsmHandle` へ同期する経路を明記した（§3.1(a)(b)、§4 I2、§6、§8）。その後：状態タイムアウトの印を `instance_id` でも照合する形は原典と違っていたので、#424 で世代だけの照合に戻した（PR #604、`673b726`。§3.1(a)）。`instance_id` で捨てるのは名前付きタイマの印だけになった |
| M2 | 直す | `FsmView<S>` の破壊的変更を避け、`S` と `D` を既に持つ `FsmState<S, D>` に `with_unhandled`／`clear_unhandled` を置く形に確定した（既存テスト書き換え 0 件）（§3.1(d)、§3.2(c)、§8） |
| M3 | 直す | 2 ファイル分割案を撤回し、`scripts/quint-check-specs.sh` の規約に合わせて `crates/actor/kernel/specs/interface/fsm_timing_contract.qnt` の 1 ファイルに本体・`val invariant`・正のテスト 11 本・負の対照 8 本（`bugStayDropsDefaultTimeoutTest`, `bugUnhandledDoesNotRearmTest`, `bugRestartReusesInstanceIdTest`, `bugNoOverrideNeverArmsTest`, `bugUnhandledOnlyNeverArmsTest` 等を含む）を作成・検査した（§6） |
| M4 | 直す | `FSMTimingSpec.scala:29-31` の `ignore_msg`、`spec.test_kit_mut().expect_no_message(spec.remaining())`（二重 dilate 回避）、およびケースごとの独立した `FraktorSpec`＋`StateMachine` 起動を明記した（§1.2） |
| M5 | 直す | ActorRefSpec ケース 5 の `EmptyLocalActorRef` 検証を 4 点（`path` 一致、`is_actor_terminated == true`、`DeadLetter` 発行、`watch` の即時 `Terminated(existence_confirmed = false)`）に強化し、§1.5 に「伺うこと」（ケース 3 の原典 Serialization grep 結果を含む）を正確に整理した（§1.3、§1.5） |
| M6 | 直す | 案 C 採用により 1ms ポーリングスレッドを廃して CI 揺れを抑え、`StateMachine` の遅延と `WorkerActor` へ `TestKitSettings::dilated` を適用する一方 `StoppingActor` の 200ms は dilate しない原典どおりの区別を明記した（§1.2、§1.3） |
| L1 | 直す | 基準を `main`（`53014ed`、PR #275・#283 マージ済み）へ更新し、§2 の `Executor` 期限索引、`FraktorSpec::receive_while`、`PoisonPill`/`Kill` の `Executor::invoke` 特別扱い、`TestKit::expect_msg_terminated`／`TestProbe::expect_msg_terminated_within` の事実関係を正確に直した（§2.1、§2.2） |
| L2 | 直す | ケース 8 の後続 issue 作成前提を明記し、ケース 7 の代わりの裏付けとして P1 が手動時計 `ActorSystem::set_clock` で「メールボックス滞留印の取り消し破棄」を確定的に再現する手順を具体化した（§1.2、§1.4、§5）。ケース 7・8 の扱いは再レビュー後の決定（§1.5 決定 5・6）で「どちらも `#257` の後へ延ばす」に確定した |
| L3 | 直す | ケース 6 の親子関係の違い（`/user` → `a`）、ケース 7 の `ActorRef::forward(&inner, message, context)` 使用、ケース 11 の `EventFilter::typed("ActorKilledException")` ラップを明記した（§1.3） |
| L4 | 直す | P1・P2 の決定論的実行手段（案 C＋`ActorSystem::set_clock`）と、P3 の非同期生成・停止完了（`run_until_idle()`）後の名前解放前提を明記した（§5） |
| Bugbot（Dual timer drivers would double-fire） | 直す | 案 C 採用と合わせて `TestFsmRef` の `drive_timers` スレッドを廃止し、通常機械・`TestFsmRef` 機械の双方を `Executor` 期限索引の単一ドライバに統一することで二重発火を構造上排除した（§3.1(c)、§4 I4、§7、§8） |

### 9.0 再レビュー（PR #288、中4・低11）への対応

独立設計再レビュー記録（`pr288-design-rereview.md`、`deb6486` 基準、高 0・中 4・低 11）の 15 件への対応である。15 件すべてを本文へ反映した。採らない形は無い（原典を引き直して形を決めた点だけ、各行に書く）。あわせて、オーナーの決定（`pr288-decisions.md`）を §1.5 に写し、ケース 7・8 の扱いを決定どおりにそろえた。

| # | 重さ | 対応と反映箇所 |
|:---:|:---:|:---|
| 中1 | 中 | `EventFilter::filter_events` を `EventFilter` の関連関数から `FraktorSpec::filter_events(&mut self, ...)`／`FraktorSpec::intercept(&mut self, ...)` に変えた。実物の `EventFilter::intercept` は `&mut ActorSystem` を取り、`ActorSystem` は `Clone` を持たない（`actor_system_value.rs:89-95`）ので、ブロックの中で `spec.within`／`spec.test_kit_mut()` を呼ぶケース 10・ActorRefSpec ケース 1・2・11 は今の口では書けない。既存の `EventFilter::intercept` は残し、フィルタ 1 本で `spec` を使わないケース（ActorRefSpec 2・11）はそちらで足りることを各ケースに書いた（§3.5、§1.2 ケース 10、§1.3 ケース 2・11、§8） |
| 中2 | 中 | 繰り返しタイマの間隔 `<= 0` は、原典 `LightArrayRevolverScheduler.scala:242-246` の `checkPeriod` どおり張る時点で panic する（状態関数の失敗として監督へ渡る）。発火のループは `now` を 1 回だけ読み、その `now` 以下の行だけを撃つ（`#200` の `fire_due_receive_timeouts` は毎回 `now_opt()` を読む作りだが、繰り返さない受信タイムアウトにだけ足りる）。`FixedRate` が追いつくために複数回撃つのは原典どおりに残すと 1 行書いた。§7 の壊しうる入力にも行を足した（§3.1(c)、§7） |
| 中3 | 中 | 索引のキーを `(期限, ActorKey, FsmTimerSlot)` から `(期限, seq)` に変えた。`seq` は予約のたびに単調に増える番号で、原典 LARS の「期限ごとのバケツに入れた順（FIFO）」を表す。FSM では状態関数の中の `startSingleTimer` が先に予約され、状態タイマは `makeTransition` の `currentState.timeout match`（`FSM.scala:906-912`）から `scheduleTimeout` を呼んで予約する（`forMax(After(d))` は `:908`、既定タイムアウトは `:910-911`。`:901-904` は `scheduleTimeout` の定義で、予約そのものは呼び出し行）。つまり状態タイマの予約は常に名前付きタイマより後なので、同じ長さなら名前付きタイマが先に撃たれる。受信タイムアウトの索引とも 1 つの `seq` で合わせて撃つと決めた。P1・P2 の参照モデルも同じ規則にする（§3.1(c)、§5、§7） |
| 中4 | 中 | ケース 1 の小ケース 2〜12 とケース 2 の「失敗が呼び手まで届く」検査を、原典の `promiseIntercept`／`wrap`（`ActorRefSpec.scala:128-144`）どおりに写す形にした（`promise_intercept`：factory の中で `catch_unwind` → 送信 → `resume_unwind`）。テストは `run_until_idle()` のあとに受け口を読む。小ケース 13 とケース 2 は届いた文面の完全一致（13 は `"Ur state be b0rked"`、ケース 2 は空）も見る。§1.3.1 の表に「`Promise` を渡す先（原典）」の列を足した。届く失敗の種類が AIE でなく panic になる点だけは決定 4 に含まれる（§1.3.1、§1.3 ケース 2） |
| 低1 | 低 | Quint の `armedMatchesSelection` を作り直した。`expectedArmed` は `liveSid` と同じ `selectionShouldArm` から作っていたので自分自身と比べていた。モデルの変数（`stActive`／`lastTarget`／`lastOverride`）から選択を書き下し直して比べる形にし、`selectionShouldArm` を書き換える変異（両辺が一緒に動く）でも捕まるようにした。`keptAfterMark` は「`StateTimeout` の印を受けて張り直さなかったので枠を残している」（`FSM.scala:818-821`）を表し、存在しない状態への `goto` は対象外にした。`singleLeavesTable` を「最後に受理した `Single` は次の開始・取り消し・遷移まで残す」形にし、`singleFiresOnce`（受理した `Single` の名前の集合が `NamedNames` を超えない）を足した。レビューの 2 つの変異（`NoOverride => false`、未処理のときだけ張らない）は、旧版では `quint run` で違反なし、新版ではどちらも違反になることを確かめた。`namedMarks` の `Set` と trace の浅さは今回直さず、残る弱点として §6 に書いた（§6） |
| 低2 | 低 | §9 の M3 の行を「正のテスト 11 本」に直した（§9）。§6 の本数も実物に合わせた（`quint test` 19 本） |
| 低3 | 低 | ケース 6・7 を「テストの本体が先に `nested`／`inner` を作り、参照を外側の factory に渡す」形に直した（原典はコンストラクタの中の `system.actorOf`。`ActorRefSpec.scala:367-377`、`:379-388`）。`pre_start` での入れ子の生成はケース 12 と説明用の親だけに限ると書いた。「内側の `Create` が先に積まれる」を原典どおり「外側の `Create` を処理するときに creator が走り、そこで内側の `actorOf` が呼ばれる」に直した。`weak.try_actor_of` を実物の `spawn_child`／`try_spawn_child`（`weak_actor_system.rs:77, 112`）に直した（§1.3） |
| 低4 | 低 | `FsmTimerKind` を「非公開のモジュールに `pub enum` として置き、`test-support` のときだけ `#[cfg(feature = "test-support")] pub use` で出す」形に直した（`pub(crate)` の再公開は E0364）（§3.1(b)） |
| 低5 | 低 | I4 の「以降の発火も `DeadLetter` も起きない」を「停止の後に新しい期限が撃たれない」に直し、停止前にメールボックスへ入った印は原典と同じく `DeadLetter` として流れることがあると書いた（§4 I4） |
| 低6 | 低 | `test_fsm_ref_value_test.rs:41-55` の `the_timer_driver_ends_when_the_machine_stops_for_good` が `fsm.stop_driver` を読むのでコンパイルできないことを §8 に書き、red を書く担当が「消すもの」「代わりに確かめること（停止後に索引へ行が残らない）」「`#181` line 219 の約束」を書いた（§8） |
| 低7 | 低 | 原典 `FSM.scala:141-145` どおり、`"PoisonPill"`／`"Kill"` は `FsmTimerMark` で包まずに送ると決めた（`Executor::invoke` の自動受信に委ねる）。`Single` の表からの削除は送った時点で行う（観測上同じ）（§3.1(c)、§7） |
| 低8 | 低 | `#200` の §13-3 の条件 (b)「汎用のタイマの表は作らない」に反しない理由（FSM 専用で `FsmTimerMark` しか作らない）と、条件 (c) の制約「段 5 のプールではアイドルの FSM のタイマが撃たれない」を `#256`・`#257` の両方へ転記することを書いた（§3.1(c)、§8） |
| 低9 | 低 | ケース 10 の手順に、`within` の外の `TestUnhandled`（`FSMTimingSpec.scala:149`）を足した。`start_fsm` に「`initialize()` は呼ばない」（原典 `:198-290`、`:292-300`）を書いた（§1.2 ケース 10、§1.2 冒頭） |
| 低10 | 低 | 「表から消費する」を「`Executor` 側の索引（と `fsm_timers` の行）から消費し、FSM 側のライブ表 `timers` からは印を受け取ったときに初めて `Single` を消す（`FSM.scala:823-831`）」に書き分けた（§3.1(c)） |
| 低11 | 低 | 既存のテスト 2 本は、原典と違う今の文面の完全一致に書き直さず、`start(&format!("unhandled message from {}", dead_letters.path()))`（前方一致）に留めることを既定にした。文面を原典の形に直す案 2 は、実装の担当と相談する場合だけにした（§3.5、§8） |

### 9.0.1 答え合わせ（別会話、cc49745 の読み直し）の 4 点への対応

| # | 指摘 | 対応 |
|:---:|:---|:---|
| 1 | ケース 6 を「移す」としつつ、決定に「段 7b へ」と読める行が無い | `pr288-decisions.md` の 6 件はどれも ActorRefSpec ケース 6 を延ばすと言っておらず、段 7b へ回す記録も無い。**設計の「移す」を正とし、§1.3 のケース 6 と §1.5 にその関係を書いた**（#182 が 3・5・6 を段 7b へ回したのに対し、#198 は 6 を今移し、3・4・5 のバイト列だけを延ばす） |
| 2 | 台帳 red 23/20/20 の根拠が設計に無い | §8 の台帳の項に 1 行足した。23/20/20 は #182（#287）の `testkit:TestActorRefSpec` ノード（前の版は `ActorRefSpecSpec` と書き違えていた）の数字（`pr287-design-fix-report.md:20,38`）であり、設計の時点の `ledger/nodes.yaml:846-871` は `cases.total: null` で、この設計は台帳の値を決めない（main `c3641762` では `ledger/nodes.yaml:1037-1057` の `cases.total: 12`・`ported: 10`・`passing: 10`）。第 2 段で #182 の書き方に合わせて確定する |
| 3 | 原典の引き違い 3 件 | (a) `FSM.scala:901-904` は `scheduleTimeout` の定義で、予約は `:908`／`:911`（選択は `:906-912`）— §3.1(c) と §9.0 の中3 を直した。(b) 小ケース 2 の `:160` の `result` は `:158` の `wrap(result => ...)` が束縛する — `:158-162` と書いた。(c) `FaultHandling.scala:406-413` は原因があるときだけ `getCause.getMessage` を使い、原因が無ければ `e.getMessage`（パス入りの `enrichedMessage`）— §3.4 を条件付きに書き直した |
| 4 | red で書けない疑い 2 点 | (a) ケース 5 の `DeadLetter` の受け口を §1.3.2 に書いた（`system().event_stream().subscribe(Some(test_actor), EventClass::of::<DeadLetter>())` → `expect_msg_type::<DeadLetter>()` → `recipient().path()`。実物の口と 6 か所の使用例つき）。(b) ケース 10 の `source` の一致は §3.2(b) に根拠（`ActorRef::path()` は同じ `Arc<ActorPath>`、`Warning` は文字列をそのまま保持）と確かめ方（`occurrences` の照合で足りる）を書いた |

### 9.1 レビューの外で見つけて直したもの

| 見つけたこと | 直したこと |
|:---|:---|
| FSMTimingSpec ケース 4・5・6 の引数なしの `expectNoMessage()` は、既定の 100ms（dilated。`TestKit.scala:733-734`、`reference.conf:26`）を待つ。scope の残りを待つのではない | §1.2 の写し方を `settings.dilated(settings.expect_no_message_default_timeout())` に直した。`remainingOrDefault` を渡すのはケース 1・2・3 だけ |
| ケース 7 の形の変更（`mailbox.hasMessages` 待ちを落とす）は、Spec の中で滞留した古い印の破棄を通らなくなるので、原典より弱い | 数に入れず、ケース 8 と同じく `#257` の後に延ばすことにした（決定 6）。代わりの裏付けは P1 と Quint |
| `Payload` の包括の実装があるので、`DisplayPayload` だけ上書きする形はコンパイルできない | §3.2(a) を 2 つの包みの形に直した |
| 存在しない状態への `goto` で、原典は `terminate` を呼んで名前付きタイマを空にする（`FSM.scala:886-888, 933-939`） | §3.1(a) に足し、Quint にも入れた（`gotoNonExistentClearsTimersTest`）。エラーログを出さないことは別件（§8）。その後：#426 でエラーログを出すようにした（PR #656、`a19f3c1`） |
| 原典の `filter` は 1 つの事象を最初に当たったフィルタ 1 本にだけ数える。port は当たったすべてに数える | この issue のフィルタは重ならないので結果は同じ。変えると既存テストに響くため、別件にした（§3.5、§8）。その後：#382 で原典どおり最初の 1 本にだけ数えるようにした（PR #583、`e6ae767`） |
| 基準の `main` が `53014ed` に進んだ | 取り込み、`executor_value.rs` の行番号を `53014ed` の位置に直した |

### 9.2 PR #288 の Quint の読み直し（#341〜#344）への対応（2026-11-28）

点検 `audit-288-qnt.md`（Opus 5.5）の 9 件への対応である。直したのは `fsm_timing.qnt`、この設計、再現のスクリプト `scripts/quint_fsm_timing_mutants.py` だけで、テストと本番のコードは触っていない。

| 点検 | issue | 対応と反映箇所 |
|:---:|:---:|:---|
| 1 | #341 | 滞留した印を見る不変条件 `currentGenStateMarkIsLive`、張り直す形の run `namedMarkRearmDropsOldStateMarkTest`、負の対照 `bugNamedMarkKeepsGenerationTest` を足した。モデルの受理の条件から `stActive` を外して原典どおりにした（等価であることは変異 G1 で確かめた）。名前付きの印で世代を進め忘れる変異 M05 は、不変条件と run 2 本で落ちる。本番の `fsm.rs:965` のガードが誤りを隠すことと、それを外す新しい issue が要ることを §3.1(a)・§6.4 の 1 に書いた（§6.2、§6.3、§6.5、決定 5） |
| 2 | #342 | `stateMarks` を `List` にし、不変条件 `stateTimerFiresOnce`、run `stateTimerFiresOnceTest`、負の対照 `bugStateTimerFiresTwiceTest` を足した。二重発火の変異 M21 は 3 つの不変条件と run で落ちる（§6.1〜§6.3、§6.5） |
| 3 | #343 | 不変条件 `repeatStaysInTable` と run `repeatedTimerKeepsFiringUntilCancelledTest`（ケース 9 の形）を足した。繰り返しタイマを 1 回目で表から消す変異 M15 は両方で落ちる。`Cancel` の返事を `.qnt` に入れない理由（テストの状態関数の書き落としで、核のモデルでは捕まえられない）と、P1〜P3 のうち `.qnt` が持つもの・持たないものを書き分けた（§5、§6.6、§10） |
| 4 | #344 | `StateTimeout` の印から存在しない状態へ移ったあとも `stActive` を真のまま残す（原典 `FSM.scala:939`）。run を `stateTimeoutToNonExistentKeepsSlotTest` に改めた（§3.1(a)、§6.3、§6.4 の 4） |
| 5 | #344 | 冒頭のコメントの「1 対 1」を、原典との差を並べる形に書き直した。§3.1(a) の見出しも同じ（§3.1(a)、§6.4） |
| 6 | #344 | §6 を今の spec に合わせて書き直した（状態、不変条件 11 個、run 28 本、検査の大きさ） |
| 7 | #344 | `namedTimerDue`・`stateTimerDue` を `Executor` の行だけで有効にし、不変条件 `stoppedNeverFires` を足した（止め方の誤り M11・M12 が振る舞いで落ちる）。`restartActor`・`stopActor` を 4 回に 1 回だけ選ぶようにして、trace の平均を 6.0 手から 14.7 手（CI の 20 手）にした（§6.1、§6.5） |
| 8 | #344 | `bugStayKeepsOldTimerTest` を、本物の action の引数を 1 つ変えた形（`receiveOrdinaryWith(stateGen, …)`）に直した。負の対照のどれもゴーストを手で書き換えない（§6.3） |
| 9 | #344 | `liveSid` を `Executor` の状態タイマの行として書き直した（ゴーストではない）（§6.1） |

- 新しい issue（2026-11-28 に起票済み）：(1) [#356](https://github.com/fraktor-io/fraktor-rs/issues/356) 本番 `fsm.rs:965` の `state_timer_armed` の照合を外す（§6.4 の 1）。(2) [#357](https://github.com/fraktor-io/fraktor-rs/issues/357) `terminate` が `stopReason` のあいだ働かない原典の振る舞いに寄せる（§6.4 の 3）。(3) [#358](https://github.com/fraktor-io/fraktor-rs/issues/358) `StateTimeout` から存在しない状態へ移ったあとの `is_state_timer_active` が真のまま残ることを、本番で走らせて確かめる（§6.4 の 4。読んだだけ）。
- 設計の I1〜I7 と §5 を読み直した。I3 の「`FixedDelay`／`FixedRate` は取り消されるまで続く」と I4 の「二重発火しない」は、今は Quint の不変条件と run がある（§6.2）。I1 の「`StateTimeout` 印の受信は … `is_state_timer_active` を維持する」は、存在しない状態への遷移でも維持する形に Quint を合わせた。§1.4 と決定 5・6 に、P1・P2 がまだ無いことと、今ある Quint の run を書き足した（この版では §1.2 のケース 7・8 の行は書き足しておらず、「食い違いは残っていない」も言い過ぎだった。§9.3 で直した）。

### 9.3 PR #359 の敵対的な読みとレビューのスレッドへの対応（2026-11-28）

読み `review-359-adversarial.md`（Opus 5.5、`c6a3bdc` 基準）の矛盾 14 件、前の読み直しで直りきっていなかった 3 件と §9.2 の 1 件、申し送りで決まらない 7 件、PR のスレッド 4 件（3 つの指摘）への対応である。どれも確かめてから採った。採らなかったものは無い。直したのは `fsm_timing.qnt`、この設計、`scripts/quint_fsm_timing_mutants.py` だけである。

| 読み | 対応と反映箇所 |
|:---|:---|
| 1-1 の 1（負の対照の番号） | `.qnt` の `Defect` の番号を §6.3 に合わせた（7・8 はレビュー低1、9 は #341、10 は #342） |
| 1-1 の 2（ケース 8 の run のコメント） | 「タイムアウトの無い状態へ」を「状態タイマを張らない状態へ（B に `forMax(Infinite)`）」に直した |
| 1-1 の 3、3 の 1・2（`stActive` を消す場所、止めたあとの `isStateTimerActive`） | `.qnt` の `stActive` の説明を、通常のメッセージ・名前付きの印・張らない遷移・再起動・停止のコードに合わせて書き直した。止めると枠を偽にするのは原典より強い（`FSM.scala:929`、`:939`）ことを、`.qnt` の Differences、§3.1(a)、§6.2 の `stoppedNeverArms`、§6.4 の 6、§6.5 の M13 に書いた。扱う issue はまだ無い |
| 1-1 の 4（§5 の表と §6.2、存在しない状態の選び） | モデルで捕まえる形にした。`armedMatchesSelection` が、存在しない状態への遷移でもどの上書きでも新しい期限が無いことを見る。run `gotoNonExistentUnderForMaxAfterArmsNothingTest` を足し、変異 M29（`arms = actualArm`）を足した。M29 は前の spec では run も `invariant` も通り、今は両方で落ちる（§5、§6.2、§6.3、§6.5） |
| 1-1 の 5（G1 と本番のガード） | G1 は `state_timer_armed` の代わりに `stActive` を使うこと、2 つが違う道でも判定は変わらないことを §6.4 の 1 と §6.5 に書いた。スクリプトの G1 の説明にも書いた |
| 1-2 の 6（「未起票」） | 5 か所を #356・#357・#358 にした（§3.1(a)、§6.4、§9.2） |
| 1-2 の 7（変異の数） | `c6a3bdc` の変異は 28 個だった（29 ではない）。今回 M29 を足して 29 個になった。§6.5(a) に番号の一覧を書き、スクリプトが数を出すようにした |
| 1-2 の 8、3 の §9.2（§1.2 のケース 7・8） | §1.2 のケース 7・8 の行に「今の中身」を書き足し、§9.2 の言い過ぎを直した |
| 1-2 の 9（`state_timer` の名前） | §3.1(a) の受理の条件・取り消し・張り方・停止を、ガードの旗 `state_timer_armed` と test-support の `state_timer`／`state_timer_active` に書き分けた |
| 1-2 の 10（差の数） | §3.1(a) の「3 つ」を、この節の手順の中の差の列挙と §6.4 の一覧への参照にした |
| 1-2 の 11（G1M05 の説明） | 「ケース 8 の run が見なくなる」を、ガードが古い印を落とし、run 2 本は `.expect` の `invariant` で落ちる、に直した（スクリプト、決定 5、§6.5） |
| 1-3 の 12、3 の 3（5 本の負の対照が同じ遷移） | 使われていなかった引数 `expectedArm` を `applyTransitionWith` から消し、5 本（2・3・4・7・8）がモデルでは同じ 1 手であること、区別できる誤りは 6 種類であること、再起動は引数を 2 つ変えることを `.qnt` と §6.3 に書いた |
| 1-3 の 13（`Duration::MAX`） | 原典の `checkMaxDelay`（約 248 日を超える期限を拒む）との差を §3.1(c)、§6.4 の 7、§7 に書いた。扱う issue はまだ無い |
| 1-3 の 14（`Duration::ZERO`） | §3.1(c) と §7 を本番の形（予約を受けた時点で印を送り、行を作らない）に直し、§6.5(c) の `liveSid` の行に遅延 0 の断りを書いた |
| 2-2、スレッド `PRRT_kwDOVqFd6869CTw_`（ケース 8 の witness） | 条件を `gen == stateGen - 1` にした。件数は 166・136（1.66%・1.36%）。§6.5(b) |
| スレッド `PRRT_kwDOVqFd6869CQkc`・`PRRT_kwDOVqFd6869CTxB`（`quint test` の異常終了） | `failing_runs` は、終了コードが 0・1 以外、終了コードと失敗の有無が合わない、報告がすべての run を 1 回ずつ挙げない、のどれでも止まる。`quint run` も `[ok]` か `[violation]` が無ければ止まり、witness の run も終了コードと全 witness の数を見る。終了コード -9 の偽の quint で止まることを確かめた |
| スレッド `PRRT_kwDOVqFd6869CTxF`（着色した出力） | quint に `FORCE_COLOR` を渡さず `NO_COLOR=1` で呼び、出力の制御列を消してから読む。`FORCE_COLOR=1` の環境で失敗の run を正しく読むことを確かめた |
| 2-1（表の不変条件の欄は確かめていない） | `--full --samples 5000` を今の spec で全 29 変異について流し直した。古い 28 個の不変条件の欄は 1 つも変わらず、新しい run `gotoNonExistentUnderForMaxAfterArmsNothingTest` が 6 つの変異（M01・M04・M17・M19・M25・M27）の run の欄に加わった |
| 4-2 の 1〜4、4-3 の 5〜7（申し送りで決まらないもの） | §10.2 に書いた：停止の置き方と期待（止める前にメールボックスを空にし、止めたあとは届くものも `DeadLetter` の数も増えない）、`stopReason` のあいだの参照モデル（Pekko を正とし、差が出る形だけを #357 までランダムな列から外す）、`Duration::ZERO` の順と回数、`Duration::MAX` の観測できる期待、ケース 8 の長さ（100ms・100ms・300ms）と陽性の対照、張った期限が撃つことは P2 が担うこと |

## 10. テストの担当への申し送り（2026-11-28）

### 10.1 #313：FSMTimingSpec ケース 2・4 に `Cancel` の返事を戻す

- 原典：状態関数は `case Event(Cancel, _) => goto(Initial).replying(Cancel)`（`FSMTimingSpec.scala:217-218`。`TestCancelStateTimerInNamedTimerMessage2` も同じ、`:275-276`）。ケース 2 は `expectMsg(Cancel)` のあとに `expectMsg(Transition(fsm, TestStateTimeout, Initial))`（`:49-50`）、ケース 4 も同じ順（`:72-73`）。
- 今の `crates/actor/bundle/tests/fsm_timing_spec.rs`：
  - ケース 2 の機械 `state_machine`（`:175` から。`TestStateTimeout` の状態関数は `:201-211`）と、ケース 4 の機械 `override_state_machine`（`:416` から。状態関数は `:430-438`）が、どちらも `StateTimeout` と `Cancel` を 1 つの枝（`goto(Initial)`）で受けている。**枝を 2 つに分け、`Cancel` の枝だけ `FsmState::goto(State::Initial).using(*data).replying(Cancel)` にする**（`FsmState::replying`、`fsm_state.rs:129`）。`StateTimeout` の枝は返事を足さない。
  - ケース 2（`cancels_a_state_timeout`、`:336-351`）とケース 4（`allows_a_state_timeout_override`）の `within(1s)` の中で、`Transition` の前に `Cancel` を受ける（`spec.expect_msg_type::<Cancel>()` など）。返事は遷移の通知より先に送られる（原典 `FSM.scala:890-892` で `replies` を送ってから `:893-898` で通知。本番 `make_transition` も `replies` を先に送る）ので、順は原典どおり `Cancel` → `Transition` である。
  - `:344-346` のコメント（「the machine answers it with the transition, which carries Cancel nowhere」）は誤りなので消す。
  - 返事の宛先は `Cancel` の送り手（`fsm.tell(Cancel, test_actor.clone())` の `test_actor`）。`ignore_msg` は `Initial` からの `Transition` だけを捨てるので、`Cancel` は捨てられない。
- Quint はこれを担わない（§6.6）。

### 10.2 #314：§5 の P1〜P3 のファイル

置き場所は §5 のとおり `crates/actor/bundle/tests/fsm_timing_property_test.rs`（P1・P2）と `crates/actor/bundle/tests/actor_ref_property_test.rs`（P3）。固定 seed の SplitMix64 と `ActorSystem::set_clock`（`actor_system_value.rs:207`。前例 `receive_timeout_property_test.rs:276`）を使う。**Quint が持たない部分**（§5 の分担の表）が中身の中心になる。

- **P1（名前付きタイマ。I2・I3・I4）**：
  - ランダムな操作列（開始・置き換え・取り消し・同じハンドラの中の `is_timer_active`・時計を進める・通常のメッセージ・再起動・停止）を流し、参照モデルの発火列と完全に一致することを見る。参照モデルは同じ期限なら予約した順（`seq`）、FSM の索引と受信タイムアウトの索引を合わせて `(期限, seq)` の順に撃つ（§3.1(c)）。ランダムな列の遅延は 1ms〜10s の値にする（0 と `Duration::MAX` 近くは下の決まった筋書きで見る）。
  - **停止の置き方と期待**（期待は本番のコードを読んで決めた。走らせてはいない）：停止（`system.stop`）は列の最後にだけ置き、止める前に `run_until_idle()` でメールボックスを空にする。こうすると止める前に積まれた印は 0 通になり、I4 が許す「止める前に積まれた印の `DeadLetter`」は起きない。受信タイムアウトを張った機械の列には停止を置かない。参照モデルは停止で発火列を閉じる。期待は 2 つ：(1) 止めたあと、時計を張ったすべての期限の先まで進めて `run_until_idle()` しても、状態関数に届いたもの（tester へのメッセージ）が増えない。(2) `DeadLetter` を購読しておき（§1.3.2 の受け口）、時計を進める前と後で数が増えない（`FsmTimerMark` は `pub(crate)` で型を見られないので、数で見る）。
  - Quint に無いもの：同じハンドラの中の `is_timer_active` が直前の開始・取り消しを返すこと、撃つ順、`FixedRate` が時計の飛びに追いつく回数と `FixedDelay` が追いつかないこと、繰り返しの間隔 0 の panic（文面は §3.1(c)）、`Single` の `Duration::ZERO`、`Duration::MAX`（下の 2 つの筋書き）。
  - **`Single` の `Duration::ZERO`（決まった筋書き。期待は本番のコードを読んで決めた。走らせてはいない）**：tester が `Trigger` と `M1` を続けて送り、`run_until_idle()`。`Trigger` のハンドラは `start_single_timer("z", Z, Duration::ZERO)` を張り、続けて自分に `M0` を送る。期待：状態関数が受ける順は `Trigger` → `M1` → `M0` → `Z`（印は、ハンドラが返って `pending_ops` を反映した時点でメールボックスの末尾へ入る。§3.1(c)）。`Z` は時計を進めずに 1 回だけ届き、届くまで `is_timer_active("z")` は真、届いたあとは偽。もう 1 本の筋書きで、同じハンドラの中で張った直後に `cancel_timer("z")` すると、`Z` は状態関数に届かない（印は送られるが、受け取ったときに表に無いので捨てられる）。
  - **期限の上限（決まった筋書き。#362 の直しのあとの期待。§11.5）**：手動の時計を 0 より先（たとえば 1s）から始める。期待：(1) 状態関数が `start_single_timer("far", Far, FSM_TIMER_MAX_DELAY + 1ns)`（または `Duration::MAX`）を張ると、その時点で panic し、文面に `"too far in future"` と `"[21474835] seconds"` を含む。そのハンドラの残りは走らず、状態関数の失敗として監督へ渡り、既定の戦略で再起動する（最初の遷移の通知がもう一度出て、次のメッセージに答える）。(2) `FSM_TIMER_MAX_DELAY` ちょうどは panic せず、時計をちょうどその分進めて `run_until_idle()` すると `Far` が 1 回届く。(3) `TestFsmRef::start_single_timer` に上限 + 1ns を渡すと、呼んだテストの側で panic する（アクターは生きている。同じ名前の古いタイマは取り消され、表には残る。§11.5 の s5）。panic のあとに状態を見る筋書きは `catch_unwind` で受ける（§11.5）。状態関数の中の panic を監督へ渡すには、catcher のある系が要る（§11.3）。`FixedDelay`・`FixedRate` も同じ境界。**直す前**の本番は (1) で panic せず、`is_timer_active("far")` が真のまま撃たない（§11.5 で実測した）。#314 の P1 には、#362 が直るまで `Duration::MAX` の筋書きを入れない（担当者の判断：原典と違う振る舞いをテストに固めない）。#362 と同じ PR で、直したあとの期待として入れる。
  - 決まった筋書きとして入れるもの：ケース 7 の形（開始 → `run_until_idle()` → `Cancel` を送る（未処理）→ 時計を期限まで進める → `run_until_idle()`。印が先に積まれ、`Cancel` のあとに捨てられる。§5 P1 の本文）と、再起動のあとに古い `instance_id` の印が捨てられる筋書き。
- **P2（状態タイムアウト。I1・I2・I5）**：
  - 既定のタイムアウト（なし／有限／`when_with_state_timeout` を複数回呼んだ合成）× `for_max`（なし／`After`／`Infinite`）× 遷移の種類（`goto`／同一状態の `goto`／存在しない状態への `goto`／`stay()`／未処理／`StateTimeout` の受信／名前付きの印の受信）のランダムな列で、撃つ時刻・回数・同じ期限の順・古い印の破棄を参照モデルと比べる。遅延は P1 と同じく 1ms〜10s にする。
  - **張った期限が実際に撃つことは P2 が担う**（Quint は時刻を持たない）。参照モデルが張るとした遷移ごとに、その期限の時刻に `StateTimeout` が状態関数に 1 回だけ届くこと、張らないとした遷移（`for_max(Infinite)`、既定のタイムアウトの無い状態、**どの上書きでも存在しない状態への `goto`**）のあとには、時計をその列で張りうる最長の期限の先まで進めても届かないことを見る。
  - **参照モデルは Pekko `FSM.scala` である**（`stopReason` の差は原典に寄せる。#357、§11.3）。ただし、その差（§6.4 の 3）が出る列の形は、#357 が直るまでランダムな列から外す。#357 を直したら、参照モデルに理由の有無を足して、ランダムな列に戻す。その形は、存在しない状態への `goto` のあと遷移が 1 回も成功しないうちに処理したメッセージ（通常のメッセージ・名前付きの印・`StateTimeout` の印）のハンドラが名前付きタイマを張り、そのハンドラの結果がもう一度の存在しない状態への `goto` か `stop()` であるもの。fraktor には `FsmState::stop()` が無いので、ここでの `stop()` は「ハンドラが `context.stop(&context.self_ref())` を呼び、存在しない状態への `goto` を返す」と読む（§11.3。`stay()` を返すと遷移が成功して理由が消えるので、別の形になる）。原典ではこのときの `terminate`（`FSM.scala:934`）が何もしないので、張ったタイマが残る（`goto` なら撃って受理され、`stop()` なら止めたあとに撃って `DeadLetter` になる）。本番と Quint は消す。生成器は、存在しない状態への `goto` の直後のメッセージのハンドラでは、タイマを張らないか、結果を存在する状態への遷移（`stay()` を含む）にする。原典の `goto`／`stay()` は `stopReason` の無い `State` を作る（`FSM.scala:500`、`:511-513`）ので、遷移が 1 回成功すれば差は消え、それ以外の列では原典と本番の結果は同じになる。外した形は #357 で決まった筋書きとしても足す（§11.3 のテストの担当への申し送りの 1〜3）。P2 は止めたあとの `is_state_timer_active` を見ない（§6.4 の 6。#361 は `test_fsm_ref_regression_test.rs` が見る、§11.4）。
  - **決まった筋書きとして必ず入れるもの（#341）**：ケース 8 の張り直す形。長さはどれも手動の時計の上の値で、dilate しない。
    1. 既定のタイムアウトの無い状態 `Initial` で `Go` を受けたハンドラが、名前付きの `Single`「`named`」（メッセージ `Tock`、100ms）を張り、既定のタイムアウト 100ms の状態 A へ `goto` する。名前付きは状態関数の中で、状態タイマは `make_transition` で予約されるので、同じ 100ms なら名前付きが先に撃つ（`seq`、§3.1(c)）。
    2. 時計を 100ms 進めて（両方の期限ちょうど）`run_until_idle()`。`fire_due_timers` は 1 回の `now` で 2 行を `(期限, seq)` の順に撃つので、`Tock` の印、`StateTimeout` の印の順にメールボックスへ入る。
    3. `Tock` が先に処理され、既定のタイムアウト 300ms の状態 B へ移る（張り直す。B の期限は 400ms）。続く古い `StateTimeout` の印は捨てられる。A と B の状態関数は `StateTimeout` を受けたら tester へ `TimedOut(状態)` を送り、B はそのあと `goto(Initial)` する。
    4. 期待：手順 2 の `run_until_idle()` のあと、tester には `TimedOut` が 1 通も来ていない（古い印が受理されると、B の状態関数が `TimedOut(B)` を送る）。
    5. 陽性の対照：時計をさらに 300ms 進めて `run_until_idle()` すると、B の正当な `StateTimeout` で tester は `TimedOut(B)` をちょうど 1 通受ける。さらに 300ms 進めても増えない。これが無いと「来ない」は B が張っていないだけでも成り立ってしまう。
    - 遅延 0 は使わない（行が作られず、`(期限, seq)` の順の前提が崩れる。§3.1(c)）。名前付きの遅延は A のタイムアウト以下にする。B のタイムアウトは 0 より大きくし、手順 2 で時計を B の期限まで進めない（進めると正当な `StateTimeout` と捨てるべき古い印を区別できない）。**世代の `+= 1` だけを落とし `state_timer_armed` は `None` にする誤り（M05）は、直す前の本番の `fsm.rs:965` のガードを通すとこの道でしか見えない**（遷移先が張らない原典の形では、ガードが古い印を落とすので見えない）。これは本番に M05 を入れた試作で実測した（§11.2）。#356 でガードを外すと、遷移先が張らない形でも見える（実測）ので、その形も決まった筋書きとして足す（§11.2 のテストの担当への申し送り）。`cancel_state_timer_with_context`（`fsm.rs:396-402`）の呼び出しごと落とす誤りなら、原典の形の道でも見える（読んだだけ）。書けると判断した根拠（読んだだけ）：`set_clock` があり、`fire_due_timers`（`executor_value.rs:1266`）は 1 回の `now` で期限の来た行を `(期限, seq)` の順にすべて撃つので、2 通の印が両方メールボックスに積まれてから処理される。
  - Quint に無いもの：撃つ時刻と回数、`timeout.or(existing)` の合成。
- **P3（I6・I7）**：§5 の本文のとおり。Quint は持たない。
- どの性質も台帳の件数には数えない（§5、§1.4）。

### 10.3 #356・#357・#361・#362：原典どおりに戻す 4 件（2026-11-28）

中身は §11 にある。ここは入口だけ。

| issue | テストの担当への申し送り | 置き場所 | 既存のテストで期待が変わるもの |
|:---:|:---|:---|:---|
| #356 | §11.2：P2 の決まった筋書きに、ケース 8 の張らない形を足す（正しいコードでは red にならない。誤り M05 を見つける筋書き） | `fsm_timing_property_test.rs`（P2、#314） | 無い |
| #357 | §11.3：0〜5 と「理由が消えること」、panic の前に積んだ操作（a1〜a6p）、再起動のあとの名前（b1・b2）、開始の失敗（f1）、`DeadLetter` の送り手（c3）の筋書き。P2 の生成器に戻す形。I4 の期待の変わり方。系は catcher つき | P2。P2 が無いあいだは `fsm_test.rs` | `test_fsm_ref_property_test.rs` の `the_snapshot_follows_the_model_through_random_operations`（`P1Model` に理由の有無を足す） |
| #361 | §11.4：A（red。止めたあとのどの口も `"underlying actor is terminated"` で panic）・B・C。機械の中の枠は `FsmHandle` を直接持つ単体テスト | `test_fsm_ref_regression_test.rs` と `fsm_test.rs`（新しく作る） | 無い |
| #362 | §11.5：上限ちょうどと 1ns 超え、文面の切り上げ、張り直し（e1・e2）、状態タイマ、`i64::MAX` ナノ秒（e4・e5・s3）、`TestFsmRef` の呼んだ側（s1〜s5、`catch_unwind` で受けて settle してから読む）。§10.2 の P1 の上限の筋書き | P1（`fsm_timing_property_test.rs`）と `test_fsm_ref_regression_test.rs` | `test_fsm_ref_property_test.rs` の `any_timeout_leaves_the_state_it_was_given` |

## 11. 原典どおりに戻す 4 件（#356・#357・#361・#362、2026-11-28）

オーナー決定（一時的なずれは、ほかの移植より先に戻す）に従って、`docs/pekko-differences.md` に「一時的」として載る FSM の差 4 件の直し方を決める（#356・#357 は `ad9d351` の一覧の `:39-40` に、#361・#362 は #363（`ae15650`）で足された `:41-42` に載る）。本番は muse、テストは Sonnet が書く。この節は設計と申し送りだけで、本番とテストのコードは書いていない。

- 基点：`main` の `ad9d351`。行番号はすべてこのコミットのもの。原典は Apache Pekko `v2.0.0`。このあと `main` に #300（`ff3b742`）が入り、`executor_value.rs` の行が動いた（`fsm.rs`・`fsm_view.rs`・`fsm_handle.rs`・`test_fsm_ref_value.rs` は動いていない）。**muse は `executor_value.rs` の場所を関数の名前で探す。** `ae15650` での主な場所：`FsmScheduledTimer` `:443`、`clear_receive_timeout` `:1110`（`clear_fsm_timers` の呼び出し `:1113`）、`clear_fsm_timers` `:1119`、`insert_fsm_timer` `:1133`、`fire_one_fsm_timer` `:1257`（アクターがいないときの枝 `:1299`）、開始の失敗 `:2189`、`handle_terminate` `:2255`（`:2260`）、`finish_terminate` `:2280`（`:2319`）、`stop_all` `:3241`。中身は `ad9d351` と同じ形である。
- **実測**と**読み**を分けて書く。実測は、使い捨ての worktree（`ad9d351` から切った detached な木）に試し書きのテスト 1 本と試作の差分を入れ、`cargo test -p fraktor-testkit --test measure_fsm_diffs -- --nocapture` で流した結果である。試し書きのテストも試作の差分もコミットしていない（木ごと消した）。手動の時計は `receive_timeout_clock_test.rs` の `ControlledClock` と同じもので、1s から始めた。
- 2 回目の試作（§11.8）のあとで書き直した所（§11.3 の「直したあとの形」から後ろ、§11.4、§11.5 の「写し方」から後ろ）の行は、今の `main`（`67237b2`）のものである。`executor_value.rs` 以外は `ad9d351` と同じ行である。
- 下調べ（DS41F、#356・#357 のコメント）は一次の資料で確かめてから使った。行番号はどれも合っていた。#357 の下調べの「fraktor はタイマを消すので発火しない、というのが読みの予想」は、実測で合っていた（§11.3）。

### 11.1 決めたこと

| issue | 原典 | 今の fraktor（実測） | 直したあと | 公開 API |
|:---:|:---|:---|:---|:---|
| [#356](https://github.com/fraktor-io/fraktor-rs/issues/356) | `FSM.scala:818-821`：状態タイムアウトの印は世代だけで照合する | `fsm.rs:965` が `state_timer_armed` でも照合する。正しいコードでは結果を変えないが、名前付きの印で世代を進め忘れる誤り（M05）を、遷移先が張らない道で隠す | 個体（設計 M1）と世代だけで照合する。`state_timer_armed` を消す | 変わらない |
| [#357](https://github.com/fraktor-io/fraktor-rs/issues/357) | `FSM.scala:933-948`：`terminate` は `currentState.stopReason` が空のときだけ働く。存在しない状態への遷移は理由を残し（`:886-888`、`:940`）、遷移が 1 回成功すると消える（`:899`） | 存在しない状態への遷移と停止のたびに、タイマをいつも消す。さらに `Executor` が停止の始めに FSM の期限をすべて消す | `Fsm` が理由の有無を持ち、`terminate` を 1 つの関数にして理由で止める。後始末は、panic で残った操作を `Executor` へ届けてから `terminate` する。`Executor` の名前付きの行のキーに個体を入れる。`Executor` は停止と開始の失敗で FSM の期限を消さず、消すのは FSM の `terminate` だけにする。止めたアクター宛ての期限は 1 回だけ、送り手を `dead_letters` にして `DeadLetter` へ送って消す（§11.3、§11.8） | 変わらない |
| [#361](https://github.com/fraktor-io/fraktor-rs/issues/361) | `FSM.scala:929`・`:939`・`:636`：止めても `timeoutFuture` を `None` に戻さないので、機械の中の値は真のまま残りうる。ただし `TestFSMRef` からは読めない。止まりきったあとは、どの口も `IllegalActorStateException("underlying actor is terminated")` を投げる（`TestActorRef.scala:126`） | 状態タイマを張ったまま止めると、`is_state_timer_active` が偽になる（`FsmHandle::clear`） | 止めても `state_timer_active` に触らない。`TestFsmRef` のどの口も、止まりきったあとは `"underlying actor is terminated"` で panic する。再起動は新しい個体が偽から始まる（今のまま。§11.4） | シグネチャは変わらない。止めたあとの `TestFsmRef` の口が panic する |
| [#362](https://github.com/fraktor-io/fraktor-rs/issues/362) | `LightArrayRevolverScheduler.scala:248-253`（`checkMaxDelay`）：`delayNanos / tickNanos > Int.MaxValue` の期限を `IllegalArgumentException` で拒む。既定の tick は 10ms（`reference.conf:948`） | あふれない限り受け付け、あふれると黙って撃たない（`Duration::MAX` でも panic しない） | 10ms × `i32::MAX`（21,474,836.47 秒、約 248.55 日）を超える期限は、張った時点で panic する。原典の順に写す：張り直しは古い行を取り消してから投げ、`TestFsmRef::set_state` は遷移してから呼んだ側で投げる。`for_max`・`set_state` の `i64::MAX` ナノ秒は張らない。状態関数の中の panic は、catcher のある系で監督へ渡る（§11.5、§11.8） | 定数 `FSM_TIMER_MAX_DELAY` と、test-support の `FsmHandle::set_state_names`・`has_state_function` を足す。シグネチャは変わらない。panic する入力が増える |

### 11.2 #356：状態タイムアウトの印を世代だけで照合する

**原典**：`FSM.scala:818-821`

```scala
case TimeoutMarker(gen) =>
  if (generation == gen) {
    processMsg(StateTimeout, "state timeout")
  }
```

`timeoutFuture` は照合に使わない（`:741` の `generation` だけ）。

**今**：`fsm.rs:961-968` の `FsmTimerMark::StateTimeout` の枝。`:965` が `if self.state_timer_armed != Some(generation) || self.state_generation != generation { return; }`。`state_timer_armed: Option<u64>`（`:124`）を読むのは `:965` だけで、書くのは `:151`（初期値）、`:398`（`cancel_state_timer_with_context`）、`:407`（`arm_state_timer_with_context`）、`:443`（`apply_next` の `!moved`）、`:1003`（`post_stop`）である（`git grep state_timer_armed -- crates` で確かめた）。

**実測**（使い捨ての木）：§10.2 のケース 8 の筋書き（`Initial` で `Go` を受け、名前付き `n` 100ms を張って既定 100ms の A へ移る。時計を 100ms 進めると `Tock`、`StateTimeout` の順に積まれ、`Tock` で B へ移る）を、B が張らない形（`goto(B).for_max(Infinite)`）と張り直す形（B の既定 300ms）で流した。M05 は、本番の名前付きの印の枝（`fsm.rs:952`）の `cancel_state_timer_with_context` を「`state_timer_armed = None` と `cancel_fsm_state_timer()` だけで、`state_generation += 1` をしない」に替えたもの。

| | B は張らない | B は張り直す（300ms） |
|:---|:---|:---|
| 正しいコード（今の `main`） | 100ms の時点で `TimedOut` なし。さらに 300ms 進めても無し | 100ms の時点で無し。さらに 300ms 進めると `TimedOut(B)` が 1 通 |
| M05 ＋ ガードあり（今の本番の形） | **100ms の時点で無し**（ガードが古い印を落とし、誤りが見えない） | 100ms の時点で `TimedOut(B)`（古い印が受理される） |
| M05 ＋ ガードなし（直したあとの形） | 100ms の時点で `TimedOut(B)`（古い印が受理される） | 100ms の時点で `TimedOut(B)` |

§6.4 の 1 の「ケース 8 を Rust へ写しても、原典の形の道では同じ理由で見えないはず（推測、走らせていない）」は、この実測で確かめた。ガードを外した木で既存のテストを流しても、落ちるものは無かった（§11.6）。

**直したあとの形**：状態タイムアウトの印は、個体（`instance_id`、設計 M1 の強化で直さない）と世代だけで照合する。その後：個体の照合も原典と違っていたので、#424 で外し、世代だけで照合するようにした（PR #604、`673b726`。§3.1(a)）。

**muse への申し送り**（`crates/actor/bundle/src/kernel/actor/fsm.rs`）：

1. `:965` を `if self.state_generation != generation { return; }` にする。直後のコメント（`:966-968`）の「the timer still reads as armed」は、`state_timer_armed` が無くなるので「reads as active」（test-support の `state_timer`）に合わせる。
2. フィールド `state_timer_armed`（`:124`）と、その書き込み `:151`・`:398`・`:407`・`:443`・`:1003` を消す（読む所が無くなる。subtract before you add）。
3. test-support の `FsmControl::StateTimeoutMark`（`fsm.rs:852-868`、`test_support/fsm_control.rs:101`）は、作って送る所が無い（`git grep StateTimeoutMark -- crates` は定義と受け口だけ）。しかも `state_timer == Some(generation)`（枠）だけで照合していて、#356 と同じ形のガードである。**この variant と受け口を消す。** 残すなら世代だけで照合する。
4. 本番の変更は以上で、`Executor` は触らない。

**テストの担当への申し送り**：正しいコードの上では red にならない（ガードを外しても観測は変わらない。§6.4 の 1、上の実測の 1 行目）。だから red の入力は「直す前」ではなく「誤りを入れた版」で読む。

- P2（§10.2）の決まった筋書きに、ケース 8 の**張らない形**を足す。手順は §10.2 の張り直す形の 1〜4 と同じで、手順 3 の遷移先だけを `goto(B).for_max(FsmTimeout::Infinite)`（または既定のタイムアウトの無い状態）にする。期待：手順 2 の `run_until_idle()` のあと `TimedOut` が 1 通も来ない。さらに時計を 1s 進めても来ない。
- この筋書きは、M05 を入れた本番では、ガードがあると green のまま（誤りを隠す）、ガードを外すと red になる（上の実測）。張り直す形（§10.2 の 1〜5）はガードの有無にかかわらず M05 で red になる。陽性の対照は張り直す形の手順 5 が兼ねる。
- Sonnet が本番に M05 を一時的に入れて確かめるかどうかは任せるが、入れるなら手元だけで、コミットしない。

### 11.3 #357：`stopReason` が残っているあいだの `terminate`

**原典**（`FSM.scala`）：

- `:933-948` `terminate`：`:934` `if (currentState.stopReason.isEmpty)` のときだけ、名前付きタイマをすべて取り消して表を空にし（`:936-937`）、`timeoutFuture` を取り消す（`:939`、`None` に戻さない）。`:940` で `currentState = nextState`（理由つき）。
- `:886-888` `makeTransition`：遷移先に状態関数が無ければ `terminate(stay().withStopReason(Failure(...)))`。`stay()`（`:511-513`）は理由を持たないので、1 回目は働き、`currentState` に理由が入る。
- 理由が消えるのは遷移が成功したときだけ（`:899` の `currentState = nextState`。`goto`（`:500`）も `stay()` も理由を持たない `State` を作る）。
- `:874-884` `applyState`：`stop()`（`:518-528`、`stay().withStopReason(...)`）なら `terminate(nextState)` と `context.stop(self)`（`:881-882`）。
- `:927-931` `postStop`：`terminate(stay().withStopReason(Shutdown))`。`Actor.preRestart` の既定（`Actor.scala:627-633`）も `postStop()` を呼ぶので、再起動でも同じ `terminate` を通る。
- 取り消されなかったタイマは止めたあとも撃つ。`scheduleOnce` は 1 回送り、止めたアクター宛てなので `DeadLetter` になる。繰り返しは `receiver ! message` のあと `receiver.isTerminated` なら例外で止まる（`Scheduler.scala:161-162`、`:304-305`）ので、`DeadLetter` は 1 回だけである。`AutoReceivedMessage`（`PoisonPill`・`Kill`）は包まずに送る（`FSM.scala:141-150`）。

**fraktor の今**：理由に当たる状態が無い。

- `apply_next` の `!moved`（`fsm.rs:435-446`）が、名前付きタイマの表と `Executor` の行、状態タイマの行を**いつも**消す。ただし test-support の `FsmHandle` のタイマの記録は消さない（下の実測の 6）。
- `post_stop_with_context`（`fsm.rs:990-999`）が `context.clear_fsm_timers()`（`:997`）、`post_stop`（`:1001-1010`）が表を空にする。
- `Executor` も停止で FSM の期限を消す：`clear_receive_timeout`（`executor_value.rs:1110-1114`。`ad9d351` では `:1149-1153`）の中の `clear_fsm_timers(key)`（`:1113`）を、開始の失敗（`:2189`）、`handle_terminate`（`:2260`、`post_stop` より前）、`finish_terminate`（`:2319`）が呼ぶ。
- 期限が来たときにアクターがいなければ、`fire_one_fsm_timer`（`:1257-1314`）は繰り返しの行を登録し直したうえで（`:1276-1298`）、何も送らずに戻る（`:1299-1301`）。
- test-support の `SetState`（`fsm.rs:777-795`）は `make_transition` を直接呼び、遷移先が無いときは何もしない（`terminate` に当たる処理が無い）。原典の `TestFSMRef.setState`（`TestFSMRef.scala:66-72`）は `fsm.applyState` を呼び、doc（`:60-65`）のとおり中からの遷移と同じく `terminate` を通る。

**実測（直す前、`ad9d351`）**：状態 `a` だけを持つ機械。`miss` は `goto(nowhere)`、`arm-miss` は名前付き `t`（100ms）を張って `goto(nowhere)`、`active?` は `is_timer_active` を記録して `goto(nowhere)`（理由を消さないように、存在しない状態へ行く）。手動の時計を 200ms 以上進めてから見た。

| # | 列 | 原典の読み | fraktor の今（実測） |
|:---:|:---|:---|:---|
| 0 | `arm-miss`、`active?`（1 回目の存在しない状態への遷移で張る。対照） | 1 回目の `terminate` が働くので消える | `t` は偽、撃たない（同じ） |
| 1 | `miss`、`arm-miss`、`active?`、時計を進める | 2 回目の `terminate` は働かない。`t` は真で、撃って状態関数に届く | `t` は偽、撃たない |
| 2 | `miss`、`arm-miss` の代わりに「`t` を張り、`context.stop(self)`、`goto(nowhere)`」 | `postStop` の `terminate` も働かない。止めたあとに `t` が撃ち、`DeadLetter` が 1 通 | `DeadLetter` は 0 通 |
| 3 | 1 の `arm-miss` のあと `system.stop` | 同上で `DeadLetter` が 1 通 | 0 通 |
| 3r | 3 の `t` を `FixedDelay` の `r`（100ms）にし、時計を 100ms ずつ 5 回進める | 撃って `DeadLetter` が 1 通、そこで止まる | 0 通 |
| 4 | `miss`、`PoisonPill` を送る名前付き `p` を張って `goto(nowhere)`、`panic` で再起動、時計を進める | 再起動の `postStop` の `terminate` も働かず、古い個体の `p` が撃ち、包まない `PoisonPill` が新しい個体を止める | 止まらない |
| 5 | `TestFsmRef` で名前付き `x`（60s）を張り、`goto(9)`（状態関数の無い状態） | `isTimerActive("x")` は偽（1 回目の `terminate`） | **`TestFsmRef::is_timer_active("x")` は真**。状態関数の中の `view.is_timer_active("x")` は偽 |

- 1〜4 は issue の「原典より強い」の実測である。下調べの予想（fraktor は消す）と合った。
- 5 は issue に無かった差で、今回見つけた。`apply_next` の `!moved` が FSM の表を空にするのに、`FsmHandle` の記録（`flush_timer_ops` が足し、`remove_timer_record` でしか減らない）を消さないので、`TestFsmRef` だけが古い値を読む。#357 の直しの中で一緒に直す（`terminate` が記録も消す）。これは原典より弱い側のずれ（消えたタイマを動いていると答える）なので、テストの P1 のモデル（`test_fsm_ref_property_test.rs:164-216`）がこの値を正として固めている（§11.6）。

**fraktor で原典の `stop()` に当たるもの**：`FsmState` には `stop()` が無い。状態関数の中の `context.stop(&context.self_ref())` は原典の `context.stop(self)` であって、返した `FsmState` はそのあと `make_transition` を通る。だから原典の `context.stop(self); goto(X)` とは同じ形で写せるが、原典の `stop()` そのもの（`make_transition` を通らない）は写せない。`stopReason` の差が出る列で原典の `stop()` と同じ結果になる fraktor の形は「`context.stop(self)` を呼び、`goto(存在しない状態)` を返す」である（`terminate` が理由で止まり、`make_transition` も成功しない）。`stay()` を返すと遷移が成功して理由が消えるので、別の列になる。§10.2 の「…か `stop()`」はこの形で読む。**`FsmState::stop()`（と `TestFsmRef::set_state` の `stopReason`）が無いことは、この issue の外の差として報告する**（設計しない）。

**直したあとの形**：原典の `terminate` を 1 つの関数にして、理由で止める。2 回目の試作（§11.8）で、前の版の形（357-A）に原典と違う所が 3 つ見つかったので、その 3 つを直した形を採る（357-B）。

- `Fsm` は理由の有無を持つ。名前は `stop_reason_recorded: bool`（原典の `currentState.stopReason.isDefined`）。初期値は偽。理由の中身（`Failure`・`Shutdown`）は、`onTermination` も `logTermination` も無いので持たない。
- 理由が立つのは `terminate` が働いたときだけ。消えるのは遷移が成功したときだけ（`make_transition` が `self.current` を新しい状態にした所。受信・`pre_start` の最初の遷移・test-support の `SetState` は、どれも `make_transition` を通る）。
- `terminate` は、理由が立っていれば何もしない。立っていなければ理由を立て、名前付きタイマをすべて取り消し（ライブ表・`Executor` の行・`FsmHandle` の記録）、状態タイマの `Executor` の行を取り消す。**状態タイマの枠（test-support の `state_timer` と `FsmHandle` の `state_timer_active`）には触らない**（`:939`。#358・#361）。世代も進めない。
- `terminate` を呼ぶのは、存在しない状態への遷移（`apply_next` の `!moved`、test-support の `SetState` の遷移先が無いとき、`pre_start` の最初の遷移が成り立たないとき）と、`post_stop_with_context`（停止と再起動の両方）である。
- **`post_stop_with_context` は、`terminate` の前に `flush_timer_ops` を呼ぶ**（2-a の直し）。原典の `startTimer`・`cancelTimer` はその場でスケジューラに届く（`FSM.scala:599-603`・`:611-618`）。fraktor の `FsmView` は操作を `pending_ops` に積むだけで、`Executor` に届くのはハンドラが返ったときである。ハンドラが途中で panic すると、積んだ操作が届かないまま個体が捨てられる。後始末の前に届ければ、原典と同じ順になる。取り消したあとの panic では行が消え（入力 a1・a3・a2p・a3p）、理由が立ったまま張ったあとの panic では行ができて撃つ（a4・a6p）。`spin::Mutex` は panic で毒されないので、panic のあとでも `pending_ops` を取り出せる（試作で確かめた）。
- **`Executor` の名前付きの行のキーに個体を入れ、`(ActorKey, instance_id, 名前)` にする**（2-b の直し）。原典では、古い個体の予約は新しい個体の `startTimer`・`cancelTimer` と別に動く（`timers` は個体ごとの表）。前の版のキー `(ActorKey, 名前)` では、理由が立ったまま再起動したあと、新しい個体が同じ名前で張る・取り消すと、古い行が置き換わる・消える（入力 b1・b2）。状態タイマの行は個体を入れなくてよい。理由が立っているあいだは状態タイマが張られていない（理由を立てる `terminate` が取り消し、張るのは成功した遷移だけで、それは理由を消す）ので、理由が立ったまま残る状態タイマの行は無い。
- FSM のタイマの期限を消すのは FSM の `terminate` だけにする。`Executor` は停止と開始の失敗で FSM の期限を消さない。原典でも FSM のタイマは FSM の `terminate` だけが取り消し、`ActorCell` の停止（受信タイムアウトを取り消す `cancelReceiveTimeout`）とは別である。
- 止めたアクター宛ての期限は、1 回だけ送って行を消す。送り先が無いので `DeadLetter` になる（原典の `scheduleOnce` と、繰り返しの `isTerminated` の打ち切り）。**送り手は `dead_letters` にする**（2-c の直し）。原典の `Timer.schedule` は暗黙の `Actor.noSender` で送り（`FSM.scala:146-150`、`Scheduler.scala:158`）、`Envelope` が `noSender` を `deadLetters` に替え（`AbstractDispatcher.scala:51`）、閉じた郵便受けが `DeadLetter(msg, envelope.sender, receiver)` を作る（`Mailboxes.scala:71`）。fraktor の `DeadLetter` の送り手は `ActorRef` で、`None` を持てない（`dead_letter.rs:31-35`）。`noSender` に当たる値は、`PoisonPill`／`Kill` の枝がすでに使っている `self.dead_letters()` である。生きているアクター宛ての印の送り手（行の `sender`。受理したメッセージを転送する先、§11.7 の 2）は変えない。
- `PoisonPill` を運ぶタイマが止めたアクターへ撃っても、`DeadLetter` は数えられない。原典の `PoisonPill` は `DeadLetterSuppression`（`Actor.scala:47`）なので、これは原典どおりである（試作の a2・a6 で 0 通）。

**fraktor の開始の失敗と `post_stop`**：fraktor は開始の失敗（`pre_start` の panic）のあと `post_stop` を走らせない。原典も、生成の失敗は `clearOutActorIfNonNull` で `actor` を `null` にするので、`finishTerminate` の `if (a ne null) a.aroundPostStop()`（`FaultHandling.scala:254`）は走らない。fraktor の `initialize()` の遷移は `pre_start` で走り、原典では構築子の中で走るので、どちらも「開始の失敗では `terminate` が走らない」で合う。だから開始の失敗の前に張ったタイマは残り、止めたアクターへ 1 回撃って `DeadLetter` になる（入力 f1。原典も同じ。直す前の本番は `Executor` が開始の失敗で消していたので 0 通）。前の版の 10 の根拠（「原典でも `postStop` が投げれば…」）は誤りだった。原典の `FSM.postStop` は最初に `terminate` を呼ぶ（`FSM.scala:929`）ので、`onTermination` が投げてもタイマはもう取り消されている。

**試作の実測（直したあと）**：1 回目の試作（`ad9d351`）で、上の形のうち 357-A の部分を入れて同じ列を流した。2 回目の試作（`b264dea`）でも、357-A・357-B の両方で同じ値だった。

| # | 直したあと（実測） | 原典の読みと合うか |
|:---:|:---|:---|
| 0 | `t` は偽、撃たない | 合う |
| 1 | `active?` で `t` は真、時計を進めると `tick` が状態関数に届く | 合う |
| 2 | 止めたあと `DeadLetter` が 1 通（印） | 合う |
| 3 | 同上 1 通 | 合う |
| 3r | 1 通で止まる | 合う |
| 4 | 古い個体の `PoisonPill` が撃ち、新しい個体が止まる | 合う |
| 5 | `TestFsmRef::is_timer_active("x")` は偽 | 合う |

- 1 の `tick` のあと、`DeadLetter` が 1 通（中身は `"tick"`）出た。これは受理した名前付きタイマのメッセージを印の送り手（ここでは `dead_letters`）へ転送する今の振る舞い（`offer_event_forwarding`、`fsm.rs:525-534`）で、#357 とは関係ない。直す前でも、撃った名前付きタイマ（`m362` の上限ちょうどの筋書き）で同じ `DeadLetter` が出た。§11.7 に報告として挙げる。
- 357-A と 357-B が割れた入力（a1〜b2、c3、f1）は §11.8 の表にある。

**muse への申し送り**（行は今の `main`（`67237b2`）のもの。`fsm.rs`・`fsm_view.rs`・`fsm_handle.rs`・`actor_context.rs`・`test_fsm_ref_value.rs` は `ad9d351` と同じ行、`executor_value.rs` は #300 で動いた。どれも関数の名前で探してよい）：

`crates/actor/bundle/src/kernel/actor/fsm.rs`

1. フィールド `stop_reason_recorded: bool` を `struct Fsm`（`:113-131`）に足し、`new`（`:138-158`）で偽にする。
2. 関数 `fn terminate(&mut self, context: &mut ActorContext<'_>)` を足す。中身：
   - 理由が立っていれば戻る。立てる。
   - ライブ表の名前を集めて表を空にし、名前ごとに `context.cancel_fsm_named_timer(name, self.instance_id)` と（test-support で handle があれば）`handle.remove_timer_record(name)`。
   - `context.cancel_fsm_state_timer()`。test-support の `cancel_state_timer`（`:727-735`）は**呼ばない**（`state_timer` と `state_timer_active` を残す。#361）。`state_generation` は進めない。
3. `apply_next` の `!moved`（`:435-446`）の中身を `self.terminate(context); return unhandled;` にする（`state_timer_armed = None` は #356 で消える）。`!moved` の前の `flush_timer_ops`（`:434`）はそのまま残す（積んだ操作を届けてから `terminate` する順は、原典の「その場で届く」と同じ）。
4. `make_transition`（`:613-676`）が遷移を成り立たせた所（`self.current = Some(...)` の 2 か所のあと、`:671-675` の handle の同期の前）で `self.stop_reason_recorded = false;`。
5. `pre_start`（`:888-902`）：`moved` が偽なら `self.terminate(context)`（原典の `initialize()` は `makeTransition` を通り、最初の状態に状態関数が無ければ `terminate` が働く。この時点でタイマは無いので、変わるのは理由だけ）。
6. test-support の `SetState`（`:777-795`）：`applied` が偽で、遷移先があったとき（`target` が `Some`）は `self.terminate(context)`。`SetState` が最初に状態タイマを取り消すこと（`:778-782` のコメント、原典と違うと書いてある）は変えない。#362 の変更は §11.5 の 5。
7. `post_stop_with_context`（`:990-999`）：`context.clear_fsm_timers()` を `self.flush_timer_ops(context); self.terminate(context);` に替え、続けて `self.post_stop()`。コメントには、panic で残った `pending_ops` を届けてから `terminate` する理由（原典の `startTimer`／`cancelTimer` はその場で届く）を書く。
8. `post_stop`（`:1001-1010`）：表を空にする行（`:1002`）を消す（`terminate` の仕事。理由が立っているときは原典どおり残す）。handle の後始末は §11.4 の 3 のとおり、スナップショットだけを空にする。
9. `flush_timer_ops`（`:360-394`）の `Cancel` の枝と `terminate` は、`context.cancel_fsm_named_timer(&name, self.instance_id)` を呼ぶ（下の 12）。

`crates/actor/bundle/src/kernel/actor/actor_context.rs`

10. `cancel_fsm_named_timer`（`:464-467`）に引数 `instance_id: u64` を足し、`Executor` へ渡す（`schedule_fsm_named_timer`（`:441-456`）はもう `instance_id` を受けている）。
11. `clear_fsm_timers`（`:475-481`）は呼ぶ所が無くなるので消す。`terminate` は名前ごとに取り消す（原典の `for (timer <- timers.values) timer.cancel()`、`:936`。再起動のあとに残った古い個体の行は消さない）。

`crates/actor/bundle/src/kernel/executor/executor_value.rs`

12. `FsmTimerSlot::Named(String)`（`:428`）を `Named { instance_id: u64, name: String }` にする。`schedule_fsm_named_timer`（`:1177-1179`）は `request.instance_id` を、`cancel_fsm_named_timer`（`:1195-1197`）は受けた `instance_id` を入れる。印を作る 2 か所（遅延 0 の枝 `:1155-1158` と `fire_one_fsm_timer` の `:1308-1311`）は `name` だけを使う。
13. `clear_receive_timeout`（`:1110-1114`）から `self.clear_fsm_timers(key);`（`:1113`）を消し、`clear_fsm_timers`（`:1116-1125`）を消す。これで開始の失敗（`:2189`）、`handle_terminate`（`:2260`）、`finish_terminate`（`:2319`）は受信タイムアウトだけを消す（原典の `cancelReceiveTimeout`）。§3.1(a) の「停止」の項にあった「panic で `post_stop` が抑止されても期限が残らないようにする」は原典に無い強化なので、やめる（根拠は上の「開始の失敗と `post_stop`」）。
14. `FsmScheduledTimer`（`:443-456`）に `target: ActorRef` を足す。`insert_fsm_timer`（`:1133-1174`）が行を作るときに、`self.actors.get(&key)` の `self_ref` を入れる（無ければ行を作らない。遅延 0 の枝 `:1146-1148` と同じ）。
15. `fire_one_fsm_timer`（`:1257-1314`）：行を取り出したら、繰り返しを登録し直す前（`:1276`）に `self.actors.contains_key(&key)` を見る。アクターがいなければ、繰り返しでも登録し直さず、行の `target` へ、送り手を `self.dead_letters()` にして 1 回だけ送る（`PoisonPill`／`Kill` は包まずに、それ以外は印で）。`Executor::send` は止めたアクター宛てを `DeadLetter` にする（実測の 2・3・3r、入力 c1〜c3）。
16. `stop_all`（`:3241-3283`）はもう `fsm_timers` と `fsm_timer_index` を空にしている（`:3278-3279`、#288 の `ed9fba5` から）。前の版の 13 は要らない。`FsmScheduledTimer` が `ActorRef` を持っても、`stop_all` で捨てられる。

`crates/actor/bundle/src/kernel/actor/test_support/fsm_handle.rs`

17. `FsmHandle::clear`（`:239-245`）は §11.4 の 3 のとおりに替える。

- 止まるアクターが子の停止を待つあいだ（`handle_terminate` が mailbox を止めて待つ道）も、FSM の期限は `post_stop`（`finish_terminate` の中）まで残る。そのあいだに来た期限の印は止めた mailbox に積まれ、`finish_terminate` の `queued_to_dead_letters` で `DeadLetter` になる（読んだだけ。走らせていない）。原典も、FSM のタイマを取り消すのは `postStop` の `terminate`（子がすべて止まったあとの `finishTerminate`）なので、待つあいだに来たタイマのメッセージは止まるアクターの mailbox に入り、`DeadLetter` になる。直す前の本番は `handle_terminate` の始め（`:2260`）で消していた。
- 行を届ける先は `self.actors.get(&key)` で決める。`ActorKey` は `(id, generation)` で、`id` は単調に増える番号（`next_actor_id`、`actor_ref_value.rs:208-210`）なので、止めたアクターのキーが別のアクターに使われることは無い。同じキーが生きているのは再起動（同じ参照のまま新しい個体）だけで、そこへ届くのは原典どおりである。
- 原典と同じく、理由が立ったまま再起動すると、古い個体の繰り返しタイマは新しい個体へ撃ち続け、そのたびに個体の照合で捨てられる（原典も同じ。`owner eq this` が偽）。
- **残る差（前から。実時間だけ）**：ハンドラの panic から後始末の `flush_timer_ops` までには、監督の往復がある（失敗した子が親へ `Failed` を送り、親が決めて `Recreate` か停止を送り、子がそれを処理して `pre_restart`／`post_stop` に着く）。`Executor` はこのあいだも 1 通ごとに `fire_due_timers` を呼ぶ（`invoke` の中、`executor_value.rs:3002`。`run_until_idle` などの回し方も `:2915`・`:2981` で呼ぶ）。だから実時間の時計では、ハンドラが取り消したのにまだ届いていない行が、この窓で期限を迎えて撃ちうる（撃った印は止まっている郵便受けに入り、再起動のあとは個体の照合で捨てられるが、包まない `PoisonPill`／`Kill` は新しい個体に届く）。逆向きに、panic の前に張った行は届くのが窓のぶん遅れ、期限も「届いた時点＋長さ」になる。原典はその場で取り消し・予約するので、窓が無い。この窓は `pending_ops` の形（#198 の設計）から来るもので、直す前の本番にも同じ窓がある（直す前は `post_stop` が行を消すが、消すのは窓のあとである）。#357 で新しく生まれる差ではない。手動の時計の入力（§11.8）では、`run_until_idle` のあいだ時計が進まないので見えない。無くすには、失敗を受けた時点（`RunOutcome::Failed` を受けた `Executor`）で機械の `pending_ops` を届ける口が要り、核の `Actor` の約束を変えることになるので、この 4 件では行わない。issue にするかは coordinator に任せる。
- **残る差（潜在）**：fraktor の監督は `Restart` と `Stop` しか持たない（`supervision/directive.rs:20-31`。`Resume` と `Escalate` は後のゴール）。`Resume` が入ると、panic のあとに `post_stop` が走らないので、積んだ操作が次のハンドラまで `Executor` に届かない。その間に古い行が撃てば、原典と違う。`Resume` を足すときに、失敗を受けた時点で `flush_timer_ops` を走らせる口が要る。今は観測できないので、issue と一覧には載せず、ここに書いておく。

**テストの担当への申し送り**（red の入力と期待。手動の時計、`run_until_idle()`。1〜5 と「理由が消えること」は、直す前の木と、§11.6 の全部の形を入れた木の両方で流して確かめた。0 は対照で、直す前も後も green。a〜f は §11.8 の入力）：

- 置き場所：P2（`fsm_timing_property_test.rs`、#314）の決まった筋書き。P2 のファイルがまだ無いあいだは `crates/actor/bundle/tests/fsm_test.rs` に回帰として置いてもよい（台帳の件数には数えない）。
- 系：再起動と停止の戦略を見る筋書き（4、a1〜a6、b1〜b3、e1・e2）は、`ActorSystem::with_failure_catcher(…, Arc::new(fraktor_actor::adaptor::UnwindCatcher))` で作る。catcher の無い系では、panic が `run_until_idle` の外へ抜け、次の呼び出しで系が終わる（入力 g1。監督は働かない）。`FraktorSpec` は `UnwindCatcher` を付けている（`fraktor_spec.rs:124-128`）。戦略は、親（user guardian）の下に `system.downgrade().try_spawn_child(&guardian, props, None, strategy)` で、`SupervisorStrategy::default_strategy()`（再起動）か `stopping_strategy()`（停止）を渡して作る。
- 機械（ここでの状態は `u8`）：状態 1 は状態関数を持つ。状態 9 は状態関数を持たない（「存在しない状態」）。`TestFsmRef` の 5 も同じ機械を使い、`set_state(Some(9), …)` は存在しない状態、`set_state(Some(1), …)` は存在する状態への遷移になる。メッセージの送り手は `dead_letters` ではなく tester にする（受理した名前付きタイマのメッセージが送り手へ転送されるので、`dead_letters` にすると `DeadLetter` の数に混ざる。§11.7）。`DeadLetter` は購読して数える（§1.3.2）。
- 筋書きと期待（上の表の 0〜5 と同じ）：
  - 0：`t` を張って存在しない状態へ → 同じハンドラの次のメッセージで `is_timer_active("t")` は偽、時計を進めても届かない（直す前も後も green。対照）。
  - 1：存在しない状態へ → `t` を張って存在しない状態へ → 次のメッセージ（結果は存在しない状態へ）で `is_timer_active("t")` は真 → 時計を 100ms 進めると `t` のメッセージが状態関数に 1 回届く。
  - 2：存在しない状態へ → `t` を張り、`context.stop(self)`、存在しない状態へ → 時計を進めると、止めたあとの `DeadLetter` が 1 通増える。その送り手は `dead_letters`（入力 c2・c3。印を張ったイベントの送り手が tester でも、`dead_letters` になる）。
  - 3：1 の 2 手目のあと `system.stop` → 時計を進めると `DeadLetter` が 1 通増える。繰り返し（`FixedDelay`）なら、時計を 5 周期ぶん進めても 1 通だけ。
  - 4：存在しない状態へ → `"PoisonPill"` を送る名前付きを張って存在しない状態へ → 状態関数の panic で再起動 → 時計を進めると、アクターが止まる（`is_actor_terminated`）。
  - 5（`TestFsmRef`）：`start_single_timer("x", …, 60s)` → 存在しない状態へ移るメッセージ → `is_timer_active("x")` は偽。続けて `start_single_timer("y", …)` → `set_state(Some(9), None, None)`（理由が立ったまま）→ `is_timer_active("y")` は**真**（`terminate` が働かない）。`set_state(Some(1), None, None)`（成功、理由が消える）→ `set_state(Some(9), None, None)` → `is_timer_active("y")` は偽（実測）。
  - 理由が消えること：1 の 2 手目のあと、存在する状態への遷移（`stay()` を含む）を 1 回挟み、もう一度存在しない状態へ移ると、`t` は取り消される（`is_timer_active` は偽、時計を進めても届かない。実測。直す前は 2 手目の時点で消えているので、これだけでは red にならない。1 と組で使う）。
  - **panic の前に積んだ操作**（§11.8 の a1〜a6・a2p〜a6p。直す前の本番では、`post_stop` がすべて消すので「残る」側の筋書きだけが red になる。357-A の形では「消える」側が red になる）：
    - a1：`PoisonPill` の `x`（100ms）を張って `stay` → 次のメッセージで `x` を取り消して panic（再起動）→ 200ms 進めても、新しい個体は止まらない。
    - a3：存在しない状態へ → `x` を張って存在しない状態へ → `x` を取り消して panic（再起動）→ 止まらない。
    - a4：存在しない状態へ → `PoisonPill` の `x` を張って panic（再起動）→ 200ms で新しい個体が止まる（原典では張った時点で予約が入り、理由が立っているので `postStop` の `terminate` が働かない）。
    - a6p：a4 の `x` をふつうのメッセージにして停止の戦略 → `DeadLetter` が 1 通。a2p（取り消して panic、停止の戦略）は 0 通。
  - **再起動のあとの名前**（b1・b2）：存在しない状態へ → `PoisonPill` の `p`（1s）を張って存在しない状態へ → panic（再起動）→ 新しい個体が同じ名前 `p` を 5s で張る（b1）か取り消す（b2）→ 1s 進めると、新しい個体が止まる（古い個体の行は、新しい個体の操作と別に残る）。
  - **開始の失敗**（f1）：`initialize()` の遷移の `on_transition_with_view` で `s`（100ms）を張り、最初の状態の既定のタイムアウトを `FSM_TIMER_MAX_DELAY + 1ns` にする → 開始に失敗して止まる → 200ms 進めると `DeadLetter` が 1 通（送り手は `dead_letters`）。
- **§10.2 の P2 の生成器**：直したあとは、`stopReason` の差が出る列を外す必要は無くなる。参照モデルに理由の有無（上の規則）を足して、外していた形をランダムな列に戻す。外していた形は上の 1〜3 として決まった筋書きにも入れる。
- **I4 の期待が変わる**：理由が立っていない停止では、今と同じく、止めたあとに撃つ期限は無い（P1 の「停止の置き方と期待」はそのまま）。理由が立ったまま止めると、名前付きタイマは止めたあとに 1 回撃って `DeadLetter` になる（上の 2・3）。P1 のランダムな列には存在しない状態への遷移を入れないので、P1 の停止の期待は変わらない。
- 既存のテストで期待が変わるもの（§11.6 の全部の形を入れた木で流した）：`crates/actor-testkit/bundle/tests/test_fsm_ref_property_test.rs` の `the_snapshot_follows_the_model_through_random_operations`（seed 1 の 13 手目、`timer "b"`、`left: false right: true`。`SetState` の `terminate` を入れる前の試作では 36 手目）。モデル `P1Model`（`:164-216`）は「状態関数の無い状態への移動は何も変えない」（`:194` の `_ => {}`、`SetState` の `:200` の `if Self::has_state(target)`）としていて、名前付きタイマが残る前提である。原典では 1 回目の存在しない状態への移動（イベント `nowhere` でも、`set_state(Some(NOWHERE))` でも、`TestFSMRef.setState` は `applyState` を通る）で表が空になる。モデルに理由の有無を足し、理由が立っていなければ `timers` を空にして理由を立てる、存在する状態への遷移（`next`・`bump`・`stay`・`self`・未処理の `unknown`・存在する状態への `set_state`）で理由を消す、に直す。`state_timer` の期待は今のまま（`SetState` は最初に取り消す）。

### 11.4 #361：止めたあとの `is_state_timer_active`

**原典**：

- 機械の中の値：`postStop`（`FSM.scala:927-931`）が `terminate` を呼び、`terminate` は `timeoutFuture.foreach { _.cancel() }`（`:939`）で取り消すだけで `None` に戻さない。`isStateTimerActive = timeoutFuture.isDefined`（`:636`）。だから、状態タイマを張ったまま外から止めたとき（`system.stop`・`PoisonPill`）と、`StateTimeout` の印のあとで枠が残っているあいだに止めたときは、機械の中の値は真のまま残る。通常のメッセージのあとは受信の時点で `None` にする（`:848-853`）ので偽になる。再起動は新しい個体が `None` から始まる。
- **`TestFSMRef` から読める値**：止まりきったあとは、どの口も例外を投げる。`TestFSMRef` の口はどれも `fsm`（`TestFSMRef.scala:48`、`underlyingActor`）を通り、`underlyingActor` は `if (isTerminated) throw IllegalActorStateException("underlying actor is terminated")`（`TestActorRef.scala:126`）である。`isTerminated` は `mailbox.isClosed`（`dungeon/Dispatch.scala:71`）で、止まるときの `finishTerminate` が `aroundPostStop`（`dungeon/FaultHandling.scala:254`）のあとに `dispatcher.detach`（`:261`）でセルの郵便受けを閉じた `deadLetterMailbox`（`Mailboxes.scala:61`）に替える。だから `stateName`・`stateData`・`isTimerActive`・`isStateTimerActive` も、`setState`（既定の引数が `fsm.stateName` を読む）・`startSingleTimer` などの書き込みも、止まりきったあとは例外になる。
- 止める途中で機械の中の値を読めるのは、`postStop` の中の `onTermination` だけである（`FSMActorSpec.scala:240-250` はそこで読む。この spec はメッセージで止めるので、読む値は偽）。fraktor には `onTermination` が無い。
- 前の版のこの節は「`TestFSMRef.isStateTimerActive`（`TestFSMRef.scala:105`）は止めたあとも元の個体のこの値を読む」と書いていた。これは原典の読み違いで、直した（読みの 1-1）。

**今（実測、`TestFsmRef`）**：止めたあとに読む口によって、値が分かれる（入力 t1、前の版の形も同じ）。

| 口 | 今の `main` | 前の設計の形 |
|:---|:---|:---|
| `state_name`／`state_data` | panic（`expect("the machine has written its starting state")`。スナップショットを空にしているので） | 同じ |
| `is_state_timer_active` | **偽**（`FsmHandle::clear`） | 真 |
| `is_timer_active` | 偽（名前付きの記録は消える） | 理由が立っていなければ偽、立っていれば真 |
| `set_state`・`start_single_timer`・`cancel_timer` | 何も言わずに送り、止めたアクター宛ての制御メッセージになる | 同じ |

原典はどれも `IllegalActorStateException` である。前の設計の形は、原典と違う値を 1 つ（`is_state_timer_active` の真）増やしていた（読みの 1-1 の続き・2-d）。

**直したあとの形**：機械の中の値と、`TestFsmRef` から読める値を分けて、どちらも原典に合わせる。

1. 機械の中の値：止めても状態タイマの枠に触らない。#357 の `terminate` は枠に触らない（§11.3 の 2）。これは原典の `timeoutFuture` と同じで、Quint の `stopActor`（`stActive` を変えない）とも合う。fraktor では、この値を読むのは test-support の `FsmHandle` だけである。
2. **`TestFsmRef` のどの口も、止まりきったあとは `"underlying actor is terminated"` で panic する**。止まりきったことは、`TestActorRef` の前例の `actor_gone()`（`test_actor_ref_value.rs:522-524`。handle の印か `system.is_actor_terminated(&actor_ref)`）と同じく、2 つで見る：`TestFsmRef` がもう持っている終わりの旗（`stop_driver`、`test_fsm_ref_value.rs:211-224`。系が最後の終わりで callback を呼び、再起動では呼ばない）と、`WeakActorSystem::is_actor_terminated`（`weak_actor_system.rs:246`）。`TestFsmRef` は `start` で `system.downgrade()` を取っているので、`WeakActorSystem` を 1 つ持たせる。旗だけでは足りない：系ごと終わったとき（`terminate`、catcher の無い系の panic のあとの `stop_all`）は、`stop_all`（`executor_value.rs:3241-3283`）が `termination_callbacks` を呼ばずに捨てるので、旗が立たない。原典では系が終われば対象も終わっているので、例外になる。試作は旗だけで判定した（t1 は `system.stop` の道なので旗が立つ）。系ごと終わった道は試作で流していない（読み）。文面は前例（`sync_with_probe`、`executor_value.rs:2002` の `receive_directly`）と同じ `"underlying actor is terminated"` を使う。対象の口は `state_name`・`state_data`・`set_state`・`start_timer_with_fixed_delay`・`start_timer_at_fixed_rate`・`start_single_timer`・`cancel_timer`・`is_timer_active`・`is_state_timer_active`。`tell`・`actor_ref`・`name`・`supervisor`・`send_sentinel`・`processed_sequence` は原典でも `underlyingActor` を通らない（`ActorRef` の口と fraktor だけの口）ので、対象にしない。
3. `FsmHandle::clear`（`fsm_handle.rs:239-245`）は `clear_snapshot` にして、スナップショットだけを空にする（`timers.clear()` と `state_timer`／`state_timer_active` の書き込みを消す。名前付きの記録は `terminate` が消し、状態タイマの記録は 1 のとおり残す）。doc は「止めたときにスナップショットを空にする。タイマの記録は `terminate` に従う」にする。再起動は `FsmHandle::install`（`:213-224`）が `state_timer_active = false` にするので、今のまま偽になる。

- 2 で、止めたあとの `TestFsmRef` から枠の値は見えなくなる。原典でも `TestFSMRef` からは見えないので、これは原典どおりである。機械の中で枠が残ることは、Quint の run `stopKeepsStateTimerSlotTest` と、`FsmHandle` を直接読むテスト（下）が見る。
- #361 の issue の題と本文は、「止めたあとの `isStateTimerActive` は真」を前提にしている。原典で真なのは機械の中の値で、`TestFSMRef` は例外を投げる。issue の文面を直す必要がある（報告に書く）。
- 同じ読み違いは #372（§11.7 の 5）の前提にもある。原典は止めたあとに `stateName` を読めない（例外）。今の fraktor の panic は原典に近く、文面だけが違う。2 で文面も合う。

**試作の実測（2 回目、§11.8 の t1・t2）**：

| 入力 | 前の設計の形 | 直したあと |
|:---|:---|:---|
| t1：`set_state(None, None, Some(60s))` → `system.stop` → 各口 | `state_name`・`state_data` は `the machine has written its starting state` で panic、`is_timer_active` は偽、`is_state_timer_active` は真、`set_state` は通る。`FsmHandle` の枠は真 | どの口も `underlying actor is terminated` で panic。`FsmHandle` の枠は真 |
| t2：同じく張る → 状態関数の panic で再起動 → `is_state_timer_active` | 偽（止まっていない） | 偽（止まっていない） |

**muse への申し送り**：§11.3 の 2（`terminate` で `cancel_state_timer` を呼ばない）、上の 2（`TestFsmRef` の口の先頭で終わりの旗を見て panic する。旗の読み方は今の `Drop` と同じ `Ordering::Relaxed` でよい）、上の 3。

**テストの担当への申し送り**：

- `crates/actor-testkit/bundle/tests/test_fsm_ref_regression_test.rs` に足す（原典の外の回帰。台帳に数えない）。panic を受けるのは `std::panic::catch_unwind(AssertUnwindSafe(|| …))` で、文面は `String` か `&str` で取り出す（`test_actor_ref_property_test.rs:722` の `panic_message` と同じ形）。
  - A（red）：`set_state(None, None, Some(60s))` → settle → `is_state_timer_active()` が真 → `system.stop(&fsm.actor_ref())` → 止まるまで待つ（`run_until_idle()` か `is_actor_terminated`）→ `is_state_timer_active()` が `"underlying actor is terminated"` で panic する。直す前は偽を返す（実測）。
  - A の続き（red）：止めたあとの `state_name`・`state_data`・`is_timer_active`・`set_state`・`start_single_timer`・`cancel_timer` も同じ文面で panic する。直す前は、`state_name`・`state_data` は別の文面で panic し、ほかは値を返すか何も言わない。
  - B（直す前も後も green）：A のあと通常のメッセージを 1 つ送って settle → 止める前に `is_state_timer_active()` は偽。
  - C（直す前も後も green）：A のあと状態関数が panic するメッセージ → 再起動を待つ → `is_state_timer_active()` は偽（止まっていないので panic しない）。
- 機械の中の枠が止めたあとも残ること（#361 の本体）は、`TestFsmRef` からは見えない。見るなら `fraktor-actor` の test-support の単体テストで、`Fsm` に `FsmHandle` を自分で取り付け（`attach_handle`）、止めたあとに `handle.is_state_timer_active()` が真であることを見る。置き場所は `fsm.rs` の隣に新しく作る `crates/actor/bundle/src/kernel/actor/fsm_test.rs`（今は無い。`#[cfg(test)] #[path = "fsm_test.rs"] mod tests;` で `fsm.rs` から読む、リポジトリの `*_test.rs` の決まり）。直す前は偽（読み：`FsmHandle::clear` が偽にする）。直したあとの形の試作では真だった（t1 の `FsmHandle` の枠）。
- `StateTimeout` の印のあとで枠が残っているときに止める形は、Quint の `stopKeepsStateTimerSlotTest` と同じ形である。テストに書くなら上の `FsmHandle` の単体テストで、手動の時計で `StateTimeout` を撃たせ、遷移先が張らない状態で止めて、`handle.is_state_timer_active()` が真であることを見る。
- #361 で期待が変わる既存のテストは無かった。2 回目の試作で全部の形を入れた木（`b264dea`）でも、`fraktor-actor` は 1436 件すべて通り、`fraktor-testkit` で落ちたのは #357・#362 の 2 本だけだった（止めたあとに `TestFsmRef` を読む既存のテストは無い）。
- P1・P2 は止めたあとの `is_state_timer_active` を見ない（§10.2）ので、そのまま。

### 11.5 #362：期限の上限（`checkMaxDelay`）

**原典**：

- `LightArrayRevolverScheduler.scala:248-253`：`checkMaxDelay(delayNanos)` は `delayNanos / tickNanos > Int.MaxValue` なら `IllegalArgumentException("Task scheduled with [{秒}] seconds delay, which is too far in future, maximum delay is [{tickNanos × Int.MaxValue の秒 − 1}] seconds")` を投げる。
- 1 回きり：`scheduleOnce`（`:181-186`）が `roundUp(delay)`（`:93-97`、tick の倍数へ切り上げ）を `schedule`（`:223-240`）へ渡し、`:232` で検査する。0 以下は検査の前に即時に実行する（`:224-227`）。
- 繰り返し：`scheduleWithFixedDelay`（`:127-131`）と `schedule`（`:143-146`）が `checkPeriod` のあと `checkMaxDelay(roundUp(delay))` を検査する。初めの期限も `schedule` を通る（`:148-168`）。
- tick は既定 10ms（`actor/src/main/resources/reference.conf:948`、`tick-duration = 10ms`）。
- したがって受け付ける上限は、`roundUp(d) / 10ms ≤ 2^31 − 1`、つまり **`d ≤ (2^31 − 1) × 10ms = 21,474,836.470 秒`（約 248.55 日）**。これを 1ns でも超えると、切り上げで 2^31 tick になって拒まれる。文面の上限の秒は `21474836 − 1 = 21474835`。
- FSM では、名前付きは `startTimer`（`FSM.scala:596-605`）の `timer.schedule(self, timeout)`（`:603`）が投げる。状態関数の中なので、状態関数の失敗として監督へ渡る。投げる前に同じ名前の古いタイマを取り消し（`:599-601`）、表の行は古いまま残る（`:604` に届かない）。状態タイマは `makeTransition` の `scheduleTimeout`（`:901-904`、`:908`・`:911`）が投げる。返事（`:890-892`）、遷移の通知（`:893-898`）、`currentState = nextState`（`:899`）のあとである。
- `TestFSMRef` の `startSingleTimer` など（`TestFSMRef.scala:89-90`）と `setState`（`:71`）は、呼んだテストの側で `fsm` のメソッドを直接呼ぶので、例外はテストの側に出る（アクターは失敗しない）。

**今（実測）**：

| 入力 | 今 |
|:---|:---|
| `start_single_timer("far", …, Duration::MAX)`（時計 1s から） | panic しない。同じハンドラの中で `is_timer_active("far")` は真。1 日進めても撃たない |
| `start_single_timer(…, 21_474_836_470ms)`（上限ちょうど） | 受け付け、時計をその分進めると撃つ |
| `start_single_timer(…, 21_474_836_471ms)`（上限を 1ms 超える） | 受け付ける（panic しない） |

**fraktor への写し方**：fraktor の `Executor` は tick の輪を持たず、期限をナノ秒の `Duration` で持つ（§3.1(c)）。tick に当たる設定も無い。だから原典の上限の考え方（tick の数が `Int` に入ること）を、**原典の既定の tick 10ms で固定した上限**として写す。

- 定数 `pub const FSM_TIMER_MAX_DELAY: Duration = Duration::from_millis(21_474_836_470);`（10ms × `i32::MAX`）。置き場所は `crates/actor/bundle/src/kernel/actor/fsm_view.rs`。syn-check の `type-per-file`（`tools/syn-check/src/rules/type_per_file.rs`）が数えるのは公開の struct・enum・trait だけなので、定数は規則に触れない（規則の本文を読んで確かめた。前例は `kernel/dispatch/dispatchers.rs:29` の `pub const DEFAULT_DISPATCHER_ID`）。`kernel::actor` から `FsmView` と同じく出す。doc に、原典の `checkMaxDelay` と既定の tick 10ms から来ること、tick を変える設定は fraktor に無いことを書く。
- 判定は `delay > FSM_TIMER_MAX_DELAY` で panic、ちょうどは受け付ける（切り上げを含めた原典の境界と同じ）。`Duration::ZERO` は上限より小さいので、検査の前に即時に送る原典と結果は同じ。
- `Result` にしない。原典は例外で、状態関数の失敗として監督へ渡る。同じ口の `checkPeriod` も panic（`fsm_view.rs:155-158`・`:174-177`）で、シグネチャを変えずに済む。
- **監督へ渡るのは、系に catcher があるときだけである**。`ActorSystem::with_failure_catcher`（`actor_system_value.rs:159`）で `UnwindCatcher`（`adaptor/unwind_catcher.rs:40-48`）を付けた系では、panic が `RunOutcome::Failed` になり、親の戦略が決める（`FraktorSpec` は付けている、`fraktor_spec.rs:124-128`）。catcher の無い系（`ActorSystem::new`）では、panic は `run_until_idle` の呼び手へ抜け、`Executor` は次の呼び出しで系を終わらせる（`executor_value.rs:3285-3311` の `mark_fatal`・`lend`。原典の「致命的な失敗で系を終わらせる」に当たる、核の前からの約束）。入力 g1 で確かめた。原典では例外はいつも監督へ渡るので、catcher の無い系に当たるものは原典に無い。これは #362 で新しく生まれる差ではなく、核のどの panic にも当てはまる前からの約束なので、issue にしない。
- panic の文面（原典の文面に、`checkPeriod` と同じ前置きを付ける）：
  - 名前付き：`"FSM timer {name}: Task scheduled with [{秒}] seconds delay, which is too far in future, maximum delay is [21474835] seconds"`
  - 状態タイマ：`"FSM state timeout: Task scheduled with [{秒}] seconds delay, which is too far in future, maximum delay is [21474835] seconds"`
  - `{秒}` は、長さを 10ms の倍数へ切り上げてから秒に切り捨てた値にする（原典の `roundUp`、`LightArrayRevolverScheduler.scala:93-97` のあとに `:232` が `delayNanos.nanos.toSeconds` を作る）。21,474,836.995 秒は `[21474837]`、上限 + 1ns は `[21474836]` になる（入力 i1・i2）。`delay.as_secs()` のままでは `[21474836]` になり、原典と違う（読みの 2-i）。切り上げは `u128` のナノ秒で計算する（`Duration::as_nanos`）。`i64::MAX` ナノ秒（約 292 年）を超える長さは原典の `FiniteDuration` に無いので、原典の値は無い。`u128` で計算すればあふれずに文面を作れる（`Duration::MAX` は `[18446744073709551616]` になる）。

**`i64::MAX` ナノ秒の状態タイムアウト**（読みの 2-h）：原典の `forMax(Duration.Inf)` は `SomeMaxFiniteDuration = Some(Long.MaxValue.nanos)`（`FSM.scala:174`）を入れ、`makeTransition` の `case SomeMaxFiniteDuration => // effectively disable stateTimeout`（`:907`）がこの値を「張らない」として扱う。だから、利用者が `forMax(Long.MaxValue.nanos)` や `setState(timeout = Long.MaxValue.nanos)` で有限の長さとして渡しても、張らず、投げない。`when(state, stateTimeout = Long.MaxValue.nanos)` で登録した既定のタイムアウトは `case _` の枝（`:909-911`）へ行くので、張ろうとして投げる。fraktor もこの区別を写す：

- `apply_next` の選択（`fsm.rs:447-453`）で、`Some(FsmTimeout::After(d))` の `d` が `Duration::from_nanos(i64::MAX as u64)` なら、張らない（`Some(FsmTimeout::Infinite)` と同じ）。
- test-support の `SetState` の `timeout` も同じ。`TestFsmRef::set_state` の呼んだ側の検査も、この値なら panic しない。
- `when_with_state_timeout` で登録した既定のタイムアウトは特別に扱わない。上限を超えるので、張るときに panic する（入力 e5）。
- 定数を足すかどうか：この値は原典の内部の値（`private final val`）なので、公開の定数にしない。`fsm.rs` の中の `const` にする。

**直したあとの形と、検査の場所**（2 回目の試作で、原典の順に写す形（362-B）を採った。§11.8）：

| 口 | 検査の場所と、投げる前にすること | 原典との対応 |
|:---|:---|:---|
| `FsmView::start_single_timer`／`start_timer_with_fixed_delay`／`start_timer_at_fixed_rate`（`fsm_view.rs:139`・`:154`・`:173`） | 各関数の先頭（`checkPeriod` の `assert!` の隣）。上限を超えたら、同じ名前の行がライブ表にあれば、`Executor` の行だけを取り消す操作を `pending_ops` に積み（ライブ表の行は残す）、named の世代を 1 進めてから panic する。積んだ操作は §11.3 の 7 の `flush_timer_ops` が後始末の前に届ける | `startTimer`（`FSM.scala:596-605`）は、古いタイマを `cancel()` してから（`:599-601`）`timerGen.next()` で新しい世代を取り、`schedule` が投げる（`:603`）。表の行は古いまま残る（`:604` に届かない） |
| 状態タイマ（`for_max(After(d))`、`when_with_state_timeout(_, Some(d))`、`pre_start` の最初の状態） | `Fsm::arm_state_timer_with_context`（`fsm.rs:405-412`）の先頭。`i64::MAX` ナノ秒の扱いは上のとおり、選択の時点で外す | `makeTransition` の `scheduleTimeout`。返事・通知・状態の更新のあと（入力 e3）。`pre_start` で投げれば開始の失敗（入力 f1） |
| `FsmState::for_max`、`Fsm::when_with_state_timeout` の登録 | 検査しない | 原典も `forMax`・`when` では検査しない |
| `TestFsmRef::start_single_timer` など（`test_fsm_ref_value.rs:280-308`） | 呼んだ側で、制御メッセージを**送ってから** panic する。アクターの側の `StartTimer`（`fsm.rs:797-813`）は、長さが上限を超えていたら、同じ名前の行があれば `Executor` の行だけを取り消し（ライブ表と `FsmHandle` の記録は残す）、新しい行を作らない。アクターは失敗しない | `TestFSMRef` は呼んだ側の `fsm.startSingleTimer` で投げる（`TestFSMRef.scala:89-90`）。古いタイマは取り消され、`isTimerActive` は真のまま、撃たない（入力 s5） |
| `TestFsmRef::set_state` の `timeout`（`:273-278`） | 呼んだ側で、制御メッセージを**送ってから** panic する。ただし、遷移先に状態関数が無いとき、と長さが `i64::MAX` ナノ秒のときは panic しない。`state_name` が `None` なら遷移先は今の状態なので、スナップショット（`FsmHandle::state_name`）の状態で `has_state_function` を引く。今の状態にはふつう状態関数がある（状態関数の無い状態へは遷移が成り立たない）が、`start_with` の状態に状態関数が無い機械では無い（原典なら `makeTransition` が `terminate` へ行き、投げない）。試作は `None` を常に「ある」として流したので、この機械の道は流していない（読み）。スナップショットが呼んだ時点のものであることは、`TestFsmRef` の非同期から来る前からの差（下の「順の違い」）に含まれる。アクターの側の `SetState` は遷移して、上限を超える長さなら状態タイマを張らない | `setState`（`TestFSMRef.scala:66-72`）→ `applyState` → `makeTransition` が遷移を済ませてから `scheduleTimeout` で投げる（`FSM.scala:893-904`）。遷移先が無ければ `terminate` へ行き、投げない（`:886-888`。入力 s1〜s3） |
| `Executor::insert_fsm_timer` の `checked_add` のあふれ（`executor_value.rs:1164-1166`） | 残す | 上限の検査を通った期限はあふれない（`Duration` の上限は約 5.8 × 10^11 年）が、時計の読みが極端に大きいときの守りとして残す |

- **遷移先に状態関数があるかを、呼んだ側で知る口**：`TestFsmRef` は系を持たず、制御メッセージを送るだけである。原典の `setState` は呼んだ側のスレッドで機械を直接動かすので、遷移先が無ければ投げない。同じ判定を呼んだ側でするために、`FsmHandle` に状態の名前の写しを持たせる。`Fsm::attach_handle`（`fsm.rs:190-200`）が、取り付けの時点で `state_functions` の状態の名前を `FsmHandle` に渡す。状態関数は factory の中で登録し終わっている（`TestFsmRef` の factory は `factory()` のあとに `attach_handle` を呼ぶ、`test_fsm_ref_value.rs:169-173`）。足す口は `FsmHandle::set_state_names(&self, names: Vec<S>)` と `FsmHandle::has_state_function(&self, state: &S) -> bool`（test-support の公開の型に足す。下の「公開 API」）。
- **順の違い（残る差）**：原典は遷移してから呼んだ側へ投げる。fraktor は送ってから投げ、遷移は系を回したとき（settle）に起きる。テストが panic を受けたあと settle してから読めば、値は原典と同じである（入力 s1：状態 2、データ 7、通知 `1->2`、再起動なし）。settle せずに読むと遷移の前の値が見えるが、これは上限に限らず `set_state` のどの呼び出しでも同じで、`TestFsmRef` が呼んだ側で機械を動かさないこと（stage 7b の calling-thread dispatcher で置き換える、`test_fsm_ref_value.rs:195-204` のコメント）から来る前からの差である。#362 で新しく生まれる差ではない。（2026-11-29 追記：この差は #390 で直す。設計は `issue-181-testfsmref.md` の §10。先に送ったものを処理してから呼んだ側で遷移させ、上限の判定はそのあとで行う。）
- **`Resume` のとき（潜在）**：`FsmView` の張り直しで積んだ「`Executor` の行だけを取り消す」操作は、`post_stop` の `flush_timer_ops` が届ける。`Resume` が入ると届くのが次のハンドラまで遅れる（§11.3 の「残る差（潜在）」と同じ。今の fraktor の監督は `Restart` と `Stop` だけ）。
- **`TestFsmRef` が上限を読むために、定数を `pub` にする**（`fraktor-testkit` は別のクレート）。
- **実測（2 回目の試作、§11.8）**：上の形を入れた木で、e1（理由が立ったまま張り直して panic）は新しい個体が止まらず、s1 は呼んだ側で panic して状態 2・データ 7、s2 は panic せず状態 1、s3 は panic せず張らない、s5 は呼んだ側で panic して `is_timer_active("x")` が真・`x` は撃たない、だった。どれも原典の値と合う。前の版の形（362-A）では e1 で新しい個体が止まり、s1 で状態 1・データ 0、s2・s3 で panic、s5 で `x` が撃った。
- 1 回目の試作（`ad9d351`）は、状態関数の中で上限を 1ms 超える長さを使った（§11.6 の 1）。1 回目の §11.6 の 3（全部の形）と 2 回目は、上限 + 1ns を使った。どちらも panic して再起動した。テストの入力は上限 + 1ns にする（読みの 1-4）。

**公開 API の変更とリリースノート**：シグネチャは変わらない。足すのは定数 `fraktor_actor::kernel::actor::FSM_TIMER_MAX_DELAY` と、test-support の `FsmHandle::set_state_names`・`FsmHandle::has_state_function` で、変わるのは「上限を超える期限で panic する」振る舞いである。次の 1 行を PR の本文とコミットの本文に入れる：

> `fraktor-actor`: FSM timers and state timeouts longer than the new `FSM_TIMER_MAX_DELAY` (10 ms × `i32::MAX`, about 248 days, Pekko's `checkMaxDelay` at its default tick) now panic when they are armed, as Pekko's scheduler rejects them, instead of being accepted and never firing. `TestFsmRef` panics in the calling test after the machine has taken the call, as `TestFSMRef` throws after `setState` has made the transition, and every `TestFsmRef` accessor panics with `underlying actor is terminated` once the machine has stopped.

**muse への申し送り**：

1. `fsm_view.rs` に `FSM_TIMER_MAX_DELAY` を足し、`kernel/actor` の `pub use` に足す。文面を作る関数（切り上げつき）を `fsm_view.rs` の `pub(crate)` の関数にし、`TestFsmRef` からも使うので、`FsmView` と同じく `kernel::actor` から `#[doc(hidden)] pub` で出すか、`fraktor-testkit` の側で同じ式を書く（2 か所になるなら、文面の一致をテストが見る）。
2. `FsmView` の 3 つの開始の関数の先頭に検査を足し、`# Panics` の doc に上限を書く。投げる前に、同じ名前の行があれば `FsmTimerState` に「`Executor` の行だけを取り消す」操作（`FsmTimerOp` に足す variant。`pub(crate)`）を積み、`named_timer_gen` を 1 進める。`flush_timer_ops` は、この操作で `context.cancel_fsm_named_timer(name, instance_id)` だけを呼ぶ（`FsmHandle` の記録は消さない）。`offer_event_forwarding`（`fsm.rs:526-529`）が `pending_ops` の `Cancel` を見て転送を止める判定には、この variant を入れない（panic するので、そのハンドラの転送は起きない）。
3. `Fsm::arm_state_timer_with_context` の先頭に検査を足す。`apply_next` の選択（`:447-453`）と `SetState` で `i64::MAX` ナノ秒を外す。`Fsm::when_with_state_timeout` と `FsmState::for_max` の doc に「上限を超える長さは張った時点で panic する。`for_max` の `i64::MAX` ナノ秒は原典どおり張らない」を書く。
4. test-support の `StartTimer`（`fsm.rs:797-813`）：長さが上限を超えていたら、2 と同じ「`Executor` の行だけを取り消す」をして、`note_processed` で戻る。`SetState`（`:777-795`）：遷移が成り立ったら、長さが上限を超えるか `i64::MAX` ナノ秒なら張らない。どちらもアクターの側では panic しない（原典で投げるのは呼んだ側）。
5. `Fsm::attach_handle` で状態の名前を `FsmHandle::set_state_names` に渡す。`FsmHandle` に `set_state_names` と `has_state_function` を足す（中身は `FsmShared` の `Vec<S>`）。
6. `TestFsmRef` の 3 つの開始の関数と `set_state`：制御メッセージを送ったあとに検査して panic する（間隔 0 の `checkPeriod` の `assert!` は今のまま送る前に残す。原典の `checkPeriod` は `startTimer` が古いタイマを取り消したあとの `timer.schedule`（`FSM.scala:599-603` → `:146-149` → `LightArrayRevolverScheduler.scala:129`・`:145`）で投げるので、上限と同じく「古い予約を取り消し、表は残して投げる」が原典の形である。今の fraktor（`FsmView` と `TestFsmRef` の両方）はこの順になっていない。#362 の前からある差なので、§11.7 の 7 に報告として挙げ、ここでは変えない）。`set_state` は、遷移先が `has_state_function` で偽なら、または長さが `i64::MAX` ナノ秒なら panic しない。
7. §3.1(c) の「`checked_add` があふれた場合は『発火しない』として…」の段落の振る舞いは、上限の検査の後ろの守りとして残る（上の表）。

**テストの担当への申し送り**：

- panic を受ける書き方：`#[should_panic(expected = …)]` は panic のあとに検査を書けないので、panic のあとに状態を見るテストは `std::panic::catch_unwind(AssertUnwindSafe(|| …))` で受け、文面を取り出して `"too far in future"` と `"[21474835] seconds"` を含むことを見てから、settle して状態を読む（読みの 4-2）。panic のあとに何も見ないテストだけ `#[should_panic]` でよい。
- 系：状態関数の中の panic を監督に渡す筋書きは、catcher のある系で作る（§11.3 のテストの担当への申し送りの「系」）。
- P1（§10.2）の `Duration::MAX` の筋書きの期待を、§10.2 に書き直したとおり「張った時点で panic し、状態関数の失敗として監督へ渡る」にする。
- 境界の 2 点を決まった筋書きに入れる：
  - 上限ちょうど（`FSM_TIMER_MAX_DELAY`）：panic しない。手動の時計をちょうどその分進めると 1 回撃つ（`u64` のナノ秒で 2.1 × 10^16 なので、時計はあふれない）。
  - 上限 + 1ns：張った時点で panic する。panic の文面に `"too far in future"` と `"[21474835] seconds"` を含み、最初の秒は `[21474836]`。そのハンドラの残りは走らない。既定の戦略で再起動し、次のメッセージに答える（最初の遷移の通知がもう一度出ることで再起動を見る）。
- 文面の秒の切り上げ：`Duration::from_millis(21_474_836_995)` は `[21474837]`（i1）。
- 張り直し（e1・e2）：存在しない状態へ → `PoisonPill` の `p`（1s）を張って存在しない状態へ → 同じ `p` を上限 + 1ns で張り直す（panic、再起動）→ 1s 進めても、新しい個体は止まらない（e1。前の版の形では止まる）。理由が立っていない形（e2）は、どの形でも止まらない（対照）。
- 状態タイマ：`goto(X).for_max(FsmTimeout::After(上限 + 1ns))` では、返事と遷移の通知が先に出てから panic する（e3）。`when_with_state_timeout(X, Some(上限 + 1ns))` は登録では panic せず、X に入る遷移で panic する。最初の状態に付けた場合は開始の失敗になる（§3.4 の `ActorInitializationException`、f1）。
- `i64::MAX` ナノ秒：`goto(X).for_max(FsmTimeout::After(Duration::from_nanos(i64::MAX as u64)))` は panic せず、張らない（e4。`is_state_timer_active` は偽）。同じ長さを `when_with_state_timeout` で登録した状態へ移ると panic する（e5）。
- `TestFsmRef`（catch_unwind で受けたあと settle して読む）：
  - s1：`set_state(Some(2), Some(7), Some(上限 + 1ns))` → 呼んだ側で panic → settle → `state_name()` は 2、`state_data()` は 7、`is_state_timer_active()` は偽、再起動していない（初めの遷移の通知が 1 回だけ）。
  - s2：`set_state(Some(9), None, Some(上限 + 1ns))`（状態関数の無い状態）→ panic しない → 状態は変わらない。
  - s3：`set_state(None, None, Some(Duration::from_nanos(i64::MAX as u64)))` → panic しない → `is_state_timer_active()` は偽。
  - s4：`set_state(None, None, Some(FSM_TIMER_MAX_DELAY))` → panic しない → `is_state_timer_active()` は真。
  - s5：`start_single_timer("x", m, 1s)` → settle → `start_single_timer("x", m2, 上限 + 1ns)` → 呼んだ側で panic → settle → `is_timer_active("x")` は真 → 1s 進めても `x` は撃たない。
- 繰り返し（`FixedDelay`・`FixedRate`）も同じ境界で panic する。
- 受信タイムアウト（`set_receive_timeout`）にも原典では同じ上限がある（`ActorCell` の受信タイムアウトも `scheduleOnce` を通る）。この issue の外なので、テストに入れない（§11.7）。
- **既存のテストで期待が変わるもの**（2 回目の試作で全部の形を入れた木で流した）：`crates/actor-testkit/bundle/tests/test_fsm_ref_property_test.rs` の `any_timeout_leaves_the_state_it_was_given`（`:393-428`、#181 の P3）。「`set_state` はどんな長さでも panic せず再起動もしない」「最大の長さで張ったタイマも機械を壊さない」を固めている。試作では `set_state` の呼んだ側が `[9223372036854775807] seconds` で panic した（`Duration::from_secs(i64::MAX as u64)` 相当）。直したあとの期待（読みの 4-3）：
  - 上限以下の長さ（0、1ns、1ms、10ms、`NEVER`、`FSM_TIMER_MAX_DELAY`）と `i64::MAX` ナノ秒では、今の期待のまま（panic せず、状態とデータは与えたもの）。`p3_timeouts`（`:375-391`）に `FSM_TIMER_MAX_DELAY` と `Duration::from_nanos(i64::MAX as u64)` を足す。
  - 上限を超える長さ（上限 + 1ns を足す。今ある `Duration::from_secs(u64::MAX / 2)`・`Duration::from_secs(u64::MAX)`・`Duration::MAX` もこちら）では、`set_state` と 3 つの開始の関数が呼んだ側で panic する。`catch_unwind` で受け、settle してから、**状態とデータは与えたものになっている**（原典は遷移してから投げる。この性質の名前のとおり）。アクターは生きていて、再起動していない。
  - 乱数の 8 個（`Duration::new(rng.next(), …)`）はほとんどが上限を超えるので、乱数の部分はほぼ panic の検査になる。上限の下と上を半々にしたいなら、乱数を `FSM_TIMER_MAX_DELAY` の前後に寄せた生成器を足す（任せる）。

### 11.6 試作で流した既存のテスト

試作は 2 回行った。1 回目は 3 つの形を流した（下の 1〜3。前の版は「2 回」と書いていたが、3 つだった）。2 回目は §11.8 の比べ（下の 4）。どれも使い捨ての木で、流したあと木ごと消した。

1. 1 回目の最小の試作（`ad9d351`。#357・#361 の `terminate`、`Executor` の変更、`FsmHandle::clear` の変更。`SetState`・`pre_start` の `terminate`、#356、#362 は入れない）：`cargo test -p fraktor-actor --features test-support` は 127 本の束で 1417 件すべて通った。`cargo test -p fraktor-testkit` は `the_snapshot_follows_the_model_through_random_operations` だけが落ちた。
2. 1 回目の #356 だけ（`fsm.rs:965` のガードを外しただけ）：`fraktor-actor` 1417 件、`fraktor-testkit` 256 件（試し書きのテストを含む）すべて通った。
3. 1 回目の**全部の形**（1 に、#356 のガード外し、`SetState` と `pre_start` の `terminate`、#362 の検査（`FsmView` の 3 つの開始の関数と `arm_state_timer_with_context`。`TestFsmRef` の呼んだ側の検査は入れていない）を足した）：`fraktor-actor` は 1417 件すべて通った。`fraktor-testkit` は 2 件が落ちた：
   - `the_snapshot_follows_the_model_through_random_operations`（#357。§11.3 のテストの担当への申し送り）
   - `any_timeout_leaves_the_state_it_was_given`（#362。§11.5 のテストの担当への申し送り）

   §11.3 の表の 0〜5、§11.4 の A〜C、§11.5 の境界（上限ちょうどは撃つ、1ns 超えは名前付きでも状態タイマでも panic して再起動、`Duration::MAX` の文面は `[18446744073709551615] seconds`。切り上げの無い前の文面）は、この木でも同じ結果だった。
4. 2 回目（`b264dea`。今の `main` の `67237b2` を取り込んだ枝）：§11.3〜§11.5 の直したあとの形（357-B・362-B・止めたあとの `TestFsmRef` の B・`DeadLetter` の送り手の `dead_letters`・`i64::MAX` ナノ秒・文面の切り上げ）をすべて入れ、案を実行時の旗で切り替えられる木を作った。旗の既定を直したあとの形にして、`cargo test -p fraktor-actor --features test-support` は 127 本の束で 1436 件すべて通った。`cargo test -p fraktor-testkit` は 272 件が通り、3 と同じ 2 件が落ちた（`the_snapshot_follows_the_model_through_random_operations` は seed 1 の 13 手目 `timer "b"` で `left: false right: true`、`any_timeout_leaves_the_state_it_was_given` は呼んだ側の `[9223372036854775807] seconds` の panic）。試し書きの計測のテスト 1 本（`measure_fsm_diffs`）を、§11.8 の 6 つの案で 1 回ずつ流した。

### 11.7 この 4 件の外で見つけたもの（報告だけ。設計しない）

1. `FsmState::stop()`（`stop(reason)`、`stop(reason, data)`）と、`TestFsmRef::set_state` の `stopReason` が無い（原典 `FSM.scala:518-528`、`TestFSMRef.scala:66-72`）。原典の `stop()` は `make_transition` を通らずに止める。
2. 受理した名前付きタイマのメッセージを、印の送り手（タイマを張ったイベントの送り手）へ転送する（`offer_event_forwarding`、`fsm.rs:525-534`、`receive` のコメント `:953-957`）。原典の `FSM` にこの転送は無い（`FSM.scala:822-833` は `processMsg` だけ）。原典の `FSMTimingSpec` の機械が自分で tester へ送るのを、核に入れた形に読める。送り手が `dead_letters` だと `DeadLetter` になる（実測）。同じ「行の送り手」は、生きているアクターの郵便受けへ送る印の送り手にもなっている。だから、止める前に積まれた印（子の停止を待つあいだに来た印を含む）が `finish_terminate` で `DeadLetter` になるとき、その送り手は行の送り手（印を張ったイベントの送り手。状態タイマの印はアクター自身）のままである（読み。走らせていない）。原典では `deadLetters` になる（`noSender`）。§11.3 で `dead_letters` に直すのは、止めたあとに `Executor` が撃つ枝だけで、この道は変わらない。テストの担当は c2・c3（止めたあとに撃つ枝）の期待と取り違えないこと。
3. 調査時の `TestFsmRef::set_state` は、原典の `TestFSMRef.setState`（`applyState` を直接呼び、古い状態タイマを取り消さず、世代も進めない）と違い、最初に状態タイマを取り消して世代を進めていた。#370 で同期呼び出しは旧予約と世代を保つようになった（`issue-181-testfsmref.md` §3.5）。
4. 受信タイムアウトの長さにも、原典では同じ `checkMaxDelay` の上限がある。fraktor は受け付ける（読んだだけ）。
5. ~~止めたあとの `TestFsmRef::state_name`／`state_data`：原典は止めたあとも最後の状態を読める~~。**前の版のこの項（#372 の前提）は、原典の読み違いだった**。原典の `TestFSMRef.stateName` は `underlyingActor` を通り、止まりきったあとは `IllegalActorStateException("underlying actor is terminated")` を投げる（`TestActorRef.scala:126`、§11.4）。今の fraktor の panic は原典に近く、文面だけが違う。§11.4 の 2 で、`TestFsmRef` のどの口も原典と同じ文面で panic するようにする（#361 と同じ直しに入る）。#372 は、同じ理由（差ではない）で 2026-11-28 に担当者が閉じた（not planned）。残るのは文面の違いと、`is_timer_active`・`is_state_timer_active`・書き込みの口が止めたあとに panic しないことで、これは §11.4 の 2 で直す（報告に書く）。
6. **`set_state` の `timeout` が `None` のとき、遷移先に登録した既定のタイムアウトを張らない**（読みの 5-C の 2-g。前からあって、どこにも載っていない差）。原典の `setState` は `timeout = null` → `Option(null)` = `None` で、`makeTransition` の `case _`（`FSM.scala:909-911`）が遷移先の `stateTimeouts` を張る。fraktor の `SetState` は `Some(timeout)` のときだけ張る（`fsm.rs:790-794`。`test_fsm_ref_value.rs` の doc も「`timeout` を渡したときに張る」と書いている）。上限を超える既定のタイムアウトを登録した状態へ `set_state` で移る道（原典は呼んだ側で投げる）も、この差に含まれる。#370 は「最初に状態タイマを取り消す」の差（上の 3）で、これとは別である。

7. **間隔 0 の繰り返し（`checkPeriod`）の張り直しの順**（前からある差。2 回目の試作のあとで原典を読んで見つけた。走らせていない）。原典の `startTimer` は、同じ名前の古いタイマを取り消してから（`FSM.scala:599-601`）`timer.schedule` を呼び（`:603` → `:146-149`）、スケジューラの `scheduleWithFixedDelay`／`scheduleAtFixedRate` が `checkPeriod` で投げる（`LightArrayRevolverScheduler.scala:129`・`:145`）。表の行は古いまま残る。今の fraktor は、`FsmView` の `assert!`（`fsm_view.rs:155-158`・`:174-177`）も `TestFsmRef` の `assert!`（`test_fsm_ref_value.rs:299-305`）も、何も変える前に panic するので、古いタイマが生きて撃つ。差が見えるのは、理由が立ったまま張り直して再起動したとき（§11.8 の e1 と同じ形）と、`TestFsmRef` で張り直したとき（s5 と同じ形）である。直すなら #362 の上限と同じ形（古い行の `Executor` の行だけを取り消し、表は残して投げる。`TestFsmRef` は送ってから投げる）にすればよく、同じ部品で済む。

1〜4・6・7 は `docs/pekko-differences.md` に載っていない（3 には issue #370 がある）。載せるかどうか、issue にするかどうかは coordinator に任せる。

### 11.8 読みが割った形を試作で決める（2026-11-28、2 回目の試作）

別の会話の敵対的な読み（`review-fsm-design.md`）が、§11.3〜§11.5 の形に原典と合わない所を挙げた。読みを重ねずに、使い捨ての木で案を並べて同じ入力を流し、その結果で決める（オーナー決定）。この節は、比べる観点と入力を先に書き、そのあとに入力と出力の対を書く。

**比べる観点**（どの案にも同じものを当てる）：

1. 原典（Pekko `v2.0.0`）と同じ振る舞いか。原典の値は原典のコードを読んで書き、行番号を添える。
2. 直しで新しい差を作らないか。作るなら、その差と理由を書く。
3. 漏れと退行。止めたあとや再起動のあとに残る行、届かなくなる印、既存のテストで期待が変わるもの。
4. 壊した版で落ちるか。案どうしの違いを、そのまま「壊した版」として使う。たとえば「後始末の前に積んだ操作を反映しない版」は案 A そのものである。入力が案を区別できれば、テストはその壊し方で落ちる。

**案**（実行時の旗で切り替える。旗は試作の木の中だけにあり、設計には入れない）：

- #357 の `terminate` の形（読みの 2-a・2-b）
  - **357-A**（前の設計、§11.3 の 1〜14）：`terminate` はライブ表から名前を集め、名前ごとに `Executor` の行を取り消す。後始末の前に積んだ操作（`pending_ops`）は反映しない。`Executor` の名前付きの行のキーは `(ActorKey, 名前)`。
  - **357-B**：`post_stop_with_context` が、`terminate` の前に `flush_timer_ops` で積んだ操作を `Executor` へ反映する。`Executor` の名前付きの行のキーは `(ActorKey, instance_id, 名前)`。
  - **357-C**：357-A に加えて、`terminate` が `Executor` から、その個体（`instance_id`）の名前付きの行をすべて消す。
- #362 の上限を超えたときの形（読みの 2-e・2-f・2-h・2-i）
  - **362-A**（前の設計、§11.5）：`FsmView` はライブ表を変える前に panic する。`TestFsmRef` は呼んだ側で、送る前に panic する（遷移しない）。
  - **362-B**：原典の順に写す。`FsmView` と `TestFsmRef` の張り直しは、古いタイマの `Executor` の行を取り消し、ライブ表の行は残したまま panic する（`FSM.scala:599-603`）。`TestFsmRef::set_state` は制御メッセージを送ってから呼んだ側で panic し、アクターの側は遷移して状態タイマを張らない（`FSM.scala:886-911`）。遷移先に状態関数が無ければ panic しない（`:886-888` は `scheduleTimeout` に届かない）。どの状態に状態関数があるかは、`FsmHandle` が取り付けの時点で写しを持つ。`for_max` と `set_state` で与えた長さが `i64::MAX` ナノ秒ちょうどなら、張らない（`SomeMaxFiniteDuration`、`FSM.scala:174`・`:907`）。
  - **362-B（写しなし）**：362-B から状態の写しを外したもの。遷移先に関係なく、呼んだ側で panic する。
  - **362-C**：`TestFsmRef` は検査しない。アクターの側で panic する（監督に渡る）。
- 止めたあとの `TestFsmRef`（読みの 1-1・2-d）
  - **前の設計**：読む関数によって、panic・真・偽に分かれる。
  - **B**：`TestFsmRef` のどの口も、止まりきったあと（終わりの callback が立てる旗）は `"underlying actor is terminated"` で panic する（原典 `TestActorRef.scala:126`、前例は `test_actor_ref_value.rs` の `sync_with_probe`）。
- 止めたアクター宛ての `DeadLetter` の送り手（読みの 2-c）：行の送り手（前の設計）か、`dead_letters`（原典の `noSender` は `Envelope` で `deadLetters` に替わる。`AbstractDispatcher.scala:51`）か。

**入力**（32 本。a2p・a3p・a5p・a6p・c3・i2 は、1 回目に流した a2・a6・c1 が案を見分けなかった（`PoisonPill` は `DeadLetter` に数えられず、c1 は印を張ったイベントの送り手が `dead_letters` だった）ので足した。手動の時計は 1s から。系は特記の無い限り `with_failure_catcher(UnwindCatcher)`。機械の状態は 1・2・3（3 は既定のタイムアウトが `i64::MAX` ナノ秒）、9 は状態関数が無い。`PoisonPill` を運ぶタイマは包まずに送られるので、撃てば新しい個体が止まる。これで「行が残ったか」を外から見る）：

| # | 入力 | 原典の値 |
|:---:|:---|:---|
| a1 | `x`（`PoisonPill`、100ms）を張って `stay` → 同じ `x` を取り消して panic（再起動）→ 200ms | 新しい個体は生きている（`cancelTimer` はその場で取り消す、`:611-618`） |
| a2 | a1 を停止の戦略で | `DeadLetter` は 0 通 |
| a3 | 存在しない状態へ → `x` を張って存在しない状態へ（理由が立ったまま）→ `x` を取り消して panic（再起動）→ 200ms | 生きている（取り消しはその場。理由は関係ない） |
| a4 | 存在しない状態へ → `x` を張って panic（再起動、理由が立ったまま）→ 200ms | 新しい個体が止まる（`startTimer` はその場で予約し、`postStop` の `terminate` は理由で働かない） |
| a5 | `x` を張って panic（理由なし、再起動）→ 200ms | 生きている（`terminate` が取り消す） |
| a6 | a4 を停止の戦略で | 止まる。`DeadLetter` は 0 通（`x` は止めたアクターへ撃つが、`PoisonPill` は `DeadLetterSuppression`、`Actor.scala:47`） |
| a2p | a2 の `x` をふつうのメッセージ（`"tick-x"`）にする | `DeadLetter` は 0 通 |
| a3p | a3 の `x` をふつうのメッセージにして停止の戦略で | `DeadLetter` は 0 通 |
| a5p | a5 の `x` をふつうのメッセージにして停止の戦略で | `DeadLetter` は 0 通（`terminate` が取り消す） |
| a6p | a6 の `x` をふつうのメッセージにする | `DeadLetter` が 1 通（送り手は `deadLetters`） |
| b1 | 存在しない状態へ → `p`（`PoisonPill`、1s）を張って存在しない状態へ → panic（再起動。理由が立ったままなので古い `p` は残る）→ 新しい個体が同じ名前 `p` を 5s で張る → 1s | 止まる（古い個体の予約は別に動く） |
| b2 | b1 の「張る」を「`p` を取り消す」に | 止まる |
| b3 | b1 の新しい個体は何もしない（対照） | 止まる |
| c1 | 存在しない状態へ → `t` を張って存在しない状態へ → `system.stop` → 200ms | `DeadLetter` が 1 通。送り手は `deadLetters` |
| c2 | 存在しない状態へ → `t` を張り、`context.stop(self)`、存在しない状態へ → 200ms | 同上 |
| c3 | c1 のメッセージを tester（`function_ref`）から送る | `DeadLetter` が 1 通。送り手は `deadLetters`（印を張ったイベントの送り手ではない） |
| e1 | 存在しない状態へ → `p`（`PoisonPill`、1s）を張って存在しない状態へ → 同じ `p` を上限超えで張り直す（再起動）→ 1s | 生きている（`startTimer` は投げる前に古い `p` を取り消す、`:599-601`） |
| e2 | `p` を張って `stay` → 上限超えで張り直す（再起動、理由なし）→ 1s | 生きている |
| e3 | `goto(2).for_max(After(上限 + 1ns))` | 通知 `1->2` のあとで投げる。再起動して初めの遷移の通知がもう一度出る |
| e4 | `goto(2).for_max(After(i64::MAX ns))` | 投げない。張らない |
| e5 | 既定のタイムアウトが `i64::MAX` ナノ秒の状態 3 へ `goto` | 投げる（`case _` の枝、`:909-911`） |
| f1 | 初めの遷移の `on_transition_with_view` で `s`（100ms）を張り、最初の状態の既定のタイムアウトが上限超え（開始の失敗）→ 200ms | `postStop` は走らない（`clearOutActorIfNonNull`）。`s` は止めたアクターへ撃って `DeadLetter` が 1 通 |
| g1 | e3 を catcher の無い系で | 原典には当たる系が無い（例外はいつも監督へ渡る） |
| i1 | 上限超えの文面の秒（21,474,836.995 秒） | `[21474837]`（`roundUp` のあと、`:232`） |
| i2 | 上限 + 1ns の文面の秒 | `[21474836]` |
| s1 | `TestFsmRef::set_state(Some(2), Some(7), Some(上限 + 1ns))` | 呼んだ側で投げる。アクターは失敗しない。状態は 2、データは 7（遷移してから `scheduleTimeout` が投げる） |
| s2 | `set_state(Some(9), None, Some(上限 + 1ns))`（状態関数が無い） | 投げない。状態は 1 のまま |
| s3 | `set_state(None, None, Some(i64::MAX ns))` | 投げない。張らない |
| s4 | `set_state(None, None, Some(上限ちょうど))` | 投げない。張る |
| s5 | `start_single_timer("x", 1s)` → `start_single_timer("x", 上限 + 1ns)` → 1s | 呼んだ側で投げる。`isTimerActive("x")` は真（表は古い行）。`x` は撃たない |
| t1 | `set_state(None, None, Some(60s))` → `system.stop` → `state_name`・`state_data`・`is_timer_active`・`is_state_timer_active`・`set_state` | どれも `IllegalActorStateException("underlying actor is terminated")` |
| t2 | `set_state(None, None, Some(60s))` → panic で再起動 → `is_state_timer_active` | 偽（新しい個体） |

**入力と出力**（2 回目の試作。`b264dea` から切った使い捨ての木に、案を実行時の旗で切り替える差分と、計測のテスト 1 本（`fraktor-testkit/tests/measure_fsm_diffs.rs`）を入れ、`cargo test -p fraktor-testkit --test measure_fsm_diffs -- --nocapture --test-threads=1` で 6 つの案を 1 回ずつ流した。差分もテストもコミットしていない。木は消した）。列の意味：「止まる」は `is_actor_terminated` が真、`DL` は `DeadLetter` の数（括弧の中は送り手）、「通知」は `on_transition` が聞いた遷移の列（最初の `1->1` は `initialize()` の遷移。もう一度出たら再起動した）。「B」は直したあとの形の全部（357-B、362-B、止めたあとの `TestFsmRef` の B、送り手の `dead_letters`、`i64::MAX` ナノ秒、文面の切り上げ）、「A」は前の設計の形、「B−flush」は B から 357-B の `flush_timer_ops` だけを外したもの、「B−写し」は B から状態の写しだけを外したもの、「C357」は 357-C、「C362」は 362-C。

| # | 原典の値 | A | B | ほかの案 | 決め |
|:---:|:---|:---|:---|:---|:---|
| a1 | 生きている | **止まる** | 生きている | B−flush：止まる。C357：生きている | B |
| a2 | 止まる（停止の戦略）、DL 0 | 止まる、DL 0 | 同じ | 全部同じ（`PoisonPill` は `DeadLetterSuppression`、`Actor.scala:47`） | 区別しない入力。a2p で見る |
| a2p | DL 0（ふつうのメッセージの `x`） | **DL 1** | DL 0 | B−flush：DL 1。C357：DL 0 | B |
| a3 | 生きている | **止まる** | 生きている | B−flush・C357：止まる | B（C357 はここで落ちる） |
| a3p | DL 0 | **DL 1** | DL 0 | B−flush・C357：DL 1 | B |
| a4 | 止まる | **生きている** | 止まる | B−flush・C357：生きている | B（A・C357 は逆向きの 2-a を直せない） |
| a5 | 生きている | 生きている | 生きている | 全部同じ（対照） | — |
| a6 | 止まる、DL 0 | 止まる、DL 0 | 同じ | 全部同じ（`PoisonPill` は数えられない） | 区別しない入力。a6p で見る |
| a6p | DL 1（`dead_letters`） | **DL 0** | DL 1（`dead_letters`） | B−flush・C357：DL 0 | B |
| a5p | DL 0 | DL 0 | DL 0 | 全部同じ（対照） | — |
| b1 | 止まる | **生きている** | 止まる | B−flush：止まる。C357・C362：生きている | B（個体を入れたキー） |
| b2 | 止まる | **生きている** | 止まる | 同上 | B |
| b3 | 止まる | 止まる | 止まる | 全部同じ（対照） | — |
| c1 | DL 1（`deadLetters`） | DL 1（`deadLetters`） | 同じ | 全部同じ（印を張ったイベントの送り手が `dead_letters` だったので区別しない。c3 で見る） | — |
| c2 | DL 1（`deadLetters`） | 同じ | 同じ | 同上 | — |
| c3 | DL 1（`deadLetters`。印を張ったイベントの送り手は tester） | **DL 1（tester）** | DL 1（`deadLetters`） | C357・C362：tester | B |
| e1 | 生きている | **止まる** | 生きている | B−flush・C357・C362：止まる | B（362-B は 357-B の flush と組で働く） |
| e2 | 生きている | 生きている | 生きている | 全部同じ（対照） | — |
| e3 | 通知 `1->2` のあと再起動 | 通知 `1->1,1->2,1->1` | 同じ | 全部同じ | — |
| e4 | 投げない、張らない | **再起動**（`1->1,1->2,1->1`） | `1->1,1->2`、再起動しない | B−flush・B−写し：B と同じ。C357・C362：再起動 | B |
| e5 | 投げる | 再起動 | 再起動 | 全部同じ | — |
| f1 | 止まる、DL 1（`deadLetters`） | 止まる、DL 1（**送り手は `$17`。生成された名前で、`pre_start` の送り手＝アクター自身と読める**） | 止まる、DL 1（`deadLetters`） | C357・C362：アクター自身 | B。どの案でも開始の失敗のあと `post_stop` は走らない（行が残って撃つ）。直す前の本番は `Executor` が開始の失敗で消すので DL 0（読み） |
| g1 | （当たる系が無い） | `run_until_idle` から panic が抜け、次の呼び出しで止まっている | 同じ | 全部同じ | catcher の条件を申し送りに書く |
| i1 | `[21474837]` | `[21474837]` | 同じ | 全部同じ（文面の関数は案で分けていない） | 切り上げを採る。前の版の `as_secs()` なら `[21474836]`（読み） |
| i2 | `[21474836]` | `[21474836]` | 同じ | 全部同じ | — |
| s1 | 呼んだ側で投げる。状態 2、データ 7、再起動なし | 呼んだ側で panic、**状態 1、データ 0** | 呼んだ側で panic、状態 2、データ 7、通知 `1->1,1->2` | C362：呼んだ側は panic しない、アクターが再起動（`1->1,1->2,1->1`）、状態 1 | B |
| s2 | 投げない。状態 1 | **呼んだ側で panic** | panic しない、状態 1 | B−写し：panic。C362：panic しない | B（状態の写しが要る） |
| s3 | 投げない。張らない | **呼んだ側で panic** | panic しない、張らない | C362：アクターが再起動 | B |
| s4 | 投げない。張る | 張る | 張る | 全部同じ | — |
| s5 | 呼んだ側で投げる。`x` は真、撃たない | 呼んだ側で panic、`x` は真、**撃つ** | 呼んだ側で panic、`x` は真、撃たない | C362：呼んだ側は panic しない、アクターが再起動して `x` は偽 | B |
| t1 | どの口も `underlying actor is terminated` | `state_name`・`state_data` は別の文面で panic、**`is_timer_active` は偽、`is_state_timer_active` は真、`set_state` は通る** | どの口も `underlying actor is terminated`。`FsmHandle` の枠は真 | — | B |
| t2 | 偽 | 偽 | 偽 | 全部同じ | — |

**決め**：357-B、362-B（状態の写しつき）、止めたあとの `TestFsmRef` の B、送り手の `dead_letters`、`i64::MAX` ナノ秒を張らない、文面の切り上げ、を採る。B はどの入力でも原典の値と合った。

- 観点 1（原典と同じか）：B は 32 本の入力すべてで原典の値と合う。A は 17 本で原典と違う（太字）。
- 観点 2（新しい差を作らないか）：B で残るのは 3 つで、どれも #357・#362 で新しく生まれる差ではない。(1) `Resume` が入ったときの積んだ操作の遅れ（今は観測できない。§11.3 の「残る差（潜在）」）。(2) panic から後始末までの監督の往復のあいだに、実時間では届いていない操作の行が撃ちうること（§11.3 の「残る差（前から）」。手動の時計の入力では見えない）。(3) `TestFsmRef::set_state` が settle の前は遷移の前の値を返すこと（前からある非同期の差。§11.5）。
- 観点 3（漏れ・退行）：B を既定にした木で、既存のテストは `fraktor-actor` 1436 件がすべて通り、`fraktor-testkit` は前の版の試作と同じ 2 本だけが落ちた（§11.6 の 4）。
- 観点 4（壊した版で落ちるか）：B から 1 つずつ外した版が、それぞれ別の入力で原典と違う値になる。flush を外す → a1・a2p・a3・a3p・a4・a6p・e1。個体のキーを外す（A・C357）→ b1・b2。送り手を外す → c3・f1。`i64::MAX` を外す → e4・s3。362-B を外す（A）→ s1・s5。状態の写しを外す → s2。止めたあとの口を外す → t1。だから、この入力をテストに入れれば、どの外し方でも落ちる。
- 357-C は、a3（理由が立ったまま取り消して panic）で原典と違う。`terminate` は理由が立っていると働かないので、`terminate` の中で行を消す形では、理由の有無にかかわらず即時に届く原典の取り消しを写せない。逆向き（a4）も直せない。
- 362-C（アクターの側で panic）は、原典で投げるのが呼んだ側であることと合わない（s1・s5 で再起動し、状態が初めに戻る）。

試作の差分と計測の生の出力は、リポジトリの外（`proto-fsm-pekko-diffs-2.patch` と `proto-fsm-pekko-diffs-2-rows.txt`）に残した。差分の旗（`FSM_PROTO_FLAGS`）は試作だけのもので、本番に入れない。

### 11.9 Quint（`fsm_timing.qnt`）の直しと、オーナーの決まりの (a)〜(d)

この節の作業で `crates/actor/kernel/specs/interface/fsm_timing_contract.qnt` と `scripts/quint_fsm_timing_mutants.py` を直した。範囲は #356 と #361 で、#357 はモデルに写していない（下の「残り」）。

**直したもの**：

- #356：モデルはもとからガードを持たない（原典どおり）。冒頭のコメントの差の一覧と `receiveStateMark` のコメントを「本番も #356 でガードを外す」に直した。スクリプトの G1・G1M05 の説明を「#356 が本番から外すガード」に直した。G1 は、外したガードを戻す変異として残る（等価な変異で、負の対照 `bugNamedMarkKeepsGenerationTest` だけを落とす。ガードが誤りを隠すことそのもの）。
- #361：
  - `stopActor` は `stActive` を変えない（前の版は偽にしていた）。原典の `postStop` → `terminate` は `timeoutFuture` を取り消すだけで `None` に戻さない（`FSM.scala:929`、`:939`）。
  - 不変条件 `stoppedNeverArms` から `not(stActive)` を外した（期限が無いことと表が空であることは残す）。
  - run を 2 本足した：`stopKeepsStateTimerSlotTest`（張ったまま止めると枠が残り、もう撃てない）と `stopAfterUnarmedMessageKeepsEmptySlotTest`（張らない遷移のあとに止めると枠は偽のまま）。run は 31 本（正 21・負 10）。
  - 変異 M13 を「止めると枠を落とす（前の版の形）」に向きを替えた。落とすのは run `stopKeepsStateTimerSlotTest`。変異 M30（止めると枠を立てる）を足した。落とすのは run `stopAfterUnarmedMessageKeepsEmptySlotTest`。変異は 30 個。
  - witness `wStopKeepsSlot`（枠を残したまま止める）を足した。

**(a) 壊した版で違反が出るか**：`python3 scripts/quint_fsm_timing_mutants.py --jobs 4`（20 手 × 10000 本、seed `0x1`）で、30 個の変異がすべて期待した検査で落ち、G1 は正の run と不変条件を 1 つも落とさず（等価）、どの不変条件にも、それを期待して落とす変異がある。`--full --samples 5000` を 2 つに分けて（`--only`）全変異で流し、§6.5(a) の表を今の spec の結果に直した（変わった行は §6.5(a) の表の下の注）。

**(b) 各 action が起きるか**：29 個の witness がすべて 1 本以上で届いた（§6.5(b)）。足した `wStopKeepsSlot` は 992 本。ほかの 28 個の数と trace の長さは前と同じ。

**(c) 対応表**：§6.5(c) を直した。#356・#361 の直しのあと、`stActive`（止めたとき）、`stGen`、`receiveStateMark` の行は本番と合う。**#357 の直しのあと、存在しない状態への遷移（`gotoNonExistent`）、`stopActor`、`restartWith` の行は、モデルのほうが本番より強くなる**（モデルはいつも消し、本番は理由が立っていれば残す。前の版は `restartWith` を「合う」としていた。読みの 1-3）。`stoppedNeverArms` の `timers == Map()` と `stoppedNeverFires` は、理由が立ったままの停止では本番に成り立たない。理由が立ったままの再起動では、本番は古い個体の `Executor` の行を残す。その印は個体の照合で捨てられるので `staleNamedNeverFires` は本番でも成り立つが、包まずに送る `PoisonPill`／`Kill` は新しい個体に届く（§11.8 の b3）。モデルはこの道を持たない。

**(d) 範囲**：定数・手数・本数は §6.5(d) のとおりで変わらない。`quint run` は標本の検査で、証明ではない。#357（`stopReason`）、実時間、期限の長さ（#362 の上限を含む）はモデルの外で、テストが見る（§11.3〜§11.5）。

**2 回目の試作のあとの直し（2026-11-28）**：

- `.qnt` はコメントだけを直した。(1) `stActive` の説明と run `stopKeepsStateTimerSlotTest` の上のコメントにあった「止めたあと `isStateTimerActive` は真を読む」を、「機械の中の `timeoutFuture` は残るが、止まりきったあとの `TestFSMRef` は `IllegalActorStateException` を投げるので読めない（`TestActorRef.scala:126`）」に直した（読みの 1-1）。(2) 冒頭の差の一覧に、`restartWith` もいつも消すこと、#357 のあと理由が立ったままの再起動では本番が古い個体の行を残すことを足した（読みの 1-3）。action・不変条件・run・変異・witness は変えていない。スクリプトは変えていない。
- オーナーの決まりの (a)〜(d) を確かめ直した（2026-11-28 23:38、load average 31。`python3 -I scripts/quint_fsm_timing_mutants.py --jobs 4` を 1 回、134 秒、exit 0、`all checks passed`。続けて `bash scripts/quint-check-specs.sh`、exit 0）：
  - (a)：baseline は run 31 本で落ちるもの無し、`invariant` は 20 手 × 10000 本、seed `0x1` で成り立つ。変異は `mutants: 30 of 30` で、どれも期待した検査で落ちた（全行 `ok`）。G1 は等価（負の対照 `bugNamedMarkKeepsGenerationTest` だけを落とす）。
  - (b)：witness は 29 個すべて届いた。`wStopKeepsSlot` は 992 本。trace の長さは max 21、min 2、平均 14.66。前の版の数と同じ。
  - (c)：上の段落のとおり、`restartWith` の行を直した。`fsm.rs` の行は `ad9d351` と今の `main` で同じ。`executor_value.rs` の行は今の `main` の行に直した（読みの 1-6）。
  - (d)：範囲は変わらない。`quint-check-specs.sh` の中で `fsm_timing` は `quint test` 31 本が通り、`invariant` の `quint run` は違反なし。40 手 × 30000 本（seed 21・22）と `--full --samples 5000` の表は、spec の action と不変条件を変えていないので流していない（数は前の版のまま）。
- 本番の形を 2 回目の試作で変えた所（積んだ操作を後始末の前に届ける、名前付きの行のキーに個体を入れる、止めたアクター宛ての送り手）は、どれもモデルの外である。モデルは `FsmView` の操作を 1 手で表と `Executor` に反映する（§6.5(c) の `startNamedTimer`／`cancelNamedTimer`）ので、「積んだ操作が届かない」という道がもとから無い。`Executor` の行もモデルの表から分けていないので、キーの違いも見えない。下の「残り」で #357 を写すときに、`Executor` の行を分けるなら、個体を入れたキーで分ける。

**残り（この節では直していない）**：

- **#357 をモデルに写すこと。** 足すもの：変数 `stopReason: bool`。存在しない状態への遷移は、理由が立っていなければ表と行を消して理由を立て、立っていれば何もしない。遷移の成功で理由を消す。`stopActor` と `restartActor` も理由で止まる（理由が立っていれば、表と `Executor` の行が残る）。止めたあと・再起動のあとに残る行のために、`Executor` の行をモデルの表から分ける。`stoppedNeverArms`・`stoppedNeverFires` は「理由が立っていなかった停止」に限る。`Executor` の行は `(個体, 名前)` で持つ（§11.3、2 回目の試作で決めた）。#357 の本番の直しと同じ PR に入れるのがよい（そうしないと (c) の食い違いが残る）。担当は設計（Opus）。
- 再現：リポジトリの根で `npm ci` のあと、`python3 scripts/quint_fsm_timing_mutants.py --jobs 4`（(a)・(b)、約 2 分半）、`python3 scripts/quint_fsm_timing_mutants.py --full --samples 5000 --jobs 4 --no-witnesses --only <変異の一覧>`（(a) の表。全変異で 1 回に流すと 10 分を超えるので分ける）。
