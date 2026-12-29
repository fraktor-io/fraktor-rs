# 設計：系の起動で TerminatedUnsubscriber と DeadLetterListener を始める（#431・#441）

[English](./issue-431-441-system-start.md) | 日本語

[#431](https://github.com/fraktor-io/fraktor-rs/issues/431) と
[#441](https://github.com/fraktor-io/fraktor-rs/issues/441) の設計である。
どちらも「系の起動で何を始めるか」の差なので、1 つの設計にした。
原典は Apache Pekko v2.0.0、fraktor の行は main の 5af2eb3 のものである。

この文書の状態：

- **オーナーが認めたもの**：§7 の D1・D2・D4・D5・D6。
- **D3 は (i) に決定**。オーナー決定により、この系が持つ購読者だけを watch に登録する（§7.2）。
- 0b494e3 からの変更：2 つの読み（反論型・助言型）の指摘で、watch の手順を形 C2 に替えた（§3.3）。
  別の系の購読者の見分け方を address から「その系が持つ actor か」に替えた（§3.4）。
  D3 を原典の行で書き直した（§7）。申し送りの red と緑を足した（§4）。対応表は §10 にある。

## 0. 要点

- 原典の `ActorSystem` は、起動（`start()`）の中で 2 つを始める。`log-dead-letters > 0` なら
  DeadLetterListener を作り、そのあと event stream の unsubscriber を始める。
  既定の設定は `log-dead-letters = 10` なので、既定の系では両方が動く。
- fraktor では、どちらも明示の呼び出し（`start_dead_letter_listener`、`start_unsubscriber`）でしか始まらない。
  そのため既定の系では、止まった購読者が自動で外れず、dead letter の Info も出ない。
- 直したあとは、`ActorSystem::with_setup` の最後で、原典と同じ順に両方を始める。
  ほかの生成の口もすべて `with_setup` を通るので、どの系でも始まる。
- unsubscriber の watch は、原典がメッセージで行うのに合わせて、起動のときの 1 回を除き、いつも通知を境界へ post する。
  executor が配送のときに購読を確かめ直して watch / unwatch する（形 C2、§3.3）。購読の口は executor の lock を一度も取らない。
  これで、アクターの中からの購読（試作 A の二重借り）も、別のスレッドからの購読（形 C の lock の取り合い）も panic しない。
- 公開 API は、署名を変えない。変わるのは、既定の系の振る舞いと、`start_dead_letter_listener` の意味
  （足すのではなく置き換える）、`DeadLetterSettings` を setup に入れられることの 3 点である。

## 1. 原典の振る舞い（Pekko v2.0.0）

### 1.1 起動で始めるもの、条件、順序

| 何 | 原典の行 | 中身 |
|:---|:---|:---|
| 生成と起動 | `actor/ActorSystem.scala:271-283`・`:1114` | `ActorSystem.apply` は `new ActorSystemImpl(...).start()` を返す。`start` は lazy な `_start` を評価する。起動しない系は利用者に渡らない |
| stream の生成 | `ActorSystem.scala:983-985` | `new EventStream(this, DebugEventStream)` を作り、`startStdoutLogger` する（`DebugEventStream` は `pekko.actor.debug.event-stream`） |
| 起動の本体 | `ActorSystem.scala:1090-1112`（`_start`） | 次の順に行う。(1) `provider.init(this)`（既定の logger を始める）、(2) `_initialized = true`、(3) `settings.LogDeadLetters > 0` なら `systemActorOf(Props[DeadLetterListener](), "deadLetterListener")`、(4) `eventStream.startUnsubscriber()`、(5) `!terminating` なら拡張を読み込む |
| 条件の値 | `ActorSystem.scala:440-452` | `pekko.log-dead-letters` が `off`/`false` なら 0、`on`/`true` なら `Int.MaxValue`、それ以外は整数。一時停止の期間は `infinite` なら `Duration.Inf` |
| 既定の値 | `actor/src/main/resources/reference.conf:58`・`:63`・`:68`・`:41` | `log-dead-letters = 10`、`log-dead-letters-during-shutdown = off`、`log-dead-letters-suspend-duration = 5 minutes`、`loglevel = "INFO"` |
| unsubscriber の開始 | `event/EventStream.scala:96-98`、`event/EventStreamUnsubscriber.scala:77`・`:83-95` | `startUnsubscriber` は `EventStreamUnsubscriber.start` を呼ぶ。これは内部の dispatcher で `systemActorOf(props, "eventStreamUnsubscriber-" + n)`（n は 1 から増える大域の数）を作り、`initUnsubscriber` で stream に入れる |
| 二度目の初期化 | `EventStream.scala:104-136` | `initUnsubscriber` は、まだ入っていなければ `true` を返し、それまでの購読者をすべて登録する。もう入っていれば `false` を返す |

順序の要点：リスナーは unsubscriber より先に作られる。リスナーの購読（`preStart`、`DeadLetterListener.scala:57-61`）は
リスナーのアクターの中で非同期に起きる。そのため、`initUnsubscriber` の「それまでの購読者を登録する」か、
そのあとの `registerWithUnsubscriber` のどちらかでリスナーが登録される。どちらの順でも、最後には
リスナーが unsubscriber に watch される。

loglevel は、リスナーを始めるかどうかに関わらない。リスナーは Info を常に event stream へ publish する。
loglevel が決めるのは、既定の logger がその Info を受けるかどうかだけである。`LoggingBus.setLogLevel` は、logger を loglevel 以下の水準の class にだけ購読させる（`event/Logging.scala:70-90`）。

### 1.2 unsubscriber の watch の手順

- 購読するたびに、表を変える前に `registerWithUnsubscriber` が `unsubscriber ! Register(subscriber)` を送る
  （`EventStream.scala:60-65`・`:142-152`。同じ channel への重ねての購読でも送る）。unsubscriber は、自分の番で
  `context.watch(actor)` する（`EventStreamUnsubscriber.scala:40-47`）。
- 購読を外すと、**そのたびに** `UnregisterIfNoMoreSubscribedChannels(subscriber)` が送られる（`EventStream.scala:71-89`・`:154-172`）。
  一部の channel だけを外したときや、もともと無い購読を外したときも送る。残りの購読があるかを確かめるのは受け手の unsubscriber で、
  `eventStream.hasSubscriptions(actor)` がまだ真なら何もせず、偽なら `unwatch` する（`EventStreamUnsubscriber.scala:49-57`）。
  確かめを受け手に置くのは、呼び手を待たせないためである（`EventStream.scala:154-160` の doc）。
- `Terminated(actor)` を受けると、`eventStream.unsubscribe(actor)` ですべての channel から外す（`:59-64`）。
  このすべての解除も、Unregister の通知をもう 1 つ送る（`EventStream.scala:84-89`）。
- 止まっている actor を watch すると、すぐに `Terminated` が返る。そのため「止まった状態で購読した actor」も外れる。
  外れるのは、その通知が届いたあとで、非同期である（`EventStreamSpec.scala:349-378` は `awaitAssert` で待つ）。
- **順序の約束**：原典は、2 つのスレッドが同じ actor を購読・解除したときの順を約束しない。通知の順が入れ替わってもよく、
  その最悪の場合は「要らない watch が残る」だけで、stream に害が無いとしている（`EventStreamUnsubscriber.scala:28-33`）。

watch はどれもメッセージを経るので、どのスレッドから購読しても、購読の呼び手は watch をしない。
watch は unsubscriber の番でしか起きない。

### 1.3 別の系の actor の watch

- `registerWithUnsubscriber`（`EventStream.scala:142-152`）は、購読者がどの系の actor かを見ずに Register を送る。
  unsubscriber は、どの購読者も `context.watch` する（`EventStreamUnsubscriber.scala:47`）。
- `DeathWatch.watch`（`actor/dungeon/DeathWatch.scala:36-46`）は、watch される側の参照に `a.sendSystemMessage(Watch(a, self))` を送る。
  watch される側のセルが、`addWatcher` で watcher を自分の表に足す（`:183-191`）。
  止まるときは、`tellWatchersWeDied` が watcher の参照に `DeathWatchNotification` を送る（`:134-142`）。
  もう止まっている相手（`EmptyLocalActorRef` など）は、`Watch` に `DeathWatchNotification(existenceConfirmed = false)` で答える（`ActorRef.scala:665-670`）。
- どれも参照を経て届くので、同じ JVM の別の系の actor でも watch は届く。原典のテストもそれに頼っている。
  `EventStreamSpec.scala:349-378` は、spec の `system` の actor を止め、別の系 `sys` の stream に購読させて、外れるのを待つ。
  `:397-452` は、spec の `system` の `TestProbe` を `sys` の stream に購読させ、watch と unwatch の debug を見る。

### 1.4 系の終わりでの止まり方

- `finalTerminate`（`ActorSystem.scala:1143-1147`）は、`log-dead-letters-during-shutdown` が off（既定）なら
  guardian より先にリスナーへ止めを頼む。
- v2.0.0 のリスナーは、系を終わらせる coordinated shutdown の途中も、dead letter を数えない
  （`DeadLetterListener.scala:171-197`、#3256）。抑えるのは、off で、**かつ** その理由の実際の設定で系を本当に終えるときだけである。
- unsubscriber は system の actor なので、system guardian と一緒に止まる。

### 1.5 利用者に見える所

- 購読者が止まると、自動で購読から外れる。止まった購読者へ publish が届き続けることは無い。
- 既定の系で dead letter が出ると、Info が出る。文面は `DeadLetterListener.scala:137-165` のとおりで、
  `Message [<型>] from <送り手> to <宛先> was not delivered. [<n>] dead letters encountered. If this is not an
  expected behavior then <宛先> may have terminated unexpectedly. This logging can be turned off or adjusted with
  configuration settings 'pekko.log-dead-letters' and 'pekko.log-dead-letters-during-shutdown'.` である。
  `<型>` は JVM の class の名前、`<送り手>`・`<宛先>` は ActorRef の文字列（`Actor[pekko://sys/user/a#uid]`、`ActorRef.scala:186-188`）、
  source は宛先の path である。送り手が実在しないとき（`isReal` が偽）は `from …` が付かない。
  `Dropped` と `UnhandledMessage` は別の動詞（`was dropped`・`was unhandled`）を使う。
- 10 件目の Info には、`, no more dead letters will be logged in next [5.000 min]` が付く（`:111-122`）。
  `5.000 min` は `PrettyDuration.pretty` の `%.4g` と単位の略号である（`util/PrettyDuration.scala`）。
  11 件目からは、5 分たつまで出ない。期限を過ぎた最初の 1 件で、未記録の数（累計 − 上限 − 1）を書いて数え直す（`:124-135`）。
- 系の stream の `initUnsubscriber` は、起動したあとなら常に `false` を返す（`EventStreamSpec.scala:380-395`）。

### 1.6 原典のテスト

| テスト | 系の設定 | 頼っていること |
|:---|:---|:---|
| `EventStreamSpec.scala:380-395`「not allow initializing a TerminatedUnsubscriber twice」 | 既定 | 起動で unsubscriber が始まっていること（コメント「initializes an TerminatedUnsubscriber during start」） |
| `EventStreamSpec.scala:320-347`・`:349-378`・`:397-452` | `configUnhandledWithDebug`（`:34-44`。`log-dead-letters = off`、`actor.debug.event-stream = on`） | 起動で始まった unsubscriber と、その debug の文面。`:349-378`・`:397-452` は別の系の actor を使う（§1.3） |
| `EventStreamSpec.scala:137-153`「be able to log unhandled messages」 | `configUnhandled`（`log-dead-letters = off`） | リスナーが動かないこと。動くと Info が `classOf[AnyRef]` の購読者に届き、`expectMsgAllOf` が崩れる |
| `event/DeadLetterListenerShutdownSpec.scala:104-184` | `log-dead-letters = on`、`loglevel = INFO` を自分で与える（`:63-72`） | 起動で始まったリスナー。4 件のうち 2 件（`:106-122`・`:124-135`）は系を終える `terminate` の途中、2 件（`:137-157`・`:159-182`）は系を終えない coordinated shutdown の途中で dead letter を出す |
| `actor/DeadLetterSuspensionSpec.scala:46-101` | `loglevel = INFO`、`log-dead-letters = 4`、期間 2 秒 | 1 件目から順に DeadLetter・Dropped・Unhandled・DeadLetter を前方一致で見て、2050 ms 待って再開を見る |
| `actor/DeadLetterSupressionSpec.scala:33-106` | `PekkoSpec` の既定 | 購読者への dead letter の届き方だけを見る。ログは見ない |

`PekkoSpec.testConf` は `loggers = ["org.apache.pekko.testkit.TestEventListener"]` と `loglevel = "WARNING"` にする（`testkit/src/test/scala/org/apache/pekko/testkit/PekkoSpec.scala` の `testConf`）。
`TestEventListener` は既定の logger の 1 つ（`testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:557`、`Logging.DefaultLogger` を継ぐ）なので、
`setLogLevel` により WARNING 以下にしか購読しない。そのため原典のテストでは、`EventFilter.info` が既定の系のリスナーの Info を拾わない。
Info を見るテストは、自分で `loglevel = INFO` を与えている（`DeadLetterSuspensionSpec.scala:46-49`、`DeadLetterListenerShutdownSpec.scala:68-69`）。

## 2. fraktor の今（main 5af2eb3）

### 2.1 起動の経路

- 生成の口は `ActorSystem::new`・`with_setup`・`with_setup_and_failure_catcher`・`with_failure_catcher`・
  `without_failure_catcher`・`with_dead_letter_trampoline` で、どれも `with_setup` を通る
  （`crates/actor/bundle/src/kernel/actor_system/actor_system_value.rs:103-200`）。`with_extensions`（`:354-364`）も `new` を通る。
- `with_setup`（`:115-144`）は、executor を作り、`EventStream::new(system, false)` を作り（`:124`）、
  setup の `DispatchSettings`・`GuardianSupervisorStrategy`・`Dispatchers` を executor に入れ、
  dead letter の 4 つの型の親子を宣言して返す。リスナーも unsubscriber も始めない。
- stream の debug の旗は `false` に固定されている（`:124`）。`pekko.actor.debug.event-stream` に当たる口は無い。
- rustdoc（`crates/actor/bundle/src/kernel/event/event_stream.rs:74-78`）は、「Pekko が起動で始めるものを、
  移植は求められたときに始める。ゴールが設定の文字列を読まないため」と書いている。

### 2.2 明示の開始の口

| 口 | 行 | 中身 |
|:---|:---|:---|
| `ActorSystem::start_dead_letter_listener(&mut self, DeadLetterSettings) -> ActorRef` | `actor_system_value.rs:559-583` | executor の中でリスナー（`function_ref` の `/system/DeadLetterListener`）を作る。そのあと、executor の借りを返してから `DeadLetter`・`Dropped`・`UnhandledMessage` に購読する（`Off` なら購読しない） |
| `Executor::start_dead_letter_listener` | `crates/actor/bundle/src/kernel/executor/executor_value.rs:872-923` | 時計（`:875`、値として写す。時刻はイベントごとに読む）、bus、sink（`:884`、共有の欄なので後から入れた sink も届く）、dead letters の参照を捕まえる。`self.dead_letter_listener` を上書きする（`:921`） |
| `EventStream::start_unsubscriber(&self)` | `event_stream.rs:185-213` | `function_ref` の `eventStreamUnsubscriber-<n>`（n は 0 から）を作る。2 回目は何もしない（原典は actor を作ってから init で断る） |
| `EventStream::init_unsubscriber(&self, ActorRef) -> bool` | `event_stream.rs:215-226` | 原典の `initUnsubscriber` と同じ答えを返す |
| 購読者の watch | `event_stream.rs:313-346` | `register_with_unsubscriber` は `self.system.watch(...)`（`:330`）、外すときは `self.system.unwatch(...)`（`:345`）を、その場で呼ぶ。どちらも executor を `lend` する。解除の側は、残りの購読があれば呼び手の中で早く戻る（`:333-336`） |
| `DeadLetterSettings` | `crates/actor/bundle/src/kernel/actor/dead_letter_settings.rs:24-76` | 上限と一時停止の期間の 2 つ。`defaults()` は 10 と 5 分。`Setup` は実装していない |

`fraktor-actor/src` の本番のコードには、公開の `ActorSystem::start_dead_letter_listener` も `start_unsubscriber` も呼ぶ所が無い
（executor の中の同じ名前の関数は、公開の口から呼ばれる。`actor_system_value.rs:576`）。
呼んでいるのはテストだけである（`actor_system_value_test.rs:104`・`:109`・`:1330`、
`tests/dead_letter_suspension_spec.rs:108`、`tests/dead_letter_routing_property_test.rs:411`・`:436`・`:460`・`:501`、
`tests/event_stream_spec.rs:309`・`:647`・`:675`・`:706`・`:719`・`:738`）。

### 2.3 FraktorSpec の組み立て

`crates/actor-testkit/bundle/src/fraktorspec/fraktor_spec.rs:109-139` は、`ActorSystem::with_setup_and_failure_catcher`
で系を作り、そのあとで dead letter の trampoline（`:130`）と event sink（`:132`）を入れる。
setup を受け取る公開の constructor は無い。設定の文字列も持たない。

### 2.4 ロックの決まり

executor は `Executor::lend`（`executor_value.rs:3597`）で借りる。中では `try_lock` を使い、もう借りられていれば
「already borrowed: re-entrant or concurrent use」で panic する（`crates/actor/bundle/src/kernel/sync.rs:61-63`）。
これは同じスレッドの二重の借りにも、別のスレッドとの取り合いにも当たる。
アクターの `receive`・`pre_start` は executor を借りたまま走る。そのため、その中から `system.watch` に当たる
呼び出しをすると panic する。別のスレッドが executor を借りている間に、系を動かすスレッドが `lend` しても panic する。
今は unsubscriber が無いので `register_with_unsubscriber` は executor に触れずに戻り、どちらの panic も起きない。

### 2.5 watch の範囲

`Executor::watch`（`executor_value.rs:3098-3122`）は、watcher の系の executor の表（`watchers`）にだけ書く。
書くのは、相手がこの executor の生きている actor か function ref のとき（`is_live`、`:3708-3713`）だけで、
それ以外（別の系の actor、もう止まった参照、ask の返事の宛先）には、すぐに `Terminated(existence_confirmed = false)` を返す。
これは移植の限りとして rustdoc に書いてある（`executor_value.rs:3082-3097`、`actor_system_value.rs:446-455`、`actor/actor_context.rs:548-557`）。
差の一覧には行が無い。

### 2.6 系の終わり

`ActorSystem::terminate`（`actor_system_value.rs:635-640`）は `Executor::stop_all`（`executor_value.rs:3527-3570`）を呼ぶ。
境界と function ref をまず閉じ（`:3531-3537`）、そのあとですべてのセルを捨てる。止まっている途中の時間が無いので、
「終わりの途中の dead letter」は起きない。終わったあとの tell は何も publish しない
（`tests/dead_letter_routing_property_test.rs:519` の `telling_the_dead_letters_handle_after_terminate_publishes_nothing`）。
CoordinatedShutdown に当たるものは fraktor に無い（`crates/` を grep して 0 件）。

### 2.7 #240・#191 の設計との関係

- #191 の設計 `docs/design/issue-191-specs.md:224` は、「システム生成の経路を変えないため、明示の開始呼び出しにする」と
  決めていた。同じ文書の `:374` は「fraktor の unsubscriber は `start_unsubscriber` を呼んだときだけ動く」と書き、
  `:487` は「unsubscriber を既定で始めるかは、この issue の範囲の外の判断として残す」としていた。
  この設計は、その残した判断を「原典どおり起動で始める」に決める。
- #240 の 1 件目は、リスナーの止めの封筒（`StopDeadLetterListener`、`executor_value.rs:350`・`:3752-3760`）が、宛先の世代を照らさずに
  今のリスナーを止めるという話である。この設計では、明示の開始が「動いているリスナーを置き換える」になり（§3.2）、
  D2 で setup から一時停止の無いリスナー（`Count(n), None`）も入れられる。そのため、次の **1 回の明示の開始** で #240 が起きる。
  setup のリスナーが上限で自分を止め、止めの封筒がまだ配られていない間に `start_dead_letter_listener` を呼ぶと、
  新しいリスナーがその古い封筒で止まる。
  反論型の読みの探り（`x240_…`）では、新しいリスナーが動いていれば 3 件になる Info が 1 件だった（形 C・C2 とも）。
  原因が古い封筒であることはコードを読んで判断した。封筒を配ってから開始する対照の実行はしていない。
  既定のリスナー（10 件・5 分）は自分で止まらないので、既定の道では起きない。
  #240 は D6 のとおり分けたままにし、この 1 回の道を #240 に足す（§9）。

### 2.8 原典と違う所

| 何 | 原典 | fraktor の今 |
|:---|:---|:---|
| unsubscriber | 起動で始まる | 始まらない。系の `event_stream().init_unsubscriber(..)` が `true` を返す |
| 止まった購読者 | 自動で外れる | 外れない。止まった購読者へ publish が届き続け、dead letter になる |
| DeadLetterListener | `log-dead-letters > 0`（既定 10）なら起動で始まる | 始まらない。既定の系で dead letter の Info が 0 件 |
| 購読と watch | 表を変える前に Register を送り、unsubscriber の番で watch する | その場で watch する（unsubscriber があれば） |
| 別の系の actor の watch | 参照を経て届く（§1.3） | 届かない。すぐに `Terminated` を返す（§2.5） |

## 3. 直したあとの形

本番のコードは muse が書く。ここでは、直す関数と枝を、試作で通った形（C2）で示す。
試作の差分は報告に付けた（`report-431-441-design-artifacts/protoC2-production.diff`。そのまま使わない）。

### 3.1 起動（`ActorSystem::with_setup`、`actor_system_value.rs:115-144`）

最後の `Self { .. }`（`:143`）を変数に置き、返す前に次を行う。どれも executor を借りていない所で行う。

```rust
let mut system = Self { name: name.to_string(), executor, event_stream, setup, extensions: BTreeMap::new() };
// Pekko ActorSystemImpl._start (ActorSystem.scala:1099-1101): the listener when
// log-dead-letters > 0, then the unsubscriber.
let settings = system.setup.get::<DeadLetterSettings>().copied().unwrap_or_else(DeadLetterSettings::defaults);
if settings.limit() != DeadLetterLogLimit::Off {
  system.start_dead_letter_listener(settings);
}
system.event_stream.start_unsubscriber();
system
```

- 順序は原典どおり、リスナーが先、unsubscriber が後である。unsubscriber を始めるときに、もう購読している
  リスナーが watch される（§3.3 の 1）。逆の順でも最後の状態は同じだが、原典の順にそろえる。
- 時計は、リスナーを始めた時点の値を捕まえる（`executor_value.rs:875`）。生成のあとで `set_clock` しても、
  既定のリスナーには届かない（§7 の D5。オーナーが認めた）。
- `DeadLetterSettings` に `impl Setup for DeadLetterSettings {}` を足す（§7 の D2。オーナーが認めた）。
  setup に無ければ `defaults()`（10、5 分）を使う。これは原典の `reference.conf` の既定と同じである。
  setup の `Off` は、原典の `log-dead-letters = off` と同じく、リスナーを 1 度も作らない（`ActorSystem.scala:1099-1100` の分岐）。

### 3.2 明示の開始（`ActorSystem::start_dead_letter_listener`、`actor_system_value.rs:567-583`）

意味を「もう 1 つ足す」から「動いているものを置き換える」に変える（§7 の D1。オーナーが認めた）。署名は変えない。

```rust
let limit = settings.limit();
// The running listener is replaced: Pekko's listener unsubscribes itself in postStop.
let previous = Executor::lend(&self.executor, |executor| executor.take_dead_letter_listener());
if let Some(previous) = previous {
  self.event_stream.unsubscribe_all(Some(previous.clone())).ok();
  Executor::lend(&self.executor, |executor| executor.stop(&previous));
}
let listener = Executor::lend(&self.executor, |executor| executor.start_dead_letter_listener(settings));
// (ここから先は今のまま：Off でなければ 3 つの channel に購読する)
```

- `Executor` に `pub(crate) fn take_dead_letter_listener(&mut self) -> Option<ActorRef>`（`self.dead_letter_listener.take()`）を足す。
- 古いリスナーの購読を先に外すのは、原典の `postStop`（`DeadLetterListener.scala:69-70`）が止まるときに自分で外すのと同じ結果にするためである。
  unsubscriber の `Terminated` を待つと、その間の dead letter が古いリスナーへ届く。止まる前に同期で外すのと、公開の口で置き換えるのは、移植の側の手順である。
- `Off` で呼ぶと、既定のリスナーを止め、購読しない handle を返す。今の `Off` の振る舞い（購読しない handle を返す）と同じである。
- rustdoc（`:559-566`）の「a system that never calls this starts no listener」を、「既定の系はリスナーを始めている。
  これは置き換える」に直す。

### 3.3 unsubscriber の watch（形 C2。`event_stream.rs:313-346`、`executor_value.rs:3749-3767`）

1. **起動のときの登録だけはその場で行う。** `activate_unsubscriber`（`event_stream.rs:313-318`）は、表にもういる購読者
   （既定の系ではリスナーだけ）を、その場で watch する。`WeakActorSystem` に `pub(crate) fn watch_if_owned(&self, watcher, target)` を足す。
   中は `lend` し、§3.4 の「この系が持つ actor か」が真のときだけ `Executor::watch` する。系がもう無ければ（`self.executor.upgrade()` が `None`）何もしない。
   これは `with_setup` の中（借りが無く、ほかのスレッドが系をまだ持っていない時点）か、`EventStream::new` で作った別の stream に
   利用者が明示で開始したときに通る。
   実装への申し送り：`with_setup` では公開前に境界を取得できる。公開後の別の stream で明示的に
   `init_unsubscriber` を呼ぶ場合も、空なら初回は handle を保存して `true`、二度目は `false` を返す。
   空の stream でこの結果を返すために executor を借りる必要はない。系が drop 済みなら境界への通知と watch を省く。
   系が生きていて executor が借用中なら、境界への参照をあらかじめ確保しておき、既存の購読者の登録を境界経由で配送する。
   試作の `shard_boundary()` は境界を取るだけで upgrade と lend が必要になり、空でも drop 後・借用中に panic するため、この経路では使わない。
2. **そのあとの購読と解除は、表を変えてから、いつも通知を post する。** `register_with_unsubscriber` と
   `unregister_if_no_more_subscribed_channels` の `self.system.watch/unwatch` を、次の post に替える。executor の lock は取らない。
   `UnsubscriberNotice { unsubscriber, subscriber, register: bool, bus: EventStreamBusWeak }` を `event_stream.rs` に `pub(crate)` で置き、
   `Envelope::new(unsubscriber.clone(), Message::new(notice), unsubscriber)` を `boundary.post` する。
   - 解除の側の早い戻り（残りの購読があれば知らせない、`:333-336`）は、今のまま残してよい。原典は解除のたびに知らせ、受け手が確かめる
     （§1.2）。呼び手で早く戻っても、受け手の確かめ直しと同じ答えになる。ただし 2 つのスレッドが並ぶときは受け手の確かめ直しが要る（次の 3）。
   - `terminate` のあとは境界が閉じているので、post は捨てられる（`ChannelBoundary` の `posting_after_close_is_discarded`）。
     系を drop したあとの handle は、`StreamSetup` が持つ境界へ post するだけで、系には触れない（G4 で確かめた）。
3. **executor は配送のときに確かめ直す。** `Executor::deliver`（`executor_value.rs:3749-3767`）に、`StopDeadLetterListener` と同じ形の枝を足す。

```rust
if let Some(notice) = message.downcast_ref::<UnsubscriberNotice>() {
  let owned = self.owns(&notice.subscriber);
  let subscribed = notice.bus.upgrade().is_some_and(|bus| bus.has_subscriptions(&notice.subscriber));
  if notice.register {
    if owned && subscribed {
      self.watch(&notice.unsubscriber, &notice.subscriber);
    }
  } else if !subscribed {
    self.unwatch(&notice.unsubscriber, &notice.subscriber);
  }
  return;
}
```

- **Unregister の確かめ直し**は原典の `UnregisterIfNoMoreSubscribedChannels(actor) if eventStream.hasSubscriptions(actor)`
  （`EventStreamUnsubscriber.scala:49-50`）と同じである。2 つのスレッドの解除と購読が「解除の表の変更 → 購読の表の変更 → 購読の post → 解除の post」の順に
  並ぶと、確かめ直しが無ければ、生きている購読者の watch が消え、止まっても外れない（#431 の症状。§5 の Quint で反例が出る）。
- **Register の確かめ直し**は原典に無い。原典は、通知の順が入れ替わって要らない watch が残るのを許す（`EventStreamUnsubscriber.scala:28-33`）。
  C2 は購読表を更新してから Register を post する。先に post すると、配送時にまだ購読が見えず、watch を取り落とす。
  移植で確かめ直すのは、executor の `watchers` の表が、その actor が止まるまでその watch を持ち続けるためである。
  比較するのは、通知を配り切ったあと、購読中の相手にイベントが届き、停止した相手が外れるかどうかである。debug イベントの件数と発行時刻は別に観測できる（§11 の A2）。
  原典より強い約束にはならないので、差の一覧の行は要らない。
- 起動のときの 1 回をその場で行うのは、試作 B（いつも post）が、生成の直後に境界へ封筒を残して既存の 7 件を落としたためである（§6.1）。
  起動のときに post しなければ、生成の直後の境界は空のままで、`ChannelBoundary` の `has_pending`、`run_one`、`await_envelope` の観測が今と同じになる。
- 既存の `on_termination`（`executor_value.rs:726-731`）を使わなかった理由：(1) 止まった状態で購読した actor に答えられない。
  原典と今の `watch` は、止まっている相手にすぐ `Terminated` を返し、それで外れる（`EventStreamSpec` の 14 番）。
  (2) 系の中のすべての停止で呼ばれ、購読者でない actor の停止にも費用がかかる。(3) 原典の形は watch である。

### 3.4 「この系が持つ actor か」の見分け方

形 C は、購読者の path の address（`pekko://<系の名前>`、`actor_system_value.rs:236-238`）を unsubscriber の address と比べた。
これは同じ名前の 2 つの系を見分けられない。別の系の購読者が「同じ系」と判定されて watch され、`Executor::watch` がそれを
「もう止まっている」と見て、すぐに `Terminated` を返す。その結果、購読はすぐに外れ、publish が黙って届かなくなる
（反論型の読みの `a06`・`a06b`。main と原典では届く）。

C2 では、名前ではなく executor が持っているかで見分ける。`Executor` に `pub(crate) fn owns(&self, target: &ActorRef) -> bool` を足す。

- mailbox の参照は、mailbox の実行器の key がこの executor の key と同じなら持っている（今の `is_local`、`executor_value.rs:706-708`）。
  止まったあとも key は変わらないので、止まったこの系の actor も「持っている」になり、watch がすぐ `Terminated` を返して外れる（原典どおり）。
- function ref（test probe など）は、境界の参照なので `is_local` が偽になる。この executor が作った function ref の key を覚えておき、
  それに入っていれば持っている。止まった function ref は `function_refs` から外れる（`executor_value.rs:2983`）ので、`function_refs` は使えない。
  試作は、作った function ref の key の集合（`BTreeSet<(u64, u32)>`）を executor に持たせた。この集合は、作った function ref の数だけ育つ
  （1 つにつき 16 バイト）。育てたくなければ、`FunctionBoundary` に作った executor の key を持たせて読む形もある。
  どちらでも振る舞いは同じなので、muse が選んでよい（公開の `ShardBoundary` trait に method を足す形にするなら、公開 API の追加になるので報告する）。
- dead letters の handle と ask の返事の宛先は、どちらでもないので「持っていない」になり、登録しない。
  dead letters の handle は、原典でも watch に何も返さない（`ActorRef.scala:717-722`）ので、購読したままで同じである。
  ask の返事の宛先は、原典では watch を受け付ける（`AskSupport.scala:635-641`）ので購読が保たれ、publish で ask が完了する。
  C2 でも登録しないので購読は保たれ、ask は完了する（`a08`）。形 C では、すぐに外れて ask が完了しなかった。

D3 の決定に従い、この系が持つ購読者だけを登録する。系をまたぐ DeathWatch は #449 で扱う。

### 3.5 直さないもの

- `EventStream::new(weak, debug)` で作った別の stream は、今のまま unsubscriber を始めない。原典の `new EventStream(system, false)`
  も、`startUnsubscriber` を呼ぶまで始まらない。
- unsubscriber の名前（`eventStreamUnsubscriber-0` から。原典は `-1` から）と、リスナーの path（`/system/DeadLetterListener`。原典は
  `/system/deadLetterListener`）の差は、この設計の範囲の外にする（§9）。
- 終わりの途中の抑制（`log-dead-letters-during-shutdown`）は、#191 の論点 8 のとおり未移植のままである。
  fraktor の `terminate` には途中の時間が無いので、既定（off）の観測は原典と同じになる（G2）。

### 3.6 rustdoc とテストの注記で古くなる所

| 所 | 今の文 | 直す向き |
|:---|:---|:---|
| `event_stream.rs:74-78` | 起動で始めるものを、移植は求められたときに始める | unsubscriber は系の起動で始まる（loggers と unhandled の forwarder は今のまま） |
| `event_stream.rs:112-115`（`subscribe`） | debug を有効にすると、購読を debug で知らせ、購読者の watch を始める | watch は debug に関わらず、unsubscriber があれば知らせで始まる（重ねての購読でも知らせる） |
| `dead_letter_log_limit.rs:35-41`（`Unlimited`） | unsubscriber を始めないと循環する | 系の stream では unsubscriber が既定で動く。ただし、止まった `Info` の購読者の知らせがまだ配られない間は循環が残る（§9 の 6） |
| `dead_letter_settings.rs:24-40` | `start_dead_letter_listener` に直接渡す | setup に入れるか、`start_dead_letter_listener` で置き換える。時計は開始の時点の値。時刻を返さない境界では、`set_clock` のあとで置き換えないと一時停止が明けない（§9 の 5） |
| `actor_system_value.rs:559-566` | 呼ばない系はリスナーを始めない | 既定の系は始めている。呼ぶと置き換える |
| 両方の `run_one` | 戻り値の説明 | 内部通知の封筒を配れば true。冒頭の poll 後に pre_start が post しただけなら false で次回に残りうる（§11 の A11） |
| `tests/event_stream_spec.rs:40-46`（テストの担当） | 移植の `ActorSystem::new` は unsubscriber を始めない | 15 番は系の stream を使う。13・14・16・17 番は debug の旗の口が無いので別の stream のまま（§7 の D4） |

## 4. テストの担当（Sonnet）への申し送り

### 4.1 red にするテスト（main で落ち、直したあとで通る）

R1〜R5 は `FraktorSpec::new` の既定の系で、明示の開始（`start_dead_letter_listener`、`start_unsubscriber`）を呼ばない。
探りの写しは `report-431-441-design-artifacts/tmp431_441_probe.rs` と、反論型の読みの `review-431-441-design-adversarial-artifacts/review431_probe.rs` にある
（使い捨て。そのまま足さない）。C2 での出力は `report-431-441-design-artifacts/protoC2-probe-output.txt` にある。

| # | 原典 | 入力 | 期待 | main での結果 | 捕まえる変異 |
|:---|:---|:---|:---|:---|:---|
| R1 | `EventStreamSpec.scala:380-395` | `spec.system().event_stream().init_unsubscriber(probe.ref_handle())` | `false` | `true`（落ちる） | M2 |
| R2 | `reference.conf:58`、`DeadLetterListener.scala:151-154` | 止めた echo actor に `1_i32` を tell | event stream の `Info` の購読者に 1 件。全文と source を別々に比べる（下の注） | 0 件（落ちる） | M1 |
| R3 | `DeadLetterListener.scala:111-122`、`reference.conf:58`・`:68` | 止めた actor に 11 件 tell | Info は 10 件。1〜9 件目は `[n]`。10 件目は `[10] dead letters encountered, no more dead letters will be logged in next [5.000 min]. If this is …`。11 件目は出ない | 0 件（落ちる） | M1 |
| R4 | `EventStreamSpec.scala:320-347` の入力と、`:349-378` の観測の一部（debug なし、同じ系） | 系の stream に actor を購読させ、止めて `Terminated` を待ち、系を回す | 同じ actor をもう一度購読すると `true`（外れていた） | `false`（落ちる） | M2 |
| R5 | `DeadLetterListener.scala:57-61`（アクターの中からの購読） | `pre_start` で系の stream に購読するアクターを作り、回してから止める | (a) panic が起きない、(b) 止めたあと、もう一度購読すると `true` | (a) は通る、(b) は落ちる | M2・M8 |
| R6 | `ActorSystem.scala:1099-1100`、`EventStreamSpec.scala:34-41`（`log-dead-letters = off`） | setup に `DeadLetterSettings::new(Off, None)` を入れた系で、止めた actor に 1 件 | Info は 0 件 | 0 件で通る（main は setup を読まず、もともとリスナーが無い。R7 と組にして、setup を読むことを確かめる） | M9 |
| R7 | `DeadLetterListener.scala:98-109`、`ActorSystem.scala:440-444` | setup に `DeadLetterSettings::new(Count(2), None)` を入れた系で、止めた actor に 3 件 | Info は 2 件。2 件目は `[2] dead letters encountered, no more dead letters will be logged. ` を含む（一時停止の期間が無いので `in next […]` は付かない）。3 件目は出ない | 0 件（落ちる） | M9・M1 |
| R8 | `EventStreamUnsubscriber.scala:49-57` | crate の中の単体テスト。(a) 購読している actor に、手で作った Unregister の知らせを配る。(b) 購読していない actor に、手で作った Register の知らせを配る | (a) watch が残る、(b) watch が増えない（executor の `watchers` を見る） | 知らせの型が無いのでコンパイルできない（型の名前は §3.3 の 2 のとおりにする） | M5・M4 |

注：

- **R2 の文面**：原典の普通の dead letter の 1 件目に当たるテストは `DeadLetterSuspensionSpec.scala:53-62`・`:70-73`（INFO・4 件・2 秒）で、
  `java.lang.Integer` と ActorRef の表示（`Actor[…#uid]`）を含む前方一致で 1 回を見る。R2 は、既定の系で始まることを見る移植の側のテストである。
  `i32` と path の表示は fraktor の今の表し方で、宛先の表し方の差は §9 の 4 にある。期待は、全文（句読点と末尾の設定の名前まで）と、source（宛先の path）を
  別々に比べる。
- **R3**：既定の 10 件・5 分は `reference.conf:58`・`:68` と `DeadLetterListener.scala:111-135`、`5.000 min` は `PrettyDuration.scala` による。
  原典のテスト（`DeadLetterSuspensionSpec.scala:70-101`）は 4 件・2 秒で、期間の文字列は期待に入れない。R3 は既定だけを見るテストとして、
  1 件目から 10 件目までを順に受けて `[n]` を確かめ、11 件目のあと `expect_no_message` で無いことを確かめる。5 分たったあとの再開は見ない
  （再開は、既存の `dead_letter_suspension_spec.rs` の 4 件・2 秒のテストが見る。それは今のまま、時計を入れてから置き換える形で残す）。
- **R4**：原典の `:349-378` は、別の系で止めた actor を使う。R4 は同じ系の回帰であり、原典のそのテストの代わりには数えない。
- **R5**：原典に二重の借りのテストは無い。catcher が panic を supervisor の判断に変えるので、`ok` のまま見逃しやすい。
  `pre_start` が成り立ったこと、`pre_start` が 1 回だけ走ったこと、止める前に ping へ答えること、対象の Error のイベントが 0 件であることを確かめてから、
  止めたあとの再購読を確かめる（反論型の読みでは、Error の数を確かめる書き方で試作 A を落とせた）。
- **R6・R7** は D2 を確かめる。R6 だけでは、setup を読まずに `Off` のときだけ偶然 0 件になる形と見分けられないので、R7 と組にする。
- **R8** は、M5（Unregister の確かめ直しが無い）と M4（Register の確かめ直しが無い）を捕まえる。C2 では、1 つのスレッドの手順だけでは
  知らせの順が入れ替わらないので、公開の口のテストでは M5・M4 を捕まえられない。知らせを手で作って配る crate の中のテストにする。
  2 つのスレッドの入れ替わりは §5 の Quint が見る。
- R2・R3・R7 は、Info を **event stream の `Info` の購読者**で確かめる。原典では、loglevel に関わらずリスナーは Info を stream へ
  publish するので、この観測は原典と同じ意味になる。`EventFilter::info()` でも数えられるが、fraktor の event sink は loglevel を見ない。
  `PekkoSpec` の既定（`loglevel = WARNING`）の原典では `EventFilter.info` がこの Info を拾わない（§1.6）。そのため、`EventFilter` で書くなら
  「`reference.conf` の既定（INFO）の系」として書いたことを注記する。

### 4.2 緑のまま保つもの（main で通り、直したあとも通る）

| # | 入力 | 期待 | 守るもの | 形 C | C2 |
|:---|:---|:---|:---|:---|:---|
| G1 | 名前の違う別の系の probe を、ある系の stream に購読させ、両方を回してから publish | probe に届く | §3.4（D3 の決定） | 通る | 通る |
| G2 | mailbox に手紙を残したまま `terminate` し、そのあと tell。記録する sink を入れておく | `dead letters encountered` が 0 件 | §3.5 の終わりの扱い。原典の ShutdownSpec の 4 件とは入力が違う（§4.4） | 通る | 通る |
| G3 | 明示で `start_dead_letter_listener(Unlimited, None)` を呼んでから dead letter を 1 件 | Info が 1 件だけ（2 件にならない） | §3.2 の置き換え（D1） | 通る | 通る |
| G4 | 系の `event_stream()` の handle を取っておき、(a) `terminate` のあと、(b) 系を drop したあとに、購読と購読の解除をする | panic しない。(b) は購読の表だけが変わる | §3.3 の 2 | 通る | 通る |
| G5 | 別のスレッドが同じ function ref の購読と解除を繰り返し、元のスレッドが `tell` と `run_until_idle` を 2 万回繰り返す | 元のスレッドも別のスレッドも panic しない | §3.3 の 2（購読の口が lock を取らない） | **落ちる** | 通る |
| G6 | 同じ名前の 2 つの系で、片方の function ref（と、`FraktorSpec` の test actor）を、もう片方の stream に購読させ、回してから publish | 届く | §3.4（名前で見分けない） | **落ちる** | 通る |
| G7 | actor が `"sub-sender"` を受けて `context.sender()`（ask の返事の宛先）を購読させ、そのあと publish する | ask が publish で完了する | §3.4（ask の返事の宛先を登録しない） | **落ちる** | 通る |

G5〜G7 は反論型の読みの `a07`・`a06`/`a06b`・`a08` で、原典（Pekko 2.0.0 の実走）でもそれぞれ失敗しない・届く・完了する。

### 4.3 直したあとで落ちる既存のテスト（試作 C2 の全件の実行で 3 件。C と同じ 3 件）

どれも、リスナーか unsubscriber が動かないことを前提にした期待である。

| テスト | 落ち方 | 分け方と、直す向き |
|:---|:---|:---|
| `tests/event_stream_spec.rs:355`（unhandled のケース） | `the unhandled message was not delivered`（`:371`） | **原典と違う前提**。原典の 2 つ目の系は `configUnhandled` で `log-dead-letters = off`（`EventStreamSpec.scala:34-41`・`:137-153`）。移植はこの設定を写さず、「リスナーが無い」ことに頼っていた。原典と同じく、購読先の系だけ `Off` にして、`UnhandledMessage(42)` と Debug の 2 件の期待を保つ。D2 の setup で生成のときに `Off` にするか、D1 の `Off` での置き換えにする（どちらも試作で通った）。受ける数を増やして Info を読み飛ばすのは、原典の `Off` の条件を失うので採らない。文面の `Actor[...]` の包みは #318 である |
| `src/kernel/executor/executor_value_test.rs:1290`（stage3 の費用） | `sent.arc_clones()` が 10000（期待 4000） | **#234 の条件 1 の関門**。下の「費用」を見よ |
| `tests/dead_letter_routing_property_test.rs:332`（循環のケース） | `left: []`（`:363`） | **原典と違う前提**。テストのコメントは「この系は unsubscriber を始めない」と書いている。直したあとは止まった購読者が外れるので、原典と同じく `[]` になる。PR #230 の「残った購読者への届けの失敗を 1 回だけ包み、列が空になる」という回帰を保つには、止まった購読者を購読させたまま dead letter を出す道が要る。C2 では、**止めたあとで購読させ、系を回す前に** `SuppressedMsg` を送ると、その道を通る（購読の知らせがまだ配られていないため）。試作で、元の期待（`dead:other:to=<購読者>` の 1 件）のまま通り、回したあとは購読者が外れた（再購読が `true`）。直す向きは「既定の系では外れることを確かめる行」と「この順の組み立てで循環しない回帰を保つ行」の 2 つにする |

**費用（stage3 の `a_send_to_a_stopped_actor_clones_the_sender_and_the_recipient_and_does_not_walk_back`）**

- このテストは #234 の設計の「改訂の条件 1（Arc の複製の数）」を確かめる。`docs/design/issue-234-multithread-executor.md:909-910` は、
  条件 1 はオーナーが承認した範囲の一部で、満たさないときは数と理由をレビュー担当経由でオーナーへ報告する、としている。
- C2 で測った数（N = 1000、止まった actor への tell）：

| 系 | 複製（1 件あたり） | 内訳（全体） | lock（1 件あたり） |
|:---|:---|:---|:---|
| リスナーを `Off` にした系（setup） | 4 | path 2000、mailbox の宛先 1000、境界の宛先 1000 | 1.000（配送まで 1.001） |
| 既定の系（リスナーあり） | 10 | path 5000、mailbox の宛先 1000、境界の宛先 4000 | 1.000（配送まで 1.001） |

- 増えた 6 回（path 3、境界の宛先 3）は、dead letter がリスナーの function ref へ届き、リスナーがそれを数えて Info を作り publish する分である。
  lock の数は変わらない。原典の既定の系もリスナーを通すので、増えること自体は原典どおりである。
- 向き：このテストは「リスナーが無いときの送りの費用」という移植の契約を測っているので、この mod の `system()`（`:1052`）を
  **生成のときに** setup で `Off` にして 4N を保つ（D2 の口。試作で通った）。期待を 10N に上げると、リスナーの無い契約を測れなくなるので採らない。
  あわせて、既定の系の数（10N と内訳）を測る行を足して記録する。
- **#234 条件 1 の判定**。既定の道は 10N で、基準の 4N を超える。生成時に `Off` を指定した道は 4N で基準を満たす。オーナーが両方の数と増分の理由をオーナーへ報告する（§9 の 7）。

試作 C2 で、ほかのテスト（fraktor-actor と fraktor-testkit の全件）は通った。明示の開始を前提にしたテスト
（`dead_letter_suspension_spec.rs:108`、`dead_letter_routing_property_test.rs:411-501`、`actor_system_value_test.rs:101-111`・`:1325-1342`、
`event_stream_spec.rs` の 13〜17 番）は、置き換え（D1）のおかげで変えずに通った。

### 4.4 原典のテストの移植の範囲

- `EventStreamSpec` の 15 番（L380）は、系の stream で書き直す（R1）。これで同じ約束を 2 回数えずに済む。
  13・14・16・17 番は、原典では `actor.debug.event-stream = on` の系の stream を使う。fraktor には系の stream の debug の旗を入れる口が無いので、
  別の stream のまま残す（§7 の D4。オーナーが認めた）。14・16・17 番は、原典では別の系の actor を使う（§1.3）。移植は同じ系で書いていて、
  その差は D3 に結びつく。
- `DeadLetterListenerShutdownSpec` の 4 件は、2 件が系を終える `terminate` の途中、2 件が系を終えない coordinated shutdown の途中で dead letter を出す。
  どれも CoordinatedShutdown が要り、fraktor に無いので、この設計では移植できない。台帳にノードを載せるのは #414 の範囲で、
  機能の前提（CoordinatedShutdownSpec は `unported`、`ledger/nodes.yaml:2113-2138`）とは分けて扱う。
- 台帳の `actor-tests:EventStreamSpec`（`ledger/nodes.yaml:2625-2650`）の triage は、#431 のほかに #318（open）も挙げている。
  #431 を直しただけでは、このノードは green にならない。
- `actor-tests:DeadLetterSuspensionSpec`（`ledger/nodes.yaml:2166-2192`）は、時計を差し替えて明示で始める形（D1・D5）のまま保つ。
  R2・R3 の既定の起動のテストとは別に数える。`actor-tests:DeadLetterSupressionSpec`（`:2139-2165`）は届き方を見るテストで、#441 の Info の根拠にはしない。

## 5. Quint

### 5.1 判断

- 既存の `crates/actor/kernel/specs/interface/dead_letter_listener_contract.qnt` と `docs/design/specs/dead_letter_listener_test.qnt` は**直さない**。
  どちらもリスナーの数え上げの状態機械だけを表している。この設計は数え上げを変えない。2 つとも、明示の開始を前提にした文を持たない
  （`start_dead_letter_listener`・`explicit`・`start-up` で grep して 0 件）。
- 起動の順そのもの（リスナー→unsubscriber）は、`with_setup` の中の一本道で、系を渡す前に終わる。入れ替わりは無いので、
  これだけならモデルは要らない。
- §3.3 の watch の手順は、2 つの呼び手のスレッドの「表の変更」と「post」の順が入れ替わりうる。これは状態遷移なので、
  `crates/actor/bundle/specs/event_stream_unsubscriber.qnt` を C2 の形に書き直した（前の版は、その場の道と post の道の 2 つを表していた）。

### 5.2 モデルの中身

- 状態：`started`、`alive`、`subscribed`、`watched`、`pending`（post した通知、順に配送）、`outbox`（呼び手のスレッドごとの、表を変えたがまだ post していない通知）、
  `terminatedQ`（unsubscriber 宛ての `Terminated`、順に配送）、`lockedBy`（形 C の壊した版で、呼び手が executor の lock を持っている間）、`panicked`（系を動かすスレッドの lend が断られた）。
  購読者は 0（リスナー。unsubscriber より先に購読できる唯一のもの）、1、2。呼び手のスレッドは 1 と 2。
- action：`listenerSubscribesBeforeStart`、`startUnsubscriber`（既存の購読者をその場で watch）、`subscribe(t, s)`・`unsubscribe(t, s)`（表を変えて outbox に入れる）、
  `post(t)`、`stop(s)`、`deliverNotice`（確かめ直しのあとで watch / unwatch）、`deliverTerminated`。
  壊した版の action：`lockToWatchBug(t)`・`watchAndUnlockBug(t)`（形 C の、呼び手が lock を取ってその場で watch する道）と、確かめ直しを外した `deliverNoticeWith(false, …)`。
- 不変条件 `invariant`：何も途中に無い時点（`quiescent`：post の待ち、outbox、`Terminated` が空で、lock を誰も持たない）で、
  (1) 止まった購読者が残っていない（#431 の観測）、(2) 生きている購読者はすべて watch されている、(3) 購読の無い actor を watch していない。
  いつでも (4) watch しているのは生きている actor だけ、(5) 系を動かすスレッドの lend が断られていない。
  (3) は原典が許す「要らない watch」を禁じる、移植の側の性質である（§3.3）。

### 5.3 確かめたこと（quint 0.32.0）

| 確かめ | コマンド | 結果 |
|:---|:---|:---|
| 型 | `quint typecheck crates/actor/bundle/specs/event_stream_unsubscriber.qnt` | 通った |
| run | `quint test …` | 8 件すべて通った（正しい形の 5 件、壊した版の 3 件） |
| CI と同じ模擬 | `bash scripts/quint-check-specs.sh`（全仕様） | exit 0、`::error` 0 件。この仕様は `No violation found`、トレースの長さ max=21 |
| 長い模擬 | `quint run --invariant=invariant --max-steps=40 --max-samples=30000 --seed=1/2/3` | 3 回とも `No violation found` |
| (a) 壊した版で違反 | `--step=stepBugNoRegisterRecheck` / `stepBugNoUnregisterRecheck` / `stepBugLockToWatch`（`--max-steps=30 --max-samples=30000 --seed=7`） | 3 つとも `invariant` で `[violation]`。それぞれ (3)、(1) と (2)、(5) の不変条件だけを指定しても違反した。照らし合わせとして、`stepBugNoRegisterRecheck` は (1) を破らなかった。run の `bug…Test` 3 件も、具体の手順で違反を示す |
| (b) 各 action が起きる | `--witnesses`（seed 7、1 万件） | startUnsubscriber 100%、リスナーの先の購読 49.24%、post 100%、2 つのスレッドが同時に途中 96.75%、通知の配送 100%、`Terminated` の配送 94.26%、stop 99.99%、unsubscribe 77.06%。不変条件が空振りしていない証として、「購読者がいる静かな状態」41.40%、「停止のあとの静かな状態」75.48% |

### 5.4 本番との対応（直したあとの形 C2。muse の変更が入ったら照らし直す）

| モデル | 本番（§3 の形） |
|:---|:---|
| `listenerSubscribesBeforeStart` | `with_setup` の中の `start_dead_letter_listener`（3 つの channel への購読。まだ unsubscriber が無い） |
| `startUnsubscriber` | `with_setup` の最後の `start_unsubscriber` → `activate_unsubscriber` → `watch_if_owned`（既存の購読者をその場で watch） |
| `subscribe(t, s)` / `unsubscribe(t, s)` | `EventStream::subscribe` / `unsubscribe`・`unsubscribe_all` の、bus の表を変えるところ |
| `post(t)` | `register_with_unsubscriber` / `unregister_if_no_more_subscribed_channels` の `boundary.post(UnsubscriberNotice)` |
| `deliverNotice` | `Executor::deliver` の `UnsubscriberNotice` の枝（確かめ直しのあとで watch / unwatch） |
| `stop(s)` | executor が actor を止め、watcher へ `Terminated` を出す（watch はそこで消える） |
| `deliverTerminated` | unsubscriber の handler（`start_unsubscriber` の closure）が `bus.unsubscribe_all` する |
| `watchedAfterWatch` / `terminatedAfterWatch` | `Executor::watch`（`executor_value.rs:3098-3122`。止まっている相手には `enqueue_termination`） |
| `lockToWatchBug` / `watchAndUnlockBug` | 形 C の `try_watch`（`Executor::try_lend`）。C2 には無い |

### 5.5 検査の範囲と見られないもの

- 系が持たない購読者（§3.4。別の系、ask の返事の宛先、dead letters の handle）はモデルの外である。モデルの購読者はすべて同じ系が持つ。
- 系が終わったあとや drop したあとの購読（G4）も表していない。
- 系を動かすスレッドは 1 本である。#234 の複数スレッドの executor で、配送が並ぶ形は表していない。
- #240 の古い止めの封筒は表していない。
- 購読は「その actor のすべての channel」をまとめて表した。channel ごとの一部の解除は、本番では `has_subscriptions` で早く戻るので
  unregister の道に来ない。
- `quiescent` は、post した通知がいずれ配られることを前提にしている。`run_one` が通知を残したまま `false` を返す（§9 の 3）ことや、
  循環が配送を止める（§9 の 6）ことは、モデルに入っていない。
- 状態は購読者 3 人、呼び手のスレッド 2 本、post の待ち 3 件までに絞った。模擬なので、すべての状態を尽くしてはいない。

## 6. 試作で比べたもの

使い捨ての worktree（origin/main 5af2eb3 から）で 4 案を作り、`cargo test -p fraktor-actor -p fraktor-testkit --features fraktor-actor/test-support --no-fail-fast`
を全件流して比べた。worktree は消した。差分と落ちたテストの一覧は報告に付けた。

### 6.1 4 案と結果

| 案 | 形 | 全件の結果 | 探りのテスト |
|:---|:---|:---|:---|
| A | §3.1・§3.2 だけ（unsubscriber はその場で watch） | 4 件落ちた：unhandled のケース、stage3 の費用、循環のケース、`a_tell_after_the_system_terminated_publishes_nothing`（別の系の collector が購読した直後に外れた） | R1〜R3 は通った。R5 の `pre_start` の購読が「already borrowed」で panic した（catcher に呑まれて ok に見えた） |
| B | A ＋ watch をいつも境界へ post ＋ 配送のときに address で別の系を watch しない | 10 件落ちた：A のうち別の系の 1 件を除く 3 件に加え、`adaptor::channel_boundary` の 3 件（生成の直後に境界に封筒が残る）、stage3 の `run_one` の 2 件、`receive_timeout_clock_test` の `await_envelope` の 2 件 | R5 の panic は消えた |
| C | B ＋ 空いていればその場（`try_lend`）、借りられていれば post ＋ 配送のときの確かめ直し ＋ その場の道でも address で別の系を登録しない | 3 件落ちた（§4.3） | R1〜R5、G1〜G4 は通った。反論型の読みで、G5（別のスレッド）・G6（同じ名前）・G7（ask の返事の宛先）が落ちた |
| **C2** | 起動のときだけその場、そのあとはいつも post ＋ 配送のときの確かめ直し ＋ 「この系が持つか」で見分ける（§3.3・§3.4） | 3 件落ちた（§4.3。C と同じ 3 件） | R1〜R7、G1〜G7 と、反論型の読みの探り 28 件が通った（`a12b` は §9 の 6 で外した） |

C の別の系の扱いは、外して確かめた（探りと event_stream_spec だけを流した）。外すと G1 と unhandled のケース（`Off` にしても）が落ち、別の系の購読者は購読の直後に外れた。
A の全件の `a_tell_after_the_system_terminated_publishes_nothing` も同じ原因で落ちた。B の全件の実行には、配送の側の扱いがもう入っていた。

### 6.2 試作の出力（C2）

- R1：`init_unsubscriber=false`
- R2：`Info:Message [i32] from pekko://R2/system/testActor-5 to pekko://R2/user/$20 was not delivered. [1] dead letters encountered. If this is not an expected behavior then pekko://R2/user/$20 may have terminated unexpectedly. This logging can be turned off or adjusted with configuration settings 'pekko.log-dead-letters' and 'pekko.log-dead-letters-during-shutdown'.`
- R3 の 10 件目：`… was not delivered. [10] dead letters encountered, no more dead letters will be logged in next [5.000 min]. If this is not …`。11 件目は来なかった
- R4：`resubscribe=true`。R5：`panicked=false starts=1`、`resubscribe=true`、FraktorSpec の版で `starts=1 errors=[]`
- R6・R7：setup の `Off` で `infos=0`、`Count(2)` で `infos=2`
- G1：`got=["M:7"]`。G2：`infos=0`。G3：`infos=1`。G4：`terminate` のあと・drop のあとで panic せず
- G5：`main_panicked=false worker_ok=true worker_iters=1498232`（形 C では元のスレッドが panic した）
- G6：同じ名前の 2 つの系で `got=["M:7"]`、FraktorSpec の版で 1 件届いた（形 C では 0 件）
- G7：`ask_completed_by_publish=true`（形 C では `false`）
- 入れ替わりの探り `a03`（外から購読、中で解除、`run_one` で止めたまま外から再び購読、そのあと止める）：`after_stop_resubscribe=true`
- 循環のケースを §4.3 の順に組み替えた写し：元の期待のまま通り、回したあとの再購読が `true`
- 別の系の止まった購読者（`a13`）：外れない（`resubscribe=false`）。原典は外れる。D3 の差である

同じ探りを main で流すと、R1 は `true`、R2 は `expected 1 event(s) … but found 0`、R3 は 3 秒の待ちで時間切れ、R4 は `false` で落ちた。
R5 の panic の無さ、G1〜G7 は main でも通った。

## 7. 決定事項

### 7.1 オーナーが認めたもの

| # | 決めたこと |
|:---|:---|
| D1 | `start_dead_letter_listener` は動いているリスナーを置き換える |
| D2 | `impl Setup for DeadLetterSettings`。`with_setup` が読む。FraktorSpec に setup を受ける constructor は足さない |
| D4 | 系の stream の debug の旗の口は足さない。`EventStreamSpec` の 13・14・16・17 番は別の stream のまま（#1360 で取り消した。`DebugSettings::with_event_stream` を足し、4件は系の stream で確かめる） |
| D5 | 既定のリスナーは開始の時点の時計を使う |
| D6 | #240 はこの設計に入れない（§2.7 の 1 回の道は #240 に足す） |

### 7.2 D3：別の系の購読者（オーナーが (i) に決定）

**原典の扱い**（§1.3 の行）：

- 登録する。`registerWithUnsubscriber` は購読者の系を見ずに `Register` を送る（`EventStream.scala:142-152`）。
- watch する。unsubscriber はどの購読者も `context.watch(actor)` する（`EventStreamUnsubscriber.scala:47`）。
  watch は watch される側の参照に `Watch` の system message を送り（`DeathWatch.scala:36-46`）、そのセルが watcher を覚える（`:183-191`）。
- 止まれば外れる。止まった側が watcher の参照へ `DeathWatchNotification` を送り（`:134-142`）、unsubscriber は `Terminated` で
  `eventStream.unsubscribe(actor)` する（`EventStreamUnsubscriber.scala:59-64`）。もう止まっている相手は、`Watch` にすぐ答える（`ActorRef.scala:665-670`）。
- 系をまたいでも届くのは、どれも参照を経るからである。原典のテスト `EventStreamSpec.scala:349-378`・`:397-452` は、別の系の actor でこれに頼る。

**fraktor で同じにできるか：作れるが大きい（大きさ 8。event stream だけに絞っても 5）**

fraktor の watch は watcher の系の executor の表に書くだけで、watch される側の系はその watcher を知らない（`executor_value.rs:3098-3122`、
相手が自分の表に無ければすぐに `Terminated`、`:3111-3121`・`:3708-3713`）。参照から、その参照を持つ系の executor へ届く道は、普通のメッセージの配送しか無い。
mailbox の参照は mailbox を経て実行器の実行の列へ（`dispatch/mailbox.rs:186` の `executor()` は dispatcher で、`Executor` ではない）、
function ref は `FunctionBoundary` の handler へ直に届く（`executor/function_boundary.rs`）。止まった側から watcher へ知らせる道は、もうある
（`enqueue_termination` の、自分の系でない watcher への枝が普通の送りで `Terminated` を送る、`executor_value.rs:4585-4607`）。
原典と同じにするには、次が要る。(1) 参照を経て watch される側の executor に届く `Watch`・`Unwatch` の運び手（mailbox の参照は配送のときに executor が拾い、
function ref は `FunctionBoundary` から自分の executor へ回す道を足す）。(2) もう止まった相手（閉じた mailbox、閉じた function ref）が `Watch` に
`Terminated(existence_confirmed = false)` で答える道（原典の `EmptyLocalActorRef.specialHandle`）。(3) 別の系の watcher を watch される側の表に入れ、
止まるときに知らせる（知らせる側はある）。(4) watch される側の系が `terminate` したときに、別の系の watcher へ知らせる（今の `stop_all` は知らせずにセルを捨てる。#271）。
(5) 系をまたぐ watch は event stream だけでなく `ActorContext::watch`・`ActorSystem::watch`・`is_terminated` の移植の限り（§2.5 の rustdoc 3 か所）を変えるので、
それらのテストと文書を直す。原典の形は (1)〜(5) を watch の仕組みとして入れることで、大きさは 8 である。event stream の unsubscriber だけの特別な道にしても
(1)(2)(4) が要り 5 で、原典の形（一般の watch）からも外れる。試作はしていない（行を読んで判断した）。

**決定時に比較した案**

| 案 | 中身 | 差の一覧 | 参考値（Jev） |
|:---|:---|:---|:---|
| (i) この系が持つ購読者だけ登録する（採用） | §3.4 の形。別の系の購読者は、止まっても外れない（原典より弱い）。ask の返事の宛先も登録しない（原典は返事のあとで外れる）。#431 の本体（同じ系の止まった購読者、Info）はこれで直る。系をまたぐ watch は別の issue で一般の watch として入れる | #449 を一時的な差として一覧に記載（§8） | 0.75 |
| (ii) 系をまたぐ watch を先に入れる | 上の (1)〜(5)。#431 の本番はそのあと | 要らない（#449 は閉じる） | 0.17 |
| (iii) event stream だけの系をまたぐ道を作る | 大きさ 5。一般の watch の限りは残る | #449 は要らないが、watch の限りは残る | 0.08 |

参考値は Jev（jev-latest）の選びの確率で、確信度は 0.62 と低い。渡した state は、上の原典の扱い、fraktor の watch の範囲、(1)〜(5) と大きさ、
各案の帰結の英語の要約だけで、リポジトリや試作は見ていない。確信度が低いので、証拠にはしない。

オーナーは (i) を採用した。#431 で同じ系の購読者の自動解除を直し、系をまたぐ場合は次の条件で扱う。

1. #449 を差の一覧に載せ、原典の「別の系の購読者」のケースは台帳で移植済みに数えない。
2. #449 をずれを戻す列に入れる。
3. #449 で原典の振る舞いに戻すときは、系をまたぐ DeathWatch を一般の watch として実装する案を既定とする。

## 8. 差の一覧

`docs/pekko-differences.md` の #431 と #441 の行の「fraktor の今の振る舞い」の欄を、「今の main」と「#431・#441 の設計の目標」に分けて書いた。
状態は open のままである。本番が直ったときに、行を消すか閉じる。

D3 の決定を反映した #449 の行（#449 の本文は「同じ名前の系が 2 つあると見分けられない」の帰結を「止まった購読者が残る」と書いているが、
address で見分ける形 C で起きるのは逆で、購読がすぐ外れて publish が黙って失われる。C2 は名前で見分けないので、この帰結は無くなる）：

| 区分 | 話題 | 原典の行 | fraktor の振る舞い | issue | 戻す段 | 状態 |
|:---|:---|:---|:---|:---|:---|:---|
| 一時的（原典どおりに戻す） | event stream の unsubscriber が、系が持たない購読者（別の系の actor、ask の返事の宛先）を watch しない | `EventStream.scala:142-152`、`EventStreamUnsubscriber.scala:40-47`・`:59-64`、`dungeon/DeathWatch.scala:36-46`・`:134-142`、`EventStreamSpec.scala:349-378`・`:397-452` | #431 の変更のあと、unsubscriber は、その系の executor が持つ actor と function ref だけを watch する（名前ではなく executor で見分ける）。別の系の購読者は、止まっても自動で外れない。ask の返事の宛先は、返事のあとも購読に残る。原典は、参照を経る watch で、どちらも止まれば外す。fraktor の watch が系をまたげない（`executor_value.rs:3082-3097` の移植の限り）ため | #449 | ずれを戻す列（6c）。系をまたぐ一般の DeathWatch を既定案とする | open |

## 9. 残り（後でよいもの）

| # | 何 | 扱い |
|:---|:---|:---|
| 1 | #240 が、setup の一時停止の無いリスナーと 1 回の明示の開始で起きる（§2.7） | **issue にする**：#240 の本文に、この 1 回の道（`Count(n), None` を setup に入れ、自分で止まったあとで明示の開始）を足す（coordinator が書く）。設計は §2.7 を直した |
| 2 | ask の返事の宛先を購読させると、すぐに外れる（形 C） | **直した**：C2 は「この系が持つか」で見分け、ask の返事の宛先を登録しないので、購読が保たれ ask が完了する（G7）。返事のあとも購読に残るのは、D3 の (i) の差に含める（§8 の行） |
| 3 | 内部通知だけの回の戻り値 | Q17 の結果は順に true、false。冒頭の poll のあとに Create/pre_start が新しく post する場合とは区別する（§11 の A11）。 |
| 4 | dead letter の文面の宛先（原典は `Actor[path#uid]`、fraktor は path） | **issue にする**：差の一覧に新しい行が要る（coordinator が issue を立てる）。#318 は unhandled の警告の `Actor[...]` だけを扱う。この設計で既定の系のどの dead letter にもこの文面が出るので、目立つようになる。R2 は fraktor の今の表し方で書く |
| 5 | 時刻を返さない境界（`ShardBoundary::monotonic_time` の既定は `None`、`shard_boundary.rs:47-49`）では、既定のリスナーの一時停止が明けない | **設計に残す**：D5 のとおり。`DeadLetterSettings` の rustdoc に「時刻を返さない境界では、`set_clock` のあとで `start_dead_letter_listener` で置き換える」と書く（§3.6）。走らせて確かめてはいない |
| 6 | `Unlimited` のリスナーと、止まったあとで `Info` を受ける購読者がいて、その購読者の Register の知らせが配られる前に dead letter が出ると、Info の循環が終わらない（C2 の探り `a12b` は 590 秒で終わらなかった。main も終わらない） | **#457**：既定の上限（10）では 10 件で一時停止に入り止まる（`a12` で 10 件）。原典では unsubscriber が処理の番を得れば購読を外せるが、fraktor の 1 スレッドの trampoline は循環の間に知らせを配らない。形 C では、外からの購読がその場で watch したので起きなかった。`Unlimited` の rustdoc（§3.6）に、この窓を書く。購読のときに、閉じた mailbox の購読者を lock 無しで見て外す案もあるが、原典より強いので採らない |
| 7 | stage3 の既定の道の費用 10N（§4.3） | **報告する**：#234 の条件 1 の 4N を満たさない数と理由を、レビュー担当経由でオーナーへ報告する。テストは `Off` で 4N を保ち、既定の道の 10N を記録する行を足す |
| 8 | unsubscriber の名前の数え始め（`-0` と原典の `-1`）、リスナーの path（`DeadLetterListener` と原典の `deadLetterListener`） | **設計に残す**：範囲の外（§3.5）。行は足していない |

## 10. 2 つの読みの指摘への対応（テストの前に直すもの）

| 指摘 | 対応 |
|:---|:---|
| 反論型 1：別のスレッドからの購読で、系を動かすスレッドが panic する | 形を C2 に替えた（§3.3）。購読の口は lock を取らない。G5 を足した。Quint に 2 つのスレッドと形 C の壊した版を入れた（§5） |
| 反論型 2：同じ名前の別の系の購読者が、すぐ外れる | 見分け方を「この系が持つか」に替えた（§3.4）。G6 を足した。#449 の文の誤りを §8 に書いた |
| 反論型 3：stage3 の費用は #234 の条件 1 | 既定の道の数を測った（10N、内訳つき）。テストは生成のときの `Off` で 4N を保ち、10N はレビュー担当経由でオーナーへ報告する（§4.3、§9 の 7） |
| 反論型 4：M5・M9・M4 を捕まえる red が無い | R6・R7（M9）、R8（M5・M4）を足した。各 R の「捕まえる変異」の欄を足した（§4.1） |
| 助言型 P07：解除の知らせが出る条件 | §1.2 を「解除のたびに知らせ、受け手が確かめる」に直し、§3.3 の 2 に移植の早い戻りとの関係を書いた |
| 助言型 P08：mailbox の順の説明 | §1.2 と §3.3 を、原典は順を約束せず要らない watch を許す（`EventStreamUnsubscriber.scala:28-33`）に直した。Register の確かめ直しは移植の側の性質として根拠を書いた |
| 助言型 D01：#431 と #449 の境目 | 差の一覧の #431 の行で、自動で外れるのを「この系が持つ購読者」に限り、系が持たない購読者を D3（#449）に結んだ（§8） |
| 助言型 D03：#449 と試作の根拠 | 試作の根拠を「A と、C から別の系の扱いを外した版」にした（§6.1）。名前の違う系と同じ名前の系を分けた（§3.4、§8）。#449 の本文の直しの案を §8 に書いた |
| 助言型 D04：D2 が開く #240 の道 | §2.7 を直した。#240 に足す（§9 の 1） |
| 助言型 T02・T03：R2・R3 の原典との差 | §4.1 の注に書いた |
| 助言型 T04：R4 の別の系の条件 | §4.1 の注に書いた。原典の `:349-378` の代わりには数えない |
| 助言型 T05：R5 の panic の見つけ方 | §4.1 の注に書いた |
| 助言型 T11：費用のテストの生成のときの `Off` | §4.3 に書いた。D2 が認められたので、生成のときの `Off` が使える |
| 助言型 T12：循環のテストの古い道の保存 | §4.3 に組み替えの順を書き、試作で元の期待のまま通ることを確かめた |

## 11. マージの前の読みの直し（fix3）

以下は 9bad566 に対する実装指示である。本番の行番号はこのコミット、Scala の行番号は Pekko v2.0.0 を指す。ES は `event_stream.rs`、E は `executor_value.rs` を表す。

### muse への申し送り

**A1 — 別スレッドの stream 生成。** 原典の `EventStream.scala:34` では生成時に dispatcher を借りない。ES115–122,363–388 と `weak_actor_system.rs:226–248` は境界取得と初期 watch の両方で `Executor::try_lend` を使う。Q10 ではこの短い取得に系のスレッドの `lend` が重なり、7 回とも `sync.rs:62` で panic した。A8 と共通する原因は、系が生きていても executor を借りられるときにしか境界を受け取れないことである。

| 境界を渡す案 | 手順と費用 |
|---|---|
| 採用。系の生成時に弱い境界を渡す | `ActorSystem::with_setup` が受け取った境界を `Executor::new` に移す前に downgrade する。`WeakActorSystem::new` と Clone に `Weak<dyn ShardBoundary>` を渡し、`ActorSystem::downgrade` と test-support の `Executor::weak_system` でも同じ境界を渡す（actor_system_value.rs:115–125,522–524、E784–787）。ActorSystem は生成時の弱いハンドルを保存して使える。`EventStream::new` で一度だけ系の弱参照の upgrade で生存を確かめ、弱い境界を upgrade して stream の不変フィールドに保存する。生成後の post はそのフィールドを参照で使う。 |
| 比較案。境界を弱いまま stream に渡す | 同じ生成経路で渡せるが、各通知で upgrade と一時的な強参照の drop が要る。生成時に一度受け取れば、終了時の `ShardBoundary::close` で以降の post は捨てられるため、毎回取得する利点はない。 |

`StreamSetup::boundary`、`capture_boundary`、`try_watch_if_owned` と、用途のなくなった `try_lend` を外す。#234 の所有規則（設計350–355,1538–1540行）に照らすと、採用案は既存の境界を stream の生成単位で共有するだけである。セルやメッセージに共有所有を足さず、通知にも境界を持たせず、メールボックスの Arc を配送ごとに複製しない。drop 済みの系からの生成は境界なし、既存 stream は閉じた境界を使う（Q11・Q18）。

**A8/C1 — 初期登録。** 原典は `EventStream.scala:108–120,142–151` で保存済みの購読者ごとに Register を送る。ES251–256,344–388 では actor 内で生成から明示 init まで行うと二度とも境界を取得できず、初期登録を捨てる。公開の `init_unsubscriber` と `start_unsubscriber` は handle を設置し、初期購読者ごとに上の境界へ post する。明示 init に executor の空きは不要になる（Q05）。公開 start で function ref 自体を作る既存の借用は、この登録処理とは別である。

系自身の起動（actor_system_value.rs:142–151）には専用の内部入口を作る。リスナーの後に unsubscriber の function ref を生成し、handle の設置と初期購読者の取得を済ませ、系を返す前に `Executor::lend` の中で所有と購読を確認して直接 watch する。公開 start と callback の生成処理を共有し、lend 内から再び function_ref の公開口を呼ばない。setup の guard を離してから bus、watch、post を使う。これで生成直後の境界は空のまま、運転中の明示 init は他スレッドの lend と競合しない。

**A2 — 購読と解除の Debug。** 原典は購読のたびに Register を送り、初期購読者にも Register を送る（`EventStream.scala:60–65,119`）。unsubscriber は Register を受けると watching を発行してから watch する。Unregister を受けた時点で購読が残っていれば何もせず、購読がなければ unwatching を発行してから unwatch する（`EventStreamUnsubscriber.scala:40–47,49–57`、いずれの発行も debug 時のみ）。

ES344–358 の明示開始時の初期登録も通常の Register と同じ手順に乗せ、`UnsubscriberNotice` に stream の debug フラグを載せる。ES の `register_with_unsubscriber` と `unregister_if_no_more_subscribed_channels` から post 前の watching・unwatching の発行を外す。E3809–3824 の handler では、Register の枝に入ったら debug 時に対象 path を含む既存の watching 文を通知の bus に一度 publish し、続いて `owned && subscribed` なら watch する。Unregister では `!subscribed` の枝の unwatch 直前に、同じフラグを見て unwatching を一度 publish する。これで配送前に購読と全解除が続いても、対象の Debug は watching → unwatching の順になる。重複購読でも Register ごとに watching が一件出る（Q07）。系の起動専用入口は debug=false。Q08 は系の debug 設定も on にした Pekko K1b と比較する。初期化自体の Debug は下の別件、Terminated を受けたときの文の差は #465 で扱う。

**A3 — guardian の終了通知。** 原典の guardian は LocalActorRef である（`ActorRefProvider.scala:545,565,593`）。`FaultHandling.scala:180–211,247–266` では子の終了を待ち、`finishTerminate` で `tellWatchersWeDied` を呼ぶ。移植の `user_guardian_down` は子に stop を求める前に立つ（E1668）。PoisonPill・Kill による停止では、子の終了後に watcher に知らせる。

`Executor` に `guardians_told: bool` を設け、初期値を false とする。`Executor::reserve_termination` は、`stop_user_guardian` で初めから top-level actor がいない場合と、最後の子の終了処理でその actor を取り除いた場合（E2612）に呼ばれる。ここで初回だけ `guardians_told` を true にし、`user_guardian` → `system_guardian` → `root_guardian` の順に各参照を `notify_watchers(&guardian, true, false)` に渡す。既存の終了予約（`termination_reserved`）は従来どおり立てる。

`Executor::watch`（E3127–3151）の生存条件には「target がこの executor の三つの guardian のいずれかと参照で一致し、かつ `!self.guardians_told`」を加える。停止の途中で子が生きている間に新しく watch しても登録され、子の終了まで Terminated は届かない。通知済みの guardian への新しい watch は即時通知となる。所有判定は維持し、不在の path と別系の同名参照は guardian に含めない（Q13、G6）。`system.terminate()` では `stop_all` が watcher の表を消す。これは main からある終了のしかたの差で、今回の対象外とする。

**A11/C3 — run_one。** 手動 dispatcher の戻り値に対応する Pekko API はない。`actor_system_value.rs:635–640` と `weak_actor_system.rs:299–305` の rustdoc を E3233–3259 に合わせる。冒頭で境界から取った内部通知の Envelope を配る回は true。冒頭の poll 後、Create/pre_start が次の通知を post し、通常メッセージも Envelope も配らずに終わる回は false になりうる。後者の通知は次回に残る。実装の戻り値を維持する（Q17、Q09）。

### テストの書き手への申し送り

探りの出力を以下の assertion に置き換える。9bad566 で失敗する例と、変異を検出する例がある。

| 固定例 | 入力 | 期待 |
|---|---|---|
| Q10（A1） | barrier で開始をそろえ、一方で同じ弱い系から new を反復、系側で tell と run_until_idle を2万回。panic 時も停止フラグを立てて合流する | 両スレッドが実際に走り、panic せず完了 |
| Q08（A2） | debug=true の別 stream に Debug 収集役と actor x を先に購読させ、start して排出 | watching の対象は収集役と x が各1件。x を止めて排出後の再購読は true |
| A2 の配送順 | debug=true の stream を start し、Debug 収集役を購読させて排出。x の購読と全解除を続けて行い、その後で排出 | x の path に対する watching、unwatching がこの順で各1件 |
| Q07（A2） | 同じ debug stream で x を同じ channel に2回購読させて排出 | 2回目の購読は false。x の watching は計2件 |
| Q18（A1、G4 に追加） | 系の弱いハンドルと参照を残して系を drop し、そのハンドルから新しい stream を2つ作る。一方だけに購読者を登録し、それぞれ明示 init | どちらも生成から初回の `init_unsubscriber` まで panic せず、drop 済みの系から作った stream の初回の init は false を返す（`EventStream.scala:105-107`） |
| Q13（A3） | 系の stream の i32 に /user と /user/nobody をそれぞれ購読させ、排出して再購読する。top-level actor を1つ作り、同じ観測役で子と /user を watch して /user に PoisonPill を送り排出する | 再購読は /user が false、不在参照が true。観測役には子 → /user の順で Terminated が各1件届く |
| Q13 の停止途中の watch | top-level actor がいる /user に PoisonPill を送り、run_one を1回進めて子が生きている間に、同じ観測役で子と /user を watch する | 排出すると子 → /user の順で Terminated が各1件届く |
| Q01 | 系の stream で自系の function ref と TestProbe の各々に購読→排出→stop→排出→同一チャネルへ再購読 | 両方 true。`owned_function_keys` への挿入を省く M13 では両方 false になり固定例が落ちる |
| Q05（A8/C1） | actor 内で別 stream を new、1人目を購読させ、用意済みの記録役で明示 init。排出して停止。外から2人目を購読させ排出して停止 | 初回 init は true。各停止後に排出し、記録役がそれぞれの対象の Terminated を1件ずつ受ける |
| Q17（A11） | 空まで回した系で外から function ref を購読、tell せず run_one を2回。弱い系の入口でも同じ初期状態から試す | 順に true、false。Q09 のように通常の1通も入れた場合は true が2回、通常の配送は1通 |
| Q17 の poll 後（A11） | 空まで回した系に、pre_start で系の stream を購読する actor を作り、run_one を3回呼ぶ | false → true → false。初回の Create が post した通知は2回目で配る |
| C5・EventStreamSpec 15番 | `event_stream_spec.rs:703–714` で作成直後の `spec.system().event_stream()` に probe を渡して init。手動 start と旧注釈を削除 | false（`EventStreamSpec.scala:380–395`）。起動を省く変異で失敗。R1 と同一要件として数える |

`event_stream_spec.rs:40–46` の冒頭の注も直す。13・14・16・17 番が別 stream を明示開始する理由を、系の stream で debug を設定できないため（D4）とし、15 番で手動開始するという記述を削る。

### 運用担当が起票する差

| 題の案 | 本文の案（原典、現在の動作、影響する使い方） |
|---|---|
| dead letter の Info に marker と宛先の log class を載せる | DeadLetterListener.scala:156–164、ActorLogMarker.scala:31–32 は recipient の class とメッセージ class を持つ pekkoDeadLetter marker を指定する。E926 は class 0 で marker がない。既定の系で Info を構造化ログとして読むと差が出る。本文の Actor 表示（#456）と別件。 |
| unsubscriber 名の連番を 1 から始める | EventStreamUnsubscriber.scala:90 は incrementAndGet、ES57,227 の fetch_add は初期値0の旧値を使う。プロセスの初回は -0。既定の起動でも作成され、内部参照名を見ると分かる。 |
| dead letter listener の path を /system/deadLetterListener に合わせる | ActorSystem.scala:1099–1101 は deadLetterListener、E914 は DeadLetterListener。既定の起動にも明示の置き換えにも入り、path の解決・比較で区別される（Q02）。 |
| debug stream の初回 init で初期購読者数を知らせる | EventStream.scala:110–119 は成功時に handle と初期購読者数を含む initialized unsubscriber の Debug を1件出す。ES344–358 は出さない。debug=true の明示開始で観測できる。既定の系の stream は debug=false。A2 の購読者別 watching とは別のイベント。 |
| EventStream の明示 init で成功する呼び手を1つにする（C2） | EventStream.scala:108–134 は CAS に勝った呼び手だけが true。ES251–256,344–346 は空の確認と保存が別の lock 区間なので、別 handle で同時に init すると双方 true になりうる（読みのみ）。系の自動開始は公開前に一度行う。main からある明示 init 同士の競合は別 issue で扱い、確認と保存を同じ guard 内で済ませ、勝者だけが初期登録する。 |

### 文書と台帳の引き継ぎ

- 差一覧の96行（#431）は、自動開始・自系の購読者の停止後解除を「戻した」とし、別系・ask は #449 へ結ぶ。101行（#441）は既定の Info、Off/Count、明示置換を「戻した」とし、Unlimited の循環は #457 に残す。両行の「今の main」を更新する。
- #456 の独立行に recipient・sender の Actor[path#uid] 表示差と R2 の path 表記を書く。上表の5件にも発番後に各1行を足す。A2・A3 は本 PR の固定例で閉じる。
- S306 は配送結果に限って比較し、S630 と §3.6 は内部通知を配った回と poll 後に通知を残す回を区別した。C5 の15番を戻す際に `ledger/nodes.yaml:2625–2650` の triage から「系が開始しない」という #431 の理由を外す。#318 と別系の制限が残るので状態は維持する。

### fix5 — Debug 購読者から同じ系に再入できるようにする（muse への申し送り）

f3176c6 では、`Executor::deliver` が `UnsubscriberNotice` を受け取ると、`Executor::lend` の中で `EventStreamBus::publish` を呼ぶ。Pekko v2.0.0 では専用 actor が Register と Unregister を順に受けて Debug を発行する（EventStreamUnsubscriber.scala:39–57,83–90）。FunctionRef のハンドラは送信中に同期実行される（ActorRef.scala:865–873）。Rust でこのハンドラが `WeakActorSystem::function_ref` を呼ぶと、同じ executor の借用に失敗する。

**採用案。** 通知を受けた回で watch または unwatch まで済ませ、発行する Debug と upgrade 済みの `EventStreamBus` をその回の戻り値で運転側に渡す。Register は初期登録と重複購読を含めて毎回、Unregister は配送時に購読が残っていない場合だけ、debug 有効時にこの値を返す。`ActorSystem` と `WeakActorSystem` の両方で、`Executor::lend` が戻り guard が外れてから publish し、同期ハンドラが戻ってから次の通知を配る。これで連続した登録・全解除のログは watching、unwatching の順になる。境界に Debug 用の Envelope を再投入する案では、その配送でも executor を借りるので、結局 publish を借用の外に出す必要がある。

muse は `Executor::run_task` からこの発行要求を返し、`run_until_idle` の内部ループを要求が出たところでいったん抜け、発行後に排出を再開する。空になるまで各通常配送のたびに借用し直す必要はない。`run_one` は通知の Envelope 一通を配送したものとして true を返す。いずれも debug 無効時の通常配送に Arc の複製を加えず、セルとメールボックスは executor の単独所有のままにする（#234）。初期登録・重複登録の件数と登録直後の全解除の順序は §11 の既存テストで確かめる。

**run_one の rustdoc。** `ActorSystem::run_one` と `WeakActorSystem::run_one` の false の説明を “Returns false if this call delivered neither a normal message nor an envelope.” とする。冒頭の poll 後に pre_start が通知を積み、初回が false、次回が true になる既存の例を残す。

### fix7（試作で決めた Debug の発行の形）

**案 A を採用する。** Register を受けた unsubscriber は Debug の宛先を確定し、executor の借用を返してから順に送る。最後の送信後に watch を適用する。全解除後の Unregister も発行後に unwatch する。同じ unsubscriber の次の通知は、先行通知の watch 変更が終わるまで待つ。別の unsubscriber の通知と通常の手紙はその間も配送できる。Pekko v2.0.0 の専用 actor における受信順と発行順（EventStreamUnsubscriber.scala 39–57、83–90）を、手動で駆動する Rust の系でこのように保つ。

比較したもう一案では、受信時に宛先の一覧を取り、その回で watch を適用し、借用を返してから一覧へ送った。購読者が panic した後も既定 stream は動いたが、先行 Register のコールバックを止めると同じ購読者が unwatching を watching より先に受けた。また、3 宛先の最初で panic すると、再排出しても届いたのは 1 件だった。宛先を決めた時点と、その宛先に送った時点は区別する必要がある。

試作の workspace 検査は A が 1,865 件成功、C が 1,860 件成功・5 件失敗（双方 2 件 ignored）。終了の追加ケースを含む一時テストは A が 7/7、C が 3/7 だった。Debug 無効で 10 万件を排出した中央値（通常配送／登録通知）は、起点が 7.812／9.349 ms、A が 6.993／9.333 ms（各 9 標本）。

#### muse への申し送り

1. Debug 有効時だけ、発行中の unsubscriber に、適用待ちの watch 変更、未送信の宛先、後続通知の FIFO を対応づける。Register は初期登録・重複を含めて毎回発行する。Unregister は処理時に購読が残っていれば何もしない。Debug 無効なら既存の通知配送で watch／unwatch を完了する。
2. 宛先を一つ取り除き、bus、宛先列、executor のロックをすべて返してから既存の tell を呼ぶ。送信中の guard は dispatcher を弱く参照する。購読者が unwind したら元の panic は呼び手へ返し、guard は未送信の宛先から再開する仕事、または最後の watch 変更だけを dispatcher の先頭へ積む。失敗した宛先への再送はしない。閉じた dispatcher は投入を拒み、仕事とその参照を解放する。
3. 全宛先への送信が普通に戻ったら、一度だけ待たずに executor を借り、同じ呼び出しで watch 変更を終える。適用時の購読状態を再確認する。終了済みなら破棄する。既に別の運転が借りていれば guard に完了を預ける。その場合、発行した側の drain はここで戻り、次に dispatcher を駆動する側が完了を処理する。弱い入口は呼び出しの間、最初に upgrade した executor を保持する。発行後に drain を続けるときも、次の借用が競合すればそこで戻る。初回の借用は従来の契約を保ち、終了処理と unwind の扱いは lend と共通化する。
4. 完了時に後続 FIFO を逆から手動キューの先頭へ戻す。先に境界から poll されて手動キューにいる通知より先に並ぶ。通常終了まで常に完了を別の仕事にすると、余分な poll が入る。試作ではこの形で EventStreamSpec の自動解除が落ちたため、借用できた回はその場で完了する。
5. `stop_all` は待機中の Envelope と未送信宛先をその場で解放し、dispatcher を閉じる。実行中のコールバックが後で戻っても完了処理でキューを開き直さない。宛先の所有は発行中だけで、セル・メールボックスの所有形は #234 のまま。通常配送と Debug 無効の通知には発行待ちの探索、宛先列の確保、Arc 複製を加えない。
6. `run_one` は Register／Unregister の配送を一通と数える。発行中の同じ unsubscriber の通知を預けただけの回は他の ready な仕事を試す。保留を解く内部処理だけでは true を返さない。強・弱の両入口で、発行中の同期ハンドラから同じ系を利用できるようにする。

#### テストの書き手への申し送り

| 固定する入力 | 観測する出力 |
| --- | --- |
| G の watching を止め、A を登録して step、通常配送と B の登録を入れて step、G を解放して drain | 同じ購読者が G → A → B を各 1 回受ける。 |
| Debug 有効の別 stream を止めたまま、既定 stream の登録、排出、対象 stop、再排出 | 発行を再開する前に既定 stream の明示解除が false。 |
| 61b9245 の panic と、同一 stream の 3 宛先で先頭が一度だけ panic する場合 | 元の panic が戻る。再排出すると残り 2 宛先へ届き、対象の停止で自動解除される。 |
| 第一の発行中、第二の運転を通常配送の返信ハンドラで停止。第一を先に解放 | 弱い run_one・run_until_idle が戻る。第二を解放した後、再排出で対象の watch と自動解除が効く。 |
| 発行要求を取り出したまま、同じ unsubscriber の次の Envelope を預けて stop_all | 発行元を再開する前に Envelope だけが保持していた送信元の弱参照を upgrade できなくなる。再開後の step は false。別 bus の通知でも送信元の解放を検査する。 |
| 発行元を止めたまま後続 Register を step し、公開 API で terminate | 弱い run_one・run_until_idle のどちらも解放後に戻り、後続 watching は 0 件、次の step は false。 |

4d9893a の再購読、Register／全解除の順、弱い両入口の drop、guardian の watch 2 種を保つ。system_start の再入・初期登録・重複・step の境界に加え、event_stream_spec の停止時自動解除も発行順の受け入れ条件とする。
