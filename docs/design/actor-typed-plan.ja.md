# actor-typed の境界の確認と移植の計画

[English](./actor-typed-plan.md) | 日本語

状態：案 B（独立 crate `crates/actor-typed/kernel`・`crates/actor-testkit-typed/bundle`）を採用し、実装・Spec 移植が進行中。親の issue は #1177。以下は着手時点（`20fd58ffd545`）の境界調査と束（T0〜T9・H）の移植計画である。

固定の版：fraktor-rs main `20fd58ffd545`、Pekko v2.0.0 `9fbd2283b1cf`、旧実装 j5ik2o/fraktor-rs main `e4c0651b0e9b`。

## 目的

オーナーの方針（2026-12-05）は「モジュールの境界面となる API 仕様が安定しているなら actor-typed を進める。基本は actor モジュールと同じ考え方」である。この文書は、着手してよいかを決めるための材料をまとめる。

1. Pekko の actor-typed が classic に頼っている面の一覧（§1）
2. それぞれの面に当たる fraktor の API と、その安定度（§2）
3. typed の crate の置き方の案（§3）
4. 台帳の 146 ノードの移植の順番と、最初の束（§4）
5. 着手の見立てと、先に決めること（§5）

前提が1つある。typed の crate も試験も、バンドル `fraktor-actor` の再エクスポートのパスを使わない。定義の元の crate（`fraktor-actor-kernel`、`fraktor-actor-port` など）から import する（オーナー 2026-12-05、運用担当の連絡）。再エクスポートの設計はこの計画に入れない。

## 結論

- **Behavior の核と、同期のテストキットからなら、今すぐ着手できる。** Pekko の `BehaviorTestKit`・`TestInbox`・`StubbedActorContext` は classic の系を使わない（`ActorSystemStub` は classic を持たない作りで、`classicSystem` は例外を投げる）。fraktor でも、この束は kernel の動いている面に触れずに写せる（§4.2）。
- **系の上で動く試験の大半は、kernel の3つの面を待つ。** 利用者の guardian を与えて系を作る口（#267、#734）、`systemActorOf` に当たる口（無い。`TestProbe` と receptionist が使う）、子の失敗の原因を親が受け取る口（#714）である。どれもまだ着手されていない。
- **crate は、新しい `fraktor-actor-typed-kernel`（no_std、kernel と port だけに依存）を推奨する**（§3、案 B）。typed には外と話す出力が無いので、port と adaptor に分ける理由が無い。
- 監督の Restart・Resume・Stop は、typed の中で port の `execution_host().catch` を使って子の中で捕まえられる。この部分は kernel の動いている面に依存しない（§2 の 5 行目）。ただし panic を捕まえるのは std の host だけである。no_std のバンドルの `NoopExecutionHost::catch` は panic を捕まえずに `body()` を呼ぶ（`crates/actor/bundle/src/lib.rs`）。no_std では panic が target の決める unwind か abort で外へ出るので、`Behaviors::supervise` は働かない（§5.2 の判断 3）。

## 1. typed が classic に頼る面（Pekko v2.0.0）

Pekko の typed は classic の上の「適応の層」（`actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/`）で動く。typed の actor は classic の `Actor` である `ActorAdapter` の中で Behavior を解釈する。下の表の行番号は v2.0.0 のファイルのものである。

| # | 面 | 原典で classic に頼るところ |
|--:|:--|:--|
| 1 | 生成 | `ActorContextAdapter.spawn`（:80）→ `ActorRefFactoryAdapter` → classic の `actorOf`。`PropsAdapter`（:30-72）が typed の `Props` を classic の `Deploy`（mailbox、dispatcher、tags）に写し、remote の配置を禁じる |
| 2 | 系の生成と guardian | `ActorSystem.createInternal`（`ActorSystem.scala:313`）が classic の `ActorSystemImpl` を `guardianProps = PropsAdapter(GuardianStartupBehavior(...))` で作る。guardian の停止で系を終える（`GuardianStartupBehavior`）。`systemActorOf`（`ActorSystemAdapter.scala:128`） |
| 3 | ActorRef | `ActorRefAdapter` が classic の `InternalActorRef` を包む。typed の system message（Watch、Unwatch、Terminate、DeathWatchNotification）を classic の system message に写す（`ActorRefAdapter.scala:70`） |
| 4 | ActorContext | `ActorContextAdapter` の `self`、`children`（:67）、`child`、`stop`（:85、自分の子でなければ失敗にする）、`system` |
| 5 | 監督 | typed の子の失敗は、親の classic の `supervisorStrategy`（`ActorAdapter.scala:236`）がいつも Stop にする。失敗の原因は `recordChildFailure`（:272）が覚え、`Terminated` を `ChildFailed(ref, cause)` に変える（:94）。Restart・Resume・backoff は typed の `Supervision.scala` の interceptor が子の中で例外を捕まえて行う。classic の子には classic の既定の decider を使う（:55） |
| 6 | 生存の hook | `preStart`・`preRestart`・`postRestart`・`postStop`（:303-329）で Behavior の開始と `PreRestart`・`PostStop` の signal を出す |
| 7 | watch・Terminated | `watch`（:114）、`watchWith`（:118）は classic へ。処理されなかった `Terminated` は `DeathPactException`（:229） |
| 8 | receive timeout | `setReceiveTimeout`（:127）は classic へ。届いた `ReceiveTimeout` を利用者のメッセージに替える |
| 9 | timers | `TimerSchedulerImpl` は `system.scheduler` で `scheduleOnce`・`scheduleWithFixedDelay`・`scheduleAtFixedRate` を呼ぶ（:127-132）。世代の番号で古い印を捨てるのは typed の中 |
| 10 | stash | `StashBufferImpl` は typed の中の buffer。溢れたものは dead letters と event stream の `Dropped` へ（`StashBufferImpl.scala:254`、`Supervision.scala:125`） |
| 11 | message adapter | `internalSpawnMessageAdapter`（:142）は classic の `ActorCell.addFunctionRef` |
| 12 | ask | `AskPattern` は classic の `PromiseActorRef`（`AskPattern.scala:161`）と provider の dead letters |
| 13 | event stream | `EventStreamAdapter` が typed の命令を classic の `EventStream.subscribe`（:41）へ写す |
| 14 | dead letters | `ActorSystemAdapter.deadLetters`（:91）。`UnhandledMessage`・`DeadLetter`・`Dropped` は classic の型 |
| 15 | CoordinatedShutdown | typed の `terminate`（:120）は classic の `terminate`、つまり CoordinatedShutdown を流す（`ActorSystem.scala:114` の doc） |
| 16 | 拡張 | typed の `ExtensionsImpl` は自前の登録。`AdapterExtension` は classic の拡張で、typed の系を classic の系に1つだけ結ぶ |
| 17 | scheduler | `SchedulerAdapter` は classic の scheduler を包むだけ |
| 18 | dispatcher | `ActorSystemAdapter.dispatchers`（:96）が classic の `dispatchers.lookup` を呼ぶ。`DispatcherSelector` は `PropsAdapter` で `Deploy.dispatcher` に写す |
| 19 | mailbox | `MailboxSelector`（既定、上限つき、設定から）は `PropsAdapter` で `Deploy.mailbox` に写す |
| 20 | receptionist | `ReceptionistImpl`（:31）は、cluster でなければ `LocalReceptionist` を `systemActorOf` で作る。登録した相手を watch する |
| 21 | ルーター・pubsub | `PoolRouterImpl`・`GroupRouterImpl`・`TopicImpl` は typed の中の Behavior。group は receptionist を使い、落としたものを event stream・dead letters へ（`GroupRouterImpl.scala:99`、`TopicImpl.scala:96`） |
| 22 | ログ | slf4j の `Logger` と MDC。テストキットの `LoggingTestKit` は logback が要る |
| 23 | 直列化 | `ActorRefResolver`（`ActorRefResolver.scala:59-89`）と `ServiceKeySerializer` は classic の provider と serialization |
| 24 | テストキット | `ActorTestKit` は本物の系。`TestProbe` は classic の provider を読む。`ManualTime` は classic の `ExplicitlyTriggeredScheduler` を要る。`BehaviorTestKit` と `TestInbox` は `ActorSystemStub` だけで、classic の系を使わない |

## 2. fraktor 側の対応と安定度

区分の意味は次のとおり。

- **安定**：開いている issue・PR がこの面の signature を変えない。
- **動いている**：開いている issue・PR がこの面を変える。落ち着くのはその issue・PR が閉じるとき。
- **無い**：当たる公開の口が無い。

パスは `crates/actor/kernel/src/kernel/` からの相対で、行番号は main `20fd58ffd545` のもの。

| # | 面 | fraktor の API | 区分 | 動いているもの・無いもの |
|--:|:--|:--|:--|:--|
| 1 | 生成 | `ActorContext::actor_of`（`actor/actor_context.rs:466`）、`ActorSystem::actor_of`（`actor_system/actor_system_value.rs:431`）、`Props::new`・`with_dispatcher`・`with_mailbox`（`actor/props.rs:96`・`155`・`178`） | 生成は安定。配置は動いている | #1167（deployment の mailbox・dispatcher が生成に使われない）、#1168（deployment の router） |
| 2 | 系の生成と guardian | `ActorSystem::new(name, boundary)`（`actor_system_value.rs:143`）は guardian を受け取らない。系の actor を作る公開の口も無い | 無い | #267（guardian を与える構築子、ガーディアンを読む口）、#734（guardian を差し替えた系）。`systemActorOf` に当たる issue は無い |
| 3 | ActorRef | `ActorRef::tell`（`actor_ref/actor_ref_value.rs:330`）、`path`（:257）。構築子はすべて `pub(crate)`（:108-231） | tell と path は安定 | kernel の外から ActorRef を作れない。typed の `ActorRef<T>` は Pekko と同じく typed の側の trait にし、kernel の ActorRef を包む実装と、試験用の実装（Pekko の `DebugRef`）を分ける（§3.3） |
| 4 | ActorContext | `self_ref`、`child`（`actor_context.rs:476`）、`stop`（:727）、`system`（:159） | 安定。`children`（名前順）も #715 で公開した | なし |
| 5 | 監督 | 親の側は `SupervisorStrategy::with_decider`（`supervision/supervisor_strategy.rs:335`）。`Decider` は `Fn(&ActorRef, FailureKind) -> Directive`（:40）で原因を受け取らない。子の側で捕まえるのは port の `fraktor_actor_port::execution_host().catch`（`crates/actor/port/src/host.rs:99`） | 子の中の Restart・Resume・Stop は安定。親の判断は動いている | #714（decider と post_restart が原因を受け取る）。#1150 と PR #1173（`FailureKind::NonException` の追加。`FailureKind` を網羅する match を壊す） |
| 6 | 生存の hook | `Actor::pre_start`・`post_stop`・`pre_restart`・`post_restart`（`actor/actor_trait.rs:100`・`106`・`133`・`145`） | 動いている | #714 は `postRestart(reason)` を写すので、`post_restart` の signature が変わる見込み |
| 7 | watch・Terminated | `watch`（`actor_context.rs:577`）、`watch_with`（:600）、`unwatch`（:648）、`is_watching`（:634）、`Terminated`（`actor/terminated.rs:35`）、`DeathPactException`、`FailureKind::DeathPact` | 安定。ただし `ChildFailed` の原因は動いている | `ChildFailed(ref, cause)` は親が原因を知る必要があり、#714 を待つ |
| 8 | receive timeout | `set_receive_timeout`（`actor_context.rs:735`） | 安定 | #293（Timers の印つきメッセージで時間切れが戻らないこと）は試験の移植で、signature は変えない |
| 9 | timers | `ActorContext::timers`（`actor_context.rs:694`）、`scheduler`（:679）、`Scheduler`・`Cancellable`（`scheduler.rs`） | 動いている | #257（#234 段6、dispatcher の寿命と scheduler の port） |
| 10 | stash | typed の `StashBuffer` は typed の中に作る。溢れたものの行き先は `ActorSystem::dead_letters`（`actor_system_value.rs:818`）と `Dropped`（`actor/dropped.rs:35`） | 安定 | なし |
| 11 | message adapter | `ActorContext::add_function_ref`（`actor_context.rs:371`）、`FunctionRef`（`actor/function_ref.rs:51`） | 安定 | なし |
| 12 | ask | `ActorRef::ask`・`ask_with_timeout`（`pattern/ask_future.rs:117`・`126`）、`ask_with_status`（`pattern/status_ask_future.rs:32`） | 安定 | #931 S9 で kernel に移り終えた |
| 13 | event stream | `ActorSystem::event_stream`（`actor_system_value.rs:724`）、`EventStream::subscribe`・`publish`（`event/event_stream.rs:183`・`161`） | 安定 | なし |
| 14 | dead letters | `ActorSystem::dead_letters`（`actor_system_value.rs:818`）、`DeadLetter`、`UnhandledMessage`（`actor/unhandled_message.rs:29`） | 動いている | #209（DeadLetter を event stream に出す） |
| 15 | CoordinatedShutdown | `actor_system/coordinated_shutdown/`（設定だけ）、`terminate`（`actor_system_value.rs:960`）、`when_terminated`（:949） | 動いている | #719（PR #1169、phase のグラフと型付きの設定）、#727（タスクの登録と実行） |
| 16 | 拡張 | `register_extension`（`actor_system_value.rs:553`）、`extension`（:584）、`ExtensionId` | 安定 | なし |
| 17 | scheduler | `ActorSystem::scheduler`（`actor_system_value.rs:703`） | 動いている | #257 |
| 18 | dispatcher | `Props::with_dispatcher`（`actor/props.rs:155`）、`dispatch/dispatchers` | 動いている | #256、#257、#258（#234 段5〜7a）、#1167 |
| 19 | mailbox | `Props::with_mailbox`（`actor/props.rs:178`）、上限つきの queue（`dispatch/bounded_queue`） | 動いている | #1167、#722（mailbox の生成の失敗） |
| 20 | receptionist | 系の actor を作る口が無い | 無い | 面 2 と同じ。issue は無い |
| 21 | ルーター・pubsub | typed の中に Behavior として作る。kernel の `routing` は使わない | 安定（kernel に頼らない） | group と pubsub は面 20 を待つ |
| 22 | ログ | `kernel::actor::logging`（`LogEvent`、`LogLevel`、MDC の値）。classic のテストキットの `event_filter`（`crates/actor-testkit/bundle/src/event_filter/`） | 安定 | typed の `LoggingTestKit` は無い（新しく作る）。原典の `LogCapturing` は失敗した試験のログだけを出す mixin で、確かめる中身は無い |
| 23 | 直列化 | 無い | 無い | serialization は fraktor に無い。`ActorRefSerializationSpec`・`ServiceKeySerializationSpec` が待つ |
| 24 | テストキット | `ActorSystem::advance_scheduler_tick`（`actor_system_value.rs:715`）、`fraktor-testkit` の `ManualScheduler`（`crates/actor-testkit/bundle/src/manual_scheduler.rs:113`） | 動いている | #257。`ActorTestKit` は面 2 を待つ |
| 25 | 実行の host | port の `define_execution_host!`（`crates/actor/port/src/host.rs:251`）。記号を定めるのはバンドル（`crates/actor/bundle/src/lib.rs`）だけ | 安定 | typed の crate の単体試験をどの host で流すかは決める必要がある（§5 の判断 1） |

運用担当が挙げたもののうち、#1166（PR #1170、TestProbe の停止）は classic のテストキットの直しである。typed の `TestProbe` は新しく作るので、typed の境界は直接は動かさない。ただし typed の `TestProbe` の停止の振る舞いを写すときに、同じ原典の振る舞いを参照するので、#1166 の結論に合わせる。

## 3. crate の置き方

### 3.1 守る原則

- kernel は port だけに依存する。adaptor は kernel を知らない。kernel と adaptor をつなぐのはバンドルだけ。
- crate の中は責務ごとのモジュールに分ける。フラットに並べない。
- 再エクスポートのパスを使わず、定義の元の crate から import する。

### 3.2 案の比較

| | 案 A：kernel の中のモジュール | 案 B：独立の crate（推奨） | 案 C：typed も4つに割る |
|:--|:--|:--|:--|
| 形 | `fraktor-actor-kernel` に `kernel::typed` を足す | `crates/actor-typed/kernel`（no_std）。依存は `fraktor-actor-kernel` と `fraktor-actor-port` だけ | `fraktor-actor-typed-port`・`-kernel`・`-adaptor-*`・バンドル |
| 原典との対応 | 原典では actor-typed は classic と別のモジュールで、classic の公開の口と internal の口だけを使う。その境界が消える | 原典と同じく、kernel の上の別の層になる | 原典に無い分け方 |
| 足りない口 | kernel の `pub(crate)`（`children_snapshot` など）を直接使えるので、口を足さずに済む | 足りない口は kernel の公開 API として足す。どれも原典の classic の公開面を写すもので、classic の移植で要るものと重なる（#714、#715、#267、#734） | 案 B と同じ |
| 依存の向きの検査 | 変わらない | `scripts/check_crate_dependencies.py` の `ALLOWED` に `fraktor-actor-typed-kernel: {kernel, port}` を足す。#930 で main に入った `tools/actor-architecture` の依存の向きの試験にも、同じ向きを足す | typed の port と adaptor は中身が空になる |
| 試験の host | kernel の `tools/kernel-source-tests` に乗る | typed の lib の単体試験は kernel と同じ問題を持つ（§5 の判断 1） | 同じ |
| 欠点 | kernel がさらに大きくなる。typed の都合で kernel の内部を使うと、classic を直すたびに typed も壊れうる | crate が1つ増える | typed には外と話す出力が無い。時間も実行も kernel を通すので、port と adaptor に入れるものが無い |

**推奨：案 B（担当の案）。** 根拠は3つある。原典の境界と同じ形になる。kernel に足す口は classic の移植でも要るものなので、typed のためだけの口が増えない。依存の向きの検査に1行足すだけで、コンパイラと CI が境界を守る。

参考値（Jev `jev-latest`、参考値）：案 A 0.00、案 B 0.96、案 C 0.04、確信度 0.94。渡した state は、上の3案の要約と原則だけで、リポジトリは見ていない。

### 3.3 案 B の中身

**`crates/actor-typed/kernel`（no_std）**。責務ごとのモジュールの案：

| モジュール | 中身（原典の対応） |
|:--|:--|
| `behavior` | `Behavior<T>`、`Behaviors` の生成子、`Signal`（`PreRestart`、`PostStop`、`Terminated`、`ChildFailed`、`MessageAdaptionFailure`）、interceptor（`Behavior.scala`、`BehaviorImpl.scala`、`InterceptorImpl.scala`、`MessageAndSignals.scala`） |
| `actor_ref` | `ActorRef<T>`（typed の側の trait）、`RecipientRef`（`ActorRef.scala`、`ActorRefImpl.scala`） |
| `context` | `ActorContext<T>`（`ActorContextImpl.scala`、`scaladsl/ActorContext.scala`） |
| `adapter` | kernel への接続。kernel の `Actor` を実装して Behavior を解釈する（`internal/adapter/` の全体） |
| `system` | typed の `ActorSystem<T>`、guardian の起動（`ActorSystem.scala`、`GuardianStartupBehavior.scala`） |
| `supervision` | `SupervisorStrategy`、Restart・Resume・Stop・backoff の interceptor（`SupervisorStrategy.scala`、`Supervision.scala`） |
| `timer` | `TimerScheduler<T>`（`TimerSchedulerImpl.scala`） |
| `stash` | `StashBuffer<T>`（`StashBufferImpl.scala`） |
| `ask` | ask と `StatusReply` の typed の口（`AskPattern.scala`） |
| `eventstream` | `EventStream` の命令（`eventstream/`、`EventStreamAdapter.scala`） |
| `receptionist` | `Receptionist`、`ServiceKey`（`receptionist/`、`internal/receptionist/`） |
| `routing` | `Routers`、pool と group（`internal/routing/`） |
| `pubsub` | `Topic`（`pubsub/`） |
| `delivery` | reliable delivery（`delivery/`）。最後の束で作る |
| `props` | `Props`、`DispatcherSelector`、`MailboxSelector`、`ActorTags`（`Props.scala`） |

scaladsl と javadsl は分けない。Rust の DSL は1つにする。

**`crates/actor-testkit-typed/bundle`（std）**。原典の actor-testkit-typed に当たる。依存は `fraktor-actor-typed-kernel`、`fraktor-actor-kernel`、`fraktor-actor-port`、系を std で組むためのバンドル `fraktor-actor`（バンドルが定義している `adaptor` のモジュールを使う。再エクスポートではない）、`fraktor-testkit`。モジュールは `behavior_test_kit`（`BehaviorTestKit`、`TestInbox`、`Effect`、stub の context と系）、`actor_test_kit`、`test_probe`、`manual_time`、`logging_test_kit` に分ける。

**試験の置き場所**。原典の actor-typed-tests の 120 ノードと actor-testkit-typed の 26 ノードは、いずれも Cargo が自動検出する `crates/actor-testkit-typed/bundle/tests/` 直下に置く（#1830 で `Cargo.toml` の手動 `[[test]]` 競合をなくすためフラット化した）。`fraktor-actor-typed-kernel` は試験のための dev-dependency でテストキットやバンドルに戻らない（#931 の kernel と同じ決まり）。

**旧実装（j5ik2o/fraktor-rs の `modules/actor-core-typed`）から学ぶこと**。読んだ範囲は `Cargo.toml`、`src/` の並び、`src/actor/typed_actor.rs`、`src/dsl/supervise.rs`、`docs/rfc/0008-actor-typed-layer.md`。

- 良い点：依存は kernel と utils だけで、adaptor に依存していなかった（本番の依存）。typed は独自のランタイムを持たず、untyped の kernel を包む形だった（RFC 0008 §2）。案 B と同じ向きである。
- 直す点 1：dev-dependency に `fraktor-actor-adaptor-std-rs` を持っていた。今回は、typed の crate の試験の graph にも adaptor を入れない。
- 直す点 2：`src/` の直下に約 60 のファイルが並んでいた（`actor_ref.rs`、`backoff_supervisor_strategy.rs`、`dispatcher_selector.rs` など）。今回は §3.3 の責務ごとのモジュールにまとめる。
- 直す点 3：`Behavior` と kernel の `Actor` の間に、`TypedActor<M>` という trait の層をもう1つ持っていた。原典には無い層なので作らない。
- 直す点 4：`Behaviors::supervise(...).on_failure(...)` を、untyped の `Actor::supervisor_strategy` として親の判断に載せていた（RFC 0008 TY-7、`dsl/supervise.rs:37`）。原典では、typed の子の失敗を親はいつも Stop にし、Restart と Resume は子の中の interceptor が行う（`ActorAdapter.scala:236`、`Supervision.scala`）。今回は原典の形に戻す。

## 4. 移植の順番

### 4.1 束の分け方

台帳 `ledger/nodes.yaml` の actor-typed-tests（120）と actor-testkit-typed（26）の 146 ノードを、kernel のどの面を待つかで 10 の束と、移し方に人の判断が要る1組（H）に分けた。全ノードの表は付録にある。分けたスクリプトは、ノードのクラスの名前を束に割り当てるだけの表引きである。

| 束 | 中身 | ノード | ケース概数 | 待つもの（§2 の番号） |
|:--|:--|--:|--:|:--|
| T0 | Behavior の核と同期のテストキット（`BehaviorTestKit`、`TestInbox`、stub の context） | 9 | 110 | なし |
| T1 | 系、`ActorTestKit`・`TestProbe`、watch、停止、interceptor、stash | 45 | 225 | 2（guardian）、20（`systemActorOf`。`TestProbe` が probe の actor を作る）、4（#715）、7 の一部、15（`terminate`）。timers を使うケースは T3 |
| T2 | message adapter、ask、pipeToSelf | 14 | 61 | T1 |
| T3 | timers、receive timeout、scheduler、`ManualTime` | 7 | 12 | T1、9・17・24（#257） |
| T4 | 監督 | 4 | 81 | T1、5・6（#714、#1150）。backoff は T3（#257） |
| T5 | ログ（`LoggingTestKit`） | 9 | 57 | T1 |
| T6 | dispatcher・mailbox の選び方 | 9 | 19 | T1、18・19（#256〜#258、#1167） |
| T7 | event stream、拡張、receptionist、ルーター、pubsub | 19 | 72 | T1、14（#209）、20（系の actor） |
| T8 | reliable delivery | 8 | 57 | T3、T7 |
| T9 | classic との共存、直列化（`ActorRefResolverSpec` を含む） | 11 | 49 | T4、23（直列化は無い） |
| H | JUnit・ScalaTest の結合、Scala の版ごとの試験、Java の API の compile 試験、JVM のクラスファイルを読む試験 | 11 | 35 | 人の判断（§5 の判断 2） |

検算：146 ノード（actor-typed-tests 120、actor-testkit-typed 26）。束ごとの内訳は付録の表の見出しに書いた。

T1 のノードには、timers を使うケースがある（例：`TestProbeSpec.scala:57-62` の「allow probing for actor stop when actor has not stopped yet」は `withTimers` と `startSingleTimer` で停止を待つ）。そうしたケースは T3 で移し、それまでノードは red のまま残す。ケースを外すのではない。

並べ方：T0 → T1 → T2 → T3 → T4 → T5 → T6 → T7 → T8 → T9。T2、T3、T5、T6 は互いに独立で、T1 の後ならどの順でもよい。T4 の backoff は、再起動と再起動の回数の戻しを `scheduleOnce` で予約するので（`Supervision.scala:386`・`403`）、T3 の後に置く。上の順は、kernel の待つ面が早く落ち着くものを先にした。

### 4.2 最初の束

**T0a（推奨）：`TerminatedSpec`（1）、`OrElseSpec`（3）、`StashBufferSpec`（13）。** ケースは合わせて 17。

- どれも `TestInbox`、`BehaviorTestKit`、`StubbedActorContext` だけを使い、系を作らない（原典の `TerminatedSpec.scala`、`OrElseSpec.scala`、`scaladsl/StashBufferSpec.scala` を読んで確かめた）。
- 写すのに要るのは、`Behavior<T>` と `Behaviors` の核（`receive`、`receiveMessage`、`receiveMessagePartial`、`same`、`unhandled`、`empty`、`ignore`、`setup`、`intercept`）、`Signal`、typed の `ActorRef<T>` の trait、`StashBuffer`、テストキットの stub である。kernel の動いている面を1つも使わない。
- `TerminatedSpec` は `ChildFailed` を値として比べるだけで、原因を親へ運ぶ仕組み（#714）は使わない。
- この束で、§3.3 の crate の形と `ActorRef<T>` の形（kernel を包む実装と試験用の実装を分ける）を先に確かめられる。後の束の土台がここで決まる。

**T0b（次）：`BehaviorSpec`（24）、`BehaviorTestKitSpec`（34）、`SyncTestingExampleSpec`（8）。** `BehaviorSpec` は `ScalaTestWithActorTestKit` を継ぐが、ケースは `BehaviorTestKit` で動く。最後の `FullBehaviorSpec`（`BehaviorSpec.scala:346`）だけが本物の系を使うので、そこは T1 に回す。`BehaviorTestKitSpec` は spawn・watch・timers・ask の `Effect` を記録するので、`Effect` の型を一通り作る必要がある。Java の版（`BehaviorTestKitTest`、`SyncTestingExampleTest`、`StashBufferTest`）の扱いは判断 2 による。

## 5. 着手の見立てと、先に決めること

### 5.1 見立て

- **T0 は今すぐ着手してよい。** kernel の動いている面を使わない。§2 の表で T0 が使う行は、3（ActorRef の trait は typed の側）、10（stash）、25（host）だけで、どれも安定である。
- **T1 以降は、kernel の面 2（guardian と `systemActorOf`）が決まるまで待つ。** #267 と #734 はまだ着手されていない。`systemActorOf` に当たる口には issue が無い。原典の `TestProbe` もこの口で probe を作る。typed の系の作り方はこの口の形で決まる。先に typed の側で guardian を top-level の actor で代用すると、guardian の停止で系を終える振る舞い（`GuardianStartupBehavior`）と、`system ! msg` が guardian に届く振る舞いを、後で作り直すことになる。
- **T4 の大半（Restart・Resume・Stop・backoff）は、#714 を待たずに書ける。** 子の中で port の `execution_host().catch` を使うからである。待つのは、親が原因を受け取る `ChildFailed` と、classic の子を typed の親が監督するところ（T9）である。

参考値（Jev `jev-latest`、参考値）：「T0 から今すぐ着手してよいか」は 0.43。この数字は、`ActorRef<T>` を kernel の外で作れるかを確かめる前の state で取った。その後、kernel の ActorRef の構築子が `pub(crate)` であり（`actor_ref_value.rs:108-231`）、原典でも typed の `ActorRef` は trait で、試験用の `DebugRef` が別の実装であることを一次情報で確かめた。T0 が kernel の ActorRef を作らずに済むことは、この一次情報で裏付けた。

### 5.2 着手の前に決めること（運用担当への判断の依頼）

1. **typed の crate の単体試験の host。** `fraktor-actor-typed-kernel` は kernel にリンクするので、lib の単体試験のバイナリにも実行の host の記号が要る。kernel は `tools/kernel-source-tests`（別の workspace、#1021 の T1'）でこれを解いた。担当の案は、typed の lib の中には host を要らない純粋な試験だけを置き、系を使う試験はすべて `fraktor-testkit-typed` の `tests/` に置くことである。純粋な試験で足りなくなったら、kernel と同じ別の workspace を作る。
2. **Java の DSL、docs の例、JUnit・ScalaTest の結合の試験の移し方。** 146 ノードのうち Java の試験は 51、docs の例は 45 ある（重なりあり）。束 H の 11 ノードは JUnit・ScalaTest・Scala の版・JVM のクラスファイルに固有である（`StashBufferInstrumentationPointsSpec` はコンパイルしたクラスファイルを読んで hook の呼び出しを確かめる）。Rust の DSL は1つなので、Scala と Java の両方を写すと同じ振る舞いを2回確かめることになる。移すか、移し方を変えるか、外すかは人の判断であり、この計画では決めない。
3. **typed の Behavior の失敗の表し方。** 原典は例外で表す。kernel の classic の `Actor::receive` も、失敗を panic で表して `FailureCatcher` が捕まえる。担当の案は、typed も panic で表し、`Behaviors::supervise` は port の `execution_host().catch` で捕まえることである。`Result` で返す形も考えられるが、原典と kernel のどちらとも形が違ってしまう。panic で表すと、監督が働くのは panic を捕まえる host（std）の範囲に限られる。no_std の `NoopExecutionHost` では捕まえられないので、no_std での失敗の表し方（監督を std に限ると書くか、no_std でも働く形を別に持つか）もあわせて決める。
4. **kernel に足す口の issue。** `systemActorOf` に当たる口（面 2・20）には issue が無い。#267 の範囲に含めるか、別の issue にするかを決める。

### 5.3 着手の前に待つべき動いている面

| 待つもの | 待つ束 | 理由 |
|:--|:--|:--|
| #267、#734（guardian を与えて系を作る） | T1 以降のすべて | typed の系の作り方がこの口で決まる |
| `systemActorOf` に当たる口（issue なし） | T1、T7、T8 | 原典の `TestProbe` は probe の actor を `systemActorOf` で作る（`TestProbeImpl.scala:98`）。receptionist も系の actor として作る |
| #714（decider・post_restart が原因を受け取る） | T4 の一部、T9 | `ChildFailed` の原因。`post_restart` の signature が変わる |
| #1150・PR #1173（`FailureKind::NonException`） | T4 | typed の adapter の decider は `FailureKind` を網羅して match するので、追加の後に書く |
| #257（scheduler の port、dispatcher の寿命） | T3、T4 の backoff、T8 | timers と `ManualTime` |
| #256、#258、#1167 | T6 | dispatcher と mailbox の選び方 |
| #719・PR #1169、#727（CoordinatedShutdown） | T1 の `ActorSystemSpec` の一部 | typed の `terminate` は CoordinatedShutdown を流す |
| #209（DeadLetter の発行） | T7 | dead letters を確かめる試験 |

T0 はどれも待たない。

## 付録：146 ノードの束

種類の列：`scala`・`java` は試験の言語、`docs` は原典の docs の例、`javadsl` は Java の DSL の試験。
### T0（9 ノード、ケース概数 110）

| module | ノード | ケース概数 | 種類 |
|:--|:--|--:|:--|
| testkit-typed | `actor/testkit/typed/scaladsl/BehaviorTestKitSpec` | 34 | scala |
| testkit-typed | `actor/testkit/typed/javadsl/BehaviorTestKitTest` | 17 | java・javadsl |
| testkit-typed | `actor/testkit/typed/scaladsl/SyncTestingExampleSpec` | 8 | scala・docs |
| testkit-typed | `actor/testkit/typed/javadsl/SyncTestingExampleTest` | 8 | java・docs |
| typed | `actor/typed/BehaviorSpec` | 24 | scala |
| typed | `actor/typed/OrElseSpec` | 3 | scala |
| typed | `actor/typed/scaladsl/StashBufferSpec` | 13 | scala |
| typed | `actor/typed/javadsl/StashBufferTest` | 2 | java・javadsl |
| typed | `actor/typed/TerminatedSpec` | 1 | scala |

### T1（45 ノード、ケース概数 225）

| module | ノード | ケース概数 | 種類 |
|:--|:--|--:|:--|
| testkit-typed | `actor/testkit/typed/scaladsl/ActorTestKitSpec` | 19 | scala |
| testkit-typed | `actor/testkit/typed/javadsl/ActorTestKitTest` | 4 | java・javadsl |
| testkit-typed | `actor/testkit/typed/scaladsl/AsyncTestingExampleSpec` | 4 | scala・docs |
| testkit-typed | `actor/testkit/typed/javadsl/AsyncTestingExampleTest` | 5 | java・docs |
| testkit-typed | `actor/testkit/typed/scaladsl/ScalaTestWithActorTestKitSpec` | 1 | scala |
| testkit-typed | `actor/testkit/typed/scaladsl/TestProbeSpec` | 13 | scala |
| testkit-typed | `actor/testkit/typed/javadsl/TestProbeTest` | 8 | java・javadsl |
| typed | `actor/typed/ActorContextSpec` | 22 | scala |
| typed | `actor/typed/ActorRefIgnoreSpec` | 6 | scala |
| typed | `actor/typed/ActorSystemSpec` | 1 | scala |
| typed | `actor/typed/internal/ActorSystemSpec` | 12 | scala |
| typed | `actor/typed/ActorSystemTest` | 3 | java |
| typed | `actor/typed/scaladsl/ActorThreadSpec` | 9 | scala |
| typed | `actor/typed/javadsl/BehaviorBuilderTest` | 5 | java・javadsl |
| typed | `actor/typed/DeferredSpec` | 9 | scala |
| typed | `typed/FSMDocSpec` | 1 | scala・docs |
| typed | `typed/FSMDocTest` | 0 | java・docs |
| typed | `actor/typed/javadsl/FunctionWildcardBoundsTest` | 6 | java・javadsl |
| typed | `typed/GracefulStopDocSpec` | 2 | scala・docs |
| typed | `typed/GracefulStopDocTest` | 0 | java・docs |
| typed | `actor/typed/scaladsl/GracefulStopSpec` | 2 | scala |
| typed | `actor/typed/scaladsl/adapter/GuardianStartupSpec` | 3 | scala |
| typed | `actor/typed/InterceptSpec` | 18 | scala |
| typed | `actor/typed/javadsl/InterceptTest` | 2 | java・javadsl |
| typed | `typed/IntroSpec` | 2 | scala・docs |
| typed | `typed/IntroTest` | 0 | java・docs |
| typed | `actor/typed/MonitorSpec` | 3 | scala |
| typed | `typed/OOIntroSpec` | 1 | scala・docs |
| typed | `typed/OOIntroTest` | 0 | java・docs |
| typed | `typed/OnMessageIntroTest` | 0 | java・docs |
| typed | `actor/typed/scaladsl/OnSignalSpec` | 1 | scala |
| typed | `actor/typed/internal/adapter/PropsAdapterSpec` | 1 | scala |
| typed | `actor/typed/PropsSpec` | 2 | scala |
| typed | `actor/typed/javadsl/ReceiveBuilderTest` | 4 | java・javadsl |
| typed | `actor/typed/scaladsl/ReceivePartialSpec` | 2 | scala |
| typed | `typed/SpawnProtocolDocSpec` | 1 | scala・docs |
| typed | `typed/SpawnProtocolDocTest` | 0 | java・docs |
| typed | `actor/typed/SpawnProtocolSpec` | 6 | scala |
| typed | `typed/StashDocSpec` | 1 | scala・docs |
| typed | `typed/StashDocTest` | 1 | java・docs |
| typed | `actor/typed/scaladsl/StashSpec` | 19 | scala |
| typed | `actor/typed/scaladsl/StopSpec` | 5 | scala |
| typed | `actor/typed/TransformMessagesSpec` | 7 | scala |
| typed | `actor/typed/WatchSpec` | 12 | scala |
| typed | `actor/typed/javadsl/WatchTest` | 2 | java・javadsl |

### T2（14 ノード、ケース概数 61）

| module | ノード | ケース概数 | 種類 |
|:--|:--|--:|:--|
| typed | `actor/typed/scaladsl/ActorContextAskSpec` | 8 | scala |
| typed | `actor/typed/javadsl/ActorContextAskTest` | 4 | java・javadsl |
| typed | `actor/typed/scaladsl/ActorContextDelegateSpec` | 2 | scala |
| typed | `actor/typed/scaladsl/ActorContextPipeToSelfSpec` | 3 | scala |
| typed | `actor/typed/javadsl/ActorContextPipeToSelfTest` | 3 | java・javadsl |
| typed | `actor/typed/javadsl/AdaptationFailureSpec` | 0 | scala・javadsl |
| typed | `actor/typed/scaladsl/AdaptationFailureSpec` | 0 | scala |
| typed | `typed/AggregatorSpec` | 3 | scala・docs |
| typed | `typed/AggregatorTest` | 3 | java・docs |
| typed | `actor/typed/AskSpec` | 12 | scala |
| typed | `typed/InteractionPatternsAskWithStatusTest` | 2 | java・docs |
| typed | `typed/InteractionPatternsSpec` | 10 | scala・docs |
| typed | `typed/InteractionPatternsTest` | 5 | java・docs |
| typed | `actor/typed/scaladsl/MessageAdapterSpec` | 6 | scala |

### T3（7 ノード、ケース概数 12）

| module | ノード | ケース概数 | 種類 |
|:--|:--|--:|:--|
| testkit-typed | `actor/testkit/typed/scaladsl/ManualTimeSpec` | 2 | scala |
| testkit-typed | `actor/testkit/typed/scaladsl/ManualTimerExampleSpec` | 3 | scala・docs |
| testkit-typed | `actor/testkit/typed/javadsl/ManualTimerExampleTest` | 1 | java・docs |
| typed | `actor/typed/CancelReceiveTimeoutSpec` | 1 | scala |
| typed | `actor/typed/SchedulerSpec` | 0 | scala |
| typed | `actor/typed/SchedulerTest` | 0 | java |
| typed | `actor/typed/TimerSpec` | 5 | scala |

### T4（4 ノード、ケース概数 81）

| module | ノード | ケース概数 | 種類 |
|:--|:--|--:|:--|
| typed | `typed/BubblingSampleTest` | 1 | java・docs |
| typed | `typed/FaultToleranceDocSpec` | 1 | scala・docs |
| typed | `typed/supervision/SupervisionCompileOnlyTest` | 0 | java・docs |
| typed | `actor/typed/SupervisionSpec` | 79 | scala |

### T5（9 ノード、ケース概数 57）

| module | ノード | ケース概数 | 種類 |
|:--|:--|--:|:--|
| testkit-typed | `actor/testkit/typed/javadsl/LogCapturingExampleTest` | 1 | java・docs |
| testkit-typed | `actor/testkit/typed/scaladsl/LoggingEventFilterSpec` | 12 | scala |
| testkit-typed | `actor/testkit/typed/javadsl/LoggingTestKitTest` | 3 | java・javadsl |
| testkit-typed | `actor/testkit/typed/scaladsl/TestAppenderSpec` | 7 | scala |
| typed | `actor/typed/scaladsl/ActorLoggingSpec` | 19 | scala |
| typed | `actor/typed/javadsl/ActorLoggingTest` | 3 | java・javadsl |
| typed | `actor/typed/LocalActorRefProviderLogMessagesSpec` | 3 | scala |
| typed | `actor/typed/LogMessagesSpec` | 7 | scala |
| typed | `actor/typed/scaladsl/LoggerOpsSpec` | 2 | scala |

### T6（9 ノード、ケース概数 19）

| module | ノード | ケース概数 | 種類 |
|:--|:--|--:|:--|
| typed | `actor/typed/scaladsl/DispatcherSelectorSpec` | 6 | scala |
| typed | `actor/typed/DispatcherSelectorTest` | 0 | java |
| typed | `typed/DispatchersDocSpec` | 1 | scala・docs |
| typed | `typed/DispatchersDocTest` | 0 | java・docs |
| typed | `typed/MailboxDocSpec` | 2 | scala・docs |
| typed | `typed/MailboxDocTest` | 2 | java・docs |
| typed | `actor/typed/MailboxSelectorSpec` | 4 | scala |
| typed | `actor/typed/scaladsl/MailboxSelectorSpec` | 4 | scala |
| typed | `actor/typed/MailboxSelectorTest` | 0 | java |

### T7（19 ノード、ケース概数 72）

| module | ノード | ケース概数 | 種類 |
|:--|:--|--:|:--|
| typed | `actor/typed/eventstream/EventStreamDocSpec` | 2 | scala |
| typed | `actor/typed/eventstream/EventStreamDocTest` | 1 | java |
| typed | `actor/typed/eventstream/EventStreamSpec` | 7 | scala |
| typed | `actor/typed/eventstream/EventStreamSuperClassDocTest` | 1 | java |
| typed | `actor/typed/eventstream/EventStreamTest` | 0 | java |
| typed | `typed/extensions/ExtensionDocSpec` | 0 | scala・docs |
| typed | `typed/extensions/ExtensionDocTest` | 0 | java・docs |
| typed | `actor/typed/ExtensionsSpec` | 13 | scala |
| typed | `actor/typed/ExtensionsTest` | 3 | java |
| typed | `actor/typed/pubsub/LocalPubSubSpec` | 4 | scala |
| typed | `actor/typed/internal/receptionist/LocalReceptionistSpec` | 12 | scala |
| typed | `actor/typed/internal/routing/PoolRouterSpec` | 2 | scala |
| typed | `actor/typed/receptionist/ReceptionistApiSpec` | 0 | scala |
| typed | `actor/typed/receptionist/ReceptionistApiTest` | 0 | java |
| typed | `typed/RouterSpec` | 3 | scala・docs |
| typed | `typed/RouterTest` | 1 | java・docs |
| typed | `actor/typed/scaladsl/RoutersSpec` | 9 | scala |
| typed | `actor/typed/javadsl/RoutersTest` | 1 | java・javadsl |
| typed | `actor/typed/internal/routing/RoutingLogicSpec` | 13 | scala |

### T8（8 ノード、ケース概数 57）

| module | ノード | ケース概数 | 種類 |
|:--|:--|--:|:--|
| typed | `actor/typed/delivery/ConsumerControllerSpec` | 19 | scala |
| typed | `actor/typed/delivery/DurableProducerControllerSpec` | 6 | scala |
| typed | `actor/typed/delivery/DurableProducerQueueSpec` | 3 | scala |
| typed | `actor/typed/delivery/DurableWorkPullingSpec` | 4 | scala |
| typed | `actor/typed/delivery/ProducerControllerSpec` | 9 | scala |
| typed | `actor/typed/delivery/ReliableDeliveryRandomSpec` | 4 | scala |
| typed | `actor/typed/delivery/ReliableDeliverySpec` | 7 | scala |
| typed | `actor/typed/delivery/WorkPullingSpec` | 5 | scala |

### T9（11 ノード、ケース概数 49）

| module | ノード | ケース概数 | 種類 |
|:--|:--|--:|:--|
| typed | `actor/typed/ActorRefResolverSpec` | 1 | scala |
| typed | `actor/typed/internal/ActorRefSerializationSpec` | 2 | scala |
| typed | `actor/typed/scaladsl/adapter/AdapterSpec` | 18 | scala |
| typed | `actor/typed/javadsl/AdapterTest` | 12 | java・javadsl |
| typed | `actor/typed/coexistence/ClassicSupervisingTypedSpec` | 8 | scala |
| typed | `typed/coexistence/ClassicWatchingTypedSpec` | 2 | scala・docs |
| typed | `typed/coexistence/ClassicWatchingTypedTest` | 2 | java・docs |
| typed | `actor/typed/internal/receptionist/ServiceKeySerializationSpec` | 1 | scala |
| typed | `actor/typed/coexistence/TypedSupervisingClassicSpec` | 1 | scala |
| typed | `typed/coexistence/TypedWatchingClassicSpec` | 1 | scala・docs |
| typed | `typed/coexistence/TypedWatchingClassicTest` | 1 | java・docs |

### H（11 ノード、ケース概数 35）

| module | ノード | ケース概数 | 種類 |
|:--|:--|--:|:--|
| testkit-typed | `actor/testkit/typed/javadsl/ActorTestKitApiTest` | 0 | java・javadsl |
| testkit-typed | `actor/testkit/typed/javadsl/ActorTestKitJUnitJupiterTest` | 4 | java・javadsl |
| testkit-typed | `actor/testkit/typed/javadsl/JUnitJupiterIntegrationExampleTest` | 3 | java・docs |
| testkit-typed | `actor/testkit/typed/scaladsl/JUnit5TestKitBuilderSpec` | 5 | scala |
| testkit-typed | `actor/testkit/typed/scaladsl/JUnitJupiterTestKitBuilderSpec` | 5 | scala |
| testkit-typed | `actor/testkit/typed/javadsl/JunitIntegrationExampleTest` | 1 | java・docs |
| testkit-typed | `actor/testkit/typed/javadsl/LogCapturingExtensionExampleTest` | 2 | java・docs |
| testkit-typed | `actor/testkit/typed/scaladsl/ScalaTestIntegrationExampleSpec` | 3 | scala・docs |
| typed | `actor/typed/ActorSystemScala213PlusSpec` | 1 | scala |
| typed | `typed/InteractionPatterns3Spec` | 10 | scala・docs |
| typed | `actor/typed/internal/StashBufferInstrumentationPointsSpec` | 1 | scala |
