# 公開の境界での null と失敗の返し方の監査

オーナーの原則（2026-12-06）を、各 crate の公開の境界（`pub` の型・関数・フィールド）に当てはめた表。

- null になり得る値は必ず `Option`。null の判定は `None` に置き換える。
- 原典の `IllegalArgumentException`・`IllegalStateException`・`require` の失敗・`NullPointerException` は回復不能（前提条件の違反）で `panic`。Future の失敗や戻り値で返す失敗は回復可能で `Result` の `Err`（j5ik2o/ai-tools v0.4.1 `plugins/software-design/skills/error-handling/references/guidelines.md` の「回復不能なエラーの詳細」）。
- 原典自身が定める番兵（`Deploy.NoDispatcherGiven` の `""` など）は原則外ではない。
- 原典が null を受けて別の値に置き換える所は、原典の公開の振る舞いがどちらかで決める。

この表は、再発防止の検査（シフトレフト）の負の対照にも使う。行の番号（N1、R1 …）は変えずに足していく。

## 調べ方

原典 v2.0.0 は `~/Sources/github.com/j5ik2o/pekko` の `v2.0.0` タグ。fraktor は main `cbd8a24c0`。

1. fraktor の公開の境界を全部挙げた。`cargo run --release --locked --manifest-path tools/syn-check/Cargo.toml --bin pub_api_list -- crates/*` の出力で 2203 件（`pub fn` 1319、フィールドと列挙子 296、`pub struct` 270 など）。うち戻り値が `Result` の関数は 103 件、文書に `# Panics` がある関数は 96 件、型に `Option` が現れるものは 178 件。
2. 原典の側から、公開の API に null が現れる所を全部挙げた。`git grep -n -w -e null -e noSender v2.0.0 -- actor/src/main/ actor-typed/src/main/ testkit/src/main/ actor-testkit-typed/src/main/` の 858 行を、引数の既定値が null・`noSender`（43 行）、文書が null を述べる（119 行）、null を拒む（49 行）、null を返す（23 行）、内部の null の判定（620 行）に分けた。内部の判定は境界に出ないので、この表の対象から外した。
3. 2 の 234 行を、1 の fraktor の対応する公開 API に一件ずつ当てた。原典の対応が無い fraktor の API（`ScatterGather` の内部、port の契約など）は、この段では扱わない。
4. 1 の `Result` 103 件と `# Panics` 96 件は、誤りの型の文書が名指す原典の例外（`Mirrors the IllegalArgumentException …` など）と原典の該当行で、回復可能か回復不能かを決めた。

DS41F の下調べ（`null-option-survey.tsv`、105 行）は内部の番兵が多い。オーナーの順（契約が先、内部は後）に従い、境界に出る行だけをこの表に取り込み、残りは「内部の番兵（後段）」に置いた。

## 1. null と Option の表

| # | fraktor の公開 API | 原典で null になり得るか（根拠） | null の意味 | fraktor の今の表し方 | 判定 | 直し方（まとまり） |
|---|---|---|---|---|---|---|
| N1 | `ActorRef::tell(message, sender: ActorRef)`（`crates/fraktor-actor-kernel/src/kernel/actor/actor_ref/actor_ref_impl.rs:489`） | はい。`tell(msg, sender)` は `noSender` か `null` を受ける（`actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:137-139`、`!` の既定は `Actor.noSender`、同 155）。 | 無い（送り手無し） | `ActorRef` 必須。送り手が無いときは呼び元が `dead_letters()` を渡す。 | 原則外 | G2：`sender: Option<ActorRef>` に。`None` は Envelope を作る所で dead letters に置き換える（`dispatch/AbstractDispatcher.scala:44-51`）。 |
| N2 | `ActorSelection::tell(message, sender: ActorRef)`（`crates/fraktor-actor-kernel/src/kernel/actor/actor_selection/actor_selection_impl.rs:237`） | はい（`actor/ActorSelection.scala:50`、281）。 | 無い（送り手無し） | `ActorRef` 必須。 | 原則外 | G2 |
| N3 | `FunctionRef::tell(message, sender: ActorRef)`（`crates/fraktor-actor-kernel/src/kernel/actor/function_ref.rs:76`） | はい。しかも原典の `FunctionRef.!` は `sender` を置き換えずにそのまま関数へ渡す（`actor/ActorRef.scala:868-872`）。 | 無い（送り手無し） | `ActorRef` 必須。 | 原則外 | G2 |
| N4 | `ActorSystem::function_ref(name, handler: Fn(&ActorRef, Message))`（`crates/fraktor-actor-kernel/src/kernel/actor_system/actor_system_value.rs:674`） | はい。関数が受ける送り手は N3 の null のまま（`actor/ActorRef.scala:860-872`）。 | 無い（送り手無し） | `&ActorRef` 必須。 | 原則外 | G2：`Fn(Option<&ActorRef>, Message)` に。 |
| N5 | `pattern::pipe_to(future, recipient, sender: ActorRef)`・`pipe_to_selection`（`crates/fraktor-actor-kernel/src/kernel/pattern/pipe.rs:31`、43） | はい。既定は `Actor.noSender`（`pattern/PipeToSupport.scala:31`、37、43-49、57-74）。 | 無い（送り手無し） | `ActorRef` 必須。 | 原則外 | G2 |
| N6 | `AskFuture::pipe_to(recipient)`（`crates/fraktor-actor-kernel/src/kernel/pattern/ask_future.rs:98`） | はい。送り手は `noSender`（`pattern/PipeToSupport.scala:31`）。 | 無い（送り手無し） | 送り手の引数が無く、中で no-op の参照を送り手にする（文書にそう書いてある）。原典では受け手の返事は dead letters に届くが、no-op の参照は何も残さない。 | 原則外 | G2：送り手 `None` で送る。 |
| N7 | `Scheduler::schedule_once_message`・`schedule_with_fixed_delay_message`・`schedule_at_fixed_rate_message` の `sender: ActorRef`（`crates/fraktor-actor-kernel/src/kernel/scheduler/scheduler_trait.rs:73`、89、104） | はい。既定は `Actor.noSender`（`actor/Scheduler.scala:158`、298、358）。 | 無い（送り手無し） | `ActorRef` 必須。 | 原則外 | G2 |
| N8 | `Router::route(message, sender, dead_letters)`・`Routee::send(message, sender)`（`crates/fraktor-actor-kernel/src/kernel/routing/router.rs:82`、`routee.rs:47`） | はい。`ActorRefRoutee.send` は受けた `sender` をそのまま `tell` へ渡す（`routing/Router.scala:52-59`、128）。 | 無い（送り手無し） | `ActorRef` 必須。 | 原則外 | G2 |
| N9 | `TestActorRef::tell`・`receive_with_sender`、`TestFsmRef::tell`（`crates/fraktor-testkit/src/test_actor_ref/test_actor_ref_value.rs:367`、413、`crates/fraktor-testkit/src/test_fsm_ref/test_fsm_ref_value.rs:316`） | はい。`receive(o, sender)` は `sender eq null` なら dead letters に置き換える（`testkit/src/main/scala/org/apache/pekko/testkit/TestActorRef.scala:112-115`）。 | 無い（送り手無し） | `ActorRef` 必須。 | 原則外 | G2 |
| N10 | `Dropped::new(message, reason, sender: ActorRef, recipient)`・`Dropped::sender() -> &ActorRef`（`crates/fraktor-actor-kernel/src/kernel/actor/dropped.rs:44`、59） | はい。「送り手無しで送られたときは `sender` は `ActorRef.noSender`、つまり `null`」（`actor/ActorRef.scala:592`）。送り手無しで作る `apply` もある（同 597-602）。 | 無い（送り手無し） | `ActorRef` 必須。送り手無しで作る形が無い。 | 原則外 | G1：`sender: Option<ActorRef>`。 |
| N11 | `AnyDeadLetter::sender() -> &ActorRef`（`crates/fraktor-actor-kernel/src/kernel/actor/dead_letter/any_dead_letter.rs:75`） | はい。`AllDeadLetters.sender` は `Dropped` で null になる（N10）。`DeadLetterListener.isReal` は `noSender` を本物の送り手と見ない（`event/DeadLetterListener.scala:167-168`）。 | 無い（送り手無し） | `&ActorRef` 必須。 | 原則外 | G1：`Option<&ActorRef>` に。listener の `is_real` は `None` を本物と見ない。 |
| N12 | `LogEvent::message() -> Option<&str>`（`crates/fraktor-actor-kernel/src/kernel/actor/logging/log_event.rs`）と、`Error`・`Warning`・`Info`・`Debug`、testkit-typed の `LoggingEvent::message()` | はい。「メッセージは任意の値か null」（`event/Logging.scala:765`）。失敗の記録は `cause.getMessage` をそのまま渡すので、メッセージの無い例外では null（`actor/FaultHandling.scala:404-420`）。 | 無い（メッセージ無し） | `Option<&str>`。4 つの事象は `without_message` で無しにでき、失敗の記録は `None` を渡す。既定の出力と testkit の `EventFilter` は `None` を `null` と書いて照合する（`Logging.scala:1020-1095`、`testkit/TestEventListener.scala:150-157`、332-337）。 | 原則内 | なし |
| N13 | `RunOutcome::Failed { message: String, .. }`（`crates/fraktor-actor-port/src/supervision/run_outcome.rs:35-37`） | はい。原典で失敗を運ぶ `Throwable.getMessage` は null になり得る（N12 と同じ根）。 | 無い（メッセージ無し） | `String`。文字列でない panic の値は `""`（`crates/fraktor-actor-adaptor-std/src/supervision.rs:27`、79 の `UNKNOWN_FAILURE_MESSAGE`）。 | 原則外 | G3：`message: Option<String>`。再起動の原因の表示（`RestartCause`、kernel 内部）も `None` で `名前` だけを出すように追従させる。 |
| N14 | `StatusReply::from_result(result)`（`crates/fraktor-actor-kernel/src/kernel/pattern/status_reply.rs:86`） | はい。`Option(t.getMessage).getOrElse(t.getClass.getName)`（`pattern/StatusReply.scala:121-123`、156）。 | 無い（メッセージ無し） | `E: Error` の `Display` が空なら型名に置き換える。 | 原則内 | Rust の `Error` にはメッセージの無しを表す口が無く、`Display` の空の文字列が null の唯一の写し先。原典の「メッセージが null の失敗から作る」ケース（`actor-tests/src/test/scala/org/apache/pekko/pattern/StatusReplySpec.scala:111`、143）はこの写しで移してある。原典の `""` のメッセージ（`new RuntimeException("")`）は Rust で null と区別できない。 |
| N15 | `ActorPath::validate_path_element_in_path(element, full_path: &str)`（`crates/fraktor-actor-kernel/src/kernel/actor/actor_path/actor_path_impl.rs:169`） | はい。`fullPath` は「与えないときは null」（`actor/ActorPath.scala:52`、116）。 | 無い（全体のパスを与えない） | null の場面は 1 引数の `validate_path_element` が受け持つ。 | 原則内 | 原典自身が 1 引数の形を `fullPath = null` への委譲で定めている（`actor/ActorPath.scala:109`）。2 つの関数がその 2 つの形にそのまま当たる。 |
| N16 | `Fsm::when_with_state_timeout(state, timeout: Option<Duration>, f)`（`crates/fraktor-actor-kernel/src/kernel/actor/fsm/fsm_value.rs:264`） | はい。`stateTimeout: FiniteDuration = null`（`actor/FSM.scala:475`）。 | 無い（期限無し） | `Option<Duration>` | 原則内 | なし |
| N17 | `EventStream::subscribe`・`unsubscribe`・`unsubscribe_all`、`EventStreamBus::subscribe` の `subscriber: Option<ActorRef>`（`crates/fraktor-actor-kernel/src/kernel/event/event_stream.rs:186`、208、229、`event_stream_bus.rs:101`） | はい。null を `IllegalArgumentException("subscriber is null")` で拒む（`event/EventStream.scala:61`、72、85）。 | 拒む | `Option` で受け、`None` を `Err(NullSubscriber)` で返す。 | null の側は J1 の決定で残す。拒み方は原則外（R1）。 | R1 を見る。 |
| N18 | `ActorContext::sender() -> ActorRef`（`crates/fraktor-actor-kernel/src/kernel/actor/actor_context.rs:100`） | いいえ。送り手が無ければ dead letters を返す（`actor/ActorCell.scala:615-618`）。 | 置き換える（外へは null を出さない） | `ActorRef` | 原則内 | なし |
| N19 | `DeadLetter`・`SuppressedDeadLetter` の `sender`・`recipient`（`new`・`from_message`・`sender()`・`recipient()`） | いいえ。`require(sender ne null)`・`require(recipient ne null)`（`actor/ActorRef.scala:565-566`、584-585）。送り手の無い dead letter は dead letters に置き換えて作る（同 661、684、695、714）。 | 拒む | `ActorRef` 必須 | 原則内 | なし |
| N20 | `UnhandledMessage` の `sender` | いいえ。原典が作るのは `sender()` の値だけ（N18 と同じく置き換え済み）。 | 置き換え済みの値だけ | `ActorRef` 必須 | 原則内 | なし |
| N21 | testkit の `EventFilter` の `with_source`・`start`・`pattern`（`crates/fraktor-testkit/src/event_filter/event_filter_value.rs:218`、228、245） | はい。`source`・`message` は「null なら絞らない」（`testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:345-347`）。 | 無い（絞らない） | 呼ばなければ絞らない組み立て方で、中は `Option<String>`。 | 原則内 | なし |
| N22 | testkit-typed の `Spawned::child_ref`・`SpawnedAnonymous::child_ref -> Option<&ActorRef<_>>`（`crates/fraktor-testkit-typed/src/behavior_test_kit/effect/spawned/spawned_value.rs:62`、`spawned_anonymous.rs:55`） | はい。比べるための `Spawned` は `ref` を null で作る（`actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/Effect.scala:121`、148）。 | 無い（参照を比べない） | `Option` | 原則内 | なし |
| N23 | `ActorSystem::actor_of_named` などの名前（`ActorNameArg::into_option`、`crates/fraktor-actor-kernel/src/kernel/actor_system/actor_name_arg.rs`） | はい。null の名前を `InvalidActorNameException` で拒む（`actor/dungeon/Children.scala:271`）。 | 拒む | `Option<&str>` で受け、`None` を `ActorCreationError` で返す。 | null の側は J1 の決定で残す。拒み方は J2 の決定で `Result` のまま。 | なし |
| N24 | `ActorRef::ask(message)`・`ActorSelection::ask(message)` | はい。`sender` の既定は `Actor.noSender`（`pattern/AskSupport.scala:345`、365）。 | 無い（送り手無し） | 送り手の引数が無い（いつも `noSender` と同じ）。 | 対象外 | 引数を持たないので null の代用は無い。原典で `sender` が出るのは失敗の文面だけ（同 371-374）。 |
| N25 | `FailureCause::message() -> &str`（`crates/fraktor-actor-kernel/src/kernel/supervision/failure_cause.rs:89`、decider が読む原因） | はい。`Throwable.getMessage` は null になり得る（N13 と同じ根）。 | 無い（メッセージ無し） | `&str`。メッセージの無い失敗は `""`。 | 原則外 | G3（#1405）：`Option<&str>`。 |
| N26 | `TerminationFailure::message() -> &str`（`crates/fraktor-actor-kernel/src/kernel/actor_system/termination_failure.rs:49`） | はい。根の guardian を止めた `Throwable` の `getMessage`（`actor/ActorRefProvider.scala:483-488`）。 | 無い（メッセージ無し） | `&str` | 原則外 | G3（#1405）：`Option<&str>`。 |
| N27 | `TaskExecutor::report_failure(message: &str)`・`report_failure_with_cause(message: &str, …)`（`crates/fraktor-actor-kernel/src/kernel/scheduler/task_executor.rs:30`、36） | はい。原典の `ExecutionContext.reportFailure(t: Throwable)` の `t.getMessage` は null になり得る。 | 無い（メッセージ無し） | `&str` | 原則外 | G3（#1405）：`Option<&str>`。 |

## 2. 失敗の返し方（Result と panic）の表

| # | fraktor の公開 API | 原典の失敗（根拠） | fraktor の今 | 判定 | 直し方 |
|---|---|---|---|---|---|
| R1 | `EventStream::subscribe` など（N17）の `Err(NullSubscriber)` | `IllegalArgumentException("subscriber is null")`（`event/EventStream.scala:61`） | `Result` | 原則外 | G4：`None` で panic。`Result<bool, NullSubscriber>` を `bool` に。 |
| R2 | `TokenBucket::new`・`offer`（`crates/fraktor-actor-kernel/src/kernel/timing/token_bucket/token_bucket_value.rs`）の `TokenBucketError` | `require(capacity >= 0)`・`require(nanosBetweenTokens > 0)` など（`util/TokenBucket.scala:20-21`） | panic（#50 で `TokenBucketError` を削除） | 原則内 | 済（#50） |
| R3 | `FrequencySketch::new`・`with_hasher`、`FastFrequencySketch::new`・`with_hasher` の `FrequencySketchError`（`crates/fraktor-actor-kernel/src/kernel/frequency_sketch/`） | `require` の失敗（誤りの型の文書が名指す） | `Result` | 原則外 | G4：panic |
| R4 | `WildcardIndex::insert` の `WildcardIndexError`（`crates/fraktor-actor-kernel/src/kernel/wildcard_index/wildcard_index_value.rs:122`） | `IllegalArgumentException`（`util/WildcardIndex.scala:67`）。原典で呼ぶのは `Deployer` だけで、設定に書かれた配置のパスを入れる（`actor/Deployer.scala:258-264`）。 | `Result`（`Deployer` は `DeployError::Index` で返す） | 原則内 | J2 の決定で `Result` のまま。入るのは設定から来たパスで、外から来た入力の検証に当たる。 |
| R5 | `CoordinatedShutdown::add_task`・`add_cancellable_task` の `CoordinatedShutdownError`（`crates/fraktor-actor-kernel/src/kernel/actor_system/coordinated_shutdown/coordinated_shutdown_value.rs:141`、111） | `require` の `IllegalArgumentException`（誤りの型の文書が名指す） | `Result` | 原則外 | G4：panic |
| R6 | `CoordinatedShutdown::timeout(phase)` の `CoordinatedShutdownError`（同 210） | 未知の段の名前で `IllegalArgumentException` | `Result` | 原則外 | G4：panic |
| R7 | `ByteStringInputStream::read_range`・`read_n_bytes_into` の `IndexOutOfBoundsError`（`crates/fraktor-actor-kernel/src/kernel/byte_string/byte_string_input_stream.rs:99`、119） | `Objects.checkFromIndexSize` の `IndexOutOfBoundsException`（引数の範囲外） | `Result` | 原則外 | G4：panic |
| R8 | `Scheduler::schedule_*` の `ScheduleError::InvalidPeriod`・`DelayTooLong`（`crates/fraktor-actor-kernel/src/kernel/scheduler/schedule_error.rs:30`、32） | `checkPeriod`・`checkMaxDelay` の `IllegalArgumentException`（`actor/LightArrayRevolverScheduler.scala:242-250`、69、78） | `Result` | 原則外 | G4：panic。`ScheduleError::SchedulerShutDown` は J4 を見る。 |
| R9 | `scheduler_check_max_delay` の `Result<(), String>`（`crates/fraktor-actor-kernel/src/kernel/actor/actor_system/configuration/scheduler_settings.rs:199`） | `IllegalArgumentException`（R8 と同じ根） | `Result` | 原則外 | G4：panic |
| R10 | `Ttl::from_positive` の `NonPositiveTtlError`（`crates/fraktor-actor-kernel/src/kernel/io/dns/ttl.rs:43`） | `IllegalArgumentException`（誤りの型の文書が名指す） | `Result` | 原則外 | G4：panic。設定の文字列から作る経路（`DnsSettingsValues::new`）は J2 の決定で `Result` のまま。 |
| R11 | `ActorSystem::try_new` の `InvalidActorSystemNameException`（`crates/fraktor-actor-kernel/src/kernel/actor_system/actor_system_value.rs:158`） | `IllegalArgumentException`（誤りの型の文書が名指す `ActorSystem.scala` の構築子） | `Result`（`ActorSystem::new` は panic） | 原則内 | J2 の決定で `Result` のまま（名前は外から来る入力の検証）。panic する `ActorSystem::new` は R18。 |
| R12 | `AskFuture::await_result`・`TerminationFuture::await_result`（`crates/fraktor-actor-kernel/src/kernel/pattern/ask_future.rs:63`、`crates/fraktor-actor-kernel/src/kernel/actor_system/termination_future.rs:154`） | Future の失敗（`AskTimeoutException`）と `Await.result` の `TimeoutException` | 期限切れで panic。`try_await_result` は `Result`。どちらも本番の API。 | 原則外 | G5：J3 の決定で panic する形を消し、`try_await_result` だけにする。 |
| R13 | `EndOfStreamError`・`MarkNotSupportedError`（`java.io.EOFException`・`IOException`）、`ActorNotFound`・`AskError`・`StatusAskError`（Future の失敗）、`TerminationFailure`・`TerminationWaitError`、`RejectedExecution`（原典が受けて再試行する）、`RejectedExecutionException`、`IdGenerationError`、`UnsupportedFraktorVersion`、`MessageQueue::enqueue` の `Err(Envelope)`、`retry`・`retry_with`、`StatusReply::flatten_status_future` | 回復可能（検査例外・Future の失敗・戻り値） | `Result` | 原則内 | なし |
| R14 | `DeployError`・`DispatchResolutionError`（`ConfigurationException`）、`DnsSettingsError`・`NameserverAddressError`・`ResolvConfParseError`・`WireFormatError`（設定・ファイル・網から来た文字列やバイト列の読み取り）、`VersionParseError` | 原典は `ConfigurationException`・`IllegalArgumentException`・`NumberFormatException` で投げる | `Result` | 原則内 | J2 の決定で `Result` のまま（外から来た入力の検証）。 |
| R15 | `ActorCreationError`（`actor_of`・`actor_of_named`・`try_actor_of`・`system_actor_of`）、`ActorPath::validate_path_element*` の `Result<_, String>` | `InvalidActorNameException`・`IllegalStateException`・`ConfigurationException` を `actorOf` から同期で投げる | `Result` | 原則内 | J2 の決定で `Result` のまま。この行にあった `RootActorPath::with_name`（原典 `actor/ActorPath.scala:308-312` の `require`）は #1613、`Address::check_host_characters`（原典 `actor/Address.scala:115-116` の `require`）は #1617 で、運用判断により原典と同じ文面の panic にした（R17 に移った）。 |
| R16 | `ActorSystem::extension`・`register_extension`・`with_extensions` の `ExtensionError`（`crates/fraktor-actor-kernel/src/kernel/actor_system/actor_system_value.rs:601`） | 未登録の取り出しは `IllegalArgumentException`（`actor/ActorSystem.scala:1255`）。拡張の生成の失敗は、生成が投げた例外を何度でも投げ直す。 | `Result` | 原則外（未登録の取り出し） | G4：J5 の決定で、未登録の取り出しは panic、生成の失敗は `Result` に分ける。 |
| R18 | `ActorSystem::new` と、名前を受けて系を作る `with_*` の構築子（`crates/fraktor-actor-kernel/src/kernel/actor_system/actor_system_value.rs:143`）、`fraktor_actor::adaptor::spawn_system`（`crates/fraktor-actor/src/adaptor.rs:78`） | 名前の検証は J2 で回復可能。系の始動の失敗（拡張の生成など）も呼び元へ返る失敗。 | panic（`try_new` だけが `Result`） | 原則外（本番） | G5：J3 の決定で `Result` を返す形だけにする。呼び元が最も多いので issue に切り出す。 |
| R19 | `AddressFromUriString::apply`（`crates/fraktor-actor-kernel/src/kernel/address/address_from_uri_string.rs:37`） | `java.net.MalformedURLException`（検査例外。`actor/Address.scala:206-210`）。 | panic | 原則外（本番） | G5：`Result` を返す形にする。 |
| R20 | `StashBuffer::stash`・`try_stash`（`crates/fraktor-actor-typed/src/stash/stash_buffer.rs:91`、105） | `StashOverflowException`。満杯は `isFull` で先に確かめる前提の違反。 | `stash` は panic、`try_stash` は `Result` | 原則内 | なし（前提の違反なので panic が正。`try_stash` は足しただけ）。 |
| R17 | `# Panics` の 96 件のうち、上に挙げたもの以外 | 原典も `IllegalArgumentException`・`IllegalStateException`・`require`・`NoSuchElementException` で投げる（各関数の文書が名指す）。testkit の待ちの失敗は原典も `AssertionError` で投げる。 | panic | 原則内 | なし。testkit の待ちの補助（試験の失敗を表明として panic するもの）は J3 の決定で残す。 |

### Either・Try・Future の写し

原典の `Either[L, R]` は `Result<R, L>`（`Left` が `Err`）、`Try[T]` は `Result<T, E>`、`Future[T]` の失敗は完了の値の `Result` の `Err` に写す（運用担当 2026-12-06）。原典の actor・actor-typed・testkit・actor-testkit-typed の main で、戻り値が `Future`・`Try`・`Either`・`CompletionStage` の公開の `def` は 119 行（`git grep -n -P "\bdef\b.*:\s*(Future|Try|Either|CompletionStage)\[" v2.0.0 -- …` から `internal` と `private` を除いたもの）。fraktor に対応がある行は次のとおり。

| 原典 | fraktor | 判定 |
|---|---|---|
| `ActorSystem.terminate`・`whenTerminated`（`actor/ActorSystem.scala:680`、710、1120） | `TerminationFuture::try_await_result -> Result<Result<Terminated, TerminationFailure>, TerminationWaitError>`、`await_result`（panic） | `try_` は原則内。`await_result` は R12。 |
| `ActorSelection.resolveOne`（`actor/ActorSelection.scala:75`、95） | `ResolveOneFuture::try_await_result -> Result<ActorRef, ActorNotFound>` | 原則内 |
| `ask`・`?`・`askWithStatus`（`pattern/AskSupport.scala:94-112`、160-162、345-365、440-449） | `AskFuture::try_await_result -> Result<Message, AskError>`、`StatusAskFuture::try_await_result`、`AskFuture::await_result`（panic） | `try_` は原則内。`await_result` は R12。 |
| `CoordinatedShutdown.run`（`actor/CoordinatedShutdown.scala:697`、715） | `CoordinatedShutdownFuture`（`Future<Output = Result<(), Arc<dyn Error + Send + Sync>>>`、`result() -> Option<Result<…>>`） | 原則内（`result` の `None` は「まだ終わっていない」） |
| `RetrySupport.retry`・`Patterns.retry`（`pattern/RetrySupport.scala:48`） | `pattern::retry`・`retry_with -> Result<T, E>` | 原則内 |
| `StatusReply.fromTry`・`fromTryKeepException`（`pattern/StatusReply.scala:121`、140） | `StatusReply::from_result`・`from_result_keep_error` | `Result` で受けるのは原則内。空の文字列の扱いは N14。 |
| `DnsSettings.asInetSocketAddress`（`io/dns/DnsSettings.scala:200`） | `DnsSettings::parse_nameserver_address -> Result<SocketAddr, NameserverAddressError>` | 原則内 |
| `PipeToSupport.pipeTo`（`pattern/PipeToSupport.scala:31`） | `pattern::pipe_to(future: impl Future<Output = Result<T, E>>, …)` | 失敗の写しは原則内。送り手は N5。 |
| typed の `ActorContext.pipeToSelf`（`actor/typed/scaladsl/ActorContext.scala:338`、`javadsl/ActorContext.scala:343`） | `ActorContext::pipe_to_self(future: impl Future<Output = Result<V, E>>, map_result: impl FnOnce(Result<V, E>) -> T)`（#2468） | 原則内（`Try[Value]` と Java の `(value, throwable)` を `Result<V, E>` で受ける）。変換の関数は `T` を返すので、原典の null の結果を警告して捨てる経路（`ActorAdapter.scala:214-218`）は型で起きない。 |

`CircuitBreaker`、`gracefulStop`、`DynamicAccess`、`Serialization`・`AsyncSerializer`、typed の `AskPattern`、`CompletionStages` は fraktor に公開の対応が無い（移植していない）。移すときにこの写し方に従う。原典の公開の戻り値に `Either` は無い（`EventFilter` の中の `Either[String, Regex]` は引数の組み立てで、fraktor は `EventFilterText` の enum）。

## 3. 運用決定（2026-12-06）

- J1。原典が null を受けて `IllegalArgumentException` などで拒む引数は、回復不能な前提条件の違反。Rust では `Option` にしない型で null を作れなくすれば目的を達成する。`Option` にするのは、原典で null が「無い」という意味を持つ値だけ。既にある購読者（N17）と名前（N23）の `Option` は残す。表の「null の意味」の列がこの区別。
- J2。外から来た入力の検証の失敗は回復可能で、`Result` のまま。
- J3。公開の本番 API には、回復可能な失敗を panic にする便利の形を置かない。`try_` の形（`Result`）だけにする。testkit の待ちの補助（試験の失敗を表明として panic するもの）は残してよい。
- J4。`ScheduleError::SchedulerShutDown`（原典は `SchedulerException`、`actor/LightArrayRevolverScheduler.scala:225`）は `Result` のまま。
- J5。`ActorSystem::extension` は、未登録の取り出し（原典は `IllegalArgumentException`）を panic、拡張の生成の失敗を `Result` に分ける。

## 4. 除外の見直し（例外を確かめるケース）

`.audit/exclusion-audit.tsv` の承認済みの除外のうち、例外や null・負の値を確かめるものを、panic と `Result` の対応で移せるかを見た。戻す候補は無い。

| 除外のケース | 守る目的 | Rust での達成（根拠） | 判定 |
|---|---|---|---|
| `AskSpec` return broken promises on unsupported ActorRefs（`actor-tests/src/test/scala/org/apache/pekko/pattern/AskSpec.scala:61-70`） | null の宛先に聞いても落ちず、失敗の Future になる | 原典の `ask(actorRef, message)` は null の宛先を受けるが、fraktor の `ask` は `ActorRef` のメソッドで宛先は `self`、`None` を渡す口が無い。宛先の null は拒むための値で、J1 の決定により `Option` にしない。 | 除外のまま |
| `AskSpec` return broken promises on < 0 timeout（同 83-92） | 正でない期限を拒む | `core::time::Duration` は負を表せない。0 の期限は別のケース（同 72-81）が見る。 | 除外のまま |
| `SchedulerSpec` reject periodic tasks scheduled with negative interval の 4 件（`actor-tests/src/test/scala/org/apache/pekko/actor/SchedulerSpec.scala:714-721`、734-741、776-783） | 正でない間隔を拒む（`checkPeriod` の `delay.length <= 0`） | 負は `Duration` で表せない。0 の間隔は別のケース（同 705、725、767）が同じ `checkPeriod` を通る。 | 除外のまま |
| `UnsynchronizedByteArrayInputStreamSpec` reject negative skip（L66-70） | 負の `skip` を拒む | `ByteStringInputStream::skip(count: usize)`（`crates/fraktor-actor-kernel/src/kernel/byte_string/byte_string_input_stream.rs:237`）は負を表せない。 | 除外のまま |
| `ActorContextSpec` not allow null messages（`actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/ActorContextSpec.scala:662-669`） | null のメッセージを拒む | 送る値は `M` で `None` を渡せない。J1 の決定で、拒む引数は `Option` にしない。 | 除外のまま |
| `DispatchersSpec` throw ConfigurationException if type does not exist | 存在しない種類を拒む | `DispatcherKind` は enum で、存在しない種類を書けない。 | 除外のまま |

`DispatchersSpec` の get config の 4 件、`DurationSpec` の無限、`FunctionRefSpec` の not be found、`CoronerSpec` の 2 件、`UnsynchronizedByteArrayInputStreamSpec` の not copy the backing array は、例外の対応とは関わらないので見直しの外。

## 5. 直すまとまりと順

境界のまとまりごとに小さい PR で出す。各 PR に `None` の場面の試験と、直す前の振る舞いを退ける負の対照を入れる。

1. G1 デッドレターの送り手（N10、N11）。#1403。kernel の `Dropped` と `AnyDeadLetter` と listener。呼び元は 7 か所（試験を含む）。
2. G3 失敗のメッセージ（N12、N13）。port の `RunOutcome`、std と kernel の試験用の catcher、kernel の再起動の原因、`FailureCause::message`、`TerminationFailure::message`、`TaskExecutor::report_failure`。#1405。ログの事象のメッセージ（N12 の残り）は #1408。
3. G4 前提条件の違反を panic に（R1〜R3、R5〜R10、R16）。#1406。
4. G5 回復可能な失敗を panic にする本番の便利の形を消す（R12、R18、R19）。#1407。
5. G2 送り手の引数（N1〜N9）。#1404。呼び元が最も多い（`.tell(` だけで 2193 か所）。kernel、testkit、typed の順に分ける。

## 6. 内部の番兵（後段）

DS41F の 105 行のうち、上の表に取り込んだ行（`Dropped`・`StatusReply`・`CauseMessage`・`ActorNameArg`・`EventFilter`・`DeadLetterListener` の `is_real`・`ask_future` の `pipe_to`・送り手の `dead_letters` の代用）を除く行は、境界に出ない内部の番兵か、原典自身の番兵（`Deploy` の `""`、`EventFilter` の `Int.MaxValue`、`Logging.Error.NoCause`）。オーナーの順に従い、契約の直しが終わってから別の段で扱う。DS41F の「原典に対応物なし」は誤りを含む（`FrequencyList`・`RecencyList`・`SegmentedRecencyList`・`DoubleLinkedList`・`ByteIterator`・`RecordType`・`DnsSettings`・`ResolvConfParser`・`LoggerMailbox`・`TestLatch` は原典にある）。原典のこれらは `OptionVal` で無しを表し、fraktor の対応する API は `Option` を返す（例 `DoubleLinkedList::value`）。後段ではこの点を確かめ直す。
