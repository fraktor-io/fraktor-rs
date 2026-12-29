# Design: Porting #198 FSMTimingSpec and ActorRefSpec

English | [日本語](./issue-198-fsm-timing-actor-ref.ja.md)

This document records Stage 1 (design and its accompanying Quint specification only) of [Issue #198](https://github.com/fraktor-io/fraktor-rs/issues/198) ([PR #288](https://github.com/fraktor-io/fraktor-rs/pull/288)). Implementation and tests follow in Stage 2 after this design passes independent review. In Stage 2, the Claude Opus 5.5 assignee writes tests in red first, and the implementation assignee writes only the implementation needed to pass those tests without modifying them. Neither implementation, tests, nor the ledger are touched during the stage for this document and `crates/actor/kernel/specs/interface/fsm_timing_contract.qnt`.

The targets are `FSMTimingSpec` and `ActorRefSpec` in Pekko v2.0.0 (commit `9fbd2283b1cf701c90a1223bf621942c191db61f`) under `actor-tests`. The upstream core sources are `FSM.scala` in `actor` (named timers, state timeouts, timer operations from `onTransition`, re-arming state timeouts on `stay()` and unhandled events, dynamic replacement of `whenUnhandled`) and `ActorRef.scala` / `Actor.scala` / `ActorCell.scala` / `LocalActorRefProvider` (asynchronous creation and path inclusion in `ActorInitializationException`, nested creation, `context.child`, `EmptyLocalActorRef`, and serialization). The port destinations are `crates/actor/bundle` (and `crates/actor-testkit/bundle` for missing `EventFilter` extensions). Dependency [Issue #180](https://github.com/fraktor-io/fraktor-rs/issues/180) (`receiveWhile`, `TestLatch`) and [Issue #200](https://github.com/fraktor-io/fraktor-rs/issues/200) ([PR #283](https://github.com/fraktor-io/fraktor-rs/pull/283), `Executor` deadline index and `await_envelope` deadline truncation) are already in `main` (`53014ed`).

Process rules follow `docs/guides/porting-rules.md`. Precedent design documents are `docs/design/issue-181-testfsmref.md` ([PR #275](https://github.com/fraktor-io/fraktor-rs/pull/275)), `docs/design/issue-200-receive-timeout.md` ([PR #283](https://github.com/fraktor-io/fraktor-rs/pull/283)), and `docs/design/issue-234-multithread-executor.md` (Stage 6: [Issue #257](https://github.com/fraktor-io/fraktor-rs/issues/257)). Policy follows `docs/guides/porting-rules.md` (prioritizing Pekko semantics over speed) and `docs/guides/porting-and-design.md` (§2.3). New Rust and Quint files carry Apache-2.0 headers.

## 1. What to port

### 1.1 Recounting cases

Cases were recounted by counting `" in {"` in the upstream files. Neither file contains `ignore` or `pending`.

| Upstream file | Estimate (issue / ledger) | Recount |
|:---|---:|---:|
| `actor-tests/src/test/scala/org/apache/pekko/actor/FSMTimingSpec.scala` | 10 / 0 | **10** |
| `actor-tests/src/test/scala/org/apache/pekko/actor/ActorRefSpec.scala` | 12 / 12 | **12** |
| Total | 22 / 12 | **22** |

The two target ledger nodes both have `status: unported` and `triage.kind: pending`:

- `actor-tests/src/test/scala/org/apache/pekko/actor/FSMTimingSpec.scala` (all 10 cases use `taggedAs TimingTest`. needs: `extends-pekko-spec`, `pekko-spec`, `test-kit`, `test-actor`, `implicit-sender`, `expect-msg`, `expect-no-message`, `event-filter`, `within`, `await-cond`, `receive-while`, `ignore-msg`. premise_flags: `thread-sleep`)
- `actor-tests/src/test/scala/org/apache/pekko/actor/ActorRefSpec.scala` (needs: `extends-pekko-spec`, `pekko-spec`, `test-actor`, `default-timeout`, `expect-msg`, `expect-terminated`, `event-filter`, `test-latch`. premise_flags: `java-serialization`, `thread-sleep`)

Place the ports under `crates/actor/bundle/tests/` with one file per ledger node, preserving the upstream Pekko v2.0.0 source path in a top comment:

- `crates/actor/bundle/tests/fsm_timing_spec.rs`
- `crates/actor/bundle/tests/actor_ref_spec.rs`

### 1.2 Case mapping: FSMTimingSpec (10 cases)

Upstream reuses a single `StateMachine` instance sequentially across all 10 cases. Because Rust `#[test]` functions run in parallel, **each case starts an independent `FraktorSpec` and `StateMachine`** (the ledger count stays at the upstream 10 cases; only the number of test instances increases). A shared helper `start_fsm(spec)` performs the following steps each time:

1. Passes `spec.test_kit_settings()` to the `Props` factory and starts `StateMachine` (`Fsm<State, i32>`). **Does not call `initialize()`.** Neither upstream `StateMachine` (`FSMTimingSpec.scala:198-290`) nor `StoppingActor` (`:292-300`) calls `initialize()`; the state timer is armed for the first time in `make_transition` when handling the first event (see `initialize()` (`pre_start`) in §3.1(a)). Since `startWith(Initial, 0)` has no timeout, calling it would not arm anything anyway. Regardless, do not add calls absent upstream.
2. Sends `SubscribeTransitionCallBack(spec.test_actor())` and receives `CurrentState { fsm, state: State::Initial }` using the equivalent of `expect_msg_within(Duration::from_secs(1), ...)` (`FSMTimingSpec.scala:26-27`).
3. Registers `spec.test_kit_mut().ignore_msg(|msg| matches!(msg.downcast_ref::<Transition<State>>(), Some(t) if t.from == State::Initial))` (`FSMTimingSpec.scala:29-31`). Because `FraktorSpec` itself does not expose `ignore_msg` or `expect_no_message` directly, call both through `spec.test_kit_mut()`. Like upstream `expectNoMessage(max)`, `TestKit::expect_no_message(max)` does not dilate `max`. The two upstream forms wait for different durations, so map them separately:
   - `expectNoMessage(remainingOrDefault)` (cases 1, 2, 3): inside `within`, `remainingOrDefault` equals `remaining`. Write `spec.test_kit_mut().expect_no_message(spec.remaining())`.
   - Zero-argument `expectNoMessage()` (cases 4, 5, 6): upstream `TestKit.scala:733-734` waits for `ExpectNoMessageDefaultTimeout.dilated` (`pekko.test.expect-no-message-default = 100ms`, `testkit/src/main/resources/reference.conf:26`), not the remaining scope time. Write `let settings = spec.test_kit_settings(); spec.test_kit_mut().expect_no_message(settings.dilated(settings.expect_no_message_default_timeout()))` (the pattern documented on `TestProbe::expect_no_message`; do not add a zero-argument method to testkit). See the table below for the wait-time difference in case 4.

Time handling (`dilated` and CI jitter mitigation):

- Following upstream `FSMTimingSpec.scala`, dilate `StateMachine` delays (`800ms`, `500ms`, `100ms`, `1ms`: `FSMTimingSpec.scala:207, 210, 216, 226, 231, 239, 243, 266, 268`) with `TestKitSettings::dilated`. Do not dilate `StoppingActor`'s `when(Initial, 200.millis)` (`FSMTimingSpec.scala:295`), matching upstream.
- `FraktorSpec::within_range(min, max)` dilates only `max` and leaves `min` undilated (identical to upstream `TestKitBase.within(min, max)`).
- Timer firing uses Option C from §3.1 (the `#200`-style `Executor` deadline index, `Clock`, and `await_envelope` deadline truncation). Without a 1ms polling thread or cross-thread wakeup delay, CI jitter in real-time tests stays minimal. Do not replace real time with virtual time (`ManualScheduler`); real-time firing checks belong in the Spec, while deterministic boundary and ordering coverage belongs in the §5 PBT using `ActorSystem::set_clock`.

| # | Upstream case | Rust test name | Port / defer status and mapping details |
|:---:|:---|:---|:---|
| 1 | receive StateTimeout | `receives_a_state_timeout` | Port (§3.1). Transition to `TestStateTimeout` (`when_with_state_timeout` with 800ms dilated), then return to `Initial` on `StateTimeout`. Inside `within(2s)`, receive `Transition(fsm, TestStateTimeout, Initial)` within `within_range(500ms, 2s)`, then call `expect_no_message(spec.remaining())`. |
| 2 | cancel a StateTimeout | `cancels_a_state_timeout` | Port (§3.1). Immediately after entering `TestStateTimeout`, send `Cancel`, receive `Cancel` and `Transition(fsm, TestStateTimeout, Initial)` inside `within(1s)`, and call `expect_no_message(spec.remaining())`. Verifies that receiving an ordinary message cancels the state timer (I1). |
| 3 | cancel a StateTimeout when actor is stopped | `cancels_a_state_timeout_when_the_actor_is_stopped` | Port (§3.1). `StoppingActor` does not call `initialize()`, and in `when_with_state_timeout(Initial, Some(200ms), ...)` calls `context.stop(&context.self_ref()); Some(FsmState::stay())`. Preserves the upstream structure (`FSMTimingSpec.scala:292-300`) where `make_transition(stay())` arms the 200ms state timer and the immediately following `terminate` in `post_stop_with_context` (§11.3; after #357, `Executor` stop handling no longer clears FSM deadlines) cancels it. `test_actor` subscribes to `DeadLetter` and asserts `expect_no_message(spec.remaining())` inside `within(400ms)` (I4). |
| 4 | allow StateTimeout override | `allows_a_state_timeout_override` | Upstream disables the 800ms dilated state timer with `forMax(Duration.Inf)`. The first `within(400.millis)` sets the block deadline, while zero-argument `expectNoMessage()` waits for the default 100ms dilated (`FSMTimingSpec.scala:64-74,212-218`, `TestKit.scala:414-442,733-734`, `reference.conf:14,26`). The ported test passes `state_timeout * 2` to both `within` and `expect_no_message` (`fsm_timing_spec.rs:411-425`). At the default factor of 1, this waits about 1600ms, catching any erroneously armed 800ms timer transitioning to `Initial` before `Cancel`. This longer wait is a fraktor-specific regression check and is excluded from upstream compatibility evidence (#326). In the subsequent `within(1s)`, both send `Cancel` and receive `Cancel` followed by `Transition(fsm, TestStateTimeout, Initial)`. |
| 5 | receive single-shot timer | `receives_a_single_shot_timer` | Port (§3.1). Inside the state function, arm `view.start_single_timer("tester", Message::new(Tick), dilated(500ms))`. Inside `within(2s)`, receive `Tick` and `Transition(fsm, TestSingleTimer, Initial)` within `within_range(500ms, 1s)`, then run `expect_no_message` for the default duration (100ms dilated). |
| 6 | resubmit single-shot timer | `resubmits_a_single_shot_timer` | Port (§3.1). In `on_transition_with_view` for `Initial -> TestSingleTimerResubmit`, arm `view.start_single_timer("blah", Message::new(Tick), dilated(500ms))`, and on firing re-arm `"blah"` with `Tock`. Inside `within(2.5s)`, receive `Tick` within `within_range(500ms, 1s)`, then `Tock` and `Transition(fsm, TestSingleTimerResubmit, Initial)` within `within(1s)`, and finally `expect_no_message` for the default duration (100ms dilated). |
| 7 | correctly cancel a named timer | - (after #234 Stage 6 #257; §1.4) | Defer from this issue to a follow-up issue after #257. Upstream (`FSMTimingSpec.scala:237-251`) arms a 1ms timer `"hallo"` while handling `Tick`, then waits with `TestKit.awaitCond(context.asInstanceOf[ActorCell].mailbox.hasMessages, 1.second.dilated)` (`:240`) until the mark is queued in the mailbox before cancelling it. **That wait is the core observation; dropping it would test a different behavior.** Because an actor currently has no API to inspect its own mailbox (`mailbox.hasMessages`), this cannot be ported yet. Like case 8, do not mark it excluded or not_built; leave the ledger at `total: 10, ported: 8, passing: 8, status: unported` (no `verified_against`). Substitute checks (§5 P1 and §6 Quint) back correctness but do not count toward ledger totals (decisions 5 and 6 in `pr288-decisions.md`). **Current contents (2026-11-28):** the P1 file does not exist yet (#314; §10.2). Only Quint exists today, checking invariant `staleNamedNeverFires`, deterministic run `cancelledTimerQueuedMarkDroppedTest` (case 7 shape), and restart run `restartInstanceIdDropsOldMarksTest` (decision 6). |
| 8 | not get confused between named and state timers | - (after #234 Stage 6 #257; §1.4) | Defer from this issue to a follow-up issue after #257. Requires external `suspend` / `resume` and `mailbox.hasMessages`. Treat identically to case 7: do not mark excluded or not_built, and leave the ledger at `total: 10, ported: 8, passing: 8, status: unported` (no `verified_against`). Substitute checks (§5 P2 and §6 Quint) do not count toward ledger totals. **Current contents (2026-11-28):** the P2 file does not exist yet (#314; §10.2). Covered by two Quint runs (the upstream non-rearming shape and the rearming shape) plus invariant `currentGenStateMarkIsLive` (decision 5). |
| 9 | receive and cancel a repeated timer | `receives_and_cancels_a_repeated_timer` | Port (§3.1). Arm `view.start_timer_with_fixed_delay("tester", Message::new(Tick), dilated(100ms))`, receive 5 `Tick` messages counting down from data 4 via `FraktorSpec::receive_while` (2s, length 5), call `cancel_timer("tester")` at 0 to return to `Initial`, and receive `Transition(fsm, TestRepeatedTimer, Initial)` within `within(500ms)`. |
| 10 | notify unhandled messages | `notifies_unhandled_messages` | Port (§3.2, §3.5). Use `FraktorSpec::filter_events` (§3.5(a); because the block must call `spec.within` and `spec.test_kit_mut().expect_msg`, this is a method on `FraktorSpec` rather than an associated function on `EventFilter`) with two simultaneous `EventFilter::warning()` filters (`"unhandled event Tick in state TestUnhandled"` and `"unhandled event Unhandled(test) in state TestUnhandled"`, both with `with_source(fsm.path().to_string())` and `with_occurrences(1)`; §3.2(b) establishes that `with_source` matches `publish_warning`'s `log_source`, and any mismatch fails the `occurrences` assertion). Send `TestUnhandled` (transitioning to `TestUnhandled` outside `within`, `FSMTimingSpec.scala:149`), then inside `within(3s)` send `Message::with_display(Tick)` (unhandled by `TestUnhandled`), `SetHandler` (`FsmState::stay().with_unhandled(...)`), `Message::with_display(Tick)` (receiving `Unhandled(Tick)`), `Message::with_display(Unhandled("test"))`, and `Cancel` (`FsmState::goto(Initial).clear_unhandled()`), followed by `expect_msg(Transition(fsm, TestUnhandled, Initial))`. Upstream places `fsm ! TestUnhandled` outside `within` (`:149`) and `Tick` through receiving the transition inside `within(3.second)` (`:150-158`); preserve that exact order. |

### 1.3 Case mapping: ActorRefSpec (12 cases)

Implement the upstream actors (`ReplyActor`, `WorkerActor`, `SenderActor`, `OuterActor`, `InnerActor`, and their failing variants) as ordinary `Actor` implementations. Do not port HOCON `pekko.actor.allow-java-serialization = on` (`ActorRefSpec.scala:122-125`), which exists only for cases 3-5 (§2.3).

Current `fraktor-rs` actor creation model (`crates/actor/bundle/src/kernel/executor/executor_value.rs:1236-1330, 1591-1624`):

- `ActorSystem::actor_of` / `actor_of_named` and `ActorContext::actor_of` / `actor_of_with_strategy` are **asynchronous**: they return an `ActorRef` immediately and enqueue `SystemMessage::Create`.
- `Create` execution (`Executor::create_now`) runs the `Props` factory and `Actor::pre_start` under `UnwindCatcher`. If either panics, it raises `FailureKind::Initialization` (cause name `"ActorInitializationException"`), and the default supervisor strategy emits an `Error` log, stops the actor with `Directive::Stop`, and releases its name.
- **Calling `system.actor_of` (or `WeakActorSystem::spawn_child` / `try_spawn_child`) inside a `Props::new` closure panics on re-entrancy (`"already borrowed: re-entrant or concurrent use"`) because `Executor::lend` already holds the exclusive lock.** Therefore, nested creation during actor execution (such as spawning a child from `pre_start`) must use `context.actor_of` / `context.actor_of_with_strategy`. `WeakActorSystem` has no `try_actor_of` method (`weak_actor_system.rs:77, 112` provide `spawn_child` / `try_spawn_child`).
- **Outer and inner supervision structure (case 1):** In upstream `ActorRefSpec.scala:148-149`, `import system.actorOf` creates both outer and inner actors as children of `/user` (siblings). Upstream calls `system.actorOf(Props(...))` while processing the outer `Props` creator, enqueueing the inner `Create` at that point (the inner `Create` is not placed ahead of everything else). In Rust, the outer factory cannot call `system.actor_of` due to the re-entrancy panic above. Instead, **the test body creates the inner actor first via `system.actor_of_named`, captures that reference in the outer factory, and then creates the outer actor via `system.actor_of_named`**. Both remain children of `/user`, and each failure occurs independently during its `/user` `Create` handling. Enqueue order differs from upstream, but `occurrences` counting is unaffected because each `Create` failure is independent.
  - Do not use the H4 review suggestion of spawning the nested child inside `pre_start` for case 1. If inner is a child of outer created in `pre_start`, outer's failure suspends outer, causing inner's failure to be held in `entry.held` and discarded when outer stops (`executor_value.rs:2901-2916`). When both fail, `occurrences = 2` would drop to 1 and the supervision tree would diverge from upstream.
- **Use nested creation in `pre_start` only when the parent does not fail:** case 12 (`context.actorOf` in `ActorRefSpec.scala:466-473`) and illustrative parents in `ActorRefSpec`. Cases 6 and 7 (`ActorRefSpec.scala:367-377`, `:379-388`) call **`system.actorOf` in the constructor** upstream (making inner a sibling under `/user`), so like case 1 the test body creates `nested` / `inner` first and passes the reference to the outer factory. Since the parent does not fail, there is no reason to use `pre_start`.

| # | Upstream case | Rust test name | Port / exclude status and mapping details |
|:---:|:---|:---|:---|
| 1 | not allow Actors to be created outside of an actorOf | `does_not_allow_actors_to_be_created_outside_of_an_actor_of` | Port (see §1.3.1 for all 13 subcases; **do not implement the `ActorCell.contextStack` prohibition on direct `new Actor`** per owner decision 4 in §1.5). Run all subcases sequentially in one `FraktorSpec` in the upstream order. |
| 2 | insert its path in a ActorInitializationException | `inserts_its_path_in_an_actor_initialization_exception` | Port (§3.4, §3.5). Spawn an actor whose factory panics via `system.actor_of_named(props, "failingActor")`, wrapped in `EventFilter::typed("ActorInitializationException").contains("/user/failingActor:").with_occurrences(1).intercept(spec.system_mut(), ...)` (only one filter is needed, so existing `EventFilter::intercept` taking `&mut ActorSystem` suffices). As upstream, this substring matches the cause message (`"pekko://ActorRefSpec/user/failingActor: exception during creation, root cause message: [...]"`). Port upstream `intercept[java.lang.IllegalStateException]` (`:279-283`, propagating via `Promise` to the caller) using `promise_intercept` from §1.3.1 (M4). Since the root cause has no message (`throw new IllegalStateException`, `:282`), assert that the received panic text is empty. |
| 3 | be serializable using Java Serialization on local node | - | **Exclude (owner decision: defer until serialization design; §1.5 decision 1).** Specific to Java Serialization. |
| 4 | throw an exception on deserialize if no system in scope | - | **Exclude (owner decision: defer until serialization design; §1.5 decision 2).** Specific to `JavaSerializer.currentSystem`. |
| 5 | return EmptyLocalActorRef on deserialize if not present in actor hierarchy (and remoting is not enabled) | `returns_an_empty_local_actor_ref_for_a_path_that_is_not_in_the_hierarchy` | Port the core case (defer byte-array round-trip **until serialization design; §1.5 decision 3**). Create `ReplyActor` named `"non-existing"`, stop it with `PoisonPill` and confirm termination (`watch` + `expect_msg_terminated`), then resolve its path string via `ActorPath::from_string` -> `system.resolve_actor_ref` and verify all 4 `EmptyLocalActorRef` properties: (1) `resolved.path() == stopped.path()`, (2) `system.is_actor_terminated(&resolved) == true`, (3) sending a message yields no reply and emits a `DeadLetter` with `recipient.path() == resolved.path()` (subscription path in §1.3.2), and (4) `watch(&resolved)` immediately delivers `Terminated { existence_confirmed: false, .. }` (`ActorRefSpec.scala:341-365`). Map upstream `==` (`:363`) to the `(id, generation)` equality rule (I8) and count the 4 checks above (decision 3 in `pr288-decisions.md`). Upstream equality compares path and uid (`ActorRef.scala:181-183`), so path equality (1) is the closest equivalent. |
| 6 | support nested actorOfs | `supports_nested_actor_ofs` | Port (preserving structure). Upstream (`ActorRefSpec.scala:367-377`) calls `system.actorOf` (parent `/user`) inside the constructor. The test body creates `nested` via `system.actor_of` first and passes its reference to the outer factory (same sibling structure under `/user` as in §1.3). Outer replies with `nested` to any message. Assert via `ask` that the returned `nested` differs from `a` (`a != nested`). **Port in this issue; do not defer to Stage 7b or a follow-up** (none of the 6 decisions in `pr288-decisions.md` defer ActorRefSpec case 6; only cases 3-5 byte serialization and FSMTimingSpec cases 7-8 are deferred). |
| 7 | support advanced nested actorOfs | `supports_advanced_nested_actor_ofs` | Port (preserving structure). Upstream (`ActorRefSpec.scala:379-388`) uses `OuterActor(system.actorOf(Props(new InnerActor)))`, so as in case 6 the test body creates `inner` as a child of `/user` first and passes it to the outer factory. `OuterActor` forwards to `InnerActor` via `ActorRef::forward(&inner, message, context)` (`actor_ref_value.rs:101`; `ActorContext::forward` is `pub(crate)`, so use `ActorRef::forward`), and `ask` asserts `"innerself"` (`!= a`), `a` (`== a`), `"self"` (`== a`), and `"msg"` (`== "msg"`). |
| 8 | support reply via sender | `supports_reply_via_sender` | Port. `SenderActor` runs two rounds (`"complex"` / `"simple"` and `"complex2"` / `"simple"`), verifying that replies from `ReplyActor` and `WorkerActor` (sleeping `1s` dilated via `TestKitSettings::dilated`) satisfy `TestLatch(4)` in both rounds, then calls `system.stop`. |
| 9 | support actorOfs where the class of the actor isn't public | `supports_actor_ofs_where_the_type_of_the_actor_is_not_public` | Port (adapted per correspondence table §2.3). Place a private actor type inside a private module `mod non_public` in the test file, construct it via a public `create_props() -> Props` function passed to `system.actor_of`, send `"pigdog"`, assert the same string is returned, and call `system.stop`. |
| 10 | stop when sent a poison pill | `stops_when_sent_a_poison_pill` | Port. Send `ask(5)` and `ask(0)` followed by `"PoisonPill"` (or constant), verify both `"five"` and `"null"` replies arrive before termination using `watch` + `TestKit::expect_msg_terminated` (or `TestProbe::expect_msg_terminated_within`). |
| 11 | restart when Kill:ed | `restarts_when_killed` | Port. Match upstream `filterException[ActorKilledException]` (`ActorRefSpec.scala:442-463`, `testkit/package.scala:50-51`) with `EventFilter::typed("ActorKilledException").intercept(spec.system_mut(), ...)` (single filter, so existing `EventFilter::intercept` works; waiting on `TestLatch` inside the block does not touch `spec.system_mut()`, avoiding borrow conflicts). A parent with `OneForOneStrategy(max_nr_of_retries = 2, within = 1s)` supervises a child; send `Kill` to the child and assert its `pre_restart` and `post_restart` satisfy `TestLatch(2)` within 5s. |
| 12 | be able to check for existence of children | `can_check_for_the_existence_of_children` | Port (§3.3). Parent `"parent"` creates child `"child"` in `pre_start` and replies with `context.child(name).is_some()` for any received name. Assert `ask("child") == true` and `ask("whatnot") == false`. |

### 1.3.2 Receiving `DeadLetter` from tests (case 5 property 3)

Case 5 property 3 checks that sending a message produces no reply and emits a `DeadLetter`, which had been omitted from an earlier draft (flagged in cross-check). The API already exists and can be written as follows (matching `crates/actor/bundle/tests/function_ref_spec.rs:265` and `actor_with_bounded_stash_spec.rs:143`):

```rust
// ActorRefSpec case 5 (crates/actor/bundle/tests/actor_ref_spec.rs)
let test_actor = spec.test_actor();                       // FraktorSpec::test_actor(&self) -> ActorRef
spec.system().event_stream()
  .subscribe(Some(test_actor.clone()), EventClass::of::<DeadLetter>())   // Pekko's eventStream.subscribe(testActor, classOf[DeadLetter])
  .expect("subscribe to DeadLetter");
// ... stop `stopped` with PoisonPill, then resolve `resolved` ...
resolved.tell("hallo", test_actor.clone());
let dead = spec.expect_msg_type::<DeadLetter>();          // TestKit's expectMsgType[DeadLetter]
assert_eq!(dead.recipient().path(), resolved.path());     // Recipient is the resolved ref (DeadLetter::recipient() -> &ActorRef, dead_letter.rs:63)
```

- `FraktorSpec::system()` (`fraktor_spec.rs:106`) returns `&ActorSystem`, so subscriptions can be attached before or after `system_mut()` calls. Subscribing by type with `EventClass::of::<DeadLetter>()` (`event_class.rs:39`) matches upstream `classOf[DeadLetter]`. `FraktorSpec::expect_msg_type::<DeadLetter>()` (`fraktor_spec.rs:151`) delegates directly to `TestKit::expect_msg_type` (`test_kit_value.rs:196`). `DeadLetter` provides `message()`, `sender()`, and `recipient()` (`dead_letter.rs:53,58,63`).
- Assert that **`DeadLetter::recipient().path()` equals `resolved.path()`**. Verify the remainder of property 3 (no reply) by calling `spec.test_kit_mut().expect_no_message(spec.remaining())` afterward.
- Because this API already exists (used in 6 places such as `function_ref_model_test.rs:227`), write the assertion rather than skipping it.

### 1.3.1 ActorRefSpec case 1: 13 subcases

The upstream subcases verify two properties at once:

- **Property not reproducible in Rust:** `trait Actor`'s constructor inspects `ActorCell.contextStack` (`Actor.scala:500-506`, `ActorCell.scala:640-659`) and rejects any `Actor` constructed directly with `new` outside `actorOf` by throwing `ActorInitializationException`. Subcase 1 tests only this. In subcases 2-12, every `Failing*` failure also stems from `val fail = new InnerActor` inside a constructor (`ActorRefSpec.scala:89, 98, 109, 118`) or a second `new` inside a creator (`:259`). In Rust, `Actor` is a trait implemented on ordinary structs, so constructing a struct value invokes neither a cell nor a stack check. Do not implement this property (owner decision 4 in §1.5). The safety invariant Pekko protects (an actor without context cannot run) holds in Rust because an actor can only run through `actor_of`.
- **Properties reproducible in Rust:** each actor that fails initialization emits one `ActorInitializationException` error log (`occurrences = 1` or `2`), the root cause message is preserved in that log (subcase 13), **the failure itself reaches the caller** (upstream `promiseIntercept` / `wrap`), and the system remains healthy afterward so subsequent actor creation succeeds (`contextStackMustBeEmpty()`).

Mapping: replace the failure trigger (direct `new`) with a **panic inside the `Props` factory** (owner decision 4 in `pr288-decisions.md`; precedent: `classOf` -> closure). Use upstream's `contextStack` message (`Actor.scala:502-504`, `"You cannot create an instance of [...] explicitly using the constructor (new). ..."`) as a test constant. Because Rust has no inheritance, `FailingOuterActor` / `FailingInheritingOuterActor` and `FailingInnerActor` / `FailingInheritingInnerActor` share the same shape. Construct inner and outer actors according to the sibling supervision structure in §1.3, wrapping each subcase in `EventFilter::typed("ActorInitializationException").with_occurrences(n).intercept(spec.system_mut(), ...)`.

**Propagating failures to the caller (porting upstream `Promise`):** upstream uses `promiseIntercept(f)(to)` (`ActorRefSpec.scala:128-137`) to catch exceptions inside the creator and fail a `Promise`, while `wrap` (`:139-144`) awaits and rethrows on the test thread via `Await.result`. Because Pekko's `actorOf` also returns an `ActorRef` immediately, the caller cannot receive the creation failure directly upstream either, and upstream bridges that gap with `Promise`. Do the same in Rust:

```rust
// crates/actor/bundle/tests/actor_ref_spec.rs (test helper)
fn promise_intercept(tx: std::sync::mpsc::Sender<String>, make: impl FnOnce() -> Props) -> Props {
  // Upstream promiseIntercept: catch failure inside creator, send it, and rethrow.
  // The resumed panic reaches Create handling (executor_value.rs:1605-1624) unchanged,
  // keeping error log counts and Terminated behavior identical.
  Props::new(move || {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(make)) {
      | Ok(props) => {
        let _ = tx.send(String::new());
        props
      },
      | Err(payload) => {
        let text = panic_text(&payload); // extract &str / String
        let _ = tx.send(text.clone());
        std::panic::resume_unwind(payload)
      },
    }
  })
}
```

- `FraktorSpec` installs `UnwindCatcher` (`fraktor_spec.rs:87`), so the panic rethrown by `resume_unwind` reaches `Create` failure handling. Error log counts, `Terminated`, and name release behave identically to a direct panic.
- After `spec.system_mut().run_until_idle()`, the test reads `rx.recv_timeout(..)` and verifies that a failure arrived (non-empty text, or exact message match in subcase 13 and case 2).
- In subcase 2 (nested inside the outer creator), upstream passes `Promise` to the nested anonymous actor (`wrap(result => ...)` at `:158` binds `result`, used by `promiseIntercept(...)(result)` at `:160`; `:158-162` is one expression). In Rust, the outer factory sends directly.
- **Delivered failure type:** in subcases 2-12, the caller receives the factory panic rather than `ActorInitializationException`. That difference is covered by decision 4 ("map constructor failure to a panic inside the factory"). Everything else (delivery itself) matches upstream and is counted without further approval.

| Subcase | Upstream lines | Upstream shape | Upstream `occurrences` | Upstream `Promise` target | Rust shape |
|:---:|:---|:---|:---:|:---|:---|
| 1 | `:150-152` | `new Actor` outside `actorOf` | (no filter) | None | **Not built** (owner decision 4 in §1.5) |
| 2 | `:156-166` | `new Actor` inside outer constructor | 1 | Nested anonymous actor (`wrap(result => actorOf(Props(new Actor { val nested = promiseIntercept(...)(result) ... })))`, `:158-162`; `result` bound by `wrap` at `:158`) | Outer factory panics inside `promise_intercept`; inner is not created. Assert failure arrives. |
| 3 | `:168-175` | `FailingOuterActor(actorOf(InnerActor))` | 1 | Outer (`:171`) | Inner succeeds, outer factory panics. Assert failure arrives. |
| 4 | `:177-184` | `OuterActor(actorOf(FailingInnerActor))` | 1 | Inner (`:180`) | Inner factory panics, outer succeeds. Assert failure arrives. |
| 5 | `:186-193` | `FailingInheritingOuterActor(actorOf(InnerActor))` | 1 | Outer (`:189`) | Same shape as subcase 3. |
| 6 | `:195-203` | `FailingOuterActor(actorOf(FailingInheritingInnerActor))` | 2 | Inner (`:199`) | Both inner and outer factories panic. Assert failures arrive. |
| 7 | `:205-213` | `FailingInheritingOuterActor(actorOf(FailingInheritingInnerActor))` | 2 | Inner (`:209`) | Same shape as subcase 6. |
| 8 | `:215-223` | `FailingInheritingOuterActor(actorOf(FailingInnerActor))` | 2 | Inner (`:219`) | Same shape as subcase 6. |
| 9 | `:225-234` | `OuterActor(actorOf(new InnerActor { val a = new InnerActor }))` | 1 | Inner body (`:229`) | Same shape as subcase 4. Assert failure arrives. |
| 10 | `:236-244` | Identical to subcase 6 (upstream duplicate) | 2 | Inner (`:240`) | Same shape as subcase 6 (keep duplicate to match upstream). |
| 11 | `:246-253` | `OuterActor(actorOf(FailingInheritingInnerActor))` | 1 | Inner (`:249`) | Same shape as subcase 4. Assert failure arrives. |
| 12 | `:255-263` | `OuterActor(actorOf({ new InnerActor; new InnerActor }))` | 1 | Inner body (`:259`) | Same shape as subcase 4 (second `new` fails). Assert failure arrives. |
| 13 | `:265-274` | `OuterActor(actorOf(throw new IllegalStateException("Ur state be b0rked")))` | 1 | Inner body (`:268-270`) | Inner factory runs `panic!("Ur state be b0rked")`. Filter with `with_message("Ur state be b0rked")`. Since upstream `logFailure` logs the root cause `getMessage` verbatim (§3.4), an exact match verifies upstream `getMessage should ===("Ur state be b0rked")`. Also assert the delivered panic text equals `"Ur state be b0rked"` (`:271`). |

After each subcase, verify the following in place of upstream `intercept[ActorInitializationException]` and `contextStackMustBeEmpty()`:

- **Failure reached the caller:** `promise_intercept`'s receiver got non-empty text (exact match for subcase 13 and case 2).
- **Failed actor was stopped by supervision:** `watch` before creation and receive `Terminated` via `expect_msg_terminated`. Non-failing siblings (inner in subcase 3, outer in subcase 4, etc.) stay alive (`system.is_actor_terminated(&r) == false`).
- **Name was released:** a healthy actor (`ReplyActor`) can be recreated with the same name via `system.actor_of_named` and answers `ask`. This stands in for upstream `contextStackMustBeEmpty()` (`:154`).

**Verification against `main` and upstream (#427, `main` `c3641762` and Pekko v2.0.0, 2026-12-06):** all upstream line numbers in this section and the table above match `ActorRefSpec.scala`, `Actor.scala:500-506`, and `ActorCell.scala:640-659` (fixed a typo where the second `new` was cited as `:257` instead of `:259`). The ported test (`does_not_allow_actors_to_be_created_outside_of_an_actor_of` in `crates/actor/bundle/tests/actor_ref_spec.rs`) runs subcases 2-13. Its structure differs from this section and §1.3 mainly in the following details, while checking the same invariants (per-path failure count, caller delivery, termination, and name release):

- In subcases 3-12, outer actors are created under `/user` without holding a reference to inner (`make_case_actor`; non-failing actors use `ReplyActor`). Only subcase 13 passes inner's reference to outer (`forwarding_outer_props`).
- Identical subcases 6, 7, 8, and 10 run together first, so subcase 9 runs after 10 (different order from upstream, but every subcase is independent).
- `promise_intercept` takes an actor-building function rather than `Props` and wraps the created actor (`promise_intercept<F, A>` and `InterceptedActor` in `actor_ref_spec.rs`).
- Counts use `EventSinkRegistry`'s `arm` / `matched` instead of `EventFilter::intercept`, and an `Error` subscription additionally checks 1 error per failing actor path and 0 for non-failing actors (`check_initialization_case`).
- `Terminated` is collected alongside `Error` via `receive_while` instead of `expect_msg_terminated` because their relative order is not fixed.

Production line numbers in this section (`executor_value.rs:1605-1624`, `fraktor_spec.rs:87`) refer to `53014ed`. On `main` `c3641762`, `Create` catching lives in `create_now` in `crates/actor/kernel/src/kernel/executor/executor_value.rs:5521`, and `UnwindCatcher` lives at `crates/actor-testkit/bundle/src/fraktorspec/fraktor_spec.rs:140`.

### 1.4 Cases depending on `#234` Stage 6 (`#257`): FSMTimingSpec cases 7 and 8

> **Both cases are ported since #2486.** A named timer reaches the mailbox while the state function still runs, as in Pekko, because the machine reserves it on the system's scheduler itself. The ports run on threads and keep the waits of the original. The test looks into the message queue that it gives the machine through `MessageQueueFactory`, and it suspends the machine by letting the parent fail and the supervisor answer `Resume`. Both ways are public API, so no mailbox inspection API was needed. The rest of this section, decisions 5 and 6 in §1.5, and the rows of the two cases in §1.2 record why they waited.

Per decisions 5 and 6 in `pr288-decisions.md`, **both** FSMTimingSpec case 7 and case 8 are deferred until after `#257`, using the same policy for both:

- **Case 8** (`FSMTimingSpec.scala:115-129`, `:262-277`): suspends the FSM externally while both a named timer (1ms) and a state timer (`forMax(1ms)`) expire and enqueue into the mailbox; after `resume`, named timer `Tock` is processed first, cancels the state timer, and the stale `StateTimeout` mark arriving next is dropped. External `suspend` / `resume` and `mailbox.hasMessages` inspection belong to [Issue #234](https://github.com/fraktor-io/fraktor-rs/issues/234) Stage 6 ([Issue #257](https://github.com/fraktor-io/fraktor-rs/issues/257)).
- **Case 7** (`FSMTimingSpec.scala:102-113`, `:237-251`): arms a 1ms timer `"hallo"` and waits with `TestKit.awaitCond(context.asInstanceOf[ActorCell].mailbox.hasMessages, 1.second.dilated)` (`:240`) for the mark to reach the mailbox before cancelling it. Because that wait is the core observation, dropping it would test a different behavior. Like case 8, it lacks a mailbox inspection API.
- Generation separation itself enters the kernel via [PR #275](https://github.com/fraktor-io/fraktor-rs/pull/275) and §3.1 of this design (separating `state_generation` and `named_timer_generation`).
- Do not place cases 7 and 8 in `cases.excluded` or `cases.not_built`. Leave the ledger's `FSMTimingSpec` node at `status: unported`, `cases.total: 10, ported: 8, passing: 8`, with no `verified_against`, and **open a follow-up issue to port cases 7 and 8 after `#257` lands** (matching `LocalActorRefProviderSpec` in [Issue #194](https://github.com/fraktor-io/fraktor-rs/issues/194) / follow-up [Issue #265](https://github.com/fraktor-io/fraktor-rs/issues/265) and `ReceiveTimeoutSpec` case 9 in [Issue #200](https://github.com/fraktor-io/fraktor-rs/issues/200)). Note in the follow-up issue that they return to the count in `#257`.
- Substitute checks (§5 P1 and P2, §6 Quint `staleNamedNeverFires`, `currentGenStateMarkIsLive`, and deterministic runs; see decisions 5 and 6 for current contents) verify generation separation and stale-mark dropping while waiting for `#257`, but **do not count as ports of cases 7 and 8**.
- The remaining 20 cases do not depend on `#234` Stage 6.

### 1.5 Decisions (items not built or deferred; owner rulings)

Following the escalation criteria in `docs/guides/porting-rules.md` (port directly whenever Pekko semantics can be reproduced; escalate only when Rust cannot reproduce the behavior and a case must be excluded or weakened), 6 items were escalated to reviewers and the owner. **All 6 have rulings** (`pr288-decisions.md`). Below are the rulings and their upstream/codebase evidence. The ledger is not edited in this design stage.

| Item | Ruling | Reflected in |
|:---:|:---|:---|
| 1, 2, and 3 byte round-trip (serialization parts of ActorRefSpec cases 3, 4, and 5) | **Defer until serialization design.** Treat like #190 Group 7 and omit from counts for now. Design together with `PrimitivesSerializationSpec` in the serialization stage. | §1.3 (exclude cases 3 and 4; defer byte round-trip in case 5 while porting its 4 properties), §8 |
| 3 `==` (`EmptyLocalActorRef` equality) | **Map to `(id, generation)` equality and count the 4 substitute checks.** | §1.3 case 5, §4 I8 |
| 4 subcases 2-12 | **Count them.** Map constructor failures to panics inside the factory (owner-approved precedent: `classOf` -> closure question 2). | §1.3.1 |
| 4 subcase 1 (`ActorRefSpec.scala:150-152`, rejecting direct `new Actor` outside `actorOf`) | **Not built** (JVM-specific exclusion; category: "target does not exist in Rust (language difference)"). | §1.3.1 subcase 1, §8 ledger |
| 5 and 6 (FSMTimingSpec case 8, and omitting the mailbox wait in case 7) | **Defer until after `#257`.** Return to counts once `#257` lands. Document the return stage in both the ledger and PR body. | §1.2 cases 7 and 8, §1.4, §8 ledger |

- Rationale for not building subcase 1 (from ruling): the invariant Pekko enforces (an actor without context cannot run) holds in Rust because an actor can only run via `actor_of`. Enforcing failure at construction time would change how every actor is written.
- **Delivered failure type** (subcases 2-12 delivering a factory panic instead of `ActorInitializationException`) is covered by decision 4 ("map constructor failure to a panic inside the factory"). **Delivery itself matches upstream per M4.**
- **ActorRefSpec case 6 (`support nested actorOfs`) is ported in this issue (not part of the rulings).** None of the 6 rulings in `pr288-decisions.md` defer case 6 (only cases 3-5 byte serialization and FSMTimingSpec cases 7-8 are deferred). With no decision or record deferring it to Stage 7b, §1.3 ("port") stands, using the sibling `/user` structure from §1.3.

#### Decision 1: Defer ActorRefSpec case 3 (`be serializable using Java Serialization on local node`) until serialization design

- **Upstream lines:** `actor-tests/src/test/scala/org/apache/pekko/actor/ActorRefSpec.scala:288-317`
- **Why it cannot be built:** tests JVM-specific `java.io.ObjectOutputStream` / `ObjectInputStream` and `JavaSerializer` (`ActorRef.writeReplace` -> `SerializedActorRef` -> `readResolve`), which have no Rust counterpart.
- **Upstream serialization path survey (verified via grep):**
  - `actor-tests/src/test/scala/org/apache/pekko/serialization/PrimitivesSerializationSpec.scala`: **0** tests for `ActorRef`, `SerializedActorRef`, or `serializedActorPath` (only `Long`/`Int`/`Boolean`/`String`/`ByteString` primitives).
  - `actor-tests/src/test/scala/org/apache/pekko/serialization/SerializeSpec.scala:520-537`: has `"serialize DeadLetterActorRef"`, which is also JVM-specific `ObjectOutputStream` / `ObjectInputStream` + `JavaSerializer.currentSystem.withValue`, not a non-Java local `ActorRef` path.
  - `remote/src/test/scala/org/apache/pekko/remote/serialization/MiscMessageSerializerSpec.scala:91, 112, 152-160` and `SerializationTransportInformationSpec.scala:39-40, 63-64, 115`: protobuf-based `MiscMessageSerializer` and `Serialization.serializedActorPath` tests live in `pekko-remote`, outside `actor-tests` (`pekko-actor`).
  - Upstream `actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:445-462` shows `SerializedActorRef` simply stores the `Serialization.serializedActorPath(actorRef)` string and calls `provider.resolveActorRef(path)` in `readResolve`.
- **What Rust verifies instead:** the non-JVM core of `SerializedActorRef` (resolving via path string `ref.path().to_string()` -> `ActorPath::from_string` -> `ActorSystem::resolve_actor_ref` returns the same live `ActorRef`) is already tested in `crates/actor/bundle/tests/local_actor_ref_provider_spec.rs:92-95` and `crates/actor/bundle/src/kernel/actor_ref/actor_ref_value_test.rs`.
- **Handling:** omit from this issue's count and restore during serialization design. Keep it unported in the ledger with a note to revisit once serialization lands (precedent: `FunctionRefSpec` "not be found" Java serialization exclusion, `ledger/nodes.yaml:3008-3011`).

#### Decision 2: Defer ActorRefSpec case 4 (`throw an exception on deserialize if no system in scope`) until serialization design

- **Upstream lines:** `actor-tests/src/test/scala/org/apache/pekko/actor/ActorRefSpec.scala:319-339`
- **Why it cannot be built:** JVM-specific test verifying `IllegalStateException` when calling `ObjectInputStream.readObject` without setting thread-local `JavaSerializer.currentSystem` (`DynamicVariable`). Rust's `ActorSystem::resolve_actor_ref(&self, path: &ActorPath)` requires `&ActorSystem` in the type signature, making resolution without a system in scope unrepresentable.
- **What Rust verifies instead:** statically excluded by the type system (no dynamic substitute test).
- **Handling:** defer until serialization design with the same note as case 3.

#### Decision 3: Defer case 5 byte round-trip until serialization design and map `EmptyLocalActorRef` equality to `(id, generation)`

- **Upstream lines:** `actor-tests/src/test/scala/org/apache/pekko/actor/ActorRefSpec.scala:341-365` (byte round-trip at `:344-354, 361-363`; `EmptyLocalActorRef` `===` comparison at `:363`)
- **Why it cannot be built:** `ObjectOutputStream` / `ObjectInputStream` byte serialization of `SerializedActorRef` is JVM-specific. Comparing resolved references with `==` conflicts with `fraktor-rs`'s ownership model where `ActorRef` equality is `(id, generation)` (I8) and each resolution of a non-existent path allocates a new id.
- **What Rust verifies instead:** port the core case and check all 4 observable behaviors of `EmptyLocalActorRef` on the ref resolved from stopped `"non-existing"` via `ActorPath::from_string` -> `ActorSystem::resolve_actor_ref`: (1) `path` matches, (2) `is_actor_terminated == true`, (3) sending a message produces no reply and emits a `DeadLetter` with `recipient.path() == ref.path()`, and (4) `watch` immediately returns `Terminated(existence_confirmed = false)`.
- **Handling:** defer byte round-trip (`:344-354, 361-363`) to serialization design like decisions 1 and 2; map `==` (`:363`) to `(id, generation)` equality and count the 4 checks above. Since upstream equality compares path and uid (`ActorRef.scala:181-183`), property (1) is the closest equivalent.

#### Decision 4: Subcases for prohibiting direct `new Actor` (`ActorCell.contextStack`) in ActorRefSpec case 1

- **Upstream lines:** `actor-tests/src/test/scala/org/apache/pekko/actor/ActorRefSpec.scala:148-263` (subcase 1 at `:150-152`, subcases 2-12 at `:156-263`; core check is `ThreadLocal` `contextStack` in `Actor.scala:500-506` and `ActorCell.scala:374-376, 640-659`)
- **Why it cannot be built:** Pekko's `trait Actor` constructor inspects `ActorCell.contextStack`, rejecting both `new Actor` outside `actorOf` (subcase 1) and direct `new` of another `Actor` inside a constructor (subcases 2-12: `val fail = new InnerActor` in `FailingOuterActor` / `FailingInnerActor`, and `{ new InnerActor; new InnerActor }`) with `ActorInitializationException`. In Rust, `Actor` is a trait on plain structs; constructing a struct creates neither a cell nor a self-ref and cannot install a constructor hook like `contextStack`.
- **What Rust verifies instead:** do not build subcase 1 (ruling). For subcases 2-12, replace the failure trigger (direct `new`) with a panic in the `Props` factory and port everything else faithfully (§1.3.1 table): (1) each failing actor logs `ActorInitializationException` and is stopped by supervision (`Terminated`), (2) outer-only and inner-only failures produce `occurrences = 1` while dual failures (subcases 6, 7, 8, 10) produce `occurrences = 2`, (3) subcase 13 preserves root cause `"Ur state be b0rked"` verbatim in the log message, (4) **the failure reaches the caller (`promise_intercept`, M4)**, and (5) after failure, a healthy actor can be created under the same name and replies (`contextStackMustBeEmpty()` equivalent).
- **Substitute failure type:** subcases 2-12 deliver the factory panic rather than `ActorInitializationException`, which falls under the ruling "map constructor failure to a panic inside the factory". Everything else matches upstream, leaving no open escalations.

#### Decision 5: Defer FSMTimingSpec case 8 until after `#234` Stage 6 (`#257`)

- **Upstream lines:** `actor-tests/src/test/scala/org/apache/pekko/actor/FSMTimingSpec.scala:115-129`, `:262-277`
- **Why it cannot be ported now:** external `ActorRefWithCell.suspend()` / `resume()` and `mailbox.hasMessages` inspection are not implemented yet; they belong to [Issue #234](https://github.com/fraktor-io/fraktor-rs/issues/234) Stage 6 ([Issue #257](https://github.com/fraktor-io/fraktor-rs/issues/257)).
- **Ruling and handling:** defer until after `#257`, then restore and count once `#257` lands. Do not mark excluded or not_built; leave the ledger at `cases.total: 10, ported: 8, passing: 8, status: unported` and port in a follow-up issue after `#257` (§1.4).
- **Substitute evidence:** verify state timer cancellation on named timer receipt and generation separation early via unit tests, PBT (P1 and P2 using manual clock `ActorSystem::set_clock` to reproduce mailbox queuing deterministically), and Quint (`crates/actor/kernel/specs/interface/fsm_timing_contract.qnt`). This is supporting evidence only and does not count as porting case 8.
- **Current evidence contents (#341, 2026-11-28):** P1 and P2 files do not exist yet (#314; §10 handoff). Only Quint exists today, covering case 8 via two deterministic runs (`namedTimerMarkCancelsStateTimerTest` for the upstream non-rearming shape, `namedMarkRearmDropsOldStateMarkTest` for the rearming shape) and invariant `currentGenStateMarkIsLive` inspecting queued marks. Mutant M05 (forgetting to bump generation on a named mark) fails all three (§6.5). The prior version caught it only probabilistically (0.02-0.03% per trace). Even with the production guard at `fsm.rs:965` (mutant G1M05), the invariant and both runs catch M05, though the upstream-shape run fails via `invariant` in `.expect` (`currentGenStateMarkIsLive`) because the guard drops the stale mark before acceptance.

#### Decision 6: Defer FSMTimingSpec case 7 until after `#257` as well

- **Upstream lines:** `actor-tests/src/test/scala/org/apache/pekko/actor/FSMTimingSpec.scala:102-113` (test body), `:237-251` (`when(TestCancelTimer)`, mailbox wait at `:240`: `TestKit.awaitCond(context.asInstanceOf[ActorCell].mailbox.hasMessages, 1.second.dilated)`)
- **Why it cannot be built in the same shape:** upstream arms a 1ms timer inside the state function and waits until its mark enters the mailbox before calling `cancelTimer`. `fraktor-rs` has no API for an actor to inspect its own mailbox (`mailbox.hasMessages` belongs to #257, same as case 8).
- **Ruling and handling:** porting without the wait would never exercise dropping an already-queued mark (under Option C, deadline checks run at `run_one` / `run_until_idle` boundaries and around `await_envelope`, so no mark enters the mailbox while a state function is executing), changing what is verified. Defer until after `#257` like case 8. Ledger remains `ported: 8, passing: 8` (§1.2, §1.4).
- **Substitute evidence:** verify that stale queued marks are dropped after cancellation, replacement, or restart via §5 P1's deterministic sequence (advancing the manual clock so the mark queues before `Cancel` runs) and §6 Quint (`staleNamedNeverFires`). Supporting evidence only; does not count as porting case 7.
- **Current evidence contents (2026-11-28):** P1 file does not exist yet (#314). Quint covers this with invariant `staleNamedNeverFires`, deterministic case-7 run `cancelledTimerQueuedMarkDroppedTest` (mark queued, cancelled, re-armed under same name, stale mark delivered), and restart run `restartInstanceIdDropsOldMarksTest` (§6.3).

## 2. Current state of fraktor-rs (as of `main` `53014ed`)

Verified directly against `main` (`53014ed`), which already includes [PR #275](https://github.com/fraktor-io/fraktor-rs/pull/275) (#181) and [PR #283](https://github.com/fraktor-io/fraktor-rs/pull/283) (#200 `ReceiveTimeoutSpec`).

### 2.1 FSM, timers, and TestKit

| Upstream component | Current state in fraktor-rs (verified in code) |
|:---|:---|
| `FSM` state transitions (`goto`, `stay`, `using`, `replying`, notifications, subscriptions) | Present (`crates/actor/bundle/src/kernel/actor/fsm.rs`, `fsm_state.rs`, `fsm_view.rs`). `Fsm<S, D>` bounds are `S: Clone + PartialEq + Send + Sync + 'static` with no `Display`/`Debug` bound. `FsmView<S>` is annotated in 27 places across 9 files. |
| FSM timer table, generations, and state timer slot | **Only exists under `#[cfg(feature = "test-support")]`** (`fsm.rs:106-111`, `test_support/fsm_handle.rs`, `test_support/fsm_control.rs`). Generation counters live on `FsmHandle`, so normal machines (without a handle) have neither a timer table nor a state timer. `FsmControl` also mixes test controls with firing marks (`TimerMark` / `StateTimeoutMark`). |
| Per-state timeouts (`when(state, stateTimeout = ...)`) and `forMax` | Missing. Furthermore, `fsm.rs:587-590` skips `make_transition` when `apply_event` returns `None` (unhandled), so the default `stateTimeout` is not re-armed after an unhandled event. |
| Timer operations from `onTransition` | Missing. `Fsm::on_transition` (`fsm.rs:221`) and `on_transition_with_data` (`fsm.rs:239`) do not receive `&FsmView`. |
| Timer operations (`startSingleTimer`, etc.) and `isTimerActive` from state functions | Missing. `FsmView<S>` is read-only (`listener_count` and `state_name`). |
| Timer firing delivery | **`Executor` has the `#200` ([PR #283](https://github.com/fraktor-io/fraktor-rs/pull/283)) deadline index (`BTreeMap`), `Clock`, and `await_envelope` deadline truncation** (`executor_value.rs:432, 883-1064, 2321-2500`). Meanwhile, `TestFsmRef` runs its own 1ms polling thread `drive_timers` (`test_fsm_ref_value.rs:340-394`). The general kernel `Scheduler` port belongs to `#234` Stage 6 ([Issue #257](https://github.com/fraktor-io/fraktor-rs/issues/257)). |
| `StateTimeout` event type | Present (`crates/actor/bundle/src/kernel/actor/state_timeout.rs`, already exported as `kernel::actor::StateTimeout`). |
| `whenUnhandled` and unhandled warnings | Only construction-time `Fsm::when_unhandled` exists. Runtime replacement/clearing and unhandled warnings are missing. `ActorContext` has no API to emit arbitrary `Warning` events to `event_stream`/`event_sink` (`publish_unhandled` emits only `UnhandledMessage` and fixed `"unhandled message from ..."`). |
| `Message` string formatting | `Payload` (`message_value.rs:43-56, 117-127`) requires only `Any + Send + Sync` with no `Display`/`Debug`; `Debug for Message` prints `"<message of an unknown type>"` for anything other than `&'static str` and `i32` (`unhandled_notification_spec.rs:132` asserts this). |
| Test foundation (`within`, `ignoreMsg`, `expectNoMessage`, `receiveWhile`, `EventFilter`) | `FraktorSpec::within` / `within_range` / `remaining` / `receive_while` (`fraktor_spec.rs:196, 235-287`), `TestKit::ignore_msg` / `expect_no_message` / `expect_msg_terminated` (`test_kit_value.rs:149, 242, 285`), and `TestProbe::expect_msg_terminated_within` exist. **Missing:** `EventFilter::Warning` is a unit variant that silently drops `with_message` (`event_filter_value.rs:43, 117`), and `source` matching, `pattern` substring matching, `occurrences`, and multi-filter `filter_events` are all unimplemented. |

### 2.2 ActorRef

| Upstream component | Current state in fraktor-rs (verified in code) |
|:---|:---|
| `ActorRef` (equality, hash, path, `tell`, `forward`) | Present (`actor_ref_value.rs`). Equality and hash use `(id, generation)`. `ActorRef::forward(&self, message, context)` is public (`actor_ref_value.rs:101`). `ActorContext::forward` is `pub(crate)` (`actor_context.rs:502`). |
| Creation and initialization failure (`ActorInitializationException`) | Asynchronous creation model (`executor_value.rs:1236-1330, 1591-1624`). `actor_of` returns `ActorRef` immediately; `SystemMessage::Create` (`create_now`) runs factory + `pre_start` under `UnwindCatcher`. Panics produce `FailureKind::Initialization` (cause name `"ActorInitializationException"`), and default supervision issues `Stop` and releases the name. **Missing:** `executor_value.rs:1591-1624, 2872-2891, 1620` places the path only in `log_source`, leaving only the raw panic text in `message` (upstream `Actor.scala:203-204` `enrichedMessage` formats `s"${actor.path}: $message"`). |
| `PoisonPill`, `Kill` | Present. Handled specially as ordinary `&'static str` messages in `Executor::invoke` (`executor_value.rs:2408-2470`): `PoisonPill` enqueues `SystemMessage::Terminate`, and `Kill` fails with `ActorKilledException`. |
| Supervision (`OneForOneStrategy`), `ask`, `TestLatch` | Present (`supervisor_strategy.rs`, `AskFuture`, `TestLatch`). |
| Child existence lookup (`context.child(name)`) | **Missing.** `ParentEntry.children: Vec<(String, ActorRef)>` (`executor_value.rs:255`) already exists, but `ActorContext` exposes no lookup method. |
| Resolving non-existent paths (`EmptyLocalActorRef` equivalent) | Present (`executor_value.rs:1146-1164, 2855`, `actor_system_value.rs:397-405`). The returned ref satisfies all 4 properties: (1) retains path, (2) `is_actor_terminated == true`, (3) sending emits `DeadLetter` with `recipient.path() == ref.path()`, and (4) `watch` immediately returns `Terminated(existence_confirmed = false)`. |
| Java Serialization | Absent (§1.5 decisions 1-3). |

### 2.3 Correspondence table lookup (`docs/guides/porting-and-design.md`)

- Do not invent a generic `Duration.Inf` algebra; use a dedicated enum `FsmTimeout` for FSM timeouts without using `Option<Duration>` for comparisons (`docs/design/issue-185-util-specs.md:123`).
- Map `classOf[...]` and reflection-based instantiation of non-public classes to a factory function returning `Props` (`docs/design/issue-193-specs.md:46`), as used by ActorRefSpec case 9.
- Do not port HOCON configuration strings (`docs/goals/issue-154-id-generator-and-dns-settings.md:26`).
- Escalation criteria: port directly whenever Pekko semantics can be reproduced; only the 6 items in §1.5 (unbuildable, weakened, or deferred) were escalated, and their rulings are recorded in §1.5.

## 3. Additions and public API shape

Following syn-check's type-per-file and flat-module rules, place new types directly under `crates/actor/bundle/src/kernel/actor/` (no nested subdirectories). Additions live in the `crates/actor/bundle` kernel and `crates/actor-testkit/bundle` `event_filter` (plus removing the duplicate driver in `TestFsmRef`). Do not break existing public API signatures or generic bounds.

### 3.1 FSM timers, state timeouts, and firing delivery (Option C adopted)

> **Timers since #2486.** The deadline index of (c) is gone. The machine reserves a named timer or a state timeout on the system's scheduler at the call that starts it, and keeps the handle that cancels it, as Pekko does (`FSM.scala:134-157, 596-618` and `739-741, 901-904`). What (a) to (c) say about `FsmTimerState`, `pending_ops`, `instance_id` and the index, and the records of timers in §11, describe the machine as it was then.

#### (a) Correspondence with upstream `FSM.scala:511-513, 615-644, 755-763, 768-772, 817-914`

Port the upstream steps in order. Places where the initial port diverged from upstream (state timeout mark matching, `terminate` gating condition, and `isStateTimerActive` after stop) were scheduled to match upstream in §11 (#356, #357, #361). Each item describes the post-fix behavior and notes the pre-fix production behavior (`ad9d351`). See the §6.4 table for the full list including out-of-flow items such as max delay (#362).

1. **State registration (`when` / `when_with_state_timeout`, `FSM.scala:475-476, 755-763`):**
   - When registering the same state `S` multiple times, try state functions in registration order (`orElse`), and combine default state timeouts via **`timeout.or(existing)`** (`Some(d)` overrides, `None` preserves the existing default).
2. **Timer operations from `onTransition` (`FSMTimingSpec.scala:225-227`):**
   - Keep existing `Fsm::on_transition` (`(&mut ActorContext<'_>, &S, &S)`) and `Fsm::on_transition_with_data` (`(&mut ActorContext<'_>, &S, &S, &D, &D)`) signatures unchanged.
   - Add **`Fsm::on_transition_with_view`** (`(&mut ActorContext<'_>, &FsmView<S>, &S, &S)`), passing `&FsmView<S>` to the internal `TransitionHandler<S, D>` so transition handlers can call `view.start_single_timer` and related methods. Matching `FSM.scala:893-899`, `handleTransition` runs before `currentState = nextState`, so `view.state_name()` returns the pre-transition state, and timer operations flush to `Executor` immediately afterward.
3. **Immediate visibility of `FsmView` timer operations (`FSM.scala:596-625`):**
   - Keep the state function signature (`&mut ActorContext<'_>, &FsmView<S>, &Message, &D -> Option<FsmState<S, D>>`) unchanged.
   - `Fsm` stores its live named-timer table in `Arc<spin::Mutex<FsmTimerState>>` and lends a reference to `FsmView<S>`. `FsmTimerState` holds the live named-timer table `timers`, the dedicated monotonic counter `named_timer_gen: u64`, the sync queue `pending_ops` for `Executor`'s deadline index, and (under `test-support` only) a sync hook to `FsmHandle`.
   - Calling `view.start_single_timer` / `start_timer_with_fixed_delay` / `start_timer_at_fixed_rate` / `cancel_timer` inside a state function or `on_transition_with_view` **updates `timers`, increments `named_timer_gen`, and pushes to `pending_ops` immediately**. Consequently, calling `view.is_timer_active(name)` immediately afterward in the same handler reflects the start or cancellation right away (matching `FSM.scala:625`). Fallback state functions and `whenUnhandled` see the same live state.
   - Immediately after each state function or transition handler returns, `Fsm` flushes `pending_ops` into `Executor`'s deadline index through `context` (a timer started and cancelled in the same turn leaves no entry in the index; only entries present in the live table are registered at their latest generation). Under `test-support`, it also syncs to `FsmHandle` so `TestFsmRef::is_timer_active` sees internally started timers (#181 design line 219).
4. **Full `receive` and `make_transition` sequence (`FSM.scala:817-914`):**
   - `SubscribeTransitionCallBack` / `UnsubscribeTransitionCallBack` / `ListenerTerminated`: do not cancel the state timer and do not increment `state_generation`.
   - **Ordinary message:**
     1. Cancel any armed state timer (remove from `Executor` deadline index; under `test-support`, set `state_timer = None` and sync to `handle`) and increment `state_generation += 1` (production `cancel_state_timer_with_context`, `fsm.rs:396-402`; pre-fix also cleared `state_timer_armed = None`, removed in #356).
     2. Try registered state functions in order; if all return `None`, try `unhandled_function`.
     3. If still `None` (unhandled): emit the §3.2 warning `"unhandled event {event} in state {state}"` (`source = self.path()`) and **pass `FsmState::stay()` through `make_transition`** (`FSM.scala:768-772, 868-871`).
     4. If `Some(next)`: flush `pending_ops`, apply any `whenUnhandled` replacement/clearing attached to `next` (§3.2), and run `make_transition`.
   - **Named timer mark (`FsmTimerMark::Named { instance_id, name, generation }`):**
     1. Accept only when `instance_id == self.instance_id`, `name` exists in `timers`, and `entry.generation == generation` (3 conditions including `owner eq this` at `FSM.scala:823`). Drop mismatches silently.
     2. On acceptance: if `Single`, remove from `timers` (and sync `handle`), cancel the state timer and increment `state_generation += 1` just like an ordinary message, then process the timer's `message` as an event (state functions -> warning + `stay()` if unhandled -> `make_transition`).
   - **State timeout mark (`FsmTimerMark::StateTimeout { instance_id, generation }`):**
     1. Matching `FSM.scala:818-821`, accept solely when `self.state_generation == generation` and drop mismatches silently. Although the mark carries `instance_id`, it is not checked on acceptance, so a mark from a prior incarnation is accepted if its generation matches (production `crates/actor/kernel/src/kernel/actor/fsm.rs:1032-1035`, `fsm_timer_mark.rs` `StateTimeout`, `main` `c3641762`). At initial design time, `instance_id == self.instance_id` was also required as an intentional M1 strengthening; because that diverged from upstream, [#424](https://github.com/fraktor-io/fraktor-rs/issues/424) reverted to generation-only matching (PR #604, `673b726`; see the #424 entry in the differences list).
        - **Pre-fix** (`fsm.rs:961-967`) also checked `self.state_timer_armed == Some(generation)` (`fsm.rs:965`, guard flag at `fsm.rs:124`). That extra check does not alter behavior in correct code (§6.4 item 1, mutant G1), but if a bug forgets to bump `state_generation` on a named mark, the guard hides the bug on the case 8 non-rearming path (#341, measured in §11.2). Quint does not have this guard (matching upstream). [#356](https://github.com/fraktor-io/fraktor-rs/issues/356) removes the guard and flag, keeping generation-only matching (§11.2).
     2. On acceptance: matching `FSM.scala:818-821`, **do not increment `state_generation`**. Process `StateTimeout` as an event through `make_transition`. If the next transition arms no new state timer (such as `for_max(Infinite)` or entering a state with no default timeout), `Executor`'s deadline entry was already consumed on firing so it never fires again, while `is_state_timer_active` (`state_timer` at `fsm.rs:129` and `FsmHandle::state_timer_active` at `test_support/fsm_handle.rs:124`) stays `true` until the next ordinary message as upstream (preserving #181 design I5). If the next transition arms a new state timer (`for_max(After(d))` or `stay()`/`goto` into a state with a default timeout), register the new deadline in `Executor` under the current `state_generation`.
   - **State timeout selection in `make_transition` (`FSM.scala:901-912`):**
     - If the target state does not exist, do not transition and do not arm a state timer (as before). Furthermore, upstream `FSM.scala:886-888` calls `terminate`, and `terminate` (`FSM.scala:933-939`) **cancels all named timers, clears the table, and cancels the state timer**. However, `terminate` only cancels `timeoutFuture` without resetting it to `None` (`:939`). When entering this path from a `StateTimeout` mark, `isStateTimerActive` (`:636`) remains `true` (whereas ordinary messages and named marks clear it to `None` on receipt). Quint matches this (#344; the prior version set it to `false`). In production, `state_timer` (`fsm.rs:129`) and `FsmHandle::state_timer_active` are untouched on this path, so they read as remaining `true` (code reading only; runtime check pending in [#358](https://github.com/fraktor-io/fraktor-rs/issues/358); pre-fix cleared guard flag `state_timer_armed = None` at `fsm.rs:443`, removed in #356). **Gating condition of `terminate`:** upstream `terminate` runs only when `currentState.stopReason` is empty (`:934`). Transitioning to a non-existent state stores `stay()` with a `stopReason` into `currentState` (`:888`, `:940`), so until a transition succeeds, neither a subsequent missing-state transition nor `postStop`'s `terminate` clears timers. Pre-fix production and the initial Quint model always cleared timers (stronger than upstream; measured in §11.3). [#357](https://github.com/fraktor-io/fraktor-rs/issues/357) aligns production with upstream: `Fsm` tracks `stop_reason_recorded`, unifies `terminate` behind that flag, and clears the flag on a successful transition (§11.3). Quint did not model #357 initially (§6.4 item 3, §11.9); later, [#894](https://github.com/fraktor-io/fraktor-rs/issues/894) (PR #1112, `175b495`) added `stopReason` to Quint so cleanup runs only when no stop reason is recorded (see §6 opening note). Sequences where behavior differs are detailed in §10.2 P2 and §11.3. Because normal machines also own named timers, when no stop reason is recorded, a missing-state transition clears the named-timer table, `Executor` deadline entries, and `FsmHandle` records (§6 Quint `gotoNonExistentClearsTimersTest`; pre-fix production forgot to clear `FsmHandle`, §11.3 measurement 5). Upstream also emits an error log (`"Next state X does not exist"`) via `logTermination` (`:936`, `:952-956`) and invokes `onTermination` (`:942-944`). At initial design time, the port omitted the log as a separate item (§8); [#426](https://github.com/fraktor-io/fraktor-rs/issues/426) later added it (PR #656, `a19f3c1`; `crates/actor/kernel/src/kernel/actor/fsm_transition.rs:73-82` emits a causeless `Error` before cancelling timers). Handler `stop(Failure(..))` also emits `Error` per `logTermination` since [#673](https://github.com/fraktor-io/fraktor-rs/pull/673) (`74ebe2f`, `fsm_transition.rs:65-72`). `onTermination` is still absent (`fsm.rs:126` doc, `main` `c3641762`), tracked by [#302](https://github.com/fraktor-io/fraktor-rs/issues/302) (`FSMActorSpec` port, still unported in the ledger as of 2026-12-06).
     - When a transition succeeds, proceed in order: send `replies` -> run `onTransition` (flush `pending_ops` immediately after) -> notify listeners -> update `current` (sync `handle` snapshot), then arm the state timer according to `next_state.timeout`:
       1. `Some(FsmTimeout::Infinite)` -> **do not arm** (disables default timeout).
       2. `Some(FsmTimeout::After(d))` -> arm with `d` (register in `Executor` deadline index with `self.state_generation`; under `test-support`, also set `state_timer` and sync `handle`). If `d` exceeds `FSM_TIMER_MAX_DELAY`, panic when arming (#362, §11.5).
       3. `None` (`goto`, `stay()`, and unhandled default all take this branch) -> if `state_timeouts[next_state]` is `Some(d)`, arm with `d`; if `None`, do not arm.
   - **`initialize()` (`pre_start`):** if `initialized == true`, run `make_transition` into the initial state, arming its default timeout if any. For machines that do not call `initialize()` (like `StoppingActor`), `pre_start` arms nothing and the first event's `make_transition(stay())` arms it (matching upstream).
   - **Stop and restart (`post_stop_with_context`):** matching upstream `postStop` (`FSM.scala:927-931`, also invoked by default `Actor.preRestart`), call `terminate` (§11.3). Before `terminate`, call `flush_timer_ops` to deliver any `pending_ops` left behind if a handler panicked (upstream `startTimer` / `cancelTimer` take effect immediately; §11.3, §11.8 a1-a6p). If no stop reason is recorded, cancel all named timers (live table, `Executor` entries, `FsmHandle` records) and the state timer's `Executor` entry. If a stop reason is already recorded, do nothing (`:934`), so armed timers fire once after stop as `DeadLetter` (§11.3). Do not touch the state timer slot (`isStateTimerActive`; `:939` cancels `timeoutFuture` without clearing it to `None`), so stopping while a state timer is armed (or while the slot persists after `StateTimeout`) leaves the internal slot `true` (#361, §11.4). Once fully stopped, every `TestFsmRef` accessor panics with `"underlying actor is terminated"` just like upstream `TestFSMRef` (`TestActorRef.scala:126`), so `TestFsmRef` cannot read that slot. On restart, the new incarnation starts with `false` (`FsmHandle::install`). Only FSM's `terminate` clears FSM deadlines; `Executor` never clears FSM deadlines in `handle_terminate`, `finish_terminate`, or initialization failure (§11.3 handoff item 13). After initialization failure, `post_stop` does not run, so armed timers remain (§11.3). `Executor`'s named-timer key is `(ActorKey, instance_id, name)`, keeping a prior incarnation's surviving entries independent of the new incarnation's operations (matching per-instance `timers` upstream). A deadline firing for a stopped actor sends once with sender `dead_letters` (upstream `noSender`) into `DeadLetter` and removes the entry. `stop_all` discards all remaining entries (already implemented). **Pre-fix** production always cleared `timers` and `state_timer_armed`, set `state_timer_active = false` in `FsmHandle::clear`, and called `clear_fsm_timers(key)` in `Executor` on stop completion and `faultCreate` (stronger than upstream; measured in §11.3 and §11.4).

#### (b) Cross-restart `instance_id` isolation and minimal `test-support` surface (review M1)

- Assign each `Fsm::new()` a unique `instance_id: u64` from a static `portable_atomic::AtomicU64` counter (`no_std`-compatible).
- Keep `state_generation: u64` and `named_timer_gen: u64` as separate counters so starting a named timer structurally cannot affect state timer generation (reinforcing I2 from [PR #275](https://github.com/fraktor-io/fraktor-rs/pull/275)).
- Even when restart creates a new `Fsm` starting at local generation `0`, named-timer marks from a prior incarnation carry the old `instance_id` and are always dropped (matching `owner eq this` at `FSM.scala:823`). State timeout marks match only on generation per `FSM.scala:818-821`, so an old incarnation's mark is accepted if its generation matches (initial design dropped them by `instance_id` too, reverted in #424; §3.1(a)).
- Extract firing marks into **`pub(crate) enum FsmTimerMark`** (`Named { instance_id, name, generation }` / `StateTimeout { instance_id, generation }`) in `crates/actor/bundle/src/kernel/actor/fsm_timer_mark.rs`, keeping `test_support::FsmControl` (`SetState` / `StartTimer` / `CancelTimer` / `Sentinel`) gated behind `#[cfg(feature = "test-support")]`. Keep `pub enum FsmTimerKind` in private module `test_support/fsm_timer_kind.rs`, re-exported via `pub use fsm_timer_kind::FsmTimerKind;` in `pub mod test_support` (`#[cfg(feature = "test-support")]`, `crates/actor/bundle/src/kernel/actor/test_support.rs:36`, `actor.rs:60`), and use it as `pub(crate)` inside the kernel without exposing it outside the crate (fixing an earlier draft error where re-exporting a `pub(crate)` item caused E0364).

#### (c) Firing delivery: Option C (`#200`-style `Executor` deadline index + `Clock` + `await_envelope` truncation)

| Option | Assessment | Decision |
|:---|:---|:---|
| Old Option A (FSM-specific shared-state `Scheduler` port in kernel + std timer thread) | Directly conflicts in shape and responsibility with the general `Scheduler` port in `#234` Stage 6 ([Issue #257](https://github.com/fraktor-io/fraktor-rs/issues/257), `schedule_once(delay, task) -> Cancellable`, `docs/design/issue-234-multithread-executor.md:219`). Contradicts `#181` decisions and breaks thread shutdown on `terminate`, `set_clock` consistency, PBT determinism, and causes double-firing with `TestFsmRef::drive_timers` (Bugbot finding). | **Rejected** |
| Old Option B (generalize `#181` testkit `drive_timers`) | Leaves normal production `Fsm` actors created via `actor_of` with no timer firing. | **Rejected** |
| **Option C (Adopted: `#200`-style `Executor` deadline index + `Clock` + `await_envelope` truncation)** | Hosts FSM timer deadlines on the same `BTreeMap` + `Clock` + `await_envelope` deadline truncation mechanism already in `main` ([PR #283](https://github.com/fraktor-io/fraktor-rs/pull/283)) for `ReceiveTimeout`. Avoids preempting or duplicating `#257`'s `Scheduler` port, stays fully `no_std`, needs no extra thread (no CI jitter or thread leaks), enables deterministic PBT via `ActorSystem::set_clock`, and retires `TestFsmRef::drive_timers` into a single driver so double-firing is structurally impossible. | **Adopted** |

Concrete design of Option C (additions to `executor_value.rs`):

- Place an FSM timer deadline index in `Executor`. **This table is dedicated to FSM, not a general timer table** (`#200` §13-3 condition (b)):
  - `fsm_timers: BTreeMap<(ActorKey, FsmTimerSlot), FsmScheduledTimer>` (`FsmTimerSlot` is `State` or `Named(String)`).
  - `fsm_timer_index: BTreeMap<(Duration, u64), FsmTimerIndexEntry>` keyed by **`(deadline, seq)`** (M3).
- **Firing order for equal deadlines (M3):** the secondary key is a monotonically increasing reservation counter **`seq: u64`**, not `ActorKey` or `FsmTimerSlot`.
  - Upstream `LightArrayRevolverScheduler` executes entries in each deadline bucket in FIFO reservation order.
  - In `FSM`, `startSingleTimer` inside a state function is scheduled first, while the state timeout is scheduled afterward in `make_transition`'s `currentState.timeout match` (`FSM.scala:906-912`) calling `scheduleTimeout` (`:901-904`, call sites `:908` and `:911`). Because a manual clock does not advance during handler execution, a named timer and a state timer of equal duration share the same deadline, and upstream fires the **named timer first**. Keying by `(Duration, seq)` reproduces this exact order (which case 8's stale-`StateTimeout`-drop path also depends on).
  - **Ordering relative to receive timeouts:** `Executor` shares one `seq` counter across FSM timers and receive timeouts, and `fire_due_timers` merges both indices in ascending `(deadline, seq)` order. Add `seq` to `#200`'s receive-timeout index (`BTreeMap<(Duration, ActorKey), u32>` at `executor_value.rs:432`). Since receive timeouts do not repeat, semantics are unchanged (only simultaneous deadlines across multiple actors become FIFO by reservation, matching upstream).
  - §5 P1 and P2 reference models follow the same `(deadline, seq)` rule.
- Remove old index entries immediately on register, replace, cancel, or stop, leaving zero stale rows (matching `#200`'s `sync_receive_timeout_index`).
- Compute deadlines using `Executor::now_opt()` (`self.clock` first, falling back to `boundary.monotonic_time()`). Arming a finite FSM timer without a clock panics with an FSM-specific message (same contract as `#200`). **Maximum delay (#362, §11.5):** upstream `LightArrayRevolverScheduler.checkMaxDelay` (`LightArrayRevolverScheduler.scala:248-253`) rejects delays where `delayNanos / tickNanos > Int.MaxValue` with `IllegalArgumentException` (at the default 10ms tick including `roundUp` at `:93-97`, `(2^31 - 1) * 10ms = 21,474,836.47s`, about 248.55 days). Because it throws inside `startSingleTimer` etc., it reaches supervision as a state-function failure. The port panics at arm time when exceeding `FSM_TIMER_MAX_DELAY` (`10ms * i32::MAX`) in `FsmView` start methods, `arm_state_timer_with_context`, and `TestFsmRef` caller-side. If `now.checked_add(delay)` overflows, skip indexing ("never fires") without panicking (same as `#181`/`#200`, `insert_fsm_timer` at `executor_value.rs:1203-1205`), retained as a backstop for extreme clock readings. **Pre-fix** production had no upper bound and silently never fired on overflow (`Duration::MAX` did not panic and left `is_timer_active` true; measured in §11.5).
- **Repeating timer interval must be greater than zero (M2):** upstream `LightArrayRevolverScheduler.scala:242-246` `checkPeriod` rejects `delay.length <= 0` for repeating timers (`scheduleWithFixedDelay` / `scheduleAtFixedRate`, called at `:129, :145`) with `IllegalArgumentException` ("creating an infinite loop"). Single-shot zero delay executes immediately (`:223-227`), and non-zero delays round up to ticks (default 10ms, `:93-97`).
  - In the port, passing `Duration::ZERO` to `FsmView::start_timer_with_fixed_delay` / `start_timer_at_fixed_rate` **panics**, reaching supervision as a state-function failure just like upstream. Message: `"FSM timer {name}: a repeating timer needs a delay greater than zero (Pekko rejects it as creating an infinite loop)"`. `Duration::ZERO` on `start_single_timer` (and `for_max(After(Duration::ZERO))` or default timeout 0) delivers immediately as upstream. Upstream `schedule` (`LightArrayRevolverScheduler.scala:223-227`) runs `<= 0` via `ec.execute` and returns `NotCancellable`. Production `insert_fsm_timer` (`executor_value.rs:1178-1201`) **enqueues the mark at the tail of the actor's mailbox when `Executor` receives the reservation without creating an index entry** (without waiting for the next firing hook). Reservation occurs when `pending_ops` flushes after the handler returns for named timers (`flush_timer_ops`, `fsm.rs:360-394`), or when `make_transition` arms for state timers. Thus the mark is processed after messages already queued (including self-sends in the handler) and before later messages (code reading). Although uncancellable on the `Executor` side, FSM checks generation on receipt, so cancelling or re-arming under the same name in the same handler or later drops the mark (matching upstream `timers contains name`; code reading).
  - **Firing loop reads `now` only once:** `fire_due_timers` reads `now` once on entry and fires only rows with `deadline <= now` in `(deadline, seq)` order. Re-registered rows are not revisited in the same pass (`#200`'s `fire_due_receive_timeouts` re-reads `now_opt()`, which only works because receive timeouts do not repeat; with repeating timers, short or zero intervals would loop forever). Re-registered rows are checked on the next firing entry.
- Truncate `await_envelope` wait to `min(earliest_receive_timeout_deadline, earliest_fsm_timer_deadline)`. Run `fire_due_timers` at the same 4 entry points as `#200` (start of `run_one`/`run_until_idle`, after `Run`, before and after `await_envelope`), consuming due entries in `(deadline, seq)` order and sending `FsmTimerMark` to the target mailbox:
  - `State` / `Single`: consume from **`Executor`'s index** (and `fsm_timers`) on firing. Remove `Single` from FSM's live table `timers` only **when the mark is received** (`FSM.scala:823-831`; until then `is_timer_active` remains `true`).
  - `FixedDelay`: after firing, re-register next deadline at `now.checked_add(delay)` (upstream `FixedDelayMode`).
  - `FixedRate`: after firing, re-register next deadline at `deadline.checked_add(delay)` (upstream `FixedRateMode`). **Advancing the clock by a large jump fires all intermediate intervals (catch-up)**, matching upstream `FixedRateMode` (`getAndAdd` in `LightArrayRevolverScheduler.scala`). The number of firings per entry is bounded by deadlines `<= now` without re-reading `now`.
  - **Sending auto-received messages via timers (L7):** upstream `FSM.scala:141-145` sends `AutoReceivedMessage` (`PoisonPill`, `Kill`, etc.) unwrapped rather than wrapped in `Timer`. Because `Executor::invoke` (`executor_value.rs:2408-2470`) treats `"PoisonPill"` / `"Kill"` as auto-received messages, wrap only **other messages** in `FsmTimerMark::Named`. Send `"PoisonPill"` / `"Kill"` unwrapped so `PoisonPill` stops and `Kill` fails as upstream. Remove `Single` from the live table on send since the unwrapped message never reaches the FSM state function (observationally identical to removal on receipt).
- **Single-driver unification (Cursor Bugbot "Dual timer drivers would double-fire"):** remove `TestFsmRef`'s `drive_timers` thread (`crates/actor-testkit/bundle/src/test_fsm_ref/test_fsm_ref_value.rs`). Unify `FsmControl::SetState { timeout: Some(d) }` and `FsmControl::StartTimer` in `Fsm::handle_control` to register on the same `Executor` deadline index so all FSMs (normal and `TestFsmRef`) run on one driver. Keep `FsmHandle` readers (`is_timer_active`, `is_state_timer_active`, etc.) synchronized for compatibility. `TestFsmRef`'s `stop_driver` field is also removed (L6).
- **Compliance with `#200` conditions (`issue-200-receive-timeout.md:364` §13-3, L8):**
  - (b) No general timer table: the FSM index holds only `FsmTimerSlot` (`State` / `Named(String)`) and `FsmTimerMark`. `receive_timeout_index` stays separate. No `Scheduler` port is introduced.
  - (c) Document the Stage 5 limitation: **in Stage 5's multithreaded pool, idle FSM timers do not fire** (same as `#200`: deadlines are not checked for actors nobody drives via `run_one`/`await_envelope`). Transcribe this constraint to both `#256` (Stage 5) and `#257` (§8).
- **Handoff to `#234` Stages 5 and 6 ([Issue #257](https://github.com/fraktor-io/fraktor-rs/issues/257)):** like `#200`, this deadline index is limited to Stages 3-4 `ManualExecutor`. When Stages 5-6 introduce the multithreaded dispatcher and general `Scheduler` port, migrate both `ReceiveTimeout` and FSM timers together onto `Scheduler`.

#### (d) FSM public API (`fraktor-actor`)

```rust
// crates/actor/bundle/src/kernel/actor/fsm_timeout.rs (new, pub use from kernel::actor)
/// Per-transition state timeout override. Dedicated value for infinity (correspondence table Duration.Inf).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FsmTimeout {
  After(Duration),
  Infinite,
}

// Additions to crates/actor/bundle/src/kernel/actor/fsm.rs (existing methods unchanged)
impl<S, D> Fsm<S, D>
where
  S: Clone + PartialEq + Send + Sync + 'static,
  D: Send + 'static,
{
  /// Upstream `when(stateName, stateTimeout = ...)`.
  /// Multiple registrations for the same state compose via `orElse` with `timeout.or(existing)`.
  pub fn when_with_state_timeout<F>(&mut self, state: S, timeout: Option<Duration>, function: F)
  where
    F: FnMut(&mut ActorContext<'_>, &FsmView<S>, &Message, &D) -> Option<FsmState<S, D>> + Send + 'static;

  /// Upstream `onTransition` variant supporting timer operations via `FsmView`.
  /// Appended to the same handler list as `on_transition` / `on_transition_with_data` in registration order.
  pub fn on_transition_with_view<F>(&mut self, handler: F)
  where
    F: FnMut(&mut ActorContext<'_>, &FsmView<S>, &S, &S) + Send + 'static;

  /// Registers `Display` formatting for state name `S` in unhandled event warnings.
  /// Avoids adding a `Display` bound to `Fsm<S, D>` so existing callers like `TestFsmRef<S, D>` stay unbroken.
  pub fn with_state_display(&mut self)
  where
    S: core::fmt::Display;
}

// Additions to crates/actor/bundle/src/kernel/actor/fsm_state.rs
impl<S, D> FsmState<S, D> {
  /// Upstream `State.forMax(timeout)`.
  pub fn for_max(self, timeout: FsmTimeout) -> Self;

  /// Dynamic `whenUnhandled { ... }` replacement from a state function (§3.2, M2).
  pub fn with_unhandled<F>(self, function: F) -> Self
  where
    F: FnMut(&mut ActorContext<'_>, &FsmView<S>, &Message, &D) -> Option<FsmState<S, D>> + Send + 'static;

  /// Upstream `whenUnhandled(NullFunction)`. Restores default (warning + `stay()`) (§3.2, M2).
  pub fn clear_unhandled(self) -> Self;
}

// Additions to crates/actor/bundle/src/kernel/actor/fsm_view.rs
impl<S> FsmView<S> {
  /// Upstream `startSingleTimer`. Updates the live table immediately for same-handler `is_timer_active`.
  pub fn start_single_timer(&self, name: &str, message: Message, delay: Duration);
  /// Upstream `startTimerWithFixedDelay`.
  pub fn start_timer_with_fixed_delay(&self, name: &str, message: Message, delay: Duration);
  /// Upstream `startTimerAtFixedRate`.
  pub fn start_timer_at_fixed_rate(&self, name: &str, message: Message, interval: Duration);
  /// Upstream `cancelTimer`. No-op for unknown names. Updates the live table immediately.
  pub fn cancel_timer(&self, name: &str);
  /// Upstream `isTimerActive`. Reads the live table immediately.
  pub fn is_timer_active(&self, name: &str) -> bool;
}
```

`no_std` note: all added types, tables, `FsmTimerMark`, `Executor` deadline index, and `portable_atomic::AtomicU64` rely solely on `core`, `alloc`, and existing dependencies (`spin`, `portable-atomic`). Zero `std` usage is introduced into the kernel.

### 3.2 Unhandled event warnings, `Message` and state `S` formatting, and `whenUnhandled` replacement

#### (a) Formatting `Message` and state `S` (review H2)

- Keep existing `Message::new<M: Any + Send + Sync>` and `impl fmt::Debug for Message` (printing `"<message of an unknown type>"` for types other than `&'static str` and `i32`, verified by `unhandled_notification_spec.rs:132`) **unchanged**.
- Adding a default `fmt_display` to `Payload` and overriding it only for `DisplayPayload<M>` does not compile on stable Rust because `Payload` currently has a blanket `impl<T: Any + Send + Sync> Payload for T` (`message_value.rs:43-56`), which conflicts with a second impl. Remove the blanket impl and implement `Payload` on two private wrappers instead:
  - `struct PlainPayload<M>(M)`: used by `Message::new`. `as_any()` returns `&self.0`, `type_name()` returns `type_name::<M>()`, `fmt_display()` returns `None`.
  - `struct DisplayPayload<M: fmt::Display>(M)`: used by `Message::with_display`. `as_any()` and `type_name()` match `PlainPayload`; `fmt_display()` returns `Some(fmt::Display::fmt(&self.0, f))`.
  - Because both return the inner value from `as_any()`, `downcast_ref::<M>()`, `is::<M>()`, `payload_type_id()`, and `payload_type_name()` work unchanged. Double-wrapping prevention in `Message::new` (`message_value.rs:82`, returning an existing `Message` as-is) works identically via `PlainPayload(m).as_any()`. Removing the blanket impl also eliminates the footgun documented at `message_value.rs:38-42` where calling methods directly on `Arc<dyn Payload>` resolved to the blanket impl.
- Add public methods to `Message`:
  ```rust
  impl Message {
    /// Creates a `Message` retaining `fmt::Display` formatting.
    /// `ActorRef::tell(Message::with_display(v), sender)` preserves it via `Message::new`'s
    /// double-wrapping guard (`message_value.rs:82-83`).
    pub fn with_display<M: Any + Send + Sync + core::fmt::Display>(payload: M) -> Self;

    /// Returns a string equivalent to Pekko's `value.toString`.
    /// Uses `Display` for `with_display` payloads, unquoted `Display` for built-in
    /// `&'static str`/`String`/integers/`bool`, and `payload_type_name()` otherwise.
    pub fn display_text(&self) -> alloc::string::String;
  }
  ```
- Configure state name `S` display via `Fsm::with_state_display(&mut self) where S: fmt::Display` (falling back to `core::any::type_name::<S>()` if unset). This preserves `Fsm<S, D>`'s trait bounds and breaks no existing generic callers including `TestFsmRef<S, D>`.
- Scala's `case class Unhandled(msg: AnyRef)` formats as unquoted `Unhandled(test)` (whereas Rust `#[derive(Debug)]` formats `Unhandled("test")`). Implementing `fmt::Display` on test types `Tick` and `Unhandled(&'static str)` to print `"Tick"` and `"Unhandled(test)"` and sending via `Message::with_display(...)` matches upstream `FSMTimingSpec.scala:144-148` character-for-character: **`"unhandled event Tick in state TestUnhandled"`** and **`"unhandled event Unhandled(test) in state TestUnhandled"`**.

#### (b) Warning emission path

- Add `pub(crate) fn publish_warning(&self, message: &str)` on `ActorContext`, delegating to `Executor::publish_warning(&self, source: &ActorRef, message: &str)`.
- `Executor::publish_warning` builds `Warning::new(source.path().to_string(), ACTOR_LOG_CLASS, message)` and publishes it to `event_stream` (if present) and `event_sink` (if present). This maps 1:1 to upstream `FSM.scala:770` (`log.warning("unhandled event " + value + " in state " + stateName)`) and stays separate from `publish_unhandled` (which emits `UnhandledMessage`).
- **Why `source` matches `fsm.path().to_string()` (cross-check finding, justifying `with_source(fsm.path().to_string())` in case 10):**
  - `publish_warning` receives the FSM's own `ActorRef` (`context.self_ref()`). `ActorRef::path()` clones `Arc<ActorPath>` (`actor_ref_value.rs:69-71`), the same path held by the cell and the `fsm` ref returned to the test by `actor_of`.
  - `Warning::new(log_source, ..)` stores the string verbatim and returns it from `LogEvent::log_source()` (`Logging/warning.rs:37,47,77`), so `with_source` (`event.log_source() == source`, §3.5) matches `fsm.path().to_string()` exactly.
  - **Verification (writable in red):** in case 10, satisfying `occurrences = 1` on both filters in `filter_events` directly proves `source` matches (any mismatch yields 0 matches and fails the assertion). Do not add a separate control without `with_source` since upstream has none.

#### (c) Dynamic replacement of `whenUnhandled` (review M2)

- **Reject** adding type parameter `D` to `FsmView<S>`, which would break 27 sites across 9 files.
- Place `with_unhandled(function)` and `clear_unhandled()` on **`FsmState<S, D>`**, which already carries both `S` and `D` (§3.1 signatures), requiring 0 edits to existing tests. Upstream (`FSM.scala:688-689`) replaces `handleEvent` immediately inside the state function; the port applies it to `self.unhandled_function` when applying the returned `FsmState` (`clear_unhandled` restores the default, matching `NullFunction.orElse(handleEventDefault)`). Since the new handler only takes effect on the next event, there is no observable difference.

### 3.3 `ActorContext::child`

```rust
// Addition to crates/actor/bundle/src/kernel/actor/actor_context.rs
impl ActorContext<'_> {
  /// Upstream `ActorContext.child(name)`. Returns the `ActorRef` if a living child with `name` exists.
  pub fn child(&self, name: &str) -> Option<ActorRef>;
}
```

Looks up `(self_ref, name)` in `Executor`'s existing `ParentEntry.children` (`executor_value.rs:255`). Stopped children whose `ChildTerminated` has been processed are already removed and return `None`. Uses only `core` and `alloc`.

### 3.4 Including actor path in `ActorInitializationException` (review H2)

Upstream placement of the actor path:

- `ActorCell.scala:682-700`: when creator or `preStart` throws, throws `ActorInitializationException(self, s"exception during creation, root cause message: [$rootCauseMessage]", x)` (using `"No message available"` when root cause has no message).
- `Actor.scala:202-204`: `ActorInitializationException.getMessage` returns `enrichedMessage`, formatted as `s"${actor.path}: $message"`.
- `FaultHandling.scala:404-422`: supervision's `logFailure` emits `Error(cause, child.path.toString, getClass, logMessage)`. `logMessage` is **conditional** (`:406-413`):
  - When `ActorInitializationException` **has a cause** (`e.getCause ne null`), `logMessage` is the cause's `getMessage` (for example `"Ur state be b0rked"` for `IllegalStateException("Ur state be b0rked")`) with no path.
  - When it **has no cause**, `case e => e.getMessage` (`:412`) yields `enrichedMessage` (`"pekko://.../user/x: exception during creation, root cause message: [..]"`), which includes the path.
  - This port always attaches `x` (the panic) as the cause at `:1620`, hitting the first branch. Upstream `pattern = "/user/failingActor:"` (`ActorRefSpec.scala:278`) matches `cause.getMessage` in **either** case (`TestEventListener.scala:332-339`, `doMatch(src, cause.getMessage)`).
- `TestEventListener.scala:332-339`: `ErrorFilter` checks `doMatch(src, msg) || doMatch(src, cause.getMessage)`. Thus `pattern = "/user/failingActor:"` matches `cause.getMessage`, not `logMessage`.

Therefore, place the path in the cause message rather than the log message. Do not adopt the H2 suggestion to change `message` to `format!("{}: {}", path, message)`, which would diverge from upstream `logMessage`.

- When emitting `FailureKind::Initialization` at `crates/actor/bundle/src/kernel/executor/executor_value.rs:1620` (`failure_reason`, `executor_value.rs:2872-2891`), use existing `pub(crate) Error::with_cause_and_message` (`Logging/error.rs`) instead of `Error::with_cause_name`:
  - `cause_name`: `"ActorInitializationException"` (unchanged)
  - `cause_message`: `format!("{}: exception during creation, root cause message: [{}]", path, root)` where `root` is the panic text, or `"No message available"` if empty
  - `log_source`: `path.to_string()` (unchanged)
  - `message`: raw panic text (unchanged; matches upstream `logMessage`)
- Add `fn cause_message(&self) -> Option<&str> { None }` with a default impl to `Logging::LogEvent`, overridden by `Error` to return its stored `cause_message` (`Error::cause_message` is already `pub`). Existing `LogEvent` impls need no edits.
- Because `message` is unchanged, existing tests inspecting initialization failure logs (`executor_value_test.rs:548`, etc.) continue to pass untouched.

### 3.5 `fraktor-testkit` `EventFilter` extensions (avoiding duplicate public APIs, review H2)

Current public surface (`crates/actor-testkit/bundle/src/event_filter/event_filter_value.rs`, `event_filter.rs`, `event_sink_registry.rs`):

- `pub enum EventFilter { Error { cause_name, message }, Warning, Info { start } }`, with constructors `error()`, `warning()`, `info()`, `typed(&str)`, matcher `apply(&dyn LogEvent) -> bool`, refiners `with_message(&str)` (works only on `Error`) and `start(&str)` (works only on `Info`), and `intercept(&self, &mut ActorSystem, impl FnOnce() -> R) -> R` asserting exactly 1 match.
- `pub struct EventSinkRegistry`: `new()`, `arm(EventFilter) -> usize`, `disarm(usize)`, `matched(usize) -> usize`.

**Existing bug (verified in code):** `EventFilter::Warning` holds no payload, and `with_message` only matches `Self::Error { .. }`, so `EventFilter::warning().with_message(...)` silently discards its argument and matches every warning. `crates/actor/bundle/tests/local_actor_ref_provider_spec.rs:105` and `crates/actor/bundle/tests/actor_configuration_verification_property_test.rs:143` pass `with_message(&format!("unhandled message from {}", dead_letters.path()))`, even though the emitted message is `"unhandled message from <path>: \"hello\""` (`executor_value.rs:3389`). Both tests pass only because the argument is ignored.

Align with upstream `EventFilter.warning(message, source, start, pattern, occurrences)` (`TestEventListener.scala:235-243`) and `doMatch` (`:150-157`):

```rust
// crates/actor-testkit/bundle/src/event_filter/event_filter_value.rs
// Replace the public enum with an opaque struct (reduces public surface;
// confirmed 0 workspace sites construct or match variants directly).
#[derive(Clone, Debug)]
pub struct EventFilter {
  level: LogLevel,                  // Error / Warning / Info
  cause_name: Option<String>,       // Error only; None means Error.NoCause (any cause)
  source: Option<String>,           // Upstream source: exact match on log_source
  text: EventFilterText,            // One of the variants below (upstream Either[String, Regex] + complete)
  occurrences: usize,               // Default 1 (same as current intercept). Reverted to usize::MAX in #425 (note below)
}
// Private enum: Any (unconstrained) / Exact (upstream message, complete = true) /
// Start (upstream start, complete = false) / Contains (see `contains` below)

impl EventFilter {
  // Existing signatures unchanged: error(), warning(), info(), typed(&str), apply(&dyn LogEvent) -> bool
  /// Existing. Now effective on Error, Warning, and Info (upstream message: exact match).
  pub fn with_message(self, message: &str) -> Self;
  /// Existing. Now effective on Error, Warning, and Info (upstream start: prefix match).
  pub fn start(self, prefix: &str) -> Self;
  /// New. Upstream source: `event.log_source() == source`.
  pub fn with_source(self, source: &str) -> Self;
  /// New. Substring check on message text (not regex; see note below).
  pub fn contains(self, fragment: &str) -> Self;
  /// New. Upstream occurrences.
  pub fn with_occurrences(self, occurrences: usize) -> Self;
}

// crates/actor-testkit/bundle/src/event_filter.rs
impl EventFilter {
  /// Existing. Asserts `assert_eq!(matched, self.occurrences)` (default 1 keeps current behavior).
  /// Takes `&mut ActorSystem`, so `body` cannot call `spec.within` / `expect_msg` / `actor_of`.
  /// Use for single-filter cases that do not borrow `spec`.
  pub fn intercept<R>(&self, system: &mut ActorSystem, body: impl FnOnce() -> R) -> R;
}

// crates/actor-testkit/bundle/src/fraktor_spec.rs (new M1 API avoiding borrow conflicts)
impl FraktorSpec {
  /// `FraktorSpec` counterpart to `EventFilter::intercept`. Allows calling
  /// `self.within`, `self.test_kit_mut().expect_msg`, and `self.system_mut().actor_of_named` inside `body`.
  pub fn intercept<R>(&mut self, filter: &EventFilter, body: impl FnOnce(&mut Self) -> R) -> R;
  /// New. Upstream `filterEvents(filters: EventFilter*)(block)` (`testkit/package.scala:25-48`).
  /// Takes `&mut FraktorSpec` matching upstream's implicit system. Arms all filters together,
  /// runs `body` and `run_until_idle()`, asserts each filter's match count equals its `occurrences`, and disarms all.
  pub fn filter_events<R>(&mut self, filters: &[EventFilter], body: impl FnOnce(&mut Self) -> R) -> R;
}
```

- **Why not an associated function on `EventFilter` (M1):** upstream calls `within` and `expectMsg` inside `filterEvents(...) { ... }` (`FSMTimingSpec.scala:143-159`), and ActorRefSpec cases 1 and 11 call `actorOf` inside the block (`ActorRefSpec.scala:156-283`, `:443`). Because `EventFilter::intercept` takes `&mut ActorSystem` and `ActorSystem` is not `Clone` (`actor_system_value.rs:89-95`), calling `spec.within`, `spec.test_kit_mut()`, or `spec.system_mut()` inside `body` causes a borrow conflict. Existing tests worked around this with manual `registry.arm` / `matched` / `disarm` (`supervisor_tree_spec.rs:101-127`, `ticket669_spec.rs:126-127`, `actor_timeout_spec.rs:72`). Cases needing `spec` inside the block (FSMTimingSpec case 10, ActorRefSpec cases 1, 2, 11) use `FraktorSpec`'s methods; others can use `EventFilter::intercept`.
- **Matching rules (upstream `doMatch`):** `level` must match, `source` (if set) must equal `log_source`, and `text` (`Exact`/`Start`/`Contains`) must match. `Error` additionally checks `cause_name`, and matches `text` against either `message()` or `cause_message()` (§3.4), matching `ErrorFilter.matches` (`TestEventListener.scala:332-339`). Among `with_message`, `start`, and `contains`, the last call wins (upstream also holds only one of `message`, `pattern`, or `start`).
- **Why `contains` instead of `pattern`:** upstream `pattern` uses regex `findFirstIn` (substring match). This test only needs `"/user/failingActor:"` with no regex metacharacters, so substring matching gives the same result. Adding regex requires deciding whether to add the `regex` crate to testkit, which is outside this issue. Naming a non-regex check `with_pattern` would mislead readers, so name it `contains` and add regex `pattern` in a separate issue when needed (such as `ActorTimeoutSpec.scala:30` `".*unhandled message from.*hallo"`).
- **Default `occurrences`:** upstream defaults to `Int.MaxValue` (no count check, `TestEventListener.scala:194-204`, `:107-110`). At initial design time, `intercept` defaulted to 1 because existing tests relied on it. Because that diverged from upstream, [#425](https://github.com/fraktor-io/fraktor-rs/issues/425) restored the default to `usize::MAX` (PR #554, `b09f74a`; `crates/actor-testkit/bundle/src/event_filter/event_filter_value.rs:74,87,95,109`, checked by `EventFilter::assert_matched` at `:126`, `main` `c3641762`). All cases that specify `occurrences` upstream pass `with_occurrences` explicitly.
- **Match counting:** upstream `TestEventListener.filter` (`TestEventListener.scala:593-597`) scans filters from newest to oldest via `exists`, counting an event against only the first matching filter. At initial design time, `EventSinkRegistry::publish` counted against every matching filter; because this issue's filters do not overlap, changing it was deferred to avoid affecting `actor_timeout_spec.rs:72`. Later, [#382](https://github.com/fraktor-io/fraktor-rs/issues/382) aligned `EventSinkRegistry::publish` (`crates/actor-testkit/bundle/src/event_filter/event_sink_registry.rs:209-218`, PR #583, `e6ae767`, `main` `c3641762`) with upstream so only the newest matching filter counts each event.
- **Internal `EventSinkRegistry` fix:** change `arm`'s return value from a `Vec` index to a monotonically increasing stable ID so `Vec::remove` during multi-filter `filter_events` or nested `intercept` does not shift indices. Public signatures stay unchanged.
- **Two existing tests (L11):** `local_actor_ref_provider_spec.rs:105` and `actor_configuration_verification_property_test.rs:143` currently pass only because `Warning` discarded `with_message(...)`. **In Stage 2, do not change them to exact-match the current non-upstream format** (`Actor[...]` wrapper and quoted `"hello"`). Choose one of:
  1. Change to `start(&format!("unhandled message from {}", dead_letters.path()))` (prefix match, matching upstream `EventFilter.warning(start = ...)` and preserving original test intent).
  2. Fix `publish_unhandled` using `display_text` (§3.2(a)) to match upstream `"unhandled message from Actor[{path}]: {msg}"` (unquoted `msg`, `LocalActorRefProviderSpec.scala:76,89,102`, `TestEventListener.scala:583`) and then use exact match.
  - Stage 2 defaults to **option 1**; choose option 2 only if coordinating a `publish_unhandled` fix with the implementer, as fixing `publish_unhandled` is a pre-existing separate issue (§8).

## 4. Properties to preserve (invariants)

| ID | Invariant |
|:---:|:---|
| I1 | State timer selection and re-arming (`FSM.scala:511-513, 755-763, 768-772, 817-914`): ordinary messages and accepted named timer marks cancel the state timer and increment `state_generation` by 1 before handling. On a valid transition, `for_max(Infinite)` arms nothing, `for_max(After(d))` arms `d`, and no override (`goto`, `stay()`, unhandled default `stay()`) arms the target state's default timeout if any (including `goto` to the same state). Multiple `when_with_state_timeout` calls for the same state compose with `timeout.or(existing)`. Receiving a `StateTimeout` mark does not increment `state_generation` and preserves `is_state_timer_active` unless the next transition arms a new timeout. Subscribe, unsubscribe, and `ListenerTerminated` neither cancel the state timer nor bump generation. |
| I2 | Generation isolation and cross-restart `instance_id` isolation: `state_generation` and `named_timer_gen` are distinct counters, so starting or cancelling a named timer does not invalidate the state timer ([PR #275](https://github.com/fraktor-io/fraktor-rs/pull/275)). Every mark carries its `Fsm` instance's unique `instance_id`; even when restart resets local generation to 0, named-timer marks from an old incarnation are never accepted. State timeout marks match on generation alone per `FSM.scala:818-821` (initial design rejected old incarnations too; reverted in #424, §3.1(a)). |
| I3 | Named timer immediacy and single-shot semantics: starts and cancellations inside state functions or `on_transition_with_view` update the live table immediately, so same-handler `is_timer_active` sees the latest state. Starting under an existing name replaces it and drops stale marks. `Single` fires at most once and leaves the table; `FixedDelay` / `FixedRate` continue until cancelled. Cancelling an unknown name is a no-op. `goto` to a non-existent state leaves state unchanged; if `stopReason` is not set, it cancels all named timers and sets `stopReason`, otherwise it does nothing (`FSM.scala:886-888, 933-940`). A successful transition clears `stopReason` (`:899`; #357, §11.3). |
| I4 | Cleanup on stop: when an actor stops (normally or on failure), `post_stop`'s `terminate` removes all named-timer and state-timer deadlines from `Executor`'s deadline index, so **no new deadlines fire after stop** (case 3; `FSM.scala:924-931, 933-946`). When stopping while `stopReason` is already set, `terminate` does not run as upstream, so armed timers fire once after stop as `DeadLetter` (#357, §11.3). Stopping leaves the internal state timer slot intact, though every `TestFsmRef` accessor panics with `"underlying actor is terminated"` once stopped just like `TestFSMRef` (#361, §11.4). Any `pending_ops` left by a panic flush to `Executor` before `terminate` (§11.3). After initialization failure, neither `post_stop` nor `terminate` runs and armed timers fire once to the stopped actor (§11.3). System shutdown (`stop_all`) drops all remaining deadlines. Marks queued in the mailbox before stop may still flow to `DeadLetter` as upstream and do not violate I4. All FSM timers are driven solely by `Executor`, preventing double-firing. |
| I5 | Unhandled event warnings and handler replacement: when both state functions and custom `whenUnhandled` return `None`, emit exactly one `Warning` with `log_source = self.path()` and text `"unhandled event {event} in state {state}"`, then run `make_transition` with `FsmState::stay()` (state and data unchanged; default `stateTimeout` re-armed if present). `FsmState::with_unhandled` / `clear_unhandled` take effect on the next event. |
| I6 | Child lookup: `ActorContext::child(name)` returns `Some(ref)` if and only if a living child with that name exists, returning the same `ActorRef` created at spawn time, and `None` once termination completes. |
| I7 | Cleanup after async creation failure: a panic in factory or `pre_start` is caught by `Create`, emits an `ActorInitializationException` error log (message = panic text, cause message = `"{path}: exception during creation, root cause message: [{reason}]"`), and stops the actor via supervision. After `run_until_idle()`, the name is released for reuse and the system remains healthy for subsequent spawns. |
| I8 | Unchanged `ActorRef` equality: this issue does not change `ActorRef` `(id, generation)` equality. Case 5 accordingly verifies the 4 observable properties of a resolved non-existent path instead of `==`. |

## 5. PBT (deterministic execution)

Add no external crates; use fixed-seed SplitMix64 matching existing ports (`receive_timeout_property_test.rs`, etc.). These are outside upstream specs and do not count toward ledger totals. Place them in `crates/actor/bundle/tests/fsm_timing_property_test.rs` and `crates/actor/bundle/tests/actor_ref_property_test.rs`.

| ID | Property and deterministic execution mechanism | Verified invariants |
|:---:|:---|:---|
| P1 | Named timer and queued-mark model checking (`fsm_timing_property_test.rs`): using Option C + `ActorSystem::set_clock` (manual clock), run deterministic random operation sequences (start, replace, cancel, same-handler `is_timer_active`, clock advance, ordinary message, restart, stop; see §10.2 for stop placement, zero delay, and `Duration::MAX` scenarios) and assert exact firing-sequence equality against a Pekko `FSM.scala` reference model. **The reference model uses the same ordering rule:** equal deadlines fire in reservation `seq` order, and FSM and receive-timeout indices merge by `(deadline, seq)` (§3.1(c), M3). **As supporting evidence for case 7**, explicitly include a deterministic sequence ("start timer -> `run_until_idle()` -> send `Cancel` (unprocessed) -> advance clock to deadline -> `run_until_idle()`", where deadline firing queues the mark behind `Cancel` and the stale mark is dropped right after `Cancel`) and a restart sequence dropping stale `instance_id` marks. **Does not count as porting case 7** (§1.4). | I2, I3, I4 |
| P2 | State timeout selection model checking (`fsm_timing_property_test.rs`): under `ActorSystem::set_clock`, run random sequences across default timeouts (none / finite / multiple `when_with_state_timeout` compositions) x `for_max` overrides (none / `After` / `Infinite`) x transition kinds (`goto` / same-state `goto` / missing-state `goto` / `stay()` / unhandled / `StateTimeout` receipt / named timer receipt) and assert exact agreement with the Pekko reference model on firing times, counts, **equal-deadline `seq` order**, and stale-mark dropping (exclude sequences exposing the `stopReason` difference until #357 lands, then restore; §10.2, §11.3). **Does not count as porting case 8** (§1.4). | I1, I2, I5 |
| P3 | Initialization failure cleanup and `child` consistency (`actor_ref_property_test.rs`): across random sequences of failing (factory / `pre_start`) named spawns, succeeding named spawns, and stops, after each `system.run_until_idle()` (completing async `Create` -> supervisor `Stop` -> termination), assert that failed names are always reusable, all living children have distinct refs, and `context.child(name)` always matches the reference living-set model. | I6, I7 |

**Division of labor between P1-P3 and Quint (#343, 2026-11-28):** P1-P3 files did not exist when PR #288 merged (#314). `fsm_timing.qnt` does not replace P1-P3; Quint models only the timeless aspects.

| Property | Covered by Quint? | Owner if not |
|:---|:---|:---|
| P1: stale queued named marks dropped after cancel, replace, or restart | Yes (`staleNamedNeverFires`, runs `cancelledTimerQueuedMarkDroppedTest` and `restartInstanceIdDropsOldMarksTest`) | - |
| P1: `Single` fires once; repeating continues until cancelled | Yes (`singleFiresOnce`, `singleLeavesTable`, `repeatStaysInTable`, run `repeatedTimerKeepsFiringUntilCancelledTest`) | Counts and intervals belong to P1 |
| P1: same-handler `is_timer_active` immediacy, `(deadline, seq)` order, `FixedRate` catch-up, zero-interval panic, `FixedDelay` vs `FixedRate` | No (no timestamps or ordering) | P1 (#314) |
| P2: state timeout selection (default, `After`, `Infinite`, `stay()`, unhandled, same-state `goto`, missing state) | Yes (`armedMatchesSelection`, `infiniteNeverArms`; missing-state never arms under any override, checked by `armedMatchesSelection` and `gotoNonExistentUnderForMaxAfterArmsNothingTest`, killing mutant M29) | Timestamps and verifying armed deadlines actually fire belong to P2 (§10.2); Quint runs check fireability (M17, M28) without timestamps |
| P2: stale `StateTimeout` mark dropped after named mark triggers re-arming (case 8 re-arming shape) | Yes (run `namedMarkRearmDropsOldStateMarkTest`, `currentGenStateMarkIsLive`) | Production side belongs to P2 (#314). Because dropping `+= 1` while still clearing `state_timer_armed = None` only surfaced through this path before #356 removed the `fsm.rs:965` guard, include this deterministic scenario in P2 (§10), and also add the non-rearming shape once #356 removes the guard (§11.2, both measured in prototype). |
| P2: firing times/counts, multiple `when_with_state_timeout` `timeout.or(existing)` composition | No | P2 (#314) |
| P3 (I6, I7) | No (outside this model) | P3 (#314) |
| FSMTimingSpec cases 2 and 4 `Cancel` reply | No (§6.6) | `fsm_timing_spec.rs` (#313) |

## 6. State transitions and Quint (single-file spec)

**Written (created and verified alongside this design; updated 2026-11-28 in #341-#344).** Existing `crates/actor/kernel/specs/interface/test_fsm_ref_contract.qnt` (#181) focuses on external `TestFsmRef` `set_state` and handle state, and does not model normal `Fsm` state timeout selection (default, `forMax(Infinite)`, `forMax(After)`, `stay()`, unhandled events, re-arming on `StateTimeout`) or restart `instance_id` isolation.

Following `scripts/quint-check-specs.sh` rules (each `crates/*/specs/*.qnt` must define `init`, `step`, `val invariant`, at least one `*Test` `run`, and achieve `max > 1` under `quint run --invariant=invariant`), keep the model, invariants, positive tests, and negative controls in **one file: `crates/actor/kernel/specs/interface/fsm_timing_contract.qnt`** (review M3). Reproduce mutation, reachability, and count checks via `scripts/quint_fsm_timing_mutants.py` (§6.5).

**Subsequent `.qnt` updates (verified against `main` `c3641762` in #427, 2026-12-06):** §6.1-§6.5 below preserve the 2026-11-28 snapshot. Afterward, `fsm_timing.qnt` changed 4 times (plus a 1-line comment in #777 and the crate split in #1122, which kept the file path unchanged):

- [#369](https://github.com/fraktor-io/fraktor-rs/issues/369) (PR #493, `1eddee5`): switched named-timer message delivery to originate from dead letters rather than the mark's sender; added variable `namedDispatch`, invariant `namedDispatchMatches`, and run `namedPayloadOnlyAtMachineTest`.
- [#424](https://github.com/fraktor-io/fraktor-rs/issues/424) (PR #604, `673b726`): switched state timeout mark matching to generation-only as upstream (`receiveStateMark` accepts when `m.gen == stateGen`). `staleStateNeverFires` now checks only marks from the current incarnation (`staleStateAccepted` triggers only when `m.inst == curInst`). Added `liveSids` and `lastAcceptedStateInst`, and split `restartInstanceIdDropsOldMarksTest` into `restartDropsOldNamedMarkAndAcceptsMatchingStateMarkTest`, `restartDropsOldStateMarkWhenGenDiffersTest`, and `restartAcceptingOldStateMarkKeepsStandingStateDeadlineTest`.
- [#894](https://github.com/fraktor-io/fraktor-rs/issues/894) (PR #1112, `175b495`): modeled [#357](https://github.com/fraktor-io/fraktor-rs/issues/357)'s stop reason. Added `stopReason` (`NoStopReason`, `MissingState`, `Normal`, `Shutdown`) and `canTerminate`, gating missing-state and stop cleanup on having no active stop reason (`clearsOnMissingState`, `stopWith`), scoping `stoppedNeverArms` / `stoppedNeverFires` to `stopReason != MissingState`, and adding `fsmStateStopRecordsNormalTest`, `recordedReasonKeepsTimerUntilItFiresTest`, and `stopWithRecordedReasonLeavesDeadlineTest`. Notes in §6.2, §6.4 item 3, and §11.9 stating that the model omits #357 predate this change.
- [#893](https://github.com/fraktor-io/fraktor-rs/issues/893) (PR #1120, `faa190c`): added `timing` (tick, current time, reservation table, rejection reason) and 8 runs checking cancellation timing, zero-interval repeats, and per-tick max delay (`cancelBeforePanicDoesNotDeliverTest`, etc.).
- Current totals: 12 invariants, 45 runs (35 positive, 10 negative controls; the 10 negative controls remain those in §6.3).
- Comments in `.qnt` note that `restartDropsOldNamedMarkAndAcceptsMatchingStateMarkTest` now also kills mutant G1. The "G1 is equivalent" claim in §6.4 item 1 and the mutation table in §6.5 were measured before #424 and have not been re-measured.

### 6.1 State and actions

- **State:**
  - Lifecycle and incarnation: `alive`, `curInst` / `nextInst` (`instance_id`).
  - Machine: `state` (`SNoTimeout` with no default timeout, `SWithTimeoutA` / `SWithTimeoutB` with default timeout, `SNonExistent`), `stateGen`, `namedGen`.
  - State timer slot: `stActive` (upstream `timeoutFuture.isDefined`, i.e., `isStateTimerActive`), `stGen`, `stSid` (last armed generation and deadline id).
  - `Executor` state timer entry: `liveSid` (active deadline id, or `-1` if none) and `stIssued` (whether that deadline already fired). **`liveSid` is not ghost state**: `stateTimerDue` is enabled by it (#344; an earlier draft mislabeled it ghost).
  - Named timer table `timers` (each entry holds generation, repeating flag, and entry id `eid`).
  - Queued mailbox marks: `namedMarks` and `stateMarks`, **both `List`** so duplicate deliveries are not deduplicated (#342 changed `stateMarks` from `Set` to `List`).
  - Ghost state for invariants and witnesses: `nextEid`, `nextSid`, `deadEids`, `lastOverride`, `lastTarget`, `keptAfterMark`, `staleStateAccepted`, `staleNamedAccepted`, `acceptedSingle`, `acceptedSingles` (`eid` -> accept count), `acceptedRepeat` (last accepted repeating timer), `stateFires` (deadline -> fire count), `firedAfterStop`, `lastAction` (last action and branch).
- **Actions (9 branches of `step`):** `receiveOrdinary(kind, target, ov)` (`Goto` / `Stay` / `Unhandled` x `NoOverride` / `OverrideAfter` / `OverrideInfinite`), `startNamedTimer`, `cancelNamedTimer`, `namedTimerDue`, `stateTimerDue`, `restartActor`, `stopActor`, `receiveNamedMark` (`acceptNamedWith` / `dropNamed`), `receiveStateMark` (`acceptState` / `dropState`).
  - `namedTimerDue` and `stateTimerDue` depend only on `Executor` entries and ignore `alive` (matching `Executor`). If entries remain after stop, they fire, testing I4 behaviorally (#344).
  - `restartActor` and `stopActor` are selected 1 in 4 steps (`lifecycleDraw`). Because stopping ends a trace, equal weighting kept average trace length around 6 steps (#344); weighting changes frequency only, not reachable states.
- **No restart after stop:** upstream never restarts a stopped actor. Of the two items left open in an earlier §6 draft, converting `namedMarks` to `List` was done earlier and this decision closes the second.

### 6.2 Invariants (`val invariant`, 11 as of 2026-11-28; currently 12 per §6 opening note)

| Invariant | Design | What it checks | What it does not check |
|:---|:---|:---|:---|
| `armedMatchesSelection` | I1 | Armed slot matches selection rules (rewritten independently without calling `selectionShouldArm`; review L1). Missing-state transitions never create a new deadline under any override (added after #359 review; kills M29). | Whether the slot remains or clears after a missing-state transition (`keptAfterMark` moves with the slot; checked by `stateTimeoutToNonExistentKeepsSlotTest`, killing M25), and whether armed deadlines actually fire (checked by runs, killing M17). |
| `infiniteNeverArms` | I1 | No deadline after `forMax(Infinite)`. | - |
| `staleStateNeverFires` | I1, I2, M1 | Cancelled deadline marks are never accepted. | - |
| `currentGenStateMarkIsLive` (added #341) | I1, I2 | Any queued mark from the current incarnation with the current generation must belong to the currently armed deadline. **Checks queued marks rather than acceptance**, so any transition that forgets to bump generation fails immediately regardless of target re-arming or production guards. Explains why upstream generation-only matching suffices and why the production guard is redundant. | - |
| `staleNamedNeverFires` | I2, I3, M1 | Marks for entries killed by cancel, replace, restart, or missing-state transition are never accepted. | - |
| `stoppedNeverArms` | I4 | No deadlines or timer entries remain after stop. Does not require `not(stActive)` because upstream `timeoutFuture` can remain set inside the machine (§6.4 item 6, #361; unreadable via `TestFSMRef`, §11.4). Prior version required `not(stActive)` (stronger than upstream). Slot preservation is checked by `stopKeepsStateTimerSlotTest` (kills M13). | Entries remaining when stopping with `stopReason` set (#357; not yet modeled in this snapshot, §11.9). |
| `stoppedNeverFires` (added #344) | I4 | No deadline fires after stop (enabled solely by `Executor` entries, so stop bugs fail behaviorally). | `DeadLetter` from marks queued before stop (not an I4 violation); single `DeadLetter` firing when stopping with `stopReason` set (#357, §11.9). |
| `stateTimerFiresOnce` (added #342) | I4 | `Executor` never fires one deadline twice. | `FixedRate` catch-up (named timers allow repeated firings). |
| `singleLeavesTable` | I3 | Accepted `Single` timer is removed from `timers`. | - |
| `singleFiresOnce` | I3 | A single `Single` registration is never accepted twice. | - |
| `repeatStaysInTable` (added #343) | I3 | Accepted repeating timer stays in `timers` until cancelled or replaced. | - |

For I5 (unhandled warning and handler replacement), the model covers only re-arming default timeouts on unhandled events (`Unhandled` kind, negative controls 3 and 8), not warning counts or `with_unhandled` / `clear_unhandled`. I6, I7, and I8 are outside this model.

### 6.3 Runs (31 as of 2026-11-28: 21 positive, 10 negative controls; currently 45 per §6 opening note)

- **Positive (21):** `defaultTimeoutOnEnterAndStayTest`, `unhandledRearmsDefaultTimeoutTest`, `forMaxInfiniteDisablesDefaultTimeoutTest`, `forMaxAfterOverridesNoDefaultTest`, `sameStateGotoRearmsTimeoutTest`, `stateTimeoutRearmsWhenTargetHasDefaultTest`, `namedTimerDoesNotInvalidateStateTimerTest`, `namedTimerMarkCancelsStateTimerTest` (upstream case 8 shape, target does not arm), `restartInstanceIdDropsOldMarksTest`, `stopClearsAllTimersTest` (also checks no firing after stop), `gotoNonExistentClearsTimersTest`, `duplicateDeliveryStaysQueuedTest`, `singleRestartedUnderSameNameFiresOnceTest`, plus added/updated runs:
  - `namedMarkRearmDropsOldStateMarkTest` (#341): case 8 re-arming shape. Enter A -> arm named `a` -> `a` fires -> state timer fires -> accept `a` and transition to B with default timeout (re-arming) -> stale state timeout mark arrives and is dropped. Even with the production guard, the slot is active again here, so generation alone distinguishes the stale mark.
  - `stateTimerFiresOnceTest` (#342): an armed state timer cannot fire a second time (`.fail()`).
  - `cancelledTimerQueuedMarkDroppedTest`: case 7 shape. Mark queues, then cancel and re-arm under the same name, then stale mark is dropped.
  - `repeatedTimerKeepsFiringUntilCancelledTest` (#343): case 9 shape. Repeating timer stays in the table after each acceptance and cannot fire after cancel.
  - `stateTimeoutToNonExistentKeepsSlotTest` (#344, formerly `stateTimeoutToNonExistentClearsSlotTest`): transitioning from `StateTimeout` to a missing state leaves state unchanged, empties `timers`, has no deadline, and preserves `stActive` (`isStateTimerActive`) as `true` per upstream.
  - `gotoNonExistentUnderForMaxAfterArmsNothingTest` (added after #359 review): missing-state transition with `forMax(After)` arms no deadline on both the `StateTimeout` path (slot kept) and ordinary message path (slot cleared), ending with `stateTimerDue` failing (`.fail()`).
  - `stopKeepsStateTimerSlotTest` (#361): stopping while a state timer is armed clears the deadline, keeps `stActive` (`timeoutFuture`) `true`, and prevents firing (`.fail()`). Unreadable via `TestFSMRef` once stopped (§11.4). Kills M13.
  - `stopAfterUnarmedMessageKeepsEmptySlotTest` (#361): stopping after a non-arming transition keeps the slot `false`. Kills M30.
- **Negative controls (10, each invoking real actions with altered arguments, 2 args for restart and 1 for others, without hand-editing ghost state):** numbered identically to `Defect` in `.qnt`. Controls 2, 3, 4, 7, and 8 came from separate review findings but execute the same step in the model (returning to the current state with `NoOverride` and arming nothing, differing only in starting state A vs B). **6 distinct defects** are distinguished (1, 2-4/7-8, 5, 6, 9, 10):
  1. `bugForMaxIgnoredTest` (ignores `forMax(Infinite)` and arms default timeout)
  2. `bugStayDropsDefaultTimeoutTest` (`stay()` fails to re-arm default timeout)
  3. `bugUnhandledDoesNotRearmTest` (unhandled event skips `makeTransition(stay())` and drops default timeout)
  4. `bugSameStateGotoDoesNotRearmTest` (same-state `goto` fails to re-arm)
  5. `bugStayKeepsOldTimerTest` (`stay()` does not bump generation via `receiveOrdinaryWith(stateGen, ...)`; queued mark breaks `currentGenStateMarkIsLive` immediately and breaks `staleStateNeverFires` on acceptance; #344 removed manual `liveSid = -1` from the broken action)
  6. `bugRestartReusesInstanceIdTest` (restart reuses `instance_id`, causing old named mark at generation 0 to match and break `staleNamedNeverFires`; state timeout marks match on generation alone and are not part of this control)
  7. `bugNoOverrideNeverArmsTest` (review L1 mutant 1: `NoOverride` never arms)
  8. `bugUnhandledOnlyNeverArmsTest` (review L1 mutant 2: unhandled never arms)
  9. `bugNamedMarkKeepsGenerationTest` (#341: accepting a named mark fails to bump generation via `acceptNamedWith(stateGen, ...)`; breaks `currentGenStateMarkIsLive` and `staleStateNeverFires` on upstream case 8 path)
  10. `bugStateTimerFiresTwiceTest` (#342: `Executor` fires one deadline twice via `stateTimerDueWith(false)`; breaks `stateTimerFiresOnce`, then `currentGenStateMarkIsLive`, then `staleStateNeverFires`)

### 6.4 Differences from upstream

| # | Difference | Upstream lines | Model | Production | Handling |
|:---:|:---|:---|:---|:---|:---|
| 1 | Also checks `state_timer_armed == Some(generation)` on state timeout marks | `FSM.scala:818-819` (`generation == gen` only) | Absent (matches upstream) | Present (`fsm.rs:965`) | **Fix ([#356](https://github.com/fraktor-io/fraktor-rs/issues/356), §11.2):** remove the `state_timer_armed` check at `fsm.rs:965` and the flag (`:124`) along with its writes, matching only on generation (and M1 instance_id, later removed in #424, item 2 below). Equivalent on correct code (mutant G1 breaks no positive run or invariant because `currentGenStateMarkIsLive` holds), but hides missing generation bumps (M05) on case 8's non-rearming path (measured in §11.2 prototype). Removing it breaks zero existing tests (measured). Quint stays unchanged; G1 remains as a mutant restoring the removed guard. Although `stActive` and `state_timer_armed` differ on `StateTimeout -> missing state`, `liveSid = -1` there so no current-generation mark is queued and G1 remains equivalent. |
| 2 | Carries `instance_id` on state timeout marks and drops prior incarnation marks | `FSM.scala:818` (`TimeoutMarker(gen)` carries no owner; owner check is named-only at `:823`) | Absent (aligned with upstream in #424: `receiveStateMark` checks `m.gen == stateGen`) | Absent (`fsm.rs:1032-1035`, `main` `c3641762`; mark carries `instance_id` without checking it) | Was stronger than upstream. Initially kept as intentional M1 strengthening, then **fixed ([#424](https://github.com/fraktor-io/fraktor-rs/issues/424), PR #604, `673b726`)**. |
| 3 | Always clears timers on missing-state transitions and stops | `FSM.scala:934` (`terminate` runs only if `currentState.stopReason.isEmpty`), `:888`, `:940` (missing-state sets `stopReason`), `:899` (successful transition clears it) | Always clears (#357 not modeled in this snapshot, §11.9) | Always clears (`fsm.rs:435-446`, `:990-999`; `Executor` also clears on stop at `executor_value.rs:1113`) | **Fix ([#357](https://github.com/fraktor-io/fraktor-rs/issues/357), §11.3):** track `stop_reason_recorded` on `Fsm`, unify `terminate` behind it, flush pending ops before `terminate`, key `Executor` named timers with `instance_id`, stop `Executor` from clearing FSM deadlines on stop/create failure, and deliver deadlines for stopped actors once with sender `dead_letters` to `DeadLetter` (decided in prototype 2, §11.8). Also fixes `FsmHandle` retaining stale timer records on missing-state transitions (§11.3 measurement 5). Re-enable excluded sequences in P2 once fixed (§10.2). Quint update deferred (§11.9). |
| 4 | `isStateTimerActive` after `StateTimeout` -> missing-state transition | `FSM.scala:939` (cancels `timeoutFuture` without setting `None`), `:636` | Remains `true` (fixed in #344; prior version was `false`) | Guard flag `state_timer_armed` was `None` (`fsm.rs:443`, removed in #356); `state_timer` (`fsm.rs:129`) backing `is_state_timer_active` is untouched, so reads as `true` (code reading only) | Observable value appears to match upstream; runtime check pending in [#358](https://github.com/fraktor-io/fraktor-rs/issues/358). |
| 5 | `Single` can fire repeatedly while still in `timers` | Upstream scheduler fires once | Can fire repeatedly (subsequent marks dropped after first acceptance) | Fires once (`Executor` consumes row) | Sound over-approximation in the model; do not change. |
| 6 | `isStateTimerActive` after stop | `FSM.scala:929` (`postStop` -> `terminate`), `:939` (does not clear `timeoutFuture`), `:636`; `TestFSMRef` throws `IllegalActorStateException` once terminated (`TestActorRef.scala:126`) | Preserved (`stopActor` leaves `stActive` unchanged; `stoppedNeverArms` omits slot check; `stopKeepsStateTimerSlotTest`; fixed 2026-11-28) | Set to `false` (`FsmHandle::clear`, `test_support/fsm_handle.rs:239-245`; measured in §11.4) | **Fix ([#361](https://github.com/fraktor-io/fraktor-rs/issues/361), §11.4):** stop writing `state_timer_active` on stop (neither #357's `terminate` nor `FsmHandle::clear` touches it). Every `TestFsmRef` accessor panics with `"underlying actor is terminated"` once stopped (decided in prototype 2; an earlier draft misread `TestFSMRef` as returning `true`, §11.4). Restart creates a new incarnation starting `false` (measured). Quint updated first (M13 flipped to test dropping the slot). |
| 7 | Maximum delay limit | `LightArrayRevolverScheduler.scala:248-253` (`checkMaxDelay`: rejects `delayNanos / tickNanos > Int.MaxValue` with `IllegalArgumentException`; at default 10ms tick in `reference.conf:948` with `roundUp` at `:93-97`, `(2^31 - 1) * 10ms = 21,474,836.47s`, about 248.55 days; reaches supervision as state-function failure) | Absent (timeless model) | Accepted unless `checked_add` overflows, in which case silently never fires (`executor_value.rs:1164-1166`; measured in §11.5: `Duration::MAX` does not panic and leaves `is_timer_active` true) | **Fix ([#362](https://github.com/fraktor-io/fraktor-rs/issues/362), §11.5):** add `FSM_TIMER_MAX_DELAY` (`10ms * i32::MAX`) and panic when arming beyond it (`FsmView` start methods, `arm_state_timer_with_context`, `TestFsmRef` caller-side), matching upstream order (re-arm cancels old entry before panicking; `TestFsmRef::set_state` transitions then panics caller-side; `i64::MAX` ns on `for_max`/`set_state` maps to `SomeMaxFiniteDuration` and does not arm; message rounds up to 10ms before truncating seconds; §11.5, §11.8). Keep panic rather than `Result` (matching upstream exception and `checkPeriod`). Update P1 `Duration::MAX` expectation (§10.2). |

### 6.5 Verification (owner rules (a)-(d), 2026-11-28, re-measured after #359 review)

**Reproduction commands** (from repository root):

```sh
npm ci
python3 scripts/quint_fsm_timing_mutants.py          # baseline spec, (a) expected failures, (b) witnesses
python3 scripts/quint_fsm_timing_mutants.py --full --samples 5000   # (a) full table: all mutants x all invariants (tens of minutes)
```

- The script copies the spec into a temporary directory and mutates only the copy (nothing is written under `crates/*/specs/`, which CI globs). Each mutation replaces exactly one target string inside a named definition and aborts if the match count is not 1.
- `quint run` passes `--seed=0x1` to the default Rust backend (confirmed deterministic). Default sample size is 20 steps x 10,000 traces.
- The script exits non-zero if any mutant fails to trigger its expected invariant/run, if an equivalent mutant breaks any positive run or invariant, if any invariant is not targeted by at least one mutant, if any witness is unreachable, or if `quint` exits abnormally (missing runs in `quint test` or missing `[ok]`/`[violation]` in `quint run`). It invokes `quint` with `NO_COLOR=1` without `FORCE_COLOR` and strips ANSI escapes before parsing (#359 review thread).
- Runs up to 2 heavy jobs concurrently (`--jobs` up to 4) and pauses launches while load average exceeds 50.
- `quint run` is randomized simulation, not `quint verify` proof. Zero violations means no counterexample was found within the sampled budget. Baseline `invariant` passed 40 steps x 30,000 traces with seeds 21 and 22 both after #359 (`armedMatchesSelection` strengthened) and after #361 (2026-11-28; max trace length 41, mean 22.70), and also passed seeds 1-4, 11, and 12 during intermediate edits.

**(a) Do mutated specs produce violations?** (30 mutants: M01-M17, G1, G1M05, M19-M22, M24-M30; M18 and M23 were retired as noted below. Table shows `--full --samples 5000`, 20 steps x 5,000 traces with seed `0x1`, on the post-#361 spec from 2026-11-28, split into two batches of 15 with `--only`. All mutants also triggered their expected checks at the default 10,000 samples):

| Mutant | Mutation | Violated invariants | Failed positive runs | Failed negative controls | Expected? |
|:---|:---|:---|:---|:---|:---|
| M01 | `selectionShouldArm`: do not arm default timeout on `NoOverride` | `armedMatchesSelection` | `defaultTimeoutOnEnterAndStayTest`, `gotoNonExistentUnderForMaxAfterArmsNothingTest`, `namedMarkRearmDropsOldStateMarkTest`, `namedTimerDoesNotInvalidateStateTimerTest`, `namedTimerMarkCancelsStateTimerTest`, `restartInstanceIdDropsOldMarksTest`, `sameStateGotoRearmsTimeoutTest`, `stateTimeoutRearmsWhenTargetHasDefaultTest`, `stateTimeoutToNonExistentKeepsSlotTest`, `stateTimerFiresOnceTest`, `stopKeepsStateTimerSlotTest`, `unhandledRearmsDefaultTimeoutTest` | `bugNamedMarkKeepsGenerationTest`, `bugStateTimerFiresTwiceTest`, `bugStayKeepsOldTimerTest` | Yes |
| M02 | `selectionShouldArm`: arm on `forMax(Infinite)` | `armedMatchesSelection`, `infiniteNeverArms` | `forMaxInfiniteDisablesDefaultTimeoutTest`, `namedTimerMarkCancelsStateTimerTest` | `bugNamedMarkKeepsGenerationTest` | Yes |
| M03 | `selectionShouldArm`: do not arm on `forMax(After)` | `armedMatchesSelection` | `forMaxAfterOverridesNoDefaultTest` | None | Yes |
| M04 | `receiveOrdinary`: do not bump generation on ordinary message | `armedMatchesSelection`, `currentGenStateMarkIsLive`, `staleStateNeverFires` | `defaultTimeoutOnEnterAndStayTest`, `forMaxAfterOverridesNoDefaultTest`, `gotoNonExistentUnderForMaxAfterArmsNothingTest`, `namedMarkRearmDropsOldStateMarkTest`, `namedTimerDoesNotInvalidateStateTimerTest`, `namedTimerMarkCancelsStateTimerTest`, `restartInstanceIdDropsOldMarksTest`, `sameStateGotoRearmsTimeoutTest`, `stateTimeoutRearmsWhenTargetHasDefaultTest`, `stateTimeoutToNonExistentKeepsSlotTest`, `unhandledRearmsDefaultTimeoutTest` | `bugNamedMarkKeepsGenerationTest`, `bugStateTimerFiresTwiceTest`, `bugStayKeepsOldTimerTest` | Yes |
| M05 | `receiveNamedMark`: do not bump generation on named mark acceptance (#341, case 8) | `armedMatchesSelection`, `currentGenStateMarkIsLive`, `staleStateNeverFires` | `namedMarkRearmDropsOldStateMarkTest`, `namedTimerMarkCancelsStateTimerTest` | None | Yes |
| G1 | `receiveStateMark`: add production guard (`fsm.rs:965` `state_timer_armed`) using model `stActive` | None | None | `bugNamedMarkKeepsGenerationTest` | Yes (equivalent) |
| G1M05 | Apply both G1 and M05 | `currentGenStateMarkIsLive`, `staleStateNeverFires` | `namedMarkRearmDropsOldStateMarkTest`, `namedTimerMarkCancelsStateTimerTest` | `bugNamedMarkKeepsGenerationTest` | Yes |
| M06 | `receiveStateMark`: accept state timeout mark from prior incarnation | `armedMatchesSelection`, `staleStateNeverFires` | `restartInstanceIdDropsOldMarksTest` | None | Yes |
| M07 | `namedMarkMatches`: accept stale-generation named mark | `singleFiresOnce`, `staleNamedNeverFires` | `cancelledTimerQueuedMarkDroppedTest` | None | Yes |
| M08 | `namedMarkMatches`: accept named mark from prior incarnation | `staleNamedNeverFires` | `restartInstanceIdDropsOldMarksTest` | None | Yes |
| M09 | `cancelNamedTimer`: leave entry in `timers` on cancel | `staleNamedNeverFires` | `repeatedTimerKeepsFiringUntilCancelledTest` | None | Yes |
| M10 | `startNamedTimer`: reuse old generation on replacement | `staleNamedNeverFires` | None | None | Yes |
| M11 | `stopActor`: keep named timers on stop | `stoppedNeverArms`, `stoppedNeverFires` | `stopClearsAllTimersTest` | None | Yes |
| M12 | `stopActor`: keep `Executor` state timer entry on stop | `stateTimerFiresOnce`, `stoppedNeverArms`, `stoppedNeverFires` | `stopClearsAllTimersTest`, `stopKeepsStateTimerSlotTest` | None | Yes |
| M13 | `stopActor`: clear slot on stop (pre-#361 behavior; previous M13 was the inverse) | None | `stopKeepsStateTimerSlotTest` | None | Yes |
| M14 | `acceptNamedWith`: leave accepted `Single` in `timers` | `singleFiresOnce`, `singleLeavesTable`, `staleNamedNeverFires` | `namedMarkRearmDropsOldStateMarkTest`, `namedTimerMarkCancelsStateTimerTest`, `singleRestartedUnderSameNameFiresOnceTest` | None | Yes |
| M15 | `acceptNamedWith`: remove repeating timer on first acceptance (#343) | `repeatStaysInTable` | `duplicateDeliveryStaysQueuedTest`, `repeatedTimerKeepsFiringUntilCancelledTest` | None | Yes |
| M16 | `receiveOrdinaryWith`: keep named timers on missing-state transition | `staleNamedNeverFires` | `gotoNonExistentClearsTimersTest` | None | Yes |
| M17 | `applyTransitionWith`: do not register deadline in `Executor` when arming | None | `defaultTimeoutOnEnterAndStayTest`, `forMaxAfterOverridesNoDefaultTest`, `gotoNonExistentUnderForMaxAfterArmsNothingTest`, `namedMarkRearmDropsOldStateMarkTest`, `namedTimerDoesNotInvalidateStateTimerTest`, `namedTimerMarkCancelsStateTimerTest`, `restartInstanceIdDropsOldMarksTest`, `sameStateGotoRearmsTimeoutTest`, `stateTimeoutRearmsWhenTargetHasDefaultTest`, `stateTimeoutToNonExistentKeepsSlotTest`, `stateTimerFiresOnceTest`, `stopKeepsStateTimerSlotTest`, `unhandledRearmsDefaultTimeoutTest` | `bugForMaxIgnoredTest`, `bugNamedMarkKeepsGenerationTest`, `bugStateTimerFiresTwiceTest`, `bugStayKeepsOldTimerTest` | Yes |
| M19 | `applyTransitionWith`: clear slot after `StateTimeout` mark | `armedMatchesSelection` | `forMaxAfterOverridesNoDefaultTest`, `gotoNonExistentUnderForMaxAfterArmsNothingTest`, `namedTimerDoesNotInvalidateStateTimerTest`, `stateTimeoutRearmsWhenTargetHasDefaultTest`, `stateTimeoutToNonExistentKeepsSlotTest` | None | Yes |
| M20 | `restartActor`: reuse `instance_id` on restart | `armedMatchesSelection`, `currentGenStateMarkIsLive`, `staleNamedNeverFires`, `staleStateNeverFires` | `restartInstanceIdDropsOldMarksTest` | None | Yes |
| M21 | `stateTimerDue`: allow one deadline to fire twice (#342) | `currentGenStateMarkIsLive`, `staleStateNeverFires`, `stateTimerFiresOnce` | `stateTimerFiresOnceTest` | None | Yes |
| M22 | `restartWith`: keep named timers on restart | `singleFiresOnce`, `staleNamedNeverFires` | None | None | Yes |
| M24 | `dropNamed`: leave dropped named mark in mailbox | None | `cancelledTimerQueuedMarkDroppedTest`, `gotoNonExistentClearsTimersTest` | None | Yes |
| M25 | `applyTransitionWith`: clear slot on `StateTimeout -> missing state` (pre-#344) | None | `gotoNonExistentUnderForMaxAfterArmsNothingTest`, `stateTimeoutToNonExistentKeepsSlotTest` | None | Yes |
| M26 | `dropState`: leave dropped state timeout mark in mailbox | None | `namedMarkRearmDropsOldStateMarkTest` | None | Yes |
| M27 | `acceptState`: leave accepted state timeout mark in mailbox | `currentGenStateMarkIsLive`, `staleStateNeverFires` | `forMaxAfterOverridesNoDefaultTest`, `gotoNonExistentUnderForMaxAfterArmsNothingTest`, `namedTimerDoesNotInvalidateStateTimerTest`, `stateTimeoutRearmsWhenTargetHasDefaultTest`, `stateTimeoutToNonExistentKeepsSlotTest` | `bugStateTimerFiresTwiceTest` | Yes |
| M28 | `applyTransitionWith`: mark newly armed deadline as already issued | None | `stateTimeoutRearmsWhenTargetHasDefaultTest` | None | Yes |
| M29 | `applyTransitionWith`: arm `forMax(After)` even on missing-state transition (#359 review) | `armedMatchesSelection` | `gotoNonExistentUnderForMaxAfterArmsNothingTest` | None | Yes |
| M30 | `stopActor`: set slot to `true` on stop (added #361) | None | `stopAfterUnarmedMessageKeepsEmptySlotTest` | None | Yes |

- Compared to the pre-#361 table, only 4 rows changed and 1 row was added, with zero changes in the invariant column: `stopKeepsStateTimerSlotTest` was added to M01, M12, and M17; M13 reversed direction (clearing the slot on stop, caught by `stopKeepsStateTimerSlotTest`); M30 (setting the slot on stop) was added.
- Every invariant has at least one mutant expected to break it (verified by the script).
- G1 is the only equivalent mutant (breaks zero positive runs and zero invariants, breaking only negative control `bugNamedMarkKeepsGenerationTest`, which demonstrates the guard hiding the bug). G1 uses `stActive` in place of `state_timer_armed`; although the two differ on `StateTimeout -> missing state`, `liveSid = -1` there so no current-generation mark is queued (§6.4 item 1). Under G1M05, `namedTimerMarkCancelsStateTimerTest` fails via `invariant` in `.expect` while the guard drops the stale mark. Prior M18 (removing the guard) became G1 in reverse; prior M23 (removing `alive` from `namedTimerDue`) became the baseline and was retired.
- M17 (never registering deadlines) and M28 (never firing armed deadlines) are liveness failures caught by positive runs rather than safety invariants.
- M25 (`StateTimeout -> missing state` clearing the slot) is caught only by `stateTimeoutToNonExistentKeepsSlotTest` and `gotoNonExistentUnderForMaxAfterArmsNothingTest` because `keptAfterMark` tracks the slot in `armedMatchesSelection`.
- M29 (arming `forMax(After)` on missing-state transitions) was added after #359 review; previously it passed all 28 runs and 20x10,000 simulation, and now fails both `armedMatchesSelection` and `gotoNonExistentUnderForMaxAfterArmsNothingTest`.
- M13 and M30 are caught by `stopKeepsStateTimerSlotTest` and `stopAfterUnarmedMessageKeepsEmptySlotTest` respectively.

**(b) Does every action occur during simulation?** (29 witnesses, 20 steps x 10,000 traces, seed `0x1`; trace length max 21, min 2, mean 14.66 vs prior mean 6.0):

| Witness | Reached traces | Witness | Reached traces |
|:---|---:|:---|---:|
| Ordinary message: arm via `forMax(After)` | 5193 | Ordinary message: `forMax(Infinite)` | 5537 |
| Ordinary message: arm via default timeout | 3465 | Ordinary message: do not arm | 8105 |
| Ordinary message: to missing state | 2722 | Named start (new) | 9052 |
| Named start (replace) | 5937 | Cancel (existing name) | 6792 |
| Cancel (unknown name) | 8474 | Named deadline fires | 6232 |
| 2+ named marks queued | 2273 | State timer deadline fires | 4330 |
| Named accept (`Single`) | 1534 | Named accept (repeating) | 1525 |
| Named accept (to missing state) | 328 | Named drop (prior incarnation) | 474 |
| Named drop (not in table) | 1512 | Named drop (stale generation) | 1052 |
| State accept (keep slot) | 855 | State accept (re-arm) | 1110 |
| State accept (to missing state) | 208 | State drop (prior incarnation) | 267 |
| State drop (stale generation) | 1384 | Restart | 3248 |
| Stop | 4093 | Prior incarnation marks remain after restart | 1029 |
| Stop: keep slot active (added #361) | 992 | | |
| Case 8 path: accept named while current-gen state mark queued, re-arming | 166 | Case 8 path: same, non-rearming | 136 |

- All 9 branches of `step` and all accept/drop sub-branches fired at least once (zero unreachable witnesses).
- Case 8 paths (accepting a named mark while a current-incarnation state mark of generation `stateGen - 1` is queued) occur in 1.66% (re-arming) and 1.36% (non-rearming) of traces (up from 0.2-0.3% previously). Counting `gen == stateGen - 1` avoids counting marks already stale before acceptance (which previously inflated counts to 247 and 211).
- The other 26 witnesses are unchanged from pre-#359, and the #361 update kept all 28 prior witnesses and trace lengths identical while `wStopKeepsSlot` reached 992 traces (9.92%).

**(c) Mapping between model state/actions and production (`crates/actor/bundle/src/kernel/actor/fsm.rs`):**

| Model | Production | Matches? |
|:---|:---|:---|
| `curInst` / `nextInst`, `restartWith` | `instance_id` (`fsm.rs:122`, `NEXT_INSTANCE.fetch_add` at `:149`); restart creates a new `Fsm::new()`, old incarnation runs `post_stop_with_context` (called by default `pre_restart`). | Incarnation separation matches. `restartWith` always clears `timers` and puts old entries into `deadEids` (matching pre-fix). After #357, restarting with `stopReason` set leaves old `Executor` entries intact (matching upstream; §11.3, §11.8 b3), making the model **stronger than production** (§11.9). |
| `stateGen` | `state_generation` (`:123`), incremented in `cancel_state_timer_with_context` (`:396-402`). | Matches. |
| `stActive` | `test-support` `state_timer` (`:129`) and synchronized `FsmHandle::state_timer_active` (`test_support/fsm_handle.rs:124`, updated together in `cancel_state_timer` / `arm_state_timer` at `fsm.rs:727-745`); upstream `timeoutFuture.isDefined`. | Matches by code reading (§6.4 item 4). On stop, model keeps it while pre-fix cleared it (measured in §11.4); matches after #361 (§6.4 item 6). Both are internal values unreadable via `TestFsmRef` once stopped (§11.4). |
| `stGen` / `stSid` | `state_generation` passed to `Executor` by `arm_state_timer_with_context` (`:405-412`); `stSid` is model-only. | Generation matches. Pre-fix `state_timer_armed: Option<u64>` (`:124`) checked at `:965` is absent in the model and removed in #356 (§6.4 item 1). |
| `liveSid` / `stIssued` / `stateTimerDue` | `Executor` state timer entry (`executor_value.rs:1182` `schedule_fsm_state_timer`, `:1200` `cancel_fsm_state_timer`, `:1227` `fire_due_timers` consumes once). | Matches, except zero-delay sends the mark immediately on reservation without an index row (`executor_value.rs:1139-1162`, §3.1(c)), corresponding to `stateTimerDue` firing right after arming. `checked_add` overflow also skips indexing (§6.4 item 7), which the timeless model omits. |
| `namedGen` / `timers`, `startNamedTimer` / `cancelNamedTimer` | `FsmTimerState::named_timer_gen` and `timers` (`fsm_view.rs:65-72`), queued in `pending_ops` and flushed by `flush_timer_ops` (`fsm.rs:360-394`). | Matches (model combines table update and `Executor` sync into one step; table immediacy is identical). |
| `namedTimerDue` | `executor_value.rs:1177` `schedule_fsm_named_timer` fired by `fire_due_timers`. | Matches, except model allows `Single` to fire repeatedly (§6.4 item 5). |
| `receiveOrdinary` | Tail of `receive` (`fsm.rs:986-987`) + `offer_event` + `apply_next` (`:425-459`). | Matches. Subscribe, unsubscribe, and `ListenerTerminated` (`:910-925`) do not bump generation and are outside the model. |
| `receiveNamedMark` / `acceptNamedWith` / `dropNamed` | `FsmTimerMark::Named` (`:928-959`): checks instance, name, generation; removes `Single`; cancels state timer and bumps generation. | Matches. |
| `receiveStateMark` / `acceptState` / `dropState` | `FsmTimerMark::StateTimeout` (`:961-976`). | Instance and generation checks match; pre-fix extra `state_timer_armed` check (§6.4 item 1) is removed in #356. |
| Missing-state transition (`gotoNonExistent`) | `apply_next` `!moved` (`:435-446`): clears table, `Executor` entries, and `state_timer_armed = None`. | Matches pre-fix (always clears). After #357, production skips clearing when `stopReason` is set, making the model **stronger than production** (§6.4 item 3, §11.9). |
| `stopActor` | `post_stop_with_context` (`:990-999`) `clear_fsm_timers` (`executor_value.rs:1119`) + `post_stop` (`fsm.rs:1001-`), and `FsmHandle::clear` (`test_support/fsm_handle.rs:239-245`); becomes `terminate` after #357. | Deadline/table cleanup matches. Slot preservation matches after #361. After #357, stopping with `stopReason` set preserves entries in production, making the model stronger (`stoppedNeverArms`, `stoppedNeverFires`, §11.9). |
| 10 negative-control actions | Absent in production (faulty variants). | Excluded from `step`, as required. |
| Unmodeled features | `FsmControl` (`fsm.rs:775-870`), `pre_start` initial timeout (`:888-899`), multiple `when_with_state_timeout` composition, `replying`, `Transition` notifications, `whenUnhandled` replacement. | All outside model scope ((d)). |

**(d) Scope and blind spots:**

- Constants: 4 states (0 without default timeout, 1 and 2 with default timeout, 9 missing), 2 timer names (`"a"`, `"b"`), 3 override kinds (`After(d)` has no duration value), 2 timer kinds (`Single` and repeating; no `FixedDelay` vs `FixedRate`), 1 actor, no state data.
- CI (`scripts/quint-check-specs.sh`) runs `quint test` (31 runs) and `invariant` for 20 steps x 10,000 traces (random seed). Locally (load average 20-30), `quint test` took 0.8s and `quint run` took 6.6s (not measured on CI). **CI does not run the mutation script**; (a) and (b) are run manually when modifying the spec.
- Not covered by this model:
  - Real time, deadline ordering, `(deadline, seq)` order, `FixedRate` catch-up counts, zero-interval panic (covered by P1 and P2).
  - Replies (`Cancel`), `Transition` notifications, warnings, subscriptions, `whenUnhandled`, initial state timeout, negative finite `forMax` (upstream `:908` falls back to default timeout when `d.length < 0`).
  - Restart after stop (not built, §6.1).
  - Liveness (that deadlines actually fire) is checked by runs (M17, M28) and P2 (§10.2), not invariants.
  - Delay values: zero delay (immediate send without index row) and `FSM_TIMER_MAX_DELAY` (§6.4 item 7, #362) are checked by P1 deterministic scenarios (§10.2).
  - `stopReason` (#357): model always clears timers on missing-state transitions and stops, stronger than post-#357 production (§11.9).

### 6.6 Items outside `.qnt` (owned by tests)

- **FSMTimingSpec cases 2 and 4 `Cancel` reply (#313):** the omission was `replying(Cancel)` in the test's state function, not a kernel bug (kernel sends `replies` before transition notifications at `fsm.rs:613-676`, matching `FSM.scala:890-892`). No kernel model can catch an omitted reply in test code; tests own this (§10).
- **P1-P3 (#314):** per the §5 table, timestamps, ordering, counts, and I6/I7 are owned by tests (§10).

### 6.7 Remaining weaknesses

- `quint run` is sampled simulation; deterministic runs supplement invariant coverage (case 7, 8, 9 shapes and double-firing).
- Traces terminate on stop; `lifecycleDraw` raised mean length to 14.7 of 20 steps, but combinations deeper than 40 steps are not explored.

## 7. Inputs that can break the system

| Input | What can go wrong | Design mitigation / test target |
|:---|:---|:---|
| Calling `is_timer_active("x")` or `cancel_timer("x")` immediately after `start_single_timer("x", ...)` in the same handler | A deferred command buffer returns `false` or scrambles ordering | `FsmView` updates the live table immediately (§3.1(a), P1) |
| Starting a timer inside `on_transition_with_view` | Legacy `on_transition` lacks `&FsmView` | Add `on_transition_with_view` and flush `pending_ops` to `Executor` right after transition handlers return (case 6) |
| `Fsm` without `initialize()` calling `context.stop(self)` while returning `stay()` in `when_with_state_timeout` | `stay()` arms a state timer that becomes a `DeadLetter` if not cancelled on stop | `stay()` arms the default timeout in `make_transition` and `post_stop_with_context`'s `terminate` cancels it immediately (case 3, I4; after #357, `Executor::clear_fsm_timers` is removed, §11.3 items 11 and 13) |
| Receiving an unhandled event in a state with a default `stateTimeout` | Current `fsm.rs:587-590` loses the state timer | On unhandled events, emit warning then run `make_transition` with `FsmState::stay()` (I1, Quint `bugUnhandledDoesNotRearmTest`, P2) |
| Restarting a normal `Fsm` while timer marks remain queued in the mailbox | New incarnation starts at generation 0 and collides with stale generation 1 | Assign unique `instance_id` per `Fsm::new()` and stamp all marks (I2, Quint `bugRestartReusesInstanceIdTest`, P1); only named marks check `instance_id`, while state timeout marks match on generation alone as upstream (#424, §3.1(a)) |
| Both `TestFsmRef::drive_timers` and `Executor` deadline index running | Double-firing breaks `TestFSMRefSpec` and repeating timers | Remove `TestFsmRef::drive_timers` and unify on `Executor` as the sole driver (§3.1(c)) |
| Timer names that are empty, contain wildcards (`*`), are very long, or contain non-ASCII | Misinterpretation or rejection of timer names | Treat as exact-match `String` keys verbatim (P1) |
| Delays near `Duration::ZERO` / `Duration::MAX`, or missing clock | Infinite immediate-fire loop, addition overflow panic, silent ignore | Panic at arm time when exceeding `FSM_TIMER_MAX_DELAY` (`10ms * i32::MAX`, about 248.55 days) per upstream `checkMaxDelay` (#362, §6.4 item 7, §11.5); exact limit is accepted; `checked_add` overflow (no fire) stays as backstop; missing clock panics with FSM-specific message; `Duration::ZERO` splits into the two rows below (§3.1(c), P1, P2) |
| **Repeating timer with interval 0 or shorter than one firing pass** (`start_timer_with_fixed_delay(.., Duration::ZERO)`, `FsmControl::StartTimer { kind: FixedRate, delay: 1ns }`, manual clock) | Next deadline is `<= now`, causing `fire_due_timers` to loop forever, hang the executor, and grow the mailbox unboundedly | Panic at arm time for repeating intervals `<= 0` per `LightArrayRevolverScheduler.scala:242-246` `checkPeriod` (reaches supervision as state-function failure). Read `now` once per firing pass and fire only entries `<= now`. `FixedRate` catch-up matches upstream (§3.1(c), P1) |
| Single-shot timer with `Duration::ZERO` | Immediate firing | Deliver immediately per `LightArrayRevolverScheduler.scala:223-227`: enqueue at mailbox tail upon `Executor` reservation (when `pending_ops` flushes) without an index entry; no re-entrancy, 1 fire = 1 message (§3.1(c), P1, P2) |
| FSM timers (named and state) sharing a deadline with a receive timeout | Firing order varies by implementation, breaking P1/P2 model matching and case 8's stale-mark drop path | Key index by `(deadline, seq)` and share one `seq` counter with receive timeouts (§3.1(c), P1, P2) |
| Timer message is `"PoisonPill"` / `"Kill"` | Wrapping in `FsmTimerMark` delivers it to the state function instead of stopping/killing the actor | Send auto-received messages unwrapped per `FSM.scala:141-145` (§3.1(c)) |
| Calling `system.actor_of` inside a `Props::new` closure | Re-entrancy panic on `Executor::lend` exclusive lock | Use `context.actor_of` / `actor_of_with_strategy` in `pre_start` for nested spawns (cases 6, 12); in case 1, test body spawns inner first and passes ref to outer factory (§1.3, §1.3.1) |
| Spawning a failing inner actor as a child of a failing outer actor | Suspending/stopping outer discards held child failure (`entry.held`), turning `occurrences = 2` into 1 | Spawn both outer and inner as siblings under `/user` from the test body as upstream (§1.3, §1.3.1) |
| Registering and disarming multiple filters in `EventFilter::filter_events` | `Vec::remove` in `EventSinkRegistry::disarm` shifts indices | Switch to stable monotonic IDs (§3.5) |
| Passing empty, non-existent, or stopped child name to `child` | Stale entry falsely returns `Some` | `ParentEntry.children` removes stopped children upon termination, returning `None` (case 12, P3) |

## 8. Impact

- **Public API (`fraktor-actor`):**
  - Additions: `FsmTimeout`, `Fsm::when_with_state_timeout`, `Fsm::on_transition_with_view`, `Fsm::with_state_display`, `FsmState::for_max`, `FsmState::with_unhandled`, `FsmState::clear_unhandled`, 5 timer methods on `FsmView`, `Message::with_display`, `Message::display_text`, `ActorContext::child`, `Logging::LogEvent::cause_message` (trait method with default impl).
  - Breaking changes to existing signatures or trait bounds: **0** (no type parameter change on `FsmView<S>`, no bound change on `Fsm<S, D>`, no change to `Message::new` or `Debug for Message`, existing `LogEvent` impls unchanged).
- **Public API (`fraktor-testkit`):**
  - Additions: `EventFilter::with_source`, `contains`, `with_occurrences`, `FraktorSpec::filter_events`, `FraktorSpec::intercept`. Existing `with_message` and `start` now apply to `Error`, `Warning`, and `Info`.
  - Representation change: convert `EventFilter` from a `pub enum` exposing variants to an opaque `pub struct` (0 workspace sites construct or match variants directly; constructor and refiner signatures unchanged).
  - `TestFsmRef` public API is unchanged (`stop_driver` is `pub(crate)`, not public); internal `drive_timers` thread and `stop_driver` field are removed in favor of the `Executor` deadline index.
- **Impact on existing tests:**
  - `crates/actor/bundle/tests/unhandled_notification_spec.rs:132`: unaffected because `Message::new`'s `Debug` output is unchanged.
  - `ActorInitializationException` path (§3.4): unaffected because the path goes into `cause_message`, leaving `message` unchanged.
  - `crates/actor/bundle/tests/local_actor_ref_provider_spec.rs:105` and `crates/actor/bundle/tests/actor_configuration_verification_property_test.rs:143`: previously passed only because `Warning` discarded `with_message`. In Stage 2, switch to `start(...)` prefix matching rather than locking in the current non-upstream format (§3.5, L11).
  - **One `TestFsmRef` unit test (L6):** `the_timer_driver_ends_when_the_machine_stops_for_good` (`crates/actor-testkit/bundle/src/test_fsm_ref/test_fsm_ref_value_test.rs:41-55`) reads `fsm.stop_driver` and will not compile once `drive_timers` and `stop_driver` are removed. **Because the implementer cannot edit tests, the red-test author must:**
    1. Delete that test (its subject `drive_timers` no longer exists).
    2. Add a unit test under `crates/actor/bundle/src/kernel/executor/` (where index inspection is `pub(crate)`) verifying that after `system.stop(&target)` and `run_until_idle()`, no FSM deadline entries remain for that actor.
    3. Add a test verifying that `#181` design line 219 (`TestFsmRef::is_timer_active` sees internally started timers) holds via `FsmHandle` synchronization.
- **Separate follow-up items (not fixed in this issue):**
  - `SharedTables::publish_unhandled` message format (`"unhandled message from {path}: {message:?}"`) differs from upstream `TestEventListener.scala:583` (`s"unhandled message from $sender: $msg"`, with `Actor[path]` and unquoted string).
  - `EventSinkRegistry::publish` counted an event against every matching filter rather than only the newest matching filter (§3.5). Fixed in #382 (PR #583, `e6ae767`).
  - Regex `pattern` support (requires deciding whether to add `regex` to testkit, §3.5).
  - Missing-state transition did not emit error log `"Next state X does not exist"` (§3.1(a)). Fixed in #426 (PR #656, `a19f3c1`).
- **`test-support` layout:** extract marks into `pub(crate) enum FsmTimerMark`, keeping `FsmControl` and `FsmHandle` gated behind `#[cfg(feature = "test-support")]`. Verify zero leakage in Stage 2 with `cargo clippy -p fraktor-actor --lib -- -D warnings` (without `test-support`).
- **Impact on `#234` Stages 5 and 6 ([Issue #256](https://github.com/fraktor-io/fraktor-rs/issues/256), [Issue #257](https://github.com/fraktor-io/fraktor-rs/issues/257), L8):** zero conflict with `Scheduler` port. Record in `#257` that FSM timers migrate alongside `ReceiveTimeout` from `Executor`'s deadline index to `Scheduler` in Stages 5-6, and record `#200` §13-3 condition (c) in both `#256` and `#257`: **in Stage 5's multithreaded dispatcher, idle FSM timers do not fire** (no actor driving `run_one`/`await_envelope` checks their deadlines).
  - Compliance with `#200` condition (b) ("no general timer table"): the FSM index holds only `FsmTimerSlot` (`State`, `Named(String)`) and `FsmTimerMark`, keeps `receive_timeout_index` separate, and introduces no `Scheduler` port.
- **Ledger:** updated in Stage 2.
  - `FSMTimingSpec`: `total: 10, ported: 8, passing: 8, status: unported` (no `verified_against`). Defer cases 7 and 8 until after `#257` and open a follow-up issue (`pr288-decisions.md` decisions 5 and 6).
  - `ActorRefSpec`: defer cases 3 and 4 until serialization design (with revisit note); defer case 5 byte round-trip while counting its 4 properties now; mark case 1 subcase 1 as `cases.not_built` (category: "target does not exist in Rust (language difference)", owner-approved 2026-11-27); count case 1 subcases 2-13 and cases 2 and 5-12 now.
  - Document the return stage for all deferred items (cases 3-5 byte serialization, FSMTimingSpec cases 7-8) in the PR body as well.
  - **Note on `ActorRefSpec` red counts (23/20/20, inherited from #182, not computed here):** the `red (23/20/20)` in `pr287-design-fix-report.md:20,38` belongs to [#182](https://github.com/fraktor-io/fraktor-rs/issues/182) (#287)'s `testkit:TestActorRefSpec` node (an earlier draft miswrote `ActorRefSpecSpec`). At design time, `ledger/nodes.yaml:846-871` had `actor-tests:ActorRefSpec` at `cases.total: null` (`triage.kind: pending`); on `main` `c3641762` (`ledger/nodes.yaml:1037-1057`), it has `cases.total: 12, ported: 10, passing: 10` (`status: red`, `triage.kind: pending`). Neither has `23/20/20`. **This design does not set ledger numbers** (Stage 2 updates them). Unlike #182 (which deferred cases 3, 5, and 6 to Stage 7b), #198 ports case 6 now and defers only cases 3-5 byte serialization (§1.5). Stage 2 decides whether to adopt #182's subcase counting convention after checking #182's ledger node.
- **Persisted data and upstream:** no impact.

## 9. Change log (responses to independent design review and Bugbot)

Records decisions and edits addressing all 15 findings from the independent design review (`pr288-design-review.md`, pinned HEAD `4379e3f73ab4df22792fcd4e6228b3033af690f0`: 4 High, 6 Medium, 4 Low) plus 1 Cursor Bugbot finding on PR #288. All 15 were resolved. For 3 suggested fixes, re-reading upstream led to a better upstream-aligned alternative (H2 putting path in `message`, H2 `pattern`, and H4 nested child creation in `pre_start`; reasons below). Additional self-found fixes appear below the table.

This section (including §9.0-§9.1) is the PR #288 record; production and test line numbers reflect baseline `53014ed`. Upstream line numbers were verified against Pekko v2.0.0 (#427, 2026-12-03), and subsequent changes on `main` are noted at the end of relevant entries.

| Finding | Action | Resolution and locations |
|:---:|:---:|:---|
| H1 | Fixed | Added `Fsm::on_transition_with_view` and specified 1:1 rules from `FSM.scala:511-513, 755-763, 768-772, 817-914` for `stay()`, unhandled events (warning + `FsmState::stay()`), `TimeoutMarker`, and multiple `when_with_state_timeout` (`timeout.or(existing)`). Made `FsmView` timer ops update the live table immediately for same-handler `is_timer_active` (§1.2, §3.1(a), §4 I1/I3, §6, §7). |
| H2 | Fixed (2 alternatives) | Added `Message::with_display`/`display_text` (preserving `Debug for Message` and `unhandled_notification_spec.rs`, replacing blanket impl with `PlainPayload`/`DisplayPayload`), `Fsm::with_state_display` (preserving `Fsm<S, D>` bounds), and `ActorContext::publish_warning` (`pub(crate)`) to emit `"unhandled event {event} in state {state}"`. Converted `EventFilter` to an opaque struct, enabled `with_message`/`start` on all levels, added `with_source`/`contains`/`with_occurrences`/`filter_events`, matched `Error` against both `message` and `cause_message`, and switched `EventSinkRegistry` to stable IDs. **Alternative 1:** did not format `ActorInitializationException`'s `message` as `"{path}: {message}"` because upstream puts the path in `cause.getMessage` and keeps `logMessage` as the root cause message (`ActorCell.scala:682-700`, `Actor.scala:202-204`, `FaultHandling.scala:404-422`); used `Error::with_cause_and_message` and `LogEvent::cause_message` instead. **Alternative 2:** named substring check `contains` instead of `pattern` to avoid implying regex or adding `regex` to testkit. Documented the 2 existing tests that passed via silent argument dropping (§2.1, §2.2, §3.2, §3.4, §3.5, §8). |
| H3 | Fixed | Rejected old Options A and B; adopted top-recommended Option C (`#200` PR #283 `Executor` `BTreeMap` deadline index + `Clock` + `await_envelope` truncation), avoiding conflict with `#234` Stage 6 ([Issue #257](https://github.com/fraktor-io/fraktor-rs/issues/257)) `Scheduler` port and enabling unified migration with `ReceiveTimeout` (§2.1, §3.1(c), §8). |
| H4 | Fixed (1 alternative) | Documented async `Create` (`executor_value.rs:1236-1330, 1591-1624`) and removed the erroneous "does not return ref" claim. Listed all 13 subcases of case 1 in §1.3.1, separating unbuildable `ActorCell.contextStack` prohibition from portable checks. Avoided re-entrancy panic from calling `actor_of` inside a `Props` factory by spawning inner first in the test body and passing its ref to the outer factory. **Alternative:** rejected spawning inner in `pre_start` for case 1 because outer's failure suspends outer and drops held inner failures (`entry.held`), turning `occurrences = 2` into 1 (§1.3, §1.3.1, §1.5 decision 4, §4 I7, §7). |
| M1 | Fixed | Assigned unique `instance_id` per `Fsm::new()` via `portable_atomic::AtomicU64`, separated `state_generation` and `named_timer_gen`, extracted `pub(crate) enum FsmTimerMark` while keeping `FsmControl` in `test-support`, and synced `FsmView` ops to `FsmHandle` (§3.1(a)(b), §4 I2, §6, §8). Later: #424 reverted state timeout marks to generation-only matching (PR #604, `673b726`, §3.1(a)), leaving `instance_id` filtering on named marks only. |
| M2 | Fixed | Placed `with_unhandled` / `clear_unhandled` on `FsmState<S, D>` instead of breaking `FsmView<S>` (0 existing tests modified, §3.1(d), §3.2(c), §8). |
| M3 | Fixed | Replaced the 2-file split with a single `crates/actor/kernel/specs/interface/fsm_timing_contract.qnt` matching `scripts/quint-check-specs.sh` with `val invariant`, 11 positive tests, and 8 negative controls (§6). |
| M4 | Fixed | Specified `ignore_msg` (`FSMTimingSpec.scala:29-31`), `spec.test_kit_mut().expect_no_message(spec.remaining())` (avoiding double dilation), and independent `FraktorSpec` + `StateMachine` per case (§1.2). |
| M5 | Fixed | Strengthened ActorRefSpec case 5 `EmptyLocalActorRef` checks to all 4 properties and documented escalations (including upstream serialization grep results) in §1.5 (§1.3, §1.5). |
| M6 | Fixed | Eliminated the 1ms polling thread via Option C and distinguished dilated `StateMachine`/`WorkerActor` delays from undilated `StoppingActor` 200ms per upstream (§1.2, §1.3). |
| L1 | Fixed | Updated baseline to `main` `53014ed` (with PR #275 and #283) and corrected facts for `Executor` deadline index, `FraktorSpec::receive_while`, `PoisonPill`/`Kill`, and `expect_msg_terminated` (§2.1, §2.2). |
| L2 | Fixed | Documented follow-up issue for case 8 and deterministic P1 manual-clock sequence for case 7; later both cases 7 and 8 were deferred until after `#257` (§1.5 decisions 5 and 6). |
| L3 | Fixed | Documented case 6 parent relationship, case 7 `ActorRef::forward(&inner, message, context)`, and case 11 `EventFilter::typed("ActorKilledException")` (§1.3). |
| L4 | Fixed | Documented Option C + `ActorSystem::set_clock` for P1/P2 and `run_until_idle()` name release for P3 (§5). |
| Bugbot (Dual timer drivers would double-fire) | Fixed | Retired `TestFsmRef::drive_timers` thread under Option C so all FSMs run on `Executor`'s single deadline index (§3.1(c), §4 I4, §7, §8). |

### 9.0 Responses to re-review (PR #288: 4 Medium, 11 Low)

Addresses all 15 findings from the independent re-review (`pr288-design-rereview.md`, baseline `deb6486`: 0 High, 4 Medium, 11 Low). All 15 were applied without rejections, alongside transcribing owner rulings (`pr288-decisions.md`) into §1.5 and aligning cases 7 and 8.

| # | Severity | Resolution and locations |
|:---:|:---:|:---|
| M1 | Medium | Moved `EventFilter::filter_events` to `FraktorSpec::filter_events(&mut self, ...)` / `FraktorSpec::intercept(&mut self, ...)` because `EventFilter::intercept` takes `&mut ActorSystem` (not `Clone`, `actor_system_value.rs:89-95`), preventing `spec.within`/`test_kit_mut()` inside the block. Kept `EventFilter::intercept` for single-filter cases not borrowing `spec` (§3.5, §1.2 case 10, §1.3 cases 2 and 11, §8). |
| M2 | Medium | Panic at arm time for repeating timer intervals `<= 0` per `LightArrayRevolverScheduler.scala:242-246` `checkPeriod`. Read `now` once per firing pass in `fire_due_timers`; documented `FixedRate` catch-up (§3.1(c), §7). |
| M3 | Medium | Changed index key from `(deadline, ActorKey, FsmTimerSlot)` to `(deadline, seq)` to preserve upstream LARS FIFO bucket ordering (named timer booked in state function before state timer booked in `makeTransition` at `FSM.scala:906-912`, `:908`, `:911`). Shared `seq` with receive timeouts and P1/P2 reference models (§3.1(c), §5, §7). |
| M4 | Medium | Added `promise_intercept` (`catch_unwind` -> send -> `resume_unwind`) to propagate creation failures to the caller in case 1 subcases 2-12 and case 2, matching `promiseIntercept`/`wrap` (`ActorRefSpec.scala:128-144`), with exact message checks in subcase 13 (`"Ur state be b0rked"`) and case 2 (empty). Added upstream `Promise` target column to §1.3.1 (§1.3.1, §1.3 case 2). |
| L1 | Low | Rewrote Quint `armedMatchesSelection` independently from `selectionShouldArm` so mutations to `selectionShouldArm` cannot hide by moving both sides; refined `keptAfterMark`, `singleLeavesTable`, and added `singleFiresOnce`. Verified both review mutants now fail `quint run` (§6). |
| L2 | Low | Corrected §9 M3 positive test count to 11 and aligned §6 counts (`quint test` 19 runs). |
| L3 | Low | Fixed cases 6 and 7 to spawn `nested`/`inner` in the test body first (matching constructor `system.actorOf` at `ActorRefSpec.scala:367-377, 379-388`), limited `pre_start` nesting to case 12 and illustrative parents, corrected inner `Create` ordering explanation, and fixed `weak.try_actor_of` to `spawn_child`/`try_spawn_child` (`weak_actor_system.rs:77, 112`) (§1.3). |
| L4 | Low | Placed `pub enum FsmTimerKind` in a private module and re-exported with `#[cfg(feature = "test-support")] pub use` (avoiding E0364 on `pub(crate)`) (§3.1(b)). |
| L5 | Low | Clarified I4 from "no further firings or DeadLetters" to "no new deadlines fire after stop", noting pre-stop queued marks may still produce `DeadLetter` as upstream (§4 I4). |
| L6 | Low | Documented in §8 how the red-test author deletes `the_timer_driver_ends_when_the_machine_stops_for_good` (`test_fsm_ref_value_test.rs:41-55`) and replaces it with index-empty and `FsmHandle` sync tests (§8). |
| L7 | Low | Send `"PoisonPill"` / `"Kill"` unwrapped per `FSM.scala:141-145` and remove `Single` from live table on send (§3.1(c), §7). |
| L8 | Low | Documented compliance with `#200` §13-3(b) and transcribed §13-3(c) ("idle FSM timers do not fire in Stage 5 pool") to both `#256` and `#257` (§3.1(c), §8). |
| L9 | Low | Placed `TestUnhandled` outside `within` in case 10 (`FSMTimingSpec.scala:149`) and noted `start_fsm` does not call `initialize()` (§1.2). |
| L10 | Low | Distinguished consuming from `Executor`'s index on firing vs removing `Single` from FSM's live table `timers` on mark receipt (`FSM.scala:823-831`) (§3.1(c)). |
| L11 | Low | Defaulted the 2 existing tests to `start(...)` prefix matching instead of exact-matching the current non-upstream format (§3.5, §8). |

### 9.0.1 Cross-check responses (separate session reviewing `cc49745`, 4 items)

| # | Finding | Resolution |
|:---:|:---|:---|
| 1 | Case 6 marked "port" while no decision explicitly mentioned Stage 7b | None of the 6 rulings in `pr288-decisions.md` defer case 6; confirmed §1.3 ("port") as authoritative and documented the contrast with #182 in §1.3 case 6 and §1.5. |
| 2 | No basis in design for ledger `red 23/20/20` | Clarified in §8 that `23/20/20` belongs to #182 (`testkit:TestActorRefSpec`, `pr287-design-fix-report.md:20,38`), not `actor-tests:ActorRefSpec`, and this design does not fix ledger numbers. |
| 3 | 3 upstream citation inaccuracies | (a) `FSM.scala:901-904` defines `scheduleTimeout`, while call sites are `:908` / `:911` (`:906-912`), fixed in §3.1(c) and §9.0 M3. (b) Subcase 2 `:160` `result` is bound by `wrap` at `:158` (`:158-162`). (c) `FaultHandling.scala:406-413` uses `getCause.getMessage` only when a cause exists, otherwise `e.getMessage`, updated in §3.4. |
| 4 | 2 doubts about red-test writability | (a) Documented existing `DeadLetter` subscription API in §1.3.2 (6 workspace usages). (b) Documented `source` equality proof in §3.2(b) (`ActorRef::path()` shares `Arc<ActorPath>`, verified by `occurrences`). |

### 9.1 Self-found fixes outside review

| Finding | Fix |
|:---|:---|
| Zero-argument `expectNoMessage()` in FSMTimingSpec cases 4-6 waits for default 100ms dilated (`TestKit.scala:733-734`, `reference.conf:26`), not `remaining` | Updated §1.2 to use `settings.dilated(settings.expect_no_message_default_timeout())`; only cases 1-3 use `remaining`. |
| Dropping `mailbox.hasMessages` wait in case 7 skips testing stale queued-mark drop | Deferred case 7 until after `#257` alongside case 8 (decision 6), backed by P1 and Quint. |
| Blanket `Payload` impl prevents overriding only `DisplayPayload` | Switched §3.2(a) to two private wrappers (`PlainPayload` and `DisplayPayload`). |
| Missing-state `goto` calls `terminate` to clear named timers (`FSM.scala:886-888, 933-939`) | Added to §3.1(a) and Quint (`gotoNonExistentClearsTimersTest`); error log tracked separately (§8) and later fixed in #426 (PR #656, `a19f3c1`). |
| Upstream `filter` counts an event only against the newest matching filter; port counted all | Kept separate because filters here do not overlap (§3.5, §8); later fixed in #382 (PR #583, `e6ae767`). |
| `main` advanced to `53014ed` | Rebased and updated `executor_value.rs` line numbers to `53014ed`. |

### 9.2 PR #288 Quint audit responses (#341-#344, 2026-11-28)

Addresses 9 items from `audit-288-qnt.md` (Opus 5.5). Edited only `fsm_timing.qnt`, this design, and `scripts/quint_fsm_timing_mutants.py` (no test or production code touched).

| Audit | Issue | Resolution and locations |
|:---:|:---:|:---|
| 1 | #341 | Added invariant `currentGenStateMarkIsLive`, run `namedMarkRearmDropsOldStateMarkTest`, and negative control `bugNamedMarkKeepsGenerationTest`. Removed `stActive` from model acceptance (matching upstream; equivalence verified by G1). Mutant M05 now fails the invariant and both runs. Documented production guard at `fsm.rs:965` hiding M05 and opened follow-up issue (§3.1(a), §6.4 item 1, §6.2, §6.3, §6.5, decision 5). |
| 2 | #342 | Changed `stateMarks` to `List`; added `stateTimerFiresOnce`, `stateTimerFiresOnceTest`, and `bugStateTimerFiresTwiceTest`. Double-fire mutant M21 fails 3 invariants and the run (§6.1-§6.3, §6.5). |
| 3 | #343 | Added `repeatStaysInTable` and `repeatedTimerKeepsFiringUntilCancelledTest` (case 9 shape), killing M15. Clarified why `Cancel` reply stays in tests and split P1-P3 vs Quint scope (§5, §6.6, §10). |
| 4 | #344 | Kept `stActive` `true` on `StateTimeout -> missing state` (`FSM.scala:939`) and renamed run to `stateTimeoutToNonExistentKeepsSlotTest` (§3.1(a), §6.3, §6.4 item 4). |
| 5 | #344 | Replaced "1:1" claims in header comments and §3.1(a) with explicit difference lists (§3.1(a), §6.4). |
| 6 | #344 | Updated §6 to match current spec (state, 11 invariants, 28 runs, scope). |
| 7 | #344 | Enabled `namedTimerDue`/`stateTimerDue` solely from `Executor` entries, added `stoppedNeverFires` (killing M11/M12 behaviorally), and weighted `restartActor`/`stopActor` 1-in-4 to raise mean trace length from 6.0 to 14.7 (§6.1, §6.5). |
| 8 | #344 | Rewrote `bugStayKeepsOldTimerTest` using `receiveOrdinaryWith(stateGen, ...)` so zero negative controls edit ghost state manually (§6.3). |
| 9 | #344 | Documented `liveSid` as `Executor` state timer entry (not ghost state, §6.1). |

- New issues filed (2026-11-28): (1) [#356](https://github.com/fraktor-io/fraktor-rs/issues/356) remove `state_timer_armed` check at `fsm.rs:965` (§6.4 item 1), (2) [#357](https://github.com/fraktor-io/fraktor-rs/issues/357) align `terminate` `stopReason` gating with upstream (§6.4 item 3), and (3) [#358](https://github.com/fraktor-io/fraktor-rs/issues/358) dynamically verify `is_state_timer_active` stays `true` after `StateTimeout -> missing state` (§6.4 item 4).
- Re-checked invariants I1-I7 and §5, added Quint coverage for repeating timers and non-double-firing, aligned `StateTimeout` slot preservation on missing-state transitions, and noted missing P1/P2 files in §1.4 and decisions 5-6 (also updated §1.2 cases 7-8 in §9.3).

### 9.3 PR #359 adversarial review and PR thread responses (2026-11-28)

Addresses 14 contradictions, 3 carryover items, 1 §9.2 overstatement, 7 unspecified handoff items from `review-359-adversarial.md` (Opus 5.5, baseline `c6a3bdc`), plus 4 PR threads (3 findings). All verified and applied; only `fsm_timing.qnt`, this design, and `scripts/quint_fsm_timing_mutants.py` were edited.

| Finding | Resolution and locations |
|:---|:---|
| 1-1.1 (negative control numbering) | Aligned `.qnt` `Defect` numbers with §6.3 (7-8 review L1, 9 #341, 10 #342). |
| 1-1.2 (case 8 run comment) | Changed "to state without timeout" to "to state that does not arm a state timer (B with `forMax(Infinite)`)". |
| 1-1.3, 3.1-2 (where `stActive` clears, `isStateTimerActive` after stop) | Aligned `.qnt` `stActive` comments with code and documented clearing the slot on stop as stronger than upstream (`FSM.scala:929, 939`) in `.qnt`, §3.1(a), §6.2, §6.4 item 6, §6.5 M13. |
| 1-1.4 (§5 table and §6.2 missing-state selection) | Strengthened `armedMatchesSelection` to check missing-state never arms under any override, added `gotoNonExistentUnderForMaxAfterArmsNothingTest` and mutant M29 (`arms = actualArm`), killing M29 in both (§5, §6.2, §6.3, §6.5). |
| 1-1.5 (G1 vs production guard) | Documented G1 using `stActive` in place of `state_timer_armed` and why equivalence holds in §6.4 item 1, §6.5, and script comments. |
| 1-2.6 ("unfiled" references) | Replaced 5 references with #356, #357, #358 (§3.1(a), §6.4, §9.2). |
| 1-2.7 (mutant count) | Corrected count (`c6a3bdc` had 28, now 29 with M29; later 30 with M30), listed IDs in §6.5(a), and made script print counts. |
| 1-2.8, 3 §9.2 (§1.2 cases 7-8) | Added current evidence status to §1.2 cases 7-8 and corrected §9.2 overstatement. |
| 1-2.9 (`state_timer` naming) | Distinguished guard flag `state_timer_armed` from test-support `state_timer` / `state_timer_active` in §3.1(a). |
| 1-2.10 (difference count) | Replaced "3" in §3.1(a) with explicit enumeration and reference to §6.4. |
| 1-2.11 (G1M05 explanation) | Clarified that under G1M05 the guard drops the stale mark while the 2 runs fail via `invariant` in `.expect` (script, decision 5, §6.5). |
| 1-3.12, 3.3 (5 negative controls execute same step) | Removed unused `expectedArm` from `applyTransitionWith`, documented that controls 2-4/7-8 share one model step (6 distinct defects) and restart alters 2 args (`.qnt`, §6.3). |
| 1-3.13 (`Duration::MAX`) | Documented divergence from upstream `checkMaxDelay` (~248 days) in §3.1(c), §6.4 item 7, §7. |
| 1-3.14 (`Duration::ZERO`) | Updated §3.1(c), §7, and §6.5(c) `liveSid` to match production (immediate send on reservation, no index row). |
| 2-2, thread `PRRT_kwDOVqFd6869CTw_` (case 8 witness) | Tightened condition to `gen == stateGen - 1` (counts 166 and 136: 1.66% and 1.36%, §6.5(b)). |
| Threads `PRRT_kwDOVqFd6869CQkc`, `PRRT_kwDOVqFd6869CTxB` (`quint test` abnormal exit) | Hardened `failing_runs` to abort on exit codes outside 0/1, mismatched exit status, incomplete run reports, or missing `[ok]`/`[violation]` in `quint run`; verified against a fake quint returning -9. |
| Thread `PRRT_kwDOVqFd6869CTxF` (colored output) | Invoked quint with `NO_COLOR=1` (stripping `FORCE_COLOR`) and stripped ANSI escapes; verified under `FORCE_COLOR=1`. |
| 2-1 (unverified invariant column) | Re-ran `--full --samples 5000` across all 29 mutants; all 28 prior invariant cells matched and `gotoNonExistentUnderForMaxAfterArmsNothingTest` joined 6 mutants (M01, M04, M17, M19, M25, M27). |
| 4-2.1-4, 4-3.5-7 (underspecified handoffs) | Specified in §10.2: stop placement and expectations, `stopReason` reference model exclusions until #357, `Duration::ZERO` order/counts, `Duration::MAX` observable expectations, case 8 durations (100ms/100ms/300ms) with positive control, and P2 ownership of firing liveness. |

## 10. Handoff to test assignee (2026-11-28)

### 10.1 #313: Restore `Cancel` replies in FSMTimingSpec cases 2 and 4

- Upstream: state function handles `case Event(Cancel, _) => goto(Initial).replying(Cancel)` (`FSMTimingSpec.scala:217-218`; same for `TestCancelStateTimerInNamedTimerMessage2` at `:275-276`). Case 2 asserts `expectMsg(Cancel)` before `expectMsg(Transition(fsm, TestStateTimeout, Initial))` (`:49-50`), and case 4 asserts the same order (`:72-73`).
- Current `crates/actor/bundle/tests/fsm_timing_spec.rs`:
  - Both case 2's `state_machine` (`:175`, `TestStateTimeout` at `:201-211`) and case 4's `override_state_machine` (`:416`, `:430-438`) combine `StateTimeout` and `Cancel` into one `goto(Initial)` branch. **Split into two branches and use `FsmState::goto(State::Initial).using(*data).replying(Cancel)` only on `Cancel`** (`FsmState::replying`, `fsm_state.rs:129`), leaving `StateTimeout` without a reply.
  - Inside `within(1s)` in case 2 (`cancels_a_state_timeout`, `:336-351`) and case 4 (`allows_a_state_timeout_override`), assert `Cancel` before `Transition` (e.g., `spec.expect_msg_type::<Cancel>()`). Both upstream (`FSM.scala:890-898`) and production `make_transition` send `replies` before transition notifications, so order is `Cancel` -> `Transition`.
  - Delete the erroneous comment at `:344-346` ("the machine answers it with the transition, which carries Cancel nowhere").
  - The reply goes to `Cancel`'s sender (`test_actor`); `ignore_msg` filters only `Transition` from `Initial`, so `Cancel` is delivered.
- Quint does not cover this (§6.6).

### 10.2 #314: P1-P3 files from §5

Place in `crates/actor/bundle/tests/fsm_timing_property_test.rs` (P1, P2) and `crates/actor/bundle/tests/actor_ref_property_test.rs` (P3), using fixed-seed SplitMix64 and `ActorSystem::set_clock` (`actor_system_value.rs:207`; precedent `receive_timeout_property_test.rs:276`). Focus on **aspects not covered by Quint** (§5 division table).

- **P1 (named timers; I2, I3, I4):**
  - Run random operation sequences (start, replace, cancel, same-handler `is_timer_active`, clock advance, ordinary message, restart, stop) and assert exact firing-sequence match against the reference model using `(deadline, seq)` across both FSM and receive-timeout indices (§3.1(c)). Use 1ms-10s delays in random sequences (cover 0 and near-`Duration::MAX` via deterministic scenarios below).
  - **Stop placement and expectations** (from code reading, not yet run): place `system.stop` only at the end of a sequence after draining the mailbox with `run_until_idle()`, ensuring 0 pre-stop queued marks (so no pre-stop `DeadLetter` allowed by I4 occurs). Omit stop on machines with a receive timeout. Close the reference model's firing sequence on stop. Assert: (1) advancing the clock past all armed deadlines and calling `run_until_idle()` delivers no new messages to tester, and (2) subscribed `DeadLetter` count (§1.3.2) does not increase after advancing the clock (count-based since `FsmTimerMark` is `pub(crate)`).
  - Outside Quint: same-handler `is_timer_active` immediacy, firing order, `FixedRate` catch-up count vs `FixedDelay` non-catch-up, repeating zero-interval panic (message in §3.1(c)), `Single` `Duration::ZERO`, and `Duration::MAX`.
  - **Deterministic `Single` `Duration::ZERO` scenario** (from code reading): tester sends `Trigger` and `M1` back-to-back, then `run_until_idle()`. `Trigger`'s handler calls `start_single_timer("z", Z, Duration::ZERO)` and sends `M0` to itself. Expected handler receipt order: `Trigger` -> `M1` -> `M0` -> `Z` (mark enters mailbox tail when `pending_ops` flushes on handler return, §3.1(c)). `Z` arrives once without advancing the clock, `is_timer_active("z")` is `true` until delivery and `false` afterward. In a second scenario, cancelling `"z"` immediately in the same handler drops `Z` on receipt.
  - **Deterministic max-delay scenario (post-#362 expectations, §11.5):** start manual clock above 0 (e.g., 1s). Assert: (1) arming `start_single_timer("far", Far, FSM_TIMER_MAX_DELAY + 1ns)` (or `Duration::MAX`) panics immediately with `"too far in future"` and `"[21474835] seconds"`, aborts the rest of the handler, reaches supervision, and restarts under the default strategy (initial transition re-emitted, next message answered); (2) `FSM_TIMER_MAX_DELAY` exact does not panic and fires `Far` once when advancing by that exact duration; (3) `TestFsmRef::start_single_timer` with `limit + 1ns` panics on the caller side (actor stays alive, old timer cancelled, table retains old entry, §11.5 s5). Catch panics with `catch_unwind` when inspecting state afterward (§11.5); use a catcher-equipped system for supervision (§11.3). Same boundary for `FixedDelay` and `FixedRate`. **Pre-fix** production did not panic in (1) and left `is_timer_active("far")` `true` without firing (§11.5). Omit the `Duration::MAX` scenario from #314 until #362 lands so non-upstream behavior is not baked into tests; add it in the #362 PR.
  - Required deterministic scenarios: case 7 shape (start -> `run_until_idle()` -> send `Cancel` unprocessed -> advance clock to deadline -> `run_until_idle()`, stale mark dropped after `Cancel`) and restart dropping stale `instance_id` marks.
- **P2 (state timeouts; I1, I2, I5):**
  - Run random sequences across default timeouts (none / finite / multiple `when_with_state_timeout`) x `for_max` (none / `After` / `Infinite`) x transitions (`goto` / same-state `goto` / missing-state `goto` / `stay()` / unhandled / `StateTimeout` / named mark) with 1ms-10s delays, matching firing times, counts, equal-deadline order, and stale-mark drops against the reference model.
  - **P2 owns firing liveness** (Quint has no timestamps): for every transition the model says arms a deadline, assert `StateTimeout` arrives exactly once at that deadline; for transitions that do not arm (`for_max(Infinite)`, no default timeout, **missing-state `goto` under any override**), assert nothing arrives even past the longest possible deadline.
  - **Reference model is Pekko `FSM.scala`** (#357 aligns `stopReason`, §11.3). Until #357 lands, exclude sequences where a message handled after a missing-state `goto` (before any successful transition) arms a named timer and returns another missing-state `goto` or `stop()` (read as `context.stop(&context.self_ref())` + missing-state `goto`, since fraktor lacks `FsmState::stop()`, §11.3; returning `stay()` succeeds and clears `stopReason`). Restore those sequences and add `stopReason` to the reference model once #357 lands, plus deterministic scenarios 1-3 (§11.3). P2 does not inspect `is_state_timer_active` after stop (#361 belongs to `test_fsm_ref_regression_test.rs`, §11.4).
  - **Required deterministic scenario (#341):** case 8 re-arming shape (undilated manual clock durations):
    1. In `Initial` (no default timeout), `Go` arms named `Single` `"named"` (`Tock`, 100ms) and does `goto(A)` (default timeout 100ms). Named is booked before state timer, so named fires first at 100ms (`seq`, §3.1(c)).
    2. Advance clock by 100ms and call `run_until_idle()`. `fire_due_timers` queues `Tock` then `StateTimeout`.
    3. `Tock` runs first and transitions to B (default timeout 300ms, deadline 400ms); the stale `StateTimeout` mark is dropped. A and B send `TimedOut(state)` to tester on `StateTimeout` (B then returns to `Initial`).
    4. Expect: after step 2, tester has 0 `TimedOut` messages (accepting the stale mark would emit `TimedOut(B)`).
    5. Positive control: advancing another 300ms and running `run_until_idle()` delivers exactly 1 `TimedOut(B)`, and another 300ms adds none.
    - Do not use delay 0 (skips index and breaks `(deadline, seq)` ordering, §3.1(c)). Keep named delay `<=` A's timeout and B's timeout `> 0`, without advancing to B's deadline in step 2. **Before #356 removes the `fsm.rs:965` guard, M05 (omitting `+= 1` while still clearing `state_timer_armed`) is only caught by this re-arming path** (measured in §11.2). After #356 removes the guard, also add the non-rearming shape (§11.2).
  - Outside Quint: firing times/counts and `timeout.or(existing)` composition.
- **P3 (I6, I7):** per §5; outside Quint.
- None of P1-P3 count toward ledger totals (§5, §1.4).

### 10.3 #356, #357, #361, #362: 4 fixes aligning with upstream (2026-11-28)

Details live in §11; this table is the index.

| Issue | Handoff to test assignee | Location | Existing tests with changed expectations |
|:---:|:---|:---|:---|
| #356 | §11.2: add case 8 non-rearming scenario to P2 (stays green on correct code; catches mutant M05) | `fsm_timing_property_test.rs` (P2, #314) | None |
| #357 | §11.3: scenarios 0-5 + clearing `stopReason`, pre-panic ops (a1-a6p), post-restart names (b1-b2), init failure (f1), `DeadLetter` sender (c3); restore excluded P2 generator sequences; updated I4 expectation; use catcher-equipped system | P2 (or `fsm_test.rs` until P2 exists) | `test_fsm_ref_property_test.rs` `the_snapshot_follows_the_model_through_random_operations` (add `stopReason` to `P1Model`) |
| #361 | §11.4: A (red: every accessor panics with `"underlying actor is terminated"` after stop), B, C; unit test directly holding `FsmHandle` for internal slot preservation | `test_fsm_ref_regression_test.rs` and new `fsm_test.rs` | None |
| #362 | §11.5: exact limit and `limit + 1ns`, rounded seconds in message, re-arm (e1-e2), state timer, `i64::MAX` ns (e4-e5, s3), `TestFsmRef` caller-side (s1-s5 with `catch_unwind` + settle), P1 max-delay scenario (§10.2) | P1 (`fsm_timing_property_test.rs`) and `test_fsm_ref_regression_test.rs` | `test_fsm_ref_property_test.rs` `any_timeout_leaves_the_state_it_was_given` |

## 11. Four fixes aligning with upstream (#356, #357, #361, #362; 2026-11-28)

Per the owner ruling (resolve temporary divergences before further porting), this section specifies fixes for the 4 temporary FSM divergences listed in `docs/pekko-differences.md` (#356 and #357 at `:39-40` in `ad9d351`; #361 and #362 added at `:41-42` in #363 `ae15650`). Muse writes production code and Sonnet writes tests; this section contains design and handoffs only.

- Baseline: `main` `ad9d351` (all line numbers refer to this commit unless noted). Upstream is Apache Pekko `v2.0.0`. Later, #300 (`ff3b742`) shifted line numbers in `executor_value.rs` (`fsm.rs`, `fsm_view.rs`, `fsm_handle.rs`, and `test_fsm_ref_value.rs` did not shift). **Muse should locate targets in `executor_value.rs` by function name.** Key locations in `ae15650`: `FsmScheduledTimer` `:443`, `clear_receive_timeout` `:1110` (`clear_fsm_timers` call `:1113`), `clear_fsm_timers` `:1119`, `insert_fsm_timer` `:1133`, `fire_one_fsm_timer` `:1257` (missing-actor branch `:1299`), init failure `:2189`, `handle_terminate` `:2255` (`:2260`), `finish_terminate` `:2280` (`:2319`), `stop_all` `:3241`. Logic matches `ad9d351`.
- **Measurements** and **code readings** are distinguished throughout. Measurements ran in disposable detached worktrees (starting from `ad9d351`) using a scratch test (`cargo test -p fraktor-testkit --test measure_fsm_diffs -- --nocapture`) and prototype patches, all deleted afterward. The manual clock matched `ControlledClock` from `receive_timeout_clock_test.rs`, starting at 1s.
- Sections rewritten after Prototype 2 (§11.8), namely the post-fix parts of §11.3, §11.4, and §11.5, cite `main` `67237b2` line numbers (identical to `ad9d351` outside `executor_value.rs`).
- Prior research notes (DS41F, comments on #356/#357) were verified against primary sources; all line numbers matched, and the #357 hypothesis was confirmed by measurement (§11.3).

### 11.1 Decisions summary

| Issue | Upstream | Current fraktor (measured) | Post-fix | Public API |
|:---:|:---|:---|:---|:---|
| [#356](https://github.com/fraktor-io/fraktor-rs/issues/356) | `FSM.scala:818-821`: state timeout marks match on generation alone | `fsm.rs:965` also checks `state_timer_armed`; harmless on correct code, but hides missing generation bumps (M05) on non-rearming paths | Match on instance_id (M1) and generation only; delete `state_timer_armed` | Unchanged |
| [#357](https://github.com/fraktor-io/fraktor-rs/issues/357) | `FSM.scala:933-948`: `terminate` runs only when `currentState.stopReason` is empty; missing-state sets it (`:886-888, :940`), successful transition clears it (`:899`) | Always clears timers on missing-state transitions and stops; `Executor` also clears all FSM deadlines on stop | Track `stop_reason_recorded` on `Fsm`; unify `terminate` behind it; flush pending ops before `terminate`; key `Executor` named entries with `instance_id`; stop `Executor` from clearing FSM deadlines on stop/init failure; deliver stopped-actor deadlines once with sender `dead_letters` to `DeadLetter` (§11.3, §11.8) | Unchanged |
| [#361](https://github.com/fraktor-io/fraktor-rs/issues/361) | `FSM.scala:929, :939, :636`: stop does not reset `timeoutFuture` to `None`, so internal value can stay `true`; `TestFSMRef` throws `IllegalActorStateException("underlying actor is terminated")` on every accessor once terminated (`TestActorRef.scala:126`) | Stopping while a state timer is armed sets `is_state_timer_active` to `false` (`FsmHandle::clear`) | Do not touch `state_timer_active` on stop; panic with `"underlying actor is terminated"` on every `TestFsmRef` accessor once stopped; restart starts new incarnation at `false` (§11.4) | Signatures unchanged; `TestFsmRef` accessors panic after stop |
| [#362](https://github.com/fraktor-io/fraktor-rs/issues/362) | `LightArrayRevolverScheduler.scala:248-253` (`checkMaxDelay`): rejects `delayNanos / tickNanos > Int.MaxValue` with `IllegalArgumentException` (default 10ms tick, `reference.conf:948`) | Accepts unless `checked_add` overflows, then silently never fires (`Duration::MAX` does not panic) | Panic at arm time when exceeding `10ms * i32::MAX` (21,474,836.47s, ~248.55 days), matching upstream order (re-arm cancels old entry first; `TestFsmRef::set_state` transitions then panics caller-side; `i64::MAX` ns on `for_max`/`set_state` does not arm; state-function panics reach supervision in catcher-equipped systems; §11.5, §11.8) | Adds `FSM_TIMER_MAX_DELAY` and `test-support` `FsmHandle::set_state_names` / `has_state_function`; existing signatures unchanged; more inputs panic |

### 11.2 #356: Match state timeout marks by generation alone

**Upstream (`FSM.scala:818-821`):**

```scala
case TimeoutMarker(gen) =>
  if (generation == gen) {
    processMsg(StateTimeout, "state timeout")
  }
```

`timeoutFuture` is not checked (only `generation` at `:741`).

**Current:** `FsmTimerMark::StateTimeout` at `fsm.rs:961-968` checks `if self.state_timer_armed != Some(generation) || self.state_generation != generation { return; }` (`:965`). `state_timer_armed: Option<u64>` (`:124`) is read only at `:965` and written at `:151`, `:398`, `:407`, `:443`, and `:1003` (confirmed via `git grep state_timer_armed -- crates`).

**Measurement (disposable worktree):** ran §10.2's case 8 scenario (arm named `n` 100ms in `Initial` -> `goto(A)` with default 100ms -> advance 100ms -> `Tock` transitions to B) in both non-rearming (`goto(B).for_max(Infinite)`) and re-arming (B default 300ms) variants, with M05 replacing `cancel_state_timer_with_context` at `fsm.rs:952` so it cleared `state_timer_armed` and cancelled the deadline without bumping `state_generation`:

| Variant | B does not arm | B re-arms (300ms) |
|:---|:---|:---|
| Correct code (current `main`) | No `TimedOut` at 100ms or +300ms | None at 100ms; 1 `TimedOut(B)` at +300ms |
| M05 + guard (current production) | **None at 100ms** (guard hides the bug) | `TimedOut(B)` at 100ms (stale mark accepted) |
| M05 without guard (post-fix) | `TimedOut(B)` at 100ms (stale mark accepted) | `TimedOut(B)` at 100ms |

This confirms the hypothesis in §6.4 item 1. Removing the guard broke 0 existing tests (§11.6).

**Post-fix:** match state timeout marks on `instance_id` (M1) and generation only. Later, #424 removed the `instance_id` check too so matching is generation-only as upstream (PR #604, `673b726`, §3.1(a)).

**Handoff to muse (`crates/actor/bundle/src/kernel/actor/fsm.rs`):**

1. Change `:965` to `if self.state_generation != generation { return; }` and update the adjacent comment (`:966-968`) from "reads as armed" to "reads as active" (`state_timer`).
2. Delete field `state_timer_armed` (`:124`) and its writes at `:151`, `:398`, `:407`, `:443`, and `:1003` (subtract before you add).
3. `test-support` `FsmControl::StateTimeoutMark` (`fsm.rs:852-868`, `test_support/fsm_control.rs:101`) has zero senders (`git grep StateTimeoutMark -- crates`) and checks only `state_timer == Some(generation)`. **Delete this variant and its handler** (or if kept, match on generation alone).
4. Do not touch `Executor`.

**Handoff to test assignee:** stays green on correct code (no observable change, §6.4 item 1), so red verification uses a mutant build.

- Add the **non-rearming** case 8 scenario to P2 (§10.2), identical to steps 1-4 except step 3 uses `goto(B).for_max(FsmTimeout::Infinite)` (or a state without default timeout), asserting 0 `TimedOut` after step 2 and after +1s.
- Under M05, this stays green with the guard and turns red once the guard is removed. The re-arming scenario (§10.2 steps 1-5) turns red under M05 either way and serves as the positive control.
- Sonnet may inject M05 locally to verify red, without committing it.

### 11.3 #357: `terminate` while `stopReason` is set

**Upstream (`FSM.scala`):**

- `:933-948` `terminate`: runs only when `currentState.stopReason.isEmpty` (`:934`), cancelling and clearing all named timers (`:936-937`), cancelling `timeoutFuture` without setting `None` (`:939`), and setting `currentState = nextState` (with stop reason, `:940`).
- `:886-888` `makeTransition`: missing target state calls `terminate(stay().withStopReason(Failure(...)))`. Since `stay()` (`:511-513`) has no stop reason, the first call runs and sets `stopReason`.
- Only a successful transition clears `stopReason` (`:899` `currentState = nextState`; both `goto` `:500` and `stay()` produce a `State` with `stopReason = None`).
- `:874-884` `applyState`: `stop()` (`:518-528`) calls `terminate(nextState)` and `context.stop(self)` (`:881-882`).
- `:927-931` `postStop`: calls `terminate(stay().withStopReason(Shutdown))`. Default `Actor.preRestart` (`Actor.scala:627-633`) calls `postStop()`, so restart goes through the same `terminate`.
- Uncancelled timers still fire after stop: `scheduleOnce` sends once to `DeadLetter`, and repeating timers stop on `receiver.isTerminated` after sending once (`Scheduler.scala:161-162, :304-305`), yielding 1 `DeadLetter`. `AutoReceivedMessage` (`PoisonPill`, `Kill`) sends unwrapped (`FSM.scala:141-150`).

**Current fraktor:** no `stopReason` tracking.

- `apply_next` `!moved` (`fsm.rs:435-446`) always clears named timers and `Executor` entries, but omits clearing `FsmHandle` timer records (measurement 5 below).
- `post_stop_with_context` (`fsm.rs:990-999`) calls `context.clear_fsm_timers()` (`:997`), and `post_stop` (`:1001-1010`) clears the table.
- `Executor` also clears FSM deadlines on stop: `clear_receive_timeout` (`executor_value.rs:1110-1114`) calls `clear_fsm_timers(key)` (`:1113`) from init failure (`:2189`), `handle_terminate` (`:2260`, before `post_stop`), and `finish_terminate` (`:2319`).
- When a deadline fires for a missing actor, `fire_one_fsm_timer` (`:1257-1314`) re-registers repeating entries (`:1276-1298`) and returns without sending (`:1299-1301`).
- `test-support` `SetState` (`fsm.rs:777-795`) calls `make_transition` directly and does nothing on missing state, whereas upstream `TestFSMRef.setState` (`TestFSMRef.scala:66-72`) calls `fsm.applyState` and runs `terminate`.

**Pre-fix measurement (`ad9d351`):** machine with only state `a`; `miss` does `goto(nowhere)`, `arm-miss` arms named `t` (100ms) and does `goto(nowhere)`, `active?` records `is_timer_active` and does `goto(nowhere)` (preserving `stopReason`). Clock advanced by 200ms+:

| # | Sequence | Upstream behavior | Current fraktor (measured) |
|:---:|:---|:---|:---|
| 0 | `arm-miss`, `active?` (control: first missing-state transition) | First `terminate` clears `t` | `t` is `false`, does not fire (matches) |
| 1 | `miss`, `arm-miss`, `active?`, advance clock | Second `terminate` is skipped; `t` is `true` and delivers to state function | `t` is `false`, does not fire |
| 2 | `miss`, then arm `t` + `context.stop(self)` + `goto(nowhere)` | `postStop` `terminate` is skipped; `t` fires after stop -> 1 `DeadLetter` | 0 `DeadLetter` |
| 3 | `arm-miss` from #1 then `system.stop` | 1 `DeadLetter` | 0 `DeadLetter` |
| 3r | Same as #3 with `FixedDelay` `r` (100ms), advance 5 x 100ms | 1 `DeadLetter`, then stops | 0 `DeadLetter` |
| 4 | `miss`, arm `p` sending `PoisonPill` + `goto(nowhere)`, panic restart, advance clock | Restart `postStop` `terminate` skipped; old `p` fires unwrapped `PoisonPill` and stops new incarnation | Does not stop |
| 5 | `TestFsmRef` arms `x` (60s), `goto(9)` (missing state) | `isTimerActive("x")` is `false` | **`TestFsmRef::is_timer_active("x")` is `true`**, while `view.is_timer_active("x")` is `false` |

- Measurements 1-4 confirm the "stronger than upstream" hypothesis.
- Measurement 5 is a newly discovered weaker-than-upstream bug (`apply_next` `!moved` did not clear `FsmHandle`); fixed together in #357 (`test_fsm_ref_property_test.rs:164-216` `P1Model` currently expects this stale value, §11.6).

**Equivalent of upstream `stop()` in fraktor:** `FsmState` has no `stop()`. `context.stop(&context.self_ref())` matches `context.stop(self)` and still runs `make_transition`. On `stopReason` sequences, `context.stop(self)` + `goto(missing_state)` reproduces upstream `stop()`'s outcome (returning `stay()` would clear `stopReason`). Report missing `FsmState::stop()` (and `TestFsmRef::set_state` `stopReason`) outside this issue (§11.7).

**Post-fix design (357-B from Prototype 2, §11.8):**

- Add `stop_reason_recorded: bool` to `Fsm` (default `false`; upstream `currentState.stopReason.isDefined`). Omit reason payloads (`Failure`/`Shutdown`) since `onTermination` and `logTermination` do not exist here.
- Only `terminate` sets `stop_reason_recorded = true`; only a successful transition (`make_transition` updating `self.current`) clears it to `false`.
- `terminate` returns immediately if `stop_reason_recorded` is `true`; otherwise it sets the flag, cancels all named timers (live table, `Executor` entries, `FsmHandle` records), and cancels the state timer's `Executor` entry without touching the state timer slot (`state_timer` / `state_timer_active`, #361) or `state_generation`.
- Call `terminate` on missing-state transitions (`apply_next` `!moved`, `test-support` `SetState` missing target, `pre_start` failed initial transition) and in `post_stop_with_context` (both stop and restart).
- **`post_stop_with_context` calls `flush_timer_ops` before `terminate` (2-a):** upstream `startTimer`/`cancelTimer` hit the scheduler immediately (`FSM.scala:599-603, :611-618`), whereas `FsmView` buffers in `pending_ops`. Flushing before `terminate` delivers ops queued before a handler panic (a1, a3, a2p, a3p, a4, a6p). `spin::Mutex` does not poison on panic (verified in prototype).
- **Key `Executor` named entries by `(ActorKey, instance_id, name)` (2-b):** prevents a restarted incarnation's `startTimer`/`cancelTimer` under the same name from overwriting or cancelling a prior incarnation's surviving entry (b1, b2). State timer entries do not need `instance_id` because no state timer is armed while `stop_reason_recorded` is `true`.
- Only FSM's `terminate` clears FSM deadlines; `Executor` never clears them on stop or init failure.
- When a deadline fires for a stopped actor, remove it without re-registering (even if repeating) and send once to `target` with sender `self.dead_letters()` (2-c; matching upstream `Actor.noSender` -> `deadLetters` in `AbstractDispatcher.scala:51` and `Mailboxes.scala:71`), yielding 1 `DeadLetter`. Live-actor mark senders stay unchanged. `PoisonPill` is `DeadLetterSuppression` (`Actor.scala:47`), so 0 `DeadLetter` (a2, a6).
- **Init failure and `post_stop`:** neither fraktor nor upstream runs `post_stop` on init failure (`clearOutActorIfNonNull` + `if (a ne null) a.aroundPostStop()` at `FaultHandling.scala:254`), so timers armed before init failure remain and fire once to `DeadLetter` (f1).

**Prototype measurement (post-fix, 357-A and 357-B on `ad9d351` and `b264dea`):**

| # | Post-fix (measured) | Matches upstream? |
|:---:|:---|:---|
| 0 | `t` is `false`, does not fire | Yes |
| 1 | `t` is `true` at `active?`, `tick` reaches state function | Yes |
| 2 | 1 `DeadLetter` (mark) after stop | Yes |
| 3 | 1 `DeadLetter` | Yes |
| 3r | 1 `DeadLetter`, then stops | Yes |
| 4 | Old `PoisonPill` fires and stops new incarnation | Yes |
| 5 | `TestFsmRef::is_timer_active("x")` is `false` | Yes |

- In #1, `"tick"` also produced 1 `DeadLetter` due to unrelated `offer_event_forwarding` (`fsm.rs:525-534`), reported in §11.7. See §11.8 for inputs where 357-A and 357-B diverged (a1-b2, c3, f1).

**Handoff to muse (`main` `67237b2` lines; locate by function name in `executor_value.rs`):**

`crates/actor/bundle/src/kernel/actor/fsm.rs`:
1. Add `stop_reason_recorded: bool` to `struct Fsm` (`:113-131`), initialized `false` in `new` (`:138-158`).
2. Add `fn terminate(&mut self, context: &mut ActorContext<'_>)`: return if `stop_reason_recorded`, else set `true`, drain live timer names calling `context.cancel_fsm_named_timer(name, self.instance_id)` and (under `test-support`) `handle.remove_timer_record(name)`, and call `context.cancel_fsm_state_timer()` without calling `cancel_state_timer` (`:727-735`) or bumping `state_generation`.
3. In `apply_next` `!moved` (`:435-446`), call `self.terminate(context); return unhandled;` (keeping `flush_timer_ops` at `:434`).
4. In `make_transition` (`:613-676`), set `self.stop_reason_recorded = false` right after updating `self.current = Some(...)` (before handle sync at `:671-675`).
5. In `pre_start` (`:888-902`), if `!moved`, call `self.terminate(context)`.
6. In `test-support` `SetState` (`:777-795`), if `!applied` and `target.is_some()`, call `self.terminate(context)`.
7. In `post_stop_with_context` (`:990-999`), replace `context.clear_fsm_timers()` with `self.flush_timer_ops(context); self.terminate(context);` before `self.post_stop()`.
8. In `post_stop` (`:1001-1010`), delete table clearing (`:1002`; owned by `terminate`) and clear only the snapshot per §11.4 item 3.
9. Pass `self.instance_id` to `context.cancel_fsm_named_timer(&name, self.instance_id)` in `flush_timer_ops` (`:360-394`) and `terminate`.

`crates/actor/bundle/src/kernel/actor/actor_context.rs`:
10. Add `instance_id: u64` to `cancel_fsm_named_timer` (`:464-467`).
11. Delete `clear_fsm_timers` (`:475-481`, now unused).

`crates/actor/bundle/src/kernel/executor/executor_value.rs`:
12. Change `FsmTimerSlot::Named(String)` (`:428`) to `Named { instance_id: u64, name: String }`, passing `instance_id` in `schedule_fsm_named_timer` (`:1177-1179`) and `cancel_fsm_named_timer` (`:1195-1197`).
13. Remove `self.clear_fsm_timers(key);` (`:1113`) from `clear_receive_timeout` (`:1110-1114`) and delete `clear_fsm_timers` (`:1116-1125`).
14. Add `target: ActorRef` to `FsmScheduledTimer` (`:443-456`), populated from `self.actors.get(&key)` in `insert_fsm_timer` (`:1133-1174`).
15. In `fire_one_fsm_timer` (`:1257-1314`), before re-registering repeating timers (`:1276`), if `!self.actors.contains_key(&key)`, do not re-register and send once to `target` with sender `self.dead_letters()` (unwrapped for `PoisonPill`/`Kill`, wrapped otherwise).
16. `stop_all` (`:3241-3283`) already clears `fsm_timers` and `fsm_timer_index` (`:3278-3279`).

`crates/actor/bundle/src/kernel/actor/test_support/fsm_handle.rs`:
17. Update `FsmHandle::clear` (`:239-245`) per §11.4 item 3.

- **Pre-existing remaining difference (real-time only):** between a handler panic and `post_stop`'s `flush_timer_ops`, supervision exchanges `Failed` and `Recreate`/`Stop`, during which `Executor` invokes `fire_due_timers` (`executor_value.rs:3002, :2915, :2981`). Under real time, an unflushed cancellation can expire in that window: wrapped timer marks enter the suspended mailbox and are discarded by the incarnation check after restart, whereas an unwrapped `PoisonPill` or `Kill` still reaches the restarted actor. Conversely, a timer scheduled before the panic is delivered late by that window, so its deadline becomes the delivery time plus the duration (inherent to `pending_ops`, not introduced by #357; invisible under manual clock). Fixing it would require flushing on `RunOutcome::Failed`; defer to coordinator.
- **Latent future difference:** when `Directive::Resume` is later added (`supervision/directive.rs:20-31`), `post_stop` will not run after a panic, so `flush_timer_ops` will be needed on failure handling when `Resume` is implemented.

**Handoff to test assignee:** place deterministic scenarios in P2 (`fsm_timing_property_test.rs`, or `fsm_test.rs` until P2 exists). Use `ActorSystem::with_failure_catcher(..., Arc::new(fraktor_actor::adaptor::UnwindCatcher))` for restart/stop strategies, tester (not `dead_letters`) as message sender, and `DeadLetter` subscription (§1.3.2):
- Cover scenarios 0-5 above, `stopReason` clearing on a successful transition, pre-panic ops (a1, a3, a4, a6p, a2p), post-restart same-name timers (b1, b2), and init failure (f1).
- Restore excluded sequences to P2's generator and add `stopReason` to P2's reference model.
- Update `test_fsm_ref_property_test.rs` `the_snapshot_follows_the_model_through_random_operations` (`P1Model` at `:164-216`) to track `stopReason` (clear `timers` and set `stopReason` on first missing-state event or `set_state(Some(NOWHERE))`, clear `stopReason` on valid transitions).

### 11.4 #361: `is_state_timer_active` after stop

**Upstream:**

- Internal value: `postStop` (`FSM.scala:927-931`) -> `terminate` cancels `timeoutFuture` without clearing it to `None` (`:939`), so `isStateTimerActive` (`:636`) stays `true` inside the machine when stopped while armed (or after `StateTimeout`). Ordinary messages clear it to `None` (`:848-853`), and restart starts a fresh incarnation at `None`.
- **`TestFSMRef` accessors:** once terminated (`mailbox.isClosed`, `dungeon/Dispatch.scala:71`, set after `aroundPostStop` by `dispatcher.detach` at `FaultHandling.scala:254, :261`), every accessor goes through `underlyingActor` (`TestFSMRef.scala:48`) and throws `IllegalActorStateException("underlying actor is terminated")` (`TestActorRef.scala:126`). An earlier draft misread `TestFSMRef.isStateTimerActive` as readable after stop; corrected here.

**Current (`TestFsmRef`, measured on t1):**

| Accessor | Current `main` | Previous draft |
|:---|:---|:---|
| `state_name` / `state_data` | Panics (`the machine has written its starting state`) | Same |
| `is_state_timer_active` | **`false`** (`FsmHandle::clear`) | `true` |
| `is_timer_active` | `false` | `false` if no stop reason, `true` if set |
| `set_state` / `start_single_timer` / `cancel_timer` | Silently sends to stopped actor | Same |

**Post-fix design:**

1. Internal value: do not touch the state timer slot on stop (`terminate` skips `cancel_state_timer`, matching Quint `stopActor`).
2. **Every `TestFsmRef` accessor panics with `"underlying actor is terminated"` once stopped:** check both `TestFsmRef`'s termination flag (`stop_driver`, `test_fsm_ref_value.rs:211-224`) and `WeakActorSystem::is_actor_terminated` (`weak_actor_system.rs:246`, covering `stop_all` where `termination_callbacks` are dropped), matching `TestActorRef::actor_gone()` (`test_actor_ref_value.rs:522-524`) and `sync_with_probe` (`executor_value.rs:2002`). Applies to `state_name`, `state_data`, `set_state`, `start_timer_with_fixed_delay`, `start_timer_at_fixed_rate`, `start_single_timer`, `cancel_timer`, `is_timer_active`, and `is_state_timer_active`. Excludes `tell`, `actor_ref`, `name`, `supervisor`, `send_sentinel`, and `processed_sequence`.
3. Rename/narrow `FsmHandle::clear` (`fsm_handle.rs:239-245`) to `clear_snapshot`, clearing only the snapshot and leaving timer records to `terminate` (restart resets `state_timer_active = false` via `FsmHandle::install` at `:213-224`).

- Note: issue #361's title/body should be updated to reflect that the internal value stays `true` while `TestFSMRef` throws; #372 was already closed as not-planned on 2026-11-28 for the same reason (§11.7 item 5).

**Prototype 2 measurement (t1, t2):** on t1, every `TestFsmRef` accessor panicked with `underlying actor is terminated` while `FsmHandle`'s internal slot stayed `true`; on t2 (restart), `is_state_timer_active` returned `false`.

**Handoff to muse:** §11.3 item 2 plus items 2 and 3 above (`Ordering::Relaxed` suffices for reading the termination flag).

**Handoff to test assignee:**
- Add to `crates/actor-testkit/bundle/tests/test_fsm_ref_regression_test.rs` (using `catch_unwind`): A (red: after `set_state(..., Some(60s))` + `system.stop`, `is_state_timer_active`, `state_name`, `state_data`, `is_timer_active`, `set_state`, `start_single_timer`, and `cancel_timer` all panic with `"underlying actor is terminated"`), B (green before/after: ordinary message clears slot before stop), C (green before/after: panic restart yields `false` without panicking).
- Add a unit test in new `crates/actor/bundle/src/kernel/actor/fsm_test.rs` directly holding `FsmHandle` (`attach_handle`) verifying `handle.is_state_timer_active()` remains `true` after stop (both while armed and after `StateTimeout` -> non-arming transition).
- Zero existing tests break from #361.

### 11.5 #362: Maximum delay limit (`checkMaxDelay`)

**Upstream:**
- `LightArrayRevolverScheduler.scala:248-253`: `checkMaxDelay(delayNanos)` throws `IllegalArgumentException("Task scheduled with [{secs}] seconds delay, which is too far in future, maximum delay is [{maxSecs}] seconds")` when `delayNanos / tickNanos > Int.MaxValue`.
- `scheduleOnce` (`:181-186`) passes `roundUp(delay)` (`:93-97`) to `schedule` (`:223-240`, check at `:232`; `<= 0` runs immediately at `:224-227`). Repeating schedulers (`:127-131, :143-146`) check `checkPeriod` then `checkMaxDelay(roundUp(delay))`.
- At default 10ms tick (`reference.conf:948`), maximum accepted delay is **`(2^31 - 1) * 10ms = 21,474,836.470s` (~248.55 days)**; exceeding by even 1ns rounds up to `2^31` ticks and throws, printing maximum `[21474835] seconds`.
- In `FSM`, `startTimer` (`FSM.scala:596-605`) cancels any existing timer of the same name (`:599-601`) before `timer.schedule` throws (`:603`), leaving the old table entry intact (`:604` unreached). State timers throw in `makeTransition`'s `scheduleTimeout` (`:901-911`) after replies, notifications, and `currentState = nextState`. `TestFSMRef` methods (`TestFSMRef.scala:71, 89-90`) throw on the caller thread without failing the actor.

**Current (measured):** `Duration::MAX` does not panic and leaves `is_timer_active` `true` without firing; `21_474_836_470ms` fires; `21_474_836_471ms` is accepted without panicking.

**Mapping to fraktor:**
- Define `pub const FSM_TIMER_MAX_DELAY: Duration = Duration::from_millis(21_474_836_470);` in `crates/actor/bundle/src/kernel/actor/fsm_view.rs` (constants do not trigger `syn-check` `type-per-file`; re-export from `kernel::actor` alongside `FsmView`).
- Panic on `delay > FSM_TIMER_MAX_DELAY` (exact limit accepted). Keep panic rather than `Result` to match upstream exception and `checkPeriod`. Panics reach supervision in catcher-equipped systems (`ActorSystem::with_failure_catcher` + `UnwindCatcher`); in catcher-less systems they unwind out of `run_until_idle` and mark the system fatal (`mark_fatal`, `executor_value.rs:3285-3311`, input g1).
- Panic messages (rounding up to a 10ms multiple in `u128` nanos before truncating to seconds per `roundUp` + `.toSeconds`, so `21,474,836.995s` prints `[21474837]` and `limit + 1ns` prints `[21474836]`):
  - Named: `"FSM timer {name}: Task scheduled with [{secs}] seconds delay, which is too far in future, maximum delay is [21474835] seconds"`
  - State: `"FSM state timeout: Task scheduled with [{secs}] seconds delay, which is too far in future, maximum delay is [21474835] seconds"`
- **`i64::MAX` ns state timeout:** upstream `forMax(Duration.Inf)` uses `SomeMaxFiniteDuration = Some(Long.MaxValue.nanos)` (`FSM.scala:174, :907`), so `for_max(After(Duration::from_nanos(i64::MAX as u64)))` and `TestFsmRef::set_state(..., Some(i64::MAX ns))` do not arm and do not panic, whereas `when_with_state_timeout(_, Some(i64::MAX ns))` hits `case _` (`:909-911`) and panics (e5). Keep this constant private inside `fsm.rs`.

**Post-fix check sites (362-B from Prototype 2, §11.8):**

| API | Check site and pre-panic actions | Upstream correspondence |
|:---|:---|:---|
| `FsmView::start_single_timer` / `start_timer_with_fixed_delay` / `start_timer_at_fixed_rate` (`fsm_view.rs:139, 154, 173`) | At entry (next to `checkPeriod`). If over limit and name exists in live table, queue an `Executor`-only cancel in `pending_ops` (leaving live table intact), bump `named_timer_gen`, then panic (flushed by `post_stop` `flush_timer_ops`). | `FSM.scala:596-605`: cancels old timer (`:599-601`), bumps `timerGen`, throws in `schedule` (`:603`), leaves old table entry. |
| State timers (`for_max(After(d))`, `when_with_state_timeout`, `pre_start`) | Start of `Fsm::arm_state_timer_with_context` (`fsm.rs:405-412`); exclude `i64::MAX` ns at selection. | `makeTransition` `scheduleTimeout` after replies/notifications/state update (e3); init failure in `pre_start` (f1). |
| `FsmState::for_max`, `Fsm::when_with_state_timeout` registration | No check. | Upstream does not check on registration. |
| `TestFsmRef::start_single_timer` etc. (`test_fsm_ref_value.rs:280-308`) | Send control message **first**, then panic caller-side. Actor-side `StartTimer` (`fsm.rs:797-813`) cancels only the `Executor` entry (keeping live table and `FsmHandle` record) without panicking. | `TestFSMRef.scala:89-90`: throws caller-side, cancels old timer, `isTimerActive` stays `true` and does not fire (s5). |
| `TestFsmRef::set_state` `timeout` (`:273-278`) | Send control message **first**, then panic caller-side unless target has no state function (`FsmHandle::has_state_function`) or timeout is `i64::MAX` ns. Actor-side `SetState` transitions without arming when over limit. | `TestFSMRef.scala:66-72` -> `makeTransition` transitions before `scheduleTimeout` throws; missing state goes to `terminate` without throwing (s1-s3). |
| `Executor::insert_fsm_timer` `checked_add` overflow (`executor_value.rs:1164-1166`) | Keep as backstop for extreme clock readings. | Accepted delays cannot overflow `Duration` (~5.8 x 10^11 years). |

- Add `FsmHandle::set_state_names(&self, names: Vec<S>)` and `FsmHandle::has_state_function(&self, state: &S) -> bool` populated in `Fsm::attach_handle` (`fsm.rs:190-200`) so `TestFsmRef::set_state` knows whether the target state exists.
- Pre-existing async difference: `TestFsmRef::set_state` reflects the transition after `settle` rather than before throwing (fixed later in #390 per `issue-181-testfsmref.md` §10).
- Public API release note for the PR and commit bodies:

> `fraktor-actor`: FSM timers and state timeouts longer than the new `FSM_TIMER_MAX_DELAY` (10 ms × `i32::MAX`, about 248 days, Pekko's `checkMaxDelay` at its default tick) now panic when they are armed, as Pekko's scheduler rejects them, instead of being accepted and never firing. `TestFsmRef` panics in the calling test after the machine has taken the call, as `TestFSMRef` throws after `setState` has made the transition, and every `TestFsmRef` accessor panics with `underlying actor is terminated` once the machine has stopped.

**Handoff to muse:**
1. Add `FSM_TIMER_MAX_DELAY` in `fsm_view.rs`, re-export from `kernel::actor`, and share the rounded-seconds formatting helper.
2. Add limit check and `# Panics` doc to the 3 `FsmView` start methods, queuing an `Executor`-only cancel `FsmTimerOp` variant and bumping `named_timer_gen` before panicking (exclude this variant from `offer_event_forwarding`'s cancel check at `fsm.rs:526-529`).
3. Add limit check at the top of `Fsm::arm_state_timer_with_context`, exclude `i64::MAX` ns in `apply_next` (`:447-453`) and `SetState`, and document in `when_with_state_timeout` / `for_max`.
4. Update `StartTimer` (`fsm.rs:797-813`) and `SetState` (`:777-795`) to avoid actor-side panics on over-limit delays.
5. Add `FsmHandle::set_state_names` / `has_state_function` and populate in `Fsm::attach_handle`.
6. Update `TestFsmRef`'s 3 start methods and `set_state` to send control first then panic caller-side (keeping existing `checkPeriod` `assert!` before send; pre-existing `checkPeriod` ordering difference reported in §11.7 item 7).
7. Keep `checked_add` overflow guard in `Executor::insert_fsm_timer`.

**Handoff to test assignee:**
- Use `catch_unwind` whenever checking state after a panic (`#[should_panic]` only when nothing is checked afterward).
- Cover exact limit (`FSM_TIMER_MAX_DELAY`), `limit + 1ns` (`[21474836]` and `[21474835] seconds`), rounding (`21_474_836_995ms` -> `[21474837]`, i1), re-arm (e1, e2), state timers (e3, f1), `i64::MAX` ns (e4, e5), `TestFsmRef` (s1-s5), and repeating timers.
- Update existing `test_fsm_ref_property_test.rs` `any_timeout_leaves_the_state_it_was_given` (`:393-428`): add `FSM_TIMER_MAX_DELAY` and `i64::MAX` ns to `p3_timeouts` (no panic), and wrap over-limit durations in `catch_unwind` + `settle`, asserting state and data updated without actor restart.

### 11.6 Existing test runs on prototypes

Two prototype rounds ran in disposable worktrees (all deleted afterward):

1. Prototype 1 minimal (`ad9d351`, #357/#361 core only): `fraktor-actor` 1417/1417 passed; `fraktor-testkit` failed only `the_snapshot_follows_the_model_through_random_operations`.
2. Prototype 1 #356 only (guard removed): `fraktor-actor` 1417/1417 and `fraktor-testkit` 256/256 passed.
3. Prototype 1 full (#356 + #357 + #361 + #362 actor-side): `fraktor-actor` 1417/1417 passed; `fraktor-testkit` failed only `the_snapshot_follows_the_model_through_random_operations` (#357) and `any_timeout_leaves_the_state_it_was_given` (#362).
4. Prototype 2 (`b264dea` rebased onto `67237b2`, all post-fix options behind runtime flags): with B as default, `fraktor-actor` 1436/1436 passed; `fraktor-testkit` 272 passed and the same 2 failed (`seed 1 step 13 timer "b"` and caller-side `[9223372036854775807] seconds` panic). Ran `measure_fsm_diffs` across all 6 flag combinations (§11.8).

### 11.7 Findings outside these 4 issues (report only, not designed here)

1. Missing `FsmState::stop()` (`stop(reason)`, `stop(reason, data)`) and `TestFsmRef::set_state` `stopReason` (`FSM.scala:518-528`, `TestFSMRef.scala:66-72`).
2. `offer_event_forwarding` (`fsm.rs:525-534, :953-957`) forwards accepted named-timer messages to the mark's sender (absent in `FSM.scala:822-833`), and marks queued before stop retain that sender in `DeadLetter` rather than `deadLetters`.
3. At survey time, `TestFsmRef::set_state` cancelled old state timers and bumped generation unlike upstream `TestFSMRef.setState`; fixed for synchronous calls in #370 (`issue-181-testfsmref.md` §3.5).
4. `set_receive_timeout` lacks `checkMaxDelay` (code reading).
5. ~~`TestFsmRef::state_name` / `state_data` after stop~~: corrected misreading; #372 closed as not planned on 2026-11-28, and remaining `TestFsmRef` post-stop panics are fixed in #361 (§11.4 item 2).
6. `set_state` with `timeout: None` does not arm the target state's default timeout (`fsm.rs:790-794` vs `FSM.scala:909-911`).
7. Zero-interval repeating timer (`checkPeriod`) panics before cancelling an existing timer of the same name (`fsm_view.rs:155-158, 174-177`, `test_fsm_ref_value.rs:299-305`), unlike `FSM.scala:599-603`.

Items 1-4, 6, and 7 are not yet in `docs/pekko-differences.md` (item 3 has #370); whether to log or file issues is left to the coordinator.

### 11.8 Resolving contested designs via Prototype 2 (2026-11-28)

An adversarial review (`review-fsm-design.md`) raised upstream discrepancies in §11.3-§11.5. Per owner ruling, competing options were tested side by side in a disposable worktree against 32 inputs.

**Evaluation criteria:** (1) exact match to Pekko `v2.0.0` (with line citations), (2) zero newly introduced divergences, (3) zero leaks or unintended regressions, (4) each option's difference acts as a mutation killed by the test inputs.

**Options (switched via prototype-only runtime flags):**
- #357 `terminate`: **357-A** (no pre-terminate flush, key `(ActorKey, name)`), **357-B** (`flush_timer_ops` before `terminate`, key `(ActorKey, instance_id, name)`), **357-C** (357-A + clear all entries for `instance_id` inside `terminate`).
- #362 max delay: **362-A** (panic before modifying table / before sending control), **362-B** (cancel old `Executor` entry before panic, `TestFsmRef::set_state` sends control first and skips panic when target has no state function via `FsmHandle` state-name copy or timeout is `i64::MAX` ns), **362-B (no copy)** (panics regardless of target), **362-C** (actor-side panic only).
- Post-stop `TestFsmRef`: **Previous** (mixed panic/true/false) vs **B** (every accessor panics with `"underlying actor is terminated"`).
- Stopped-actor `DeadLetter` sender: entry sender vs `dead_letters`.

**Inputs (32 cases; manual clock at 1s, `UnwindCatcher` unless noted, states 1/2/3 where 3 has default timeout `i64::MAX` ns, state 9 missing):**

| # | Input | Upstream expected |
|:---:|:---|:---|
| a1 | Arm `x` (`PoisonPill`, 100ms) + `stay` -> cancel `x` + panic (restart) -> +200ms | New incarnation alive (`cancelTimer` immediate, `:611-618`) |
| a2 | a1 with stopping strategy | 0 `DeadLetter` |
| a3 | Missing state -> arm `x` + missing state -> cancel `x` + panic (restart) -> +200ms | Alive (cancel immediate regardless of `stopReason`) |
| a4 | Missing state -> arm `x` + panic (restart) -> +200ms | New incarnation stops (`startTimer` immediate, `terminate` skipped) |
| a5 | Arm `x` + panic (no reason, restart) -> +200ms | Alive (`terminate` cancels) |
| a6 | a4 with stopping strategy | Stops, 0 `DeadLetter` (`PoisonPill` is `DeadLetterSuppression`, `Actor.scala:47`) |
| a2p | a2 with ordinary message `"tick-x"` | 0 `DeadLetter` |
| a3p | a3 with ordinary message and stopping strategy | 0 `DeadLetter` |
| a5p | a5 with ordinary message and stopping strategy | 0 `DeadLetter` |
| a6p | a6 with ordinary message | 1 `DeadLetter` (sender `deadLetters`) |
| b1 | Missing state -> arm `p` (`PoisonPill`, 1s) + missing state -> restart -> new incarnation arms `p` (5s) -> +1s | Stops (old incarnation entry independent) |
| b2 | Same as b1, new incarnation cancels `p` | Stops |
| b3 | Same as b1, new incarnation does nothing (control) | Stops |
| c1 | Missing state -> arm `t` + missing state -> `system.stop` -> +200ms | 1 `DeadLetter` (sender `deadLetters`) |
| c2 | Missing state -> arm `t` + `context.stop(self)` + missing state -> +200ms | Same |
| c3 | c1 sent from tester (`function_ref`) | 1 `DeadLetter` (sender `deadLetters`, not tester) |
| e1 | Missing state -> arm `p` (`PoisonPill`, 1s) + missing state -> re-arm `p` over limit (restart) -> +1s | Alive (`startTimer` cancels old `p` before throwing, `:599-601`) |
| e2 | Arm `p` + `stay` -> re-arm over limit (restart, no reason) -> +1s | Alive |
| e3 | `goto(2).for_max(After(limit + 1ns))` | Emits `1->2` notification then throws and restarts |
| e4 | `goto(2).for_max(After(i64::MAX ns))` | Does not throw, does not arm |
| e5 | `goto(3)` (default timeout `i64::MAX` ns) | Throws (`case _` at `:909-911`) |
| f1 | Initial `on_transition_with_view` arms `s` (100ms), initial default timeout over limit (init failure) -> +200ms | `postStop` does not run; `s` fires 1 `DeadLetter` |
| g1 | e3 without failure catcher | No upstream equivalent (exceptions always reach supervision) |
| i1 | Over-limit seconds for `21,474,836.995s` | `[21474837]` (`roundUp` then `:232`) |
| i2 | Over-limit seconds for `limit + 1ns` | `[21474836]` |
| s1 | `TestFsmRef::set_state(Some(2), Some(7), Some(limit + 1ns))` | Throws caller-side; actor stays at state 2, data 7 |
| s2 | `set_state(Some(9), None, Some(limit + 1ns))` (missing state) | Does not throw; state remains 1 |
| s3 | `set_state(None, None, Some(i64::MAX ns))` | Does not throw, does not arm |
| s4 | `set_state(None, None, Some(exact limit))` | Does not throw, arms |
| s5 | `start_single_timer("x", 1s)` -> `start_single_timer("x", limit + 1ns)` -> +1s | Throws caller-side; `isTimerActive("x")` is `true`, does not fire |
| t1 | `set_state(None, None, Some(60s))` -> `system.stop` -> all accessors | Every accessor throws `IllegalActorStateException("underlying actor is terminated")` |
| t2 | `set_state(None, None, Some(60s))` -> panic restart -> `is_state_timer_active` | `false` (new incarnation) |

**Measured results (`b264dea`, `cargo test -p fraktor-testkit --test measure_fsm_diffs -- --nocapture --test-threads=1`; B = full adopted set, A = prior design, B-flush / B-copy = single ablations, C357 = 357-C, C362 = 362-C):**

| # | Upstream | A | B | Other options | Decision |
|:---:|:---|:---|:---|:---|:---|
| a1 | Alive | **Stops** | Alive | B-flush: stops; C357: alive | B |
| a2 | Stops, DL 0 | Stops, DL 0 | Same | All same (`PoisonPill` `DeadLetterSuppression`) | Non-discriminating (see a2p) |
| a2p | DL 0 | **DL 1** | DL 0 | B-flush: DL 1; C357: DL 0 | B |
| a3 | Alive | **Stops** | Alive | B-flush, C357: stops | B (C357 fails here) |
| a3p | DL 0 | **DL 1** | DL 0 | B-flush, C357: DL 1 | B |
| a4 | Stops | **Alive** | Stops | B-flush, C357: alive | B (A/C357 miss reverse 2-a) |
| a5 | Alive | Alive | Alive | All same (control) | - |
| a6 | Stops, DL 0 | Stops, DL 0 | Same | All same | Non-discriminating (see a6p) |
| a6p | DL 1 (`dead_letters`) | **DL 0** | DL 1 (`dead_letters`) | B-flush, C357: DL 0 | B |
| a5p | DL 0 | DL 0 | DL 0 | All same (control) | - |
| b1 | Stops | **Alive** | Stops | B-flush: stops; C357, C362: alive | B (instance_id key) |
| b2 | Stops | **Alive** | Stops | Same | B |
| b3 | Stops | Stops | Stops | All same (control) | - |
| c1 | DL 1 (`deadLetters`) | DL 1 (`deadLetters`) | Same | All same (sender was `dead_letters`; see c3) | - |
| c2 | DL 1 (`deadLetters`) | Same | Same | Same | - |
| c3 | DL 1 (`deadLetters`) | **DL 1 (tester)** | DL 1 (`deadLetters`) | C357, C362: tester | B |
| e1 | Alive | **Stops** | Alive | B-flush, C357, C362: stops | B (362-B + 357-B flush) |
| e2 | Alive | Alive | Alive | All same (control) | - |
| e3 | `1->2` then restart | `1->1,1->2,1->1` | Same | All same | - |
| e4 | No throw, unarmed | **Restarts** (`1->1,1->2,1->1`) | `1->1,1->2`, no restart | B-flush, B-copy: same as B; C357, C362: restarts | B |
| e5 | Throws | Restarts | Restarts | All same | - |
| f1 | Stops, DL 1 (`deadLetters`) | Stops, DL 1 (**sender `$17`, self**) | Stops, DL 1 (`deadLetters`) | C357, C362: self | B (pre-fix `Executor` gave DL 0) |
| g1 | (none) | Panic escapes `run_until_idle`, next call fatal | Same | All same | Document catcher requirement |
| i1 | `[21474837]` | `[21474837]` | Same | All same | Keep rounding (`as_secs()` gave `[21474836]`) |
| i2 | `[21474836]` | `[21474836]` | Same | All same | - |
| s1 | Caller throws; state 2, data 7, no restart | Caller panics; **state 1, data 0** | Caller panics; state 2, data 7, `1->1,1->2` | C362: no caller panic, actor restarts, state 1 | B |
| s2 | No throw; state 1 | **Caller panics** | No panic, state 1 | B-copy: panics; C362: no panic | B (state-name copy needed) |
| s3 | No throw, unarmed | **Caller panics** | No panic, unarmed | C362: actor restarts | B |
| s4 | No throw, armed | Armed | Armed | All same | - |
| s5 | Caller throws; `x` true, no fire | Caller panics; `x` true, **fires** | Caller panics; `x` true, no fire | C362: actor restarts, `x` false | B |
| t1 | All `underlying actor is terminated` | Mixed panic/false/true/silent | All `underlying actor is terminated`; `FsmHandle` slot true | - | B |
| t2 | `false` | `false` | `false` | All same | - |

**Decision:** adopt **B** (357-B, 362-B with state-name copy, post-stop `TestFsmRef` B, `dead_letters` sender, `i64::MAX` ns unarmed, rounded seconds). B matched upstream on all 32 inputs (A differed on 17), introduced zero new divergences, passed all 1436 `fraktor-actor` tests, and every single ablation of B broke distinct inputs. Raw prototype patch and output (`proto-fsm-pekko-diffs-2.patch` and `proto-fsm-pekko-diffs-2-rows.txt`) were kept outside the repository, and prototype flag `FSM_PROTO_FLAGS` is excluded from production.

### 11.9 Quint (`fsm_timing.qnt`) updates and owner rules (a)-(d)

Updated `crates/actor/kernel/specs/interface/fsm_timing_contract.qnt` and `scripts/quint_fsm_timing_mutants.py` for #356 and #361 (#357 left as follow-up below; later completed in #894 per §6 opening note).

**Changes:**
- #356: updated comments in `.qnt` and script for G1/G1M05 to reflect production guard removal.
- #361: kept `stActive` unchanged in `stopActor` (`FSM.scala:929, :939`), removed `not(stActive)` from `stoppedNeverArms`, added `stopKeepsStateTimerSlotTest` and `stopAfterUnarmedMessageKeepsEmptySlotTest` (31 runs: 21 positive, 10 negative), flipped M13 and added M30 (30 mutants), and added witness `wStopKeepsSlot`.

- **(a) Mutations:** `python3 scripts/quint_fsm_timing_mutants.py --jobs 4` (20 steps x 10,000 traces, seed `0x1`) killed all 30/30 mutants as expected, confirmed G1 equivalent, and updated the §6.5(a) `--full --samples 5000` table.
- **(b) Reachability:** all 29/29 witnesses reached (`wStopKeepsSlot`: 992 traces; trace lengths max 21, min 2, mean 14.66).
- **(c) Mapping:** updated §6.5(c); after #357, `gotoNonExistent`, `stopActor`, and `restartWith` are stronger in this model snapshot than in production.
- **(d) Scope:** unchanged (§6.5(d)); `quint run` is sampled simulation, not proof.

**Post-Prototype-2 comment update (2026-11-28):** updated `.qnt` comments on `stActive`, `stopKeepsStateTimerSlotTest` (noting `TestFSMRef` throws `IllegalActorStateException`), and `restartWith`, then re-verified (2026-11-28 23:38, load average 31): `python3 -I scripts/quint_fsm_timing_mutants.py --jobs 4` (134s, exit 0, `all checks passed`, 30/30 mutants, 29/29 witnesses) and `bash scripts/quint-check-specs.sh` (exit 0, 31/31 `quint test`, `quint run` 0 violations).

**Remaining (not changed in this section):**
- **Model #357 in `.qnt`:** add `stopReason: bool`, gate missing-state, `stopActor`, and `restartActor` cleanup on it, separate `Executor` entries keyed by `(instance, name)`, and scope `stoppedNeverArms` / `stoppedNeverFires` to stops without an active stop reason (ideally in the same PR as #357; assignee: Opus).
- **Reproduction:** from repository root after `npm ci`, run `python3 scripts/quint_fsm_timing_mutants.py --jobs 4` (~2.5 min) and `python3 scripts/quint_fsm_timing_mutants.py --full --samples 5000 --jobs 4 --no-witnesses --only <mutants>`.
