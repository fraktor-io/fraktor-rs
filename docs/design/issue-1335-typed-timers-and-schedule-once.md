# `Behaviors::with_timers` と `schedule_once`、`BehaviorTestKit` のタイマー `Effect` 記録（#1335 / T3）

- 対象 issue: [#1335](https://github.com/fraktor-io/fraktor-rs/issues/1335)（#1274 の束 T3）
- 根拠の原典版: Apache Pekko `v2.0.0` (`9fbd2283b1cf`)
- 解けるケース数: **8 件**
  - 新規移植 **4 件**（`BehaviorTestKitSpec.scala:456, 483, 506, 543` の `timer support` 3 件 + `scheduleOnce` 1 件）
  - 既存 `tests_not_counted`（deferred）からの昇格 **4 件**（`Parent.init` を原典どおり `Behaviors::with_timers` で包み直すことで、`NoEffects` 3 件 + `return if effects have taken place` 1 件を台帳の `ported` / `passing` へ計上できる）
- スコープ外（#1335 記載どおり）: kernel 側 `ActorContextAdapter` でのタイマー実行・scheduler 接続（`#257` 待ち）、T1・T2・T5・T6・T7。

---

## 1. Pekko `v2.0.0` の根拠（`file:line`）

| 項目 | 原典 `file:line` | 既定の振る舞い・不変条件 |
|---|---|---|
| `Behaviors.withTimers` | `actor-typed/.../scaladsl/Behaviors.scala:270-271`, `internal/TimerSchedulerImpl.scala:39-49` | `Behaviors.setup(ctx => factory(ctx.timer))` の薄いラッパ。`start` 時に `Effect` を一切記録しない。 |
| `TimerScheduler[T]` API | `actor-typed/.../scaladsl/TimerScheduler.scala:33-267` | `startSingleTimer(key, msg, delay)`、`startTimerWithFixedDelay(key, msg, [initialDelay,] delay)`、`startTimerAtFixedRate(key, msg, [initialDelay,] interval)`、`isTimerActive(key)`、`cancel(key)`、`cancelAll()`、および key 省略オーバーロード（`msg` 自身を key に使う）。 |
| `StubbedActorContext.scheduleOnce` | `actor-testkit-typed/.../internal/StubbedActorContext.scala:163-167`, `EffectfulActorContext.scala:158-161` | `Effect.Scheduled(delay, target, message)` を記録し、`AtomicBoolean(false)` ベースの `Cancellable` を返す（1 回目の `cancel()` は `true`、2 回目以降は `false`、`isCancelled` は `true`）。 |
| `EffectfulActorContext.mkTimer` | `actor-testkit-typed/.../internal/EffectfulActorContext.scala:163-209` | `activeTimers: Map[Any, TimerScheduled[T]]` を保持する。`startTimer` は `overriding = activeTimers.keySet(key)` で `Effect.TimerScheduled` を記録して登録・上書きする。`cancel(key)` は **active なときだけ** `Effect.TimerCancelled(key)` を記録して削除する。`send()` は `SingleMode` なら発火時に `activeTimers -= key` してから `self ! msg` を送り、`FixedRate`/`FixedDelay` なら登録を残す（未登録／取消済みの `send()` は no-op）。 |
| `Effect.TimerScheduled` / `TimerMode` / `TimerCancelled` / `Scheduled` | `actor-testkit-typed/.../Effect.scala:268-305` | `TimerScheduled` の等価比較は第 1 引数リスト `(key, msg, delay, mode, overriding)` のみ（`send` クロージャは無視）。`TimerMode` は `FixedRateMode`, `FixedRateModeWithInitialDelay(Duration)`, `FixedDelayMode`, `FixedDelayModeWithInitialDelay(Duration)`, `SingleMode` の 5 値。 |

---

## 2. `fraktor-actor-typed` の設計（`no_std`・object-safe）

### 2.1 `TimerKey`（`crates/fraktor-actor-typed/src/timer/timer_key.rs`）

原典の `key: Any` に対応しつつ `no_std`・`Clone + Debug + PartialEq + Eq + Hash + Send + Sync` を満たす値型：

```rust
#[derive(Clone)]
pub struct TimerKey {
  inner: Arc<dyn TimerKeyInner>,
}

impl TimerKey {
  pub fn new<K: Eq + Hash + Debug + Send + Sync + 'static>(key: K) -> Self { ... }
}
impl From<&str> for TimerKey { ... }
impl From<String> for TimerKey { ... }
```

- `PartialEq` は `TypeId` 一致かつ元の型 `K` の `PartialEq` を比較する。`Hash` は `(TypeId, K)` をハッシュする。

### 2.2 `TimerScheduler<T>` と `Behaviors::with_timers`

- `crates/fraktor-actor-typed/src/timer/timer_scheduler_impl.rs`（object-safe 内部 trait）と `crates/fraktor-actor-typed/src/timer/timer_scheduler.rs`（`Clone` 可能なハンドル `TimerScheduler<T>`）：
  - `Behaviors::receive` のクロージャへ `timers` をムーブ／クローンして持ち込めるよう、`TimerScheduler<T>` は `Arc<dyn TimerSchedulerImpl<T>>` を包む安価な `Clone` ハンドルにする。
  - 提供メソッド（`TimerScheduler.scala:51-266`）：
    - `start_single_timer(&self, key: impl Into<TimerKey>, msg: T, delay: Duration)`
    - `start_timer_with_fixed_delay(&self, key: impl Into<TimerKey>, msg: T, delay: Duration)`
    - `start_timer_with_fixed_delay_with_initial(&self, key: impl Into<TimerKey>, msg: T, initial_delay: Duration, delay: Duration)`
    - `start_timer_at_fixed_rate(&self, key: impl Into<TimerKey>, msg: T, interval: Duration)`
    - `start_timer_at_fixed_rate_with_initial(&self, key: impl Into<TimerKey>, msg: T, initial_delay: Duration, interval: Duration)`
    - `is_timer_active(&self, key: impl Into<TimerKey>) -> bool`
    - `cancel(&self, key: impl Into<TimerKey>)`
    - `cancel_all(&self)`
- `Behaviors::with_timers`（`crates/fraktor-actor-typed/src/behavior/behaviors.rs`）：
  ```rust
  pub fn with_timers<T: Clone + Send + 'static>(
    factory: impl FnOnce(TimerScheduler<T>) -> Behavior<T> + Send + Sync + 'static,
  ) -> Behavior<T> {
    Self::setup(move |context| factory(context.timer_scheduler()))
  }
  ```

### 2.3 `trait ActorContext<T: 'static>` への追加（object-safe）

`crates/fraktor-actor-typed/src/context/actor_context.rs`：

1. `fn timer_scheduler(&mut self) -> TimerScheduler<T> where T: Clone;`（または `TimerScheduler<T>` の生成を `T: Clone` 制約なしの型消去メソッドにし、`dyn ActorContext<T>` 側で `T: Clone` を課すことで `ActorContext<T>` の object safety を一切損なわない）
2. `fn schedule_once_erased(&mut self, delay: Duration, target: &ActorRef<Infallible>, message: Box<dyn Any + Send>) -> Arc<dyn Cancellable>;`（既存の `fraktor_actor_kernel::kernel::scheduler::Cancellable` をそのまま再利用）
3. `impl<T: 'static> dyn ActorContext<T> + '_` の型付き facade：
   ```rust
   pub fn schedule_once<U: Send + 'static>(
     &mut self,
     delay: Duration,
     target: &ActorRef<U>,
     message: U,
   ) -> Arc<dyn Cancellable> {
     self.schedule_once_erased(delay, &target.to_nothing(), Box::new(message))
   }
   ```
- kernel 側 `ActorContextAdapter` では `#1335` の「やらないこと（#257 待ち）」に従い panic とし、実際の系での実装は #1967 で追う（差の一覧の一時的の行）。

---

## 3. `fraktor-testkit-typed` の設計（`Effect<T>`・`StubbedActorContext<T>`）

### 3.1 `Effect<T>` への追加 variant（`crates/fraktor-testkit-typed/src/behavior_test_kit/effect.rs`）

1. **`Effect::Scheduled(Scheduled)`** (`Effect.scala:268-270`)
   - フィールド: `delay: Duration`, `target: ActorRef<Infallible>`, `message: ScheduledMessage`（`downcast_ref::<U>()` で元メッセージを検査でき、同値比較もサポート）。
   - `StubbedActorContext::schedule_once_erased`: `Effect::Scheduled` を `self.effects` に積み、`AtomicBool::new(false)` ベースの `StubbedCancellable` を返す（`cancel()` は `compare_exchange(false, true, AcqRel, Acquire).is_ok()`、`is_cancelled()` は `load(Acquire)`、`StubbedActorContext.scala:163-167` と完全一致）。
2. **`Effect::TimerScheduled(TimerScheduled<T>)`** (`Effect.scala:272-299`)
   - フィールド: `key: TimerKey`, `msg: T`, `delay: Duration`, `mode: TimerMode`, `overriding: bool`, `send: Arc<dyn Fn() + Send + Sync>`。
   - `TimerMode`: `FixedRateMode`, `FixedRateModeWithInitialDelay(Duration)`, `FixedDelayMode`, `FixedDelayModeWithInitialDelay(Duration)`, `SingleMode`。
   - `PartialEq` / `Eq`: `(key, msg, delay, mode, overriding)` を比較し `send` は無視する。
   - `pub fn send(&self)`: `(self.send)()` を呼ぶ。内部では `active_timers` のロック内で `SingleMode` のみ削除し、**ロックを解放してから** `self_ref.tell(msg)` を呼ぶ（`AGENTS.md` の `lock-callback` 規約に準拠）。
3. **`Effect::TimerCancelled(TimerKey)`** (`Effect.scala:304`)
   - `cancel(key)` が active なタイマーを見つけたときのみ `self.effects` に積む（未登録キーの `cancel` は何もしない、`EffectfulActorContext.scala:183-187`）。

### 3.2 `StubbedActorContext<T>` との共有キュー

- `StubbedActorContext<T>` の `effects` を `Arc<Mutex<VecDeque<Effect<T>>>>`（または `StubbedTimerScheduler<T>` が `Arc<Mutex<VecDeque<Effect<T>>>>` を共有）にすることで、`Behaviors::with_timers` に渡された `TimerScheduler<T>` が `start_*` / `cancel` 時に `StubbedActorContext` の同じ `effects` キューへ順序どおりに `TimerScheduled` / `TimerCancelled` を積める。

---

## 4. 解ける 8 ケースの一覧と Rust テスト本文（`#[ignore = "https://github.com/fraktor-io/fraktor-rs/issues/1335"]` 付き）

配置先: `crates/fraktor-testkit-typed/tests/behavior_test_kit_spec.rs`

### 4.1 昇格する既存 4 ケース（`Parent.init` を `Behaviors::with_timers` で包み直し、`ledger/nodes.yaml` の `tests_not_counted` 4 件を外して計上）

- `behavior_test_kit_must_allow_expecting_no_effects_by_type`（原典 L227）
- `behavior_test_kit_must_allow_expecting_no_effects`（原典 L232）
- `behavior_test_kit_must_return_if_effects_have_taken_place`（原典 L237）
- `behavior_test_kit_must_allow_assertions_using_partial_functions_match_on_no_effect`（原典 L264）

### 4.2 新規追加する 4 ケース（原典 L456, L483, L506, L543）

```rust
// Command に追加する variant（BehaviorTestKitSpec.scala:62-68）:
//   ScheduleCommand { key: TimerKey, delay: Duration, mode: TimerMode, cmd: Box<Command> },
//   CancelScheduleCommand(TimerKey),
//   IsTimerActive(TimerKey, ActorRef<bool>),
//   ScheduleOnceCommand { delay: Duration, target: ActorRef<String>, message: String, reply_to: ActorRef<Arc<dyn Cancellable>> },
//
// parent_init() を Behaviors::with_timers(|timers| Behaviors::receive(move |context, command| { ... })) で包む。

// 1. BehaviorTestKitSpec.scala:456
// "timer support" must "schedule and cancel timers"
#[test]
fn timer_support_must_schedule_and_cancel_timers() {
  let mut testkit = BehaviorTestKit::new(parent_init());

  testkit.run_ask(|reply_to| Command::IsTimerActive(TimerKey::from("abc"), reply_to)).expect_reply(false);

  testkit.run(Command::ScheduleCommand {
    key: TimerKey::from("abc"),
    delay: Duration::from_secs(42),
    mode: TimerMode::SingleMode,
    cmd: Box::new(Command::SpawnChild),
  });
  let duration = testkit.expect_effect_matching(|effect| match effect {
    | Effect::TimerScheduled(scheduled)
      if scheduled.key() == &TimerKey::from("abc")
        && scheduled.msg() == &Command::SpawnChild
        && scheduled.mode() == TimerMode::SingleMode
        && !scheduled.overriding() =>
      Some(scheduled.delay()),
    | _ => None,
  });
  assert_eq!(duration, Duration::from_secs(42));

  testkit.run_ask(|reply_to| Command::IsTimerActive(TimerKey::from("abc"), reply_to)).expect_reply(true);

  testkit.run(Command::CancelScheduleCommand(TimerKey::from("abc")));
  let cancelled_key = testkit.expect_effect_matching(|effect| match effect {
    | Effect::TimerCancelled(key) => Some(key.clone()),
    | _ => None,
  });
  assert_eq!(cancelled_key, TimerKey::from("abc"));

  testkit.run_ask(|reply_to| Command::IsTimerActive(TimerKey::from("abc"), reply_to)).expect_reply(false);
}

// 2. BehaviorTestKitSpec.scala:483
// "timer support" must "schedule and fire timers"
#[test]
fn timer_support_must_schedule_and_fire_timers() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  testkit.run(Command::ScheduleCommand {
    key: TimerKey::from("abc"),
    delay: Duration::from_secs(42),
    mode: TimerMode::SingleMode,
    cmd: Box::new(Command::SpawnChild),
  });
  let scheduled = testkit.expect_effect_matching(|effect| match effect {
    | Effect::TimerScheduled(scheduled)
      if scheduled.key() == &TimerKey::from("abc")
        && scheduled.msg() == &Command::SpawnChild
        && scheduled.mode() == TimerMode::SingleMode
        && !scheduled.overriding() =>
      Some(scheduled.clone()),
    | _ => None,
  });
  assert_eq!(scheduled.delay(), Duration::from_secs(42));

  scheduled.send();
  testkit.run_one();
  testkit.expect_effect_matching(|effect| match effect {
    | Effect::Spawned(spawned) if spawned.child_name() == "child" => Some(()),
    | _ => None,
  });

  // no effect since the timer's mode was single, hence removed after fired
  scheduled.send();
  assert!(!testkit.self_inbox().has_messages());
}

// 3. BehaviorTestKitSpec.scala:506
// "timer support" must "schedule and fire timers multiple times"
#[test]
fn timer_support_must_schedule_and_fire_timers_multiple_times() {
  let delay = Duration::from_secs(42);
  let mut testkit = BehaviorTestKit::new(parent_init());
  testkit.run(Command::ScheduleCommand {
    key: TimerKey::from("abc"),
    delay,
    mode: TimerMode::FixedRateMode,
    cmd: Box::new(Command::SpawnChild),
  });
  let scheduled = testkit.expect_effect_matching(|effect| match effect {
    | Effect::TimerScheduled(scheduled)
      if scheduled.key() == &TimerKey::from("abc")
        && scheduled.msg() == &Command::SpawnChild
        && scheduled.mode() == TimerMode::FixedRateModeWithInitialDelay(delay)
        && !scheduled.overriding() =>
      Some(scheduled.clone()),
    | _ => None,
  });
  assert_eq!(scheduled.delay(), delay);

  scheduled.send();
  testkit.run_one();
  let child = testkit.expect_effect_matching(|effect| match effect {
    | Effect::Spawned(spawned) if spawned.child_name() == "child" => spawned.child_ref().cloned(),
    | _ => None,
  });

  testkit.run(Command::StopChild(child));
  testkit.expect_effect(&Effect::Stopped("child".to_owned()));

  // when scheduling with fixed rate the timer remains scheduled
  scheduled.send();
  testkit.run_one();
  testkit.expect_effect_matching(|effect| match effect {
    | Effect::Spawned(spawned) if spawned.child_name() == "child" => Some(()),
    | _ => None,
  });

  testkit.run(Command::CancelScheduleCommand(TimerKey::from("abc")));
  testkit.expect_effect(&Effect::TimerCancelled(TimerKey::from("abc")));
}

// 4. BehaviorTestKitSpec.scala:543
// "BehaviorTestKit's scheduleOnce" must "return a Cancellable that follows the Cancellable contract"
#[test]
fn behavior_test_kit_schedule_once_must_return_a_cancellable_that_follows_the_cancellable_contract() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  let target = TestInbox::<String>::named("target");
  let reply_to = TestInbox::<Arc<dyn Cancellable>>::named("cancellable");
  let delay = Duration::from_secs(42);

  testkit.run(Command::ScheduleOnceCommand {
    delay,
    target: target.actor_ref().clone(),
    message: "hello".to_owned(),
    reply_to: reply_to.actor_ref().clone(),
  });

  testkit.expect_effect_matching(|effect| match effect {
    | Effect::Scheduled(scheduled)
      if scheduled.delay() == delay && scheduled.message_ref::<String>().map(String::as_str) == Some("hello") =>
      Some(()),
    | _ => None,
  });

  let cancellable = reply_to.receive_message();
  assert!(!cancellable.is_cancelled());

  assert!(cancellable.cancel());
  assert!(cancellable.is_cancelled());

  assert!(!cancellable.cancel());
  assert!(cancellable.is_cancelled());
}
```
