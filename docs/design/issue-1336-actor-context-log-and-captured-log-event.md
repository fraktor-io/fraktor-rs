# `ActorContext` のログと `BehaviorTestKit` の `CapturedLogEvent` 収集（#1336 / T5）

- 対象 issue: [#1336](https://github.com/fraktor-io/fraktor-rs/issues/1336)（#1274 の束 T5）
- 根拠の原典版: Apache Pekko `v2.0.0` (`9fbd2283b1cf`)
- 解けるケース数: **7 件**（`BehaviorTestKitSpec.scala` の T5 関連 7 件。うち log 2 件 + signal 1 件の **3 件**は T5 単体で green 化でき、残る ask 完了・タイムアウト **4 件**は T2 `#1334` と合わせて原典と同一の検証が閉じる）
- スコープ外（#1336 記載どおり）: `LoggingTestKit`（別 issue `#1395`）、kernel の `LogEvent` 経路との実接続。

---

## 1. Pekko `v2.0.0` の根拠（`file:line`）

| 項目 | 原典 `file:line` | 既定の振る舞い・不変条件 |
|---|---|---|
| `ActorContext.log` / `setLoggerName` | `actor-typed/.../scaladsl/ActorContext.scala:80-108` | actor 固有のロガー（SLF4J `Logger`）を返す。スレッドセーフではなく、actor のメッセージ／シグナル処理スレッド外からのアクセスは禁止。`setLoggerName(name)` でロガー名を変更可能。 |
| `ActorContextImpl` スレッド検証 | `actor-typed/.../internal/ActorContextImpl.scala:343-378` | `setCurrentActorThread()` は既に別スレッドが設定済みなら `IllegalStateException`、`checkCurrentActorThread()` は未設定または別スレッドなら `UnsupportedOperationException` を投げる。`clearCurrentActorThread()` で解除する。 |
| `BehaviorTestKitImpl` でのスレッド検証区間 | `actor-testkit-typed/.../internal/BehaviorTestKitImpl.scala:56-61, 171-182, 190-198` | `start`・`run`・`signal` の 3 箇所すべてで `try { context.setCurrentActorThread(); ... } finally { context.clearCurrentActorThread() }` を張る。これが `BehaviorTestKitSpec.scala:378`（`signal` 処理中の `context.log` 呼び出しがスレッド検証エラーにならないこと）の根拠。 |
| `StubbedActorContext` のログ収集 | `actor-testkit-typed/.../internal/StubbedActorContext.scala:96-97, 224-266` | `SubstituteLoggerFactory` のイベントキューに全レベル（`ERROR` / `WARN` / `INFO` / `DEBUG` / `TRACE`）を記録する。`log` と `setLoggerName` はどちらも `checkCurrentActorThread()` を呼ぶ（`setLoggerName` 自体は no-op）。`logEntries` は記録順に `List[CapturedLogEvent]` を返し（消費しない）、`clearLog()` はキューを空にする。 |
| `CapturedLogEvent` | `actor-testkit-typed/.../CapturedLogEvent.scala:32-100` | `(level: Level, message: String, cause: Option[Throwable], marker: Option[Marker])` の値型。2 引数コンストラクタ `CapturedLogEvent(level, message)` は `cause = None, marker = None` を使う。 |
| `BehaviorTestKit` の公開メソッド | `actor-testkit-typed/.../internal/BehaviorTestKitImpl.scala:204-206` | `logEntries(): Seq[CapturedLogEvent]` と `clearLog(): Unit` を `context` へ委譲する。 |

---

## 2. `fraktor-actor-typed` の設計（`no_std`・object-safe）

`fraktor-actor-typed` は `no_std` 制約を持つため、`std` に依存せず `core` + `alloc` と既存の `crate::behavior::FailureCause` のみでロガー抽象を定義する。

### 2.1 `LogLevel`（`crates/fraktor-actor-typed/src/logging/log_level.rs`）

原典の `org.slf4j.event.Level`（`CapturedLogEvent.scala:25, 32`）に対応する 5 段階の enum：

```rust
/// The severity of a typed actor log event.
///
/// Mirrors `org.slf4j.event.Level`, which `ActorContext.log` and
/// `CapturedLogEvent` use.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum LogLevel {
  Error,
  Warn,
  Info,
  Debug,
  Trace,
}
```

- **なぜ kernel の `LogLevel` をそのまま使わないか**: `fraktor_actor_kernel::kernel::actor::logging::LogLevel` は classic Pekko の `Logging.LogLevel`（`Off`, `Error`, `Warning`, `Info`, `Debug`）であり、`Trace` が無く `Off` を含む。typed の `ActorContext.log` / `CapturedLogEvent` は SLF4J の 5 段階（`Error`, `Warn`, `Info`, `Debug`, `Trace`）を正本とするため、typed 側に専用 enum を置く（将来 kernel の `LogEvent` へ接続するときに `Trace -> Debug` 等の写像を adapter 層で明示できる）。

### 2.2 `ActorLogger`（`crates/fraktor-actor-typed/src/logging/actor_logger.rs`）

`&dyn ActorLogger` として object-safe に返せる trait と、使い勝手のよい拡張メソッド（`info` / `debug` / `warn` / `error` / `trace`、cause / marker 付き）：

```rust
/// Logger exposed by [`ActorContext::log`](crate::context::ActorContext::log).
///
/// Mirrors the `org.slf4j.Logger` surface used by typed behaviors while
/// remaining `no_std` and object-safe.
pub trait ActorLogger {
  /// Records a log entry at `level` with `message`, optional `cause`, and
  /// optional `marker` name.
  fn log(&self, level: LogLevel, message: &str, cause: Option<FailureCause>, marker: Option<&str>);

  /// Returns whether `level` is enabled on this logger.
  fn is_enabled(&self, level: LogLevel) -> bool {
    let _ = level;
    true
  }
}

impl dyn ActorLogger + '_ {
  pub fn error(&self, message: &str) {
    self.log(LogLevel::Error, message, None, None);
  }
  pub fn error_with_cause(&self, message: &str, cause: FailureCause) {
    self.log(LogLevel::Error, message, Some(cause), None);
  }
  pub fn warn(&self, message: &str) {
    self.log(LogLevel::Warn, message, None, None);
  }
  pub fn warn_with_cause(&self, message: &str, cause: FailureCause) {
    self.log(LogLevel::Warn, message, Some(cause), None);
  }
  pub fn info(&self, message: &str) {
    self.log(LogLevel::Info, message, None, None);
  }
  pub fn debug(&self, message: &str) {
    self.log(LogLevel::Debug, message, None, None);
  }
  pub fn trace(&self, message: &str) {
    self.log(LogLevel::Trace, message, None, None);
  }
  pub fn log_with_marker(&self, level: LogLevel, marker: &str, message: &str) {
    self.log(level, message, None, Some(marker));
  }
}
```

### 2.3 `trait ActorContext<T: 'static>` への追加

`crates/fraktor-actor-typed/src/context/actor_context.rs` に以下の 2 メソッドを追加する（両方 object-safe）：

```rust
  /// Returns the actor-specific logger.
  ///
  /// Mirrors `ActorContext.log`. Must only be called from the actor's current
  /// message or signal processing execution.
  fn log(&self) -> &dyn ActorLogger;

  /// Replaces the logger name for this actor.
  ///
  /// Mirrors `ActorContext.setLoggerName`.
  fn set_logger_name(&mut self, name: &str);
```

- **`ActorContextAdapter`（kernel 側）の扱い**: `#1336` の「やらないこと（系のログの経路との接続）」に従い、kernel 側 `ActorContextAdapter` には no-op の `NoopActorLogger`（または `unimplemented!` でなく無害な no-op logger）を返せるようにしておき、既存の kernel 側 typed テストを壊さない。

---

## 3. `fraktor-testkit-typed` の設計（`CapturedLogEvent`・`StubbedActorContext`・スレッド検証）

### 3.1 `CapturedLogEvent`（`crates/fraktor-testkit-typed/src/behavior_test_kit/captured_log_event.rs`）

原典 `CapturedLogEvent.scala:32-100` と 1 対 1 に対応：

```rust
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CapturedLogEvent {
  level: LogLevel,
  message: String,
  cause: Option<FailureCause>,
  marker: Option<String>,
}

impl CapturedLogEvent {
  /// Mirrors `CapturedLogEvent(level, message)`.
  pub fn new(level: LogLevel, message: impl Into<String>) -> Self {
    Self { level, message: message.into(), cause: None, marker: None }
  }

  /// Mirrors `CapturedLogEvent(level, message, cause, marker)`.
  pub fn with_details(
    level: LogLevel,
    message: impl Into<String>,
    cause: Option<FailureCause>,
    marker: Option<String>,
  ) -> Self {
    Self { level, message: message.into(), cause, marker }
  }

  pub fn level(&self) -> LogLevel {
    self.level
  }

  pub fn message(&self) -> &str {
    &self.message
  }

  pub fn cause(&self) -> Option<&FailureCause> {
    self.cause.as_ref()
  }

  pub fn marker(&self) -> Option<&str> {
    self.marker.as_deref()
  }
}
```

### 3.2 `StubbedLogger` と `StubbedActorContext<T>`（`StubbedActorContext.scala:96-97, 224-266`）

- `StubbedLogger`（`crates/fraktor-testkit-typed/src/behavior_test_kit/stubbed_logger.rs`）:
  - `entries: Arc<Mutex<Vec<CapturedLogEvent>>>` を保持し、`ActorLogger::log` で `CapturedLogEvent::with_details(level, message, cause, marker.map(str::to_owned))` を `push` する。
  - `entries(&self) -> Vec<CapturedLogEvent>`（非破壊コピー、`StubbedActorContext.scala:243-260` と同一）と `clear(&self)`（`StubbedActorContext.scala:265-266` と同一）を持つ。
- `StubbedActorContext<T>` への追加フィールド・メソッド:
  - `logger: StubbedLogger`
  - `current_actor_thread: Cell<Option<ThreadId>>`（または `Mutex<Option<ThreadId>>` で `Send` 維持）
  - `pub(crate) fn set_current_actor_thread(&self)`（既設定なら `panic!("Invalid access by thread from the outside of ...")`、`ActorContextImpl.scala:343-352`）
  - `pub(crate) fn clear_current_actor_thread(&self)`（`ActorContextImpl.scala:357-359`）
  - `fn check_current_actor_thread(&self)`（未設定または別スレッドなら `panic!("Unsupported access to ActorContext from the outside of ...")`、`ActorContextImpl.scala:364-378`）
  - `ActorContext::log(&self) -> &dyn ActorLogger`: `self.check_current_actor_thread(); &self.logger`
  - `ActorContext::set_logger_name(&mut self, _name: &str)`: `self.check_current_actor_thread();`（no-op、`StubbedActorContext.scala:229-232`）
  - `pub fn log_entries(&self) -> Vec<CapturedLogEvent>`: `self.logger.entries()`
  - `pub fn clear_log(&self)`: `self.logger.clear()`

### 3.3 `BehaviorTestKit<T>` の公開口と RAII スレッド検証ガード

`crates/fraktor-testkit-typed/src/behavior_test_kit/behavior_test_kit_value.rs`:

1. `pub fn log_entries(&self) -> Vec<CapturedLogEvent>` -> `self.context.log_entries()`
2. `pub fn clear_log(&self)` -> `self.context.clear_log()`
3. `started`・`run`・`signal` の 3 箇所（`BehaviorTestKitImpl.scala:57-60, 172-182, 191-197`）で RAII ガード `struct ActorThreadGuard<'a, T: 'static>(&'a StubbedActorContext<T>)` を使い、開始時に `set_current_actor_thread()`、`Drop` 時に `clear_current_actor_thread()` を必ず呼ぶ。これにより：
   - `start`・`run`・`signal` の最中（`PostStop` 失敗ハンドラ内を含む）に `context.log()` を呼ぶと正常に記録される。
   - `run`・`signal` の外から `testkit.context_mut().log()` を呼ぶと原典どおりスレッド検証エラーで panic する。

---

## 4. 解ける 7 ケースの一覧と Rust テスト本文（`#[ignore = "https://github.com/fraktor-io/fraktor-rs/issues/1336"]` 付き）

配置先: `crates/fraktor-testkit-typed/tests/behavior_test_kit_spec.rs`

| # | 原典行 | 原典ケース名 | 依存束 |
|--:|--:|---|---|
| 1 | 272 | `allow retrieving log messages issued by behavior` | T5 |
| 2 | 279 | `allow clearing log messages issued by behavior` | T5 |
| 3 | 378 | `signal: not throw thread validation errors when context log is accessed` | T5 |
| 4 | 591 | `ask: allow the ask to be completed with success` | T2（#1334）, T5 |
| 5 | 619 | `ask: allow the ask to be manually timed out` | T2（#1334）, T5 |
| 6 | 646 | `ask: not allow a completed ask to be completed or timed out again` | T2（#1334）, T5 |
| 7 | 679 | `ask: not allow a timed-out ask to be completed or timed out again` | T2（#1334）, T5 |

### 4.1 共通 fixture（`Command` と `parent_init` への追加分）

```rust
// Command に追加する variant（BehaviorTestKitSpec.scala:60）:
//   Log(String),
//
// parent_init() の receive 腕と receive_signal（BehaviorTestKitSpec.scala:138-140, 182-186）:
//   Command::Log(what) => {
//     context.log().info(&what);
//   },
//
//   .receive_signal(|context, signal| match signal {
//     | Signal::Terminated(_) => {
//       context.log().debug("Terminated");
//       Behaviors::same()
//     },
//     | _ => Behaviors::unhandled(),
//   })
```

### 4.2 T5 単体で green 化する 3 ケースのテスト本体

```rust
// 1. BehaviorTestKitSpec.scala:272
// BehaviorTestKit must "allow retrieving log messages issued by behavior".
#[test]
fn behavior_test_kit_must_allow_retrieving_log_messages_issued_by_behavior() {
  let what = "Hello!";
  let mut testkit = BehaviorTestKit::new(parent_init());
  testkit.run(Command::Log(what.to_owned()));
  assert_eq!(testkit.log_entries(), vec![CapturedLogEvent::new(LogLevel::Info, what)]);
}

// 2. BehaviorTestKitSpec.scala:279
// BehaviorTestKit must "allow clearing log messages issued by behavior".
#[test]
fn behavior_test_kit_must_allow_clearing_log_messages_issued_by_behavior() {
  let what = "Hi!";
  let mut testkit = BehaviorTestKit::new(parent_init());
  testkit.run(Command::Log(what.to_owned()));
  assert_eq!(testkit.log_entries(), vec![CapturedLogEvent::new(LogLevel::Info, what)]);
  testkit.clear_log();
  assert!(testkit.log_entries().is_empty());
}

// 3. BehaviorTestKitSpec.scala:378
// BehaviorTestKit's signal must "not throw thread validation errors when context log is accessed".
#[test]
fn behavior_test_kit_signal_must_not_throw_thread_validation_errors_when_context_log_is_accessed() {
  let other = TestInbox::<String>::new();
  let mut testkit = BehaviorTestKit::new(parent_init());
  let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
    testkit.signal(&Signal::Terminated(Terminated::new(other.actor_ref())));
  }));
  assert!(outcome.is_ok(), "signal must not fail thread validation when accessing context.log");
  assert_eq!(testkit.log_entries(), vec![CapturedLogEvent::new(LogLevel::Debug, "Terminated")]);
}
```

### 4.3 T2（`#1334`）と合わせて閉じる ask 4 ケース（`BehaviorTestKitSpec.scala:591, 619, 646, 679`）

```rust
// 4. BehaviorTestKitSpec.scala:591 (requires T2 #1334 + T5 #1336)
#[test]
#[ignore = "https://github.com/fraktor-io/fraktor-rs/issues/1334"]
fn behavior_test_kit_ask_must_allow_the_ask_to_be_completed_with_success() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  let cd_inbox = TestInbox::<CookieDistributorCommand>::new();

  testkit.run(Command::AskForCookiesFrom(cd_inbox.actor_ref().clone()));
  assert!(cd_inbox.has_messages());

  let effect = testkit.expect_effect_matching(|effect| match effect {
    | Effect::AskInitiated(ask) => Some(ask.clone()),
    | _ => None,
  });

  let CookieDistributorCommand::GiveMeCookies { nr_cookies: cookies_requested, .. } =
    effect.ask_message_cloned::<CookieDistributorCommand>().expect("ask message present");
  let cookies_given = cookies_requested;
  effect.respond_with(&mut testkit, CookiesForYou { nr_cookies: cookies_given });

  assert!(!testkit.self_inbox().has_messages());
  let log_entries = testkit.log_entries();
  testkit.clear_log();
  assert_eq!(log_entries.len(), 1);
  assert_eq!(log_entries[0].message(), format!("Got {cookies_given} cookies from distributor"));
}

// 5. BehaviorTestKitSpec.scala:619 (requires T2 #1334 + T5 #1336)
#[test]
#[ignore = "https://github.com/fraktor-io/fraktor-rs/issues/1334"]
fn behavior_test_kit_ask_must_allow_the_ask_to_be_manually_timed_out() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  let cd_inbox = TestInbox::<CookieDistributorCommand>::new();

  testkit.run(Command::AskForCookiesFrom(cd_inbox.actor_ref().clone()));
  assert!(cd_inbox.has_messages());

  let effect = testkit.expect_effect_matching(|effect| match effect {
    | Effect::AskInitiated(ask) => Some(ask.clone()),
    | _ => None,
  });

  assert!(effect.ask_message_cloned::<CookieDistributorCommand>().is_some());
  effect.timeout(&mut testkit);

  assert!(!testkit.self_inbox().has_messages());
  let log_entries = testkit.log_entries();
  testkit.clear_log();
  assert_eq!(log_entries.len(), 1);
  assert!(log_entries[0].message().starts_with("Failed to get cookies: Ask timed out on ["));
}

// 6. BehaviorTestKitSpec.scala:646 (requires T2 #1334 + T5 #1336)
#[test]
#[ignore = "https://github.com/fraktor-io/fraktor-rs/issues/1334"]
fn behavior_test_kit_ask_must_not_allow_a_completed_ask_to_be_completed_or_timed_out_again() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  let cd_inbox = TestInbox::<CookieDistributorCommand>::new();

  testkit.run(Command::AskForCookiesFrom(cd_inbox.actor_ref().clone()));
  assert!(cd_inbox.has_messages());

  let effect = testkit.expect_effect_matching(|effect| match effect {
    | Effect::AskInitiated(ask) => Some(ask.clone()),
    | _ => None,
  });

  effect.respond_with(&mut testkit, CookiesForYou { nr_cookies: 0 });

  assert!(panic::catch_unwind(AssertUnwindSafe(|| {
    effect.respond_with(&mut testkit, CookiesForYou { nr_cookies: 1 });
  }))
  .is_err());

  assert!(panic::catch_unwind(AssertUnwindSafe(|| {
    effect.timeout(&mut testkit);
  }))
  .is_err());

  let log_entries = testkit.log_entries();
  assert_eq!(log_entries.len(), 1);
  assert!(log_entries[0].message().starts_with("Got 0 cookies from distributor"));
  assert!(!testkit.has_effects());
  assert!(!testkit.self_inbox().has_messages());
}

// 7. BehaviorTestKitSpec.scala:679 (requires T2 #1334 + T5 #1336)
#[test]
#[ignore = "https://github.com/fraktor-io/fraktor-rs/issues/1334"]
fn behavior_test_kit_ask_must_not_allow_a_timed_out_ask_to_be_completed_or_timed_out_again() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  let cd_inbox = TestInbox::<CookieDistributorCommand>::new();

  testkit.run(Command::AskForCookiesFrom(cd_inbox.actor_ref().clone()));
  assert!(cd_inbox.has_messages());

  let effect = testkit.expect_effect_matching(|effect| match effect {
    | Effect::AskInitiated(ask) => Some(ask.clone()),
    | _ => None,
  });

  effect.timeout(&mut testkit);

  let log_entries = testkit.log_entries();
  testkit.clear_log();
  assert_eq!(log_entries.len(), 1);
  assert!(log_entries[0].message().starts_with("Failed to get cookies: Ask timed out on ["));

  assert!(panic::catch_unwind(AssertUnwindSafe(|| {
    effect.respond_with(&mut testkit, CookiesForYou { nr_cookies: 1 });
  }))
  .is_err());

  assert!(panic::catch_unwind(AssertUnwindSafe(|| {
    effect.timeout(&mut testkit);
  }))
  .is_err());

  assert!(testkit.log_entries().is_empty());
  assert!(!testkit.has_effects());
  assert!(!testkit.self_inbox().has_messages());
}
```
