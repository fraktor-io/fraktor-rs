# 設計メモ：typed `ActorSystem` 拡張 API（#1664・#1662・#1663）

> **読み方**：§1〜§5 は原典だけから書いた最初の案である。実装の前に原典とリポジトリの形に照らして直した点を §6 にまとめた。§6 と §3・§4 が食い違うときは §6 に従う（実装も §6 の形である）。

- **対象 Issue**:
  - [#1664](https://github.com/fraktor-io/fraktor-rs/issues/1664): typed `ActorSystem` に設定を渡す入口（`with_setup` 相当）と `settings()` を足し `ActorSystemSpec` L32 を通す
  - [#1662](https://github.com/fraktor-io/fraktor-rs/issues/1662): typed `ActorSystem` に `uptime`・`threadFactory`・`executionContext` と guardian 向け `MailboxSelector` を足し `internal/ActorSystemSpec` L147・L155・L165・L187 を通す
  - [#1663](https://github.com/fraktor-io/fraktor-rs/issues/1663): typed `ActorSystem` / `ActorRef` の `null` 相当（`Option::None`）送信拒否の口を整え `internal/ActorSystemSpec` L172 を通す
- **原典（Pekko `v2.0.0`）**:
  - `pekko/actor-typed/src/main/scala/org/apache/pekko/actor/typed/ActorSystem.scala`（`settings`: L57、`uptime`: L80、`threadFactory`: L85、`executionContext`: L111、コンストラクタ群 `apply`: L228-260）
  - `pekko/actor-typed/src/main/scala/org/apache/pekko/actor/typed/Props.scala`（`MailboxSelector`: L206-232）
  - `pekko/actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorSystemAdapter.scala`（`tell` null 検査: L70-73、委譲群: L107-115）
  - `pekko/actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorRefAdapter.scala`（`tell` null 検査: L35-38）
  - `pekko/actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/PropsAdapter.scala`（`MailboxSelector` → `Deploy.mailbox`: L34-47）
  - `pekko/actor/src/main/scala/org/apache/pekko/dispatch/Mailboxes.scala`（`BoundedCapacityPrefix = "bounded-capacity:"`: L221-225）
  - `pekko/actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/ActorSystemSpec.scala`（L32-48、1 ケース）
  - `pekko/actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/internal/ActorSystemSpec.scala`（L147-208、5 ケース）
- **参照した既存実装・決定文書**:
  - `crates/fraktor-actor-typed/Cargo.toml` / `crates/fraktor-actor-typed/src/lib.rs`（`#![no_std]`、依存は `fraktor-actor-kernel` と `spin` のみ）
  - `crates/fraktor-actor-typed/src/system/actor_system_value.rs`（現行 `ActorSystem::new` は `ActorSystemSetup::empty()` と `ActorAdapter::props(guardian_behavior)` 固定）
  - `crates/fraktor-actor-kernel/src/kernel/actor_system/configuration.rs`・`settings.rs`（`ClassicActorSystem::settings(&self) -> Settings` と `<username>` 伏せ字は PR #1651 取り込み済み）
  - `crates/fraktor-actor-kernel/src/kernel/actor_system/actor_system_guardians.rs`（`ClassicActorSystem::with_guardian(name, boundary, setup, guardian)`）
  - `crates/fraktor-actor-kernel/src/kernel/actor_system/actor_system_value.rs:729`（`ClassicActorSystem::default_task_executor(&self) -> Arc<dyn TaskExecutor>`）
  - `crates/fraktor-actor-kernel/src/kernel/scheduler/task_executor.rs`（`TaskExecutor`、doc に `Mirrors the ExecutionContext argument of Pekko's Scheduler methods` と明記）
  - `crates/fraktor-actor-kernel/src/kernel/executor/shard_boundary.rs`（`monotonic_time`・`user_name` 等のポート境界）
  - `crates/fraktor-actor-kernel/src/kernel/actor/dispatch_settings/dispatch_settings_value.rs`（`resolve_mailbox`・`mailbox_kind`）
  - `crates/fraktor-actor/tests/actor_system_spec.rs:783-802`（classic の `"not include username in toString"`）
  - `crates/fraktor-actor/tests/actor_creation_configuration_test.rs:233-241`（`"bounded-capacity:1"` を未対応組込名として検査している既存テスト）
  - `docs/decisions/pekko-semantics-first.md`・`docs/decisions/scala-java-to-rust-correspondence.md`

---

## 1. 3 Issue の重なり整理と全体構成

3 つの Issue はすべて `fraktor_actor_typed::system::ActorSystem<T>`（および直下の `fraktor-actor-kernel` / `fraktor-actor-typed` 境界）に集約される。特に **#1664 と #1662 はコンストラクタの入口が重なる**ため、別々に場当たり的なコンストラクタを増やさず、原典 `ActorSystem.apply(guardianBehavior, name, setup, guardianProps)` に対応する **単一の正規コンストラクタ `with_setup_and_props`** に集約する。

| Issue | 対象 API | 変更クレート | 重なり・依存関係 |
|---|---|---|---|
| **#1664** | `ActorSystem::with_setup`、`with_setup_and_props`、`settings()` | `fraktor-actor-typed`（kernel の `Settings` / `<username>` 伏せ字は既存） | `with_setup_and_props` が #1662 の `guardian_props` と共通の受け口 |
| **#1662** | `ActorSystem::with_props`、`with_setup_and_props`、`uptime()`、`thread_factory()`、`execution_context()`、`Props`、`MailboxSelector`、`bounded-capacity:<N>`、`mailbox_semantics()` | `fraktor-actor-kernel`、`fraktor-actor`（`StdThreadFactory`）、`fraktor-actor-typed` | `with_setup_and_props` で #1664 と合流。`Props` は将来の `DispatcherSelector` / `ActorTags` にも拡張可能 |
| **#1663** | `InvalidMessageException`、`ActorRef::try_tell(Option<T>)`、`ActorSystem::try_tell(Option<T>)` | `fraktor-actor-kernel`、`fraktor-actor-typed` | コンストラクタ非依存。`ActorSystem::tell` は `guardian.tell` 委譲なので `ActorRef` 側と対称に揃える |

### 推奨する実装順序（1 PR でも段階 PR でも衝突しない順）

1. **段 1（#1664）**: `fraktor-actor-typed` に `with_setup` と `settings()` を入れ、`typed_actor_system_spec.rs`（L32）を通す。kernel 側の `<username>` 伏せ字はすでに `origin/main` にあるため最小差分で完結する。
2. **段 2（#1663）**: `fraktor-actor-kernel` に `InvalidMessageException`、`fraktor-actor-typed` に `ActorRef::try_tell` / `ActorSystem::try_tell` を入れ、`actor_system_spec.rs` L172 を通す。
3. **段 3（#1662）**:
   - kernel: `ActorSystem::uptime()`、`ThreadFactory` trait + `ShardBoundary::thread_factory()`、`DispatchSettings` の `bounded-capacity:<N>` 解決、`ActorContext::mailbox_semantics()`（または `mailbox_type_name()`）。
   - adaptor (`fraktor-actor`): `StdThreadFactory` と `ChannelBoundary::thread_factory()`。
   - typed (`fraktor-actor-typed`): `props` モジュール（`Props`・`MailboxSelector`）、`ActorAdapter::props_with_props`、`ActorSystem::with_props` / `with_setup_and_props` / `uptime()` / `thread_factory()` / `execution_context()`。
   - テスト: `actor_creation_configuration_test.rs:238` の `"bounded-capacity:1"` 更新 + `actor_system_spec.rs` L147・L155・L165・L187。

---

## 2. JVM 概念の Rust 対応表（オーナーの原則：目的・達成の根拠・代わり）

`docs/decisions/pekko-semantics-first.md` と `docs/decisions/scala-java-to-rust-correspondence.md` に従い、JVM / Scala 固有の概念について「原典が利用者に約束している振る舞い（目的）」「Rust / `#![no_std]` カーネルで満たす根拠」「Rust での代わり」を整理する。いずれも **数から外さず（除外・`not_built` にせず）そのまま写す**。

| 原典の概念 | 目的（利用者に見える約束） | 達成の根拠 | Rust での代わり（採用 API） |
|---|---|---|---|
| `ConfigFactory.parseString` + `user.name` / `user.home`（#1664） | システムに渡した設定が `system.settings.toString` に現れ、プロセス実行ユーザ名は `<username>` へ伏せ字化される | `ClassicActorSystem::settings()` と `Settings::Display` が `ShardBoundary::user_name()` を `<username>` へ置換する実装が既に `origin/main` にある（`settings.rs:87-95`・classic `actor_system_spec.rs:789`） | `ActorSystemSetup` に型付き setup（`JavaPropertyHome` 等）を載せて `ActorSystem::with_setup` へ渡し、`system.settings().to_string()` を検証する（HOCON パーサーは作らない、`scala-java-to-rust-correspondence.md:18-20`） |
| `ActorSystem.uptime: Long`（#1662） | システム起動からの経過秒数を返し、起動直後は `< 1`、1 秒経過後は `>= 1` になる | `Executor::now()` は `Clock::monotonic()` または `ShardBoundary::monotonic_time()` を返すため、`#![no_std]` でも `std`（`ChannelBoundary`）でも単調時計で経過秒数を計算できる | `ActorSystem::uptime(&self) -> u64`（`started_at` を起動時に記録し `now().saturating_sub(started_at).as_secs()` を返す） |
| `ActorSystem.threadFactory: java.util.concurrent.ThreadFactory`（#1662） | システムに紐づくスレッド生成ファクトリから新しい実行スレッドを起動し、渡した処理が非同期に走って結果（`Promise` 相当）を観測できる | `fraktor-actor-kernel` / `fraktor-actor-typed` は `#![no_std]` のため `std::thread` を直接持てない。Port & Adaptor 境界（`ShardBoundary`）から `std` 実装を供給することで、カーネルの `no_std` 互換（`thumbv7em`）と OS スレッド起動契約を両立できる | Port: `fraktor_actor_kernel::kernel::executor::ThreadFactory` trait（`spawn` / `new_thread`→`start`）と `ShardBoundary::thread_factory(&self) -> Option<Arc<dyn ThreadFactory>>`。Adaptor: `fraktor_actor::adaptor::StdThreadFactory`（`std::thread::Builder` で `<system-name>-thread-<n>` を起動）。Typed: `ActorSystem::thread_factory(&self) -> Option<Arc<dyn ThreadFactory>>` |
| `ActorSystem.executionContext: ExecutionContextExecutor`（#1662） | システムの既定ディスパッチャへ計算タスクを投入して実行し、結果を受け取れる（失敗時は既定ディスパッチャの `reportFailure` 経路へ流れる） | `fraktor-actor-kernel` には既に `ExecutionContext` 相当の `TaskExecutor` trait と `ClassicActorSystem::default_task_executor()`（`DispatcherTaskExecutor`）が実装済み（`task_executor.rs:24`・`actor_system_value.rs:729`） | `ActorSystem::execution_context(&self) -> Arc<dyn TaskExecutor>`（`self.classic.default_task_executor()` へ委譲）。テストでは `execute(Box::new(...))` で計算を実行しチャネル経由で結果 `42` を受け取る（将来のマルチスレッド実行器移行時も同一テストが通る） |
| `null` メッセージ送信 → `InvalidMessageException`（#1663） | 空（`null`）メッセージの送信を配送前に拒否し、`InvalidMessageException("[null] is not an allowed message")` を返す | Rust の `tell(&self, message: T)` は通常型安全な非 null だが、`Option::None` を `null` に対応させるのがオーナー原則（`scala-java-to-rust-correspondence.md:9-12`、`actor_of_named`・`EventStream::subscribe` と同系） | 既存の型安全な `tell(&self, message: T)` は壊さず、`ActorRef::try_tell(&self, message: Option<T>) -> Result<(), InvalidMessageException>` と `ActorSystem::try_tell(&self, message: Option<T>) -> Result<(), InvalidMessageException>` を追加する |
| `MailboxSelector.bounded(5)` と `mailbox.messageQueue.getClass.getName`（#1662） | user guardian に有界メールボックス（容量 5）を設定でき、実際に有界メールボックスが使われていることをアクター内部から観測できる | `PropsAdapter` は `bounded-capacity:<N>` 文字列で classic `Mailboxes` に渡す。kernel 側で `bounded-capacity:<N>` を `MailboxKind::Bounded` + `CapacityLimit::from_count(N)` に解決し、コンテキストからメールボックス種別と実動作（6 通目の dead letters 落ち）を確認できる | Typed `Props` + `MailboxSelector::{Default, Bounded(usize), FromConfig(String)}`、kernel の `DispatchSettings` で `bounded-capacity:<N>` を解決、`ActorContext::mailbox_semantics()`（または `mailbox_type_name()`）で `MailboxSemantics::Bounded`（`"org.apache.pekko.dispatch.BoundedMailbox$MessageQueue"`）を観測し、必要に応じて容量 5 の実動作も検証する |

---

## 3. 詳細設計

### 3.1 コンストラクタと `settings()`（#1664 + #1662 共通）

ファイル: `crates/fraktor-actor-typed/src/system/actor_system_value.rs`

```rust
use fraktor_actor_kernel::kernel::actor_system::Settings;
use crate::props::Props;

impl<T: Send + 'static> ActorSystem<T> {
  pub fn new(
    guardian_behavior: Behavior<T>,
    name: &str,
    boundary: Arc<dyn ShardBoundary>,
  ) -> Self {
    Self::with_setup_and_props(
      guardian_behavior,
      name,
      boundary,
      ActorSystemSetup::empty(),
      Props::empty(),
    )
  }

  /// Mirrors `ActorSystem(guardianBehavior, name, setup)` / `(..., config)`.
  pub fn with_setup(
    guardian_behavior: Behavior<T>,
    name: &str,
    boundary: Arc<dyn ShardBoundary>,
    setup: ActorSystemSetup,
  ) -> Self {
    Self::with_setup_and_props(guardian_behavior, name, boundary, setup, Props::empty())
  }

  /// Mirrors `ActorSystem(guardianBehavior, name, defaultSetup, guardianProps)`.
  pub fn with_props(
    guardian_behavior: Behavior<T>,
    name: &str,
    boundary: Arc<dyn ShardBoundary>,
    guardian_props: impl Into<Props>,
  ) -> Self {
    Self::with_setup_and_props(
      guardian_behavior,
      name,
      boundary,
      ActorSystemSetup::empty(),
      guardian_props.into(),
    )
  }

  /// Mirrors `ActorSystem(guardianBehavior, name, setup, guardianProps)`.
  pub fn with_setup_and_props(
    guardian_behavior: Behavior<T>,
    name: &str,
    boundary: Arc<dyn ShardBoundary>,
    setup: ActorSystemSetup,
    guardian_props: impl Into<Props>,
  ) -> Self {
    let classic = ClassicActorSystem::with_guardian(
      name,
      boundary,
      setup,
      ActorAdapter::props_with_props(guardian_behavior, guardian_props.into()),
    );
    let guardian = ActorRef::new(Arc::new(ClassicRef::new(classic.guardian(), classic.dead_letters())));
    Self { classic, guardian }
  }

  /// Mirrors `ActorSystem.settings` (`ActorSystem.scala:57`).
  pub fn settings(&self) -> Settings {
    self.classic.settings()
  }
}
```

- `guardian_props: impl Into<Props>` にすることで、`Props::empty().with_mailbox(...)` でも `MailboxSelector::bounded(5)` 直接渡し（Scala の `MailboxSelector extends Props` と同じ書き心地）でも呼び出せる。
- `ClassicActorSystem::settings(&self)` は既に `boundary.user_name()` を読んで `Settings::Display` で `<username>` 伏せ字を行う（`configuration.rs:41-44`）。typed 側は単純委譲で済む。

---

### 3.2 `uptime()`（#1662）

- **変更箇所**:
  1. `crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs`:
     - `Executor` に `started_at: Duration` を保持（初期化時に `boundary.monotonic_time().unwrap_or(Duration::ZERO)` を記録。`set_clock` で手動時計が差し込まれた場合も一貫するよう、`started_at: spin::Mutex<Duration>` か `AtomicU64`（ナノ秒 / ミリ秒）にせず、既存 `ExecutorState` のロック内に `started_at: Duration` を置き、`set_clock` 時は差し替え前の基準を上書きしない／あるいは `clock.monotonic()` を基準に更新する方針を明記）。
     - 最も素直でレースのない形：`Executor` 構築時に `started_at = boundary.monotonic_time().unwrap_or(Duration::ZERO)` を保持し、`uptime(&self) -> u64` は `self.now().saturating_sub(self.started_at).as_secs()` を返す。`set_clock` を呼ぶテストは `0` 起点の時計を使うため、`set_clock` 時に `started_at` を新しい時計の現在値で更新しておけば手動時計でも正しく経過秒数を測れる。
  2. `crates/fraktor-actor-kernel/src/kernel/actor_system/actor_system_value.rs`:
     - `pub fn uptime(&self) -> u64` を追加し、`Executor::lend(&self.executor, |executor| executor.uptime())` を返す。
  3. `crates/fraktor-actor-typed/src/system/actor_system_value.rs`:
     - `pub fn uptime(&self) -> u64 { self.classic.uptime() }`。
- **`no_std` 互換**: `core::time::Duration` のみ使用するため `thumbv7em-none-eabihf` で問題なくコンパイルできる。

---

### 3.3 `thread_factory()` と `execution_context()`（#1662）

#### `ThreadFactory`（Port & Adaptor）

- **1 ファイル 1 型（`syn-check` `type-per-file`・`module-wiring` 準拠）**:
  1. `crates/fraktor-actor-kernel/src/kernel/executor/thread_factory.rs`（新規）:
     ```rust
     pub trait ThreadFactory: Send + Sync {
       /// Spawns a new execution thread running `task`.
       ///
       /// Mirrors `java.util.concurrent.ThreadFactory.newThread(r).start()`.
       fn spawn(&self, task: Box<dyn FnOnce() + Send + 'static>);
     }
     ```
     - 原典の `newThread(r).start()` 2 段階表現が必要であれば、同じディレクトリに `unstarted_thread.rs`（`pub struct UnstartedThread`、`start(self)`）を置き、`ThreadFactory::new_thread(&self, task: ...) -> UnstartedThread` のデフォルト実装またはラッパーで提供してもよい。最小構成では `ThreadFactory::spawn` 1 本で原典の約束を過不足なく満たす（`UnstartedThread` を足す場合は 1 ファイル 1 型を守ること）。
  2. `crates/fraktor-actor-kernel/src/kernel/executor/shard_boundary.rs`:
     - デフォルト `None` のメソッドを追加：
       ```rust
       fn thread_factory(&self) -> Option<Arc<dyn ThreadFactory>> {
         None
       }
       ```
     - 既存のカスタム `ShardBoundary`（`no_std`・テスト用スタブ等）は一切変更不要。
  3. `crates/fraktor-actor-kernel/src/kernel/actor_system/actor_system_value.rs`:
     - `pub fn thread_factory(&self) -> Option<Arc<dyn ThreadFactory>>`:
       `self.boundary.upgrade().and_then(|boundary| boundary.thread_factory())`
  4. `crates/fraktor-actor/src/adaptor/std_thread_factory.rs`（新規）+ `channel_boundary.rs`:
     - `StdThreadFactory`: `AtomicUsize` の連番カウンタを持ち、`std::thread::Builder::new().name(format!("fraktor-thread-{id}")).spawn(task)` で OS スレッドを起動する（`spawn` が `Err` の場合は panic で失敗を表面化させ、黙って捨てない）。
     - `ChannelBoundary::thread_factory(&self)` が `Some(Arc::clone(&self.thread_factory))` を返す。
  5. `crates/fraktor-actor-typed/src/system/actor_system_value.rs`:
     - `pub fn thread_factory(&self) -> Option<Arc<dyn ThreadFactory>> { self.classic.thread_factory() }`。

#### `execution_context()`

- `crates/fraktor-actor-typed/src/system/actor_system_value.rs`:
  ```rust
  use fraktor_actor_kernel::kernel::scheduler::TaskExecutor;

  /// Returns the default task executor of this system.
  ///
  /// Mirrors `ActorSystem.executionContext` (`ActorSystem.scala:111`), which
  /// delegates to `classicSystem.dispatcher`.
  pub fn execution_context(&self) -> Arc<dyn TaskExecutor> {
    self.classic.default_task_executor()
  }
  ```
- 新しい trait や型は不要。既存の `TaskExecutor`（`DispatcherTaskExecutor`）をそのまま利用する（`principle-laziness-protocol`・`module-wiring` に完全合致）。

---

### 3.4 `Props`・`MailboxSelector`・`bounded-capacity:<N>`（#1662）

#### Typed 側モジュール構成（`crates/fraktor-actor-typed/src/props.rs`）

`syn-check` の `type-per-file`・`module-wiring` に従い、末端の親モジュール `props.rs` が直下の子を `pub use` する：

- `crates/fraktor-actor-typed/src/props.rs`:
  ```rust
  mod mailbox_selector;
  mod props_value;

  pub use mailbox_selector::MailboxSelector;
  pub use props_value::Props;
  ```
- `crates/fraktor-actor-typed/src/props/mailbox_selector.rs`:
  ```rust
  #[derive(Clone, Debug, PartialEq, Eq)]
  pub enum MailboxSelector {
    Default,
    Bounded(usize),
    FromConfig(String),
  }

  impl MailboxSelector {
    pub fn default_mailbox() -> Self { Self::Default }
    pub fn bounded(capacity: usize) -> Self { Self::Bounded(capacity) }
    pub fn from_config(path: impl Into<String>) -> Self { Self::FromConfig(path.into()) }
  }
  ```
- `crates/fraktor-actor-typed/src/props/props_value.rs`:
  ```rust
  #[derive(Clone, Debug, Default, PartialEq, Eq)]
  pub struct Props {
    mailbox: Option<MailboxSelector>,
  }

  impl Props {
    pub fn empty() -> Self { Self { mailbox: None } }
    pub fn with_mailbox(mut self, selector: MailboxSelector) -> Self {
      self.mailbox = Some(selector);
      self
    }
    pub fn mailbox(&self) -> Option<&MailboxSelector> {
      self.mailbox.as_ref()
    }
  }

  impl From<MailboxSelector> for Props {
    fn from(selector: MailboxSelector) -> Self {
      Self::empty().with_mailbox(selector)
    }
  }
  ```
- `crates/fraktor-actor-typed/src/adapter/actor_adapter.rs`:
  - `ActorAdapter::props_with_props(behavior: Behavior<T>, props: Props) -> ClassicProps`:
    - `None | Some(MailboxSelector::Default)` → `ClassicProps::new(...)`（既定メールボックス）
    - `Some(MailboxSelector::Bounded(capacity))` → `ClassicProps::new(...).with_mailbox(format!("bounded-capacity:{capacity}"))`
    - `Some(MailboxSelector::FromConfig(path))` → `ClassicProps::new(...).with_mailbox(path)`
  - 既存の `ActorAdapter::props(behavior)` は `Self::props_with_props(behavior, Props::empty())` へ委譲。

#### Kernel 側の `bounded-capacity:<N>` 解決（`fraktor-actor-kernel`）

- `crates/fraktor-actor-kernel/src/kernel/actor/dispatch_settings/dispatch_settings_value.rs`:
  - `pub const BOUNDED_CAPACITY_PREFIX: &str = "bounded-capacity:";`（原典 `Mailboxes.BoundedCapacityPrefix`、`Mailboxes.scala:221-225`）
  - ヘルパ `parse_bounded_capacity(name: &str) -> Option<usize>`:
    - `name.strip_prefix(BOUNDED_CAPACITY_PREFIX)` → `usize::from_str` でパースし、`capacity > 0` のとき `Some(capacity)`（不正文字列や `0` は `None` として未定義扱い → `ConfigurationException`）。
  - `resolve_mailbox(name)`:
    - 明示登録が無く `parse_bounded_capacity(name)` が `Some(capacity)` のとき `Ok(Some(MailboxDefinition::new(Some(CapacityLimit::from_count(capacity)), None)))` を返す。
  - `mailbox_kind(name)` / `kind_with_capacity(name, capacity)`:
    - `parse_bounded_capacity(name).is_some()` のとき `MailboxKind::Bounded` を返す（`BoundedQueue` の push timeout は既定で `Duration::ZERO`、原典 `new BoundedMailbox(capacity, Duration.Zero)` と一致）。
  - **既存テストへの影響（重要）**:
    - `crates/fraktor-actor/tests/actor_creation_configuration_test.rs:238` の `unsupported_builtin_names_are_configuration_errors` が現在 `for id in ["bounded", "bounded-capacity:1"]` で `"bounded-capacity:1"` を設定エラーとして検査している。
    - `bounded-capacity:<N>` を実装する PR で `"bounded-capacity:1"` を同ループから外し、代わりに `"bounded-capacity:0"`・`"bounded-capacity:abc"` の設定エラー検査と `"bounded-capacity:1"` の正常生成検査へ更新すること。

#### アクター内からのメールボックス観測（`internal/ActorSystemSpec.scala:187-208`）

- `crates/fraktor-actor-kernel/src/kernel/actor/actor_context.rs`:
  - `pub fn mailbox_semantics(&self) -> MailboxSemantics`（セルのメールボックス種別を返す）を追加。
  - `MailboxSemantics` に `pekko_queue_class_name(&self) -> &'static str`（例：`MailboxSemantics::Bounded => "org.apache.pekko.dispatch.BoundedMailbox$MessageQueue"`）を持たせるか、テスト側で `MailboxSemantics::Bounded` を直接アサートする。
- `crates/fraktor-actor-typed/src/context/actor_context.rs` + `adapter/actor_context_adapter.rs` + `fraktor-testkit-typed/src/behavior_test_kit/stubbed_actor_context.rs`:
  - `ActorContext<T>` に `fn mailbox_semantics(&self) -> MailboxSemantics`（デフォルト `MailboxSemantics::Unbounded` を返せば `StubbedActorContext` や既存モックを壊さない）を追加し、`ActorContextAdapter` では `self.classic.mailbox_semantics()` を返す。
- これにより、原典の `context.asInstanceOf[ActorContextImpl[?]].classicActorContext.asInstanceOf[Dispatch].mailbox.messageQueue.getClass.getName` を安全かつ型付きに再現でき、さらに必要なら容量 5 超過時の dead letters 落ちも併せて検証できる。

---

### 3.5 `Option::None` 送信拒否（#1663）

#### 設計選択の比較

| 案 | シグネチャ | 特徴 | 採否 |
|---|---|---|---|
| **案 1（採用）** | `try_tell(&self, message: Option<T>) -> Result<(), InvalidMessageException>` | 既存の型安全な `tell(&self, message: T)` を一切壊さない。`ActorRef<Option<U>>` でも型推論が曖昧にならない。`#![no_std]` で `catch_unwind` なしにエラー型と文言を検証できる。`actor_of_named(..., None) -> Err(InvalidActorNameException)` と一貫 | **採用** |
| 案 2 | `tell(&self, message: impl Into<Option<T>>)` | `ActorRef<Option<U>>` で `Into<Option<Option<U>>>` と衝突し型推論が壊れる。#1663 の制約「既存の `tell(&self, message: T)` を壊さない」に反する | 不採用 |
| 案 3 | `tell_optional(&self, message: Option<T>)`（`None` で panic） | `no_std` で捕捉できず、`catch_unwind` が必須になる。`Result` の方が Rust らしく型でも `InvalidMessageException` を表現できる | 不採用 |

#### 追加する型とメソッド

1. `crates/fraktor-actor-kernel/src/kernel/actor/invalid_message_exception.rs`（新規、1 ファイル 1 型）:
   ```rust
   /// Mirrors `org.apache.pekko.actor.InvalidMessageException`.
   #[derive(Clone, Debug, PartialEq, Eq)]
   pub struct InvalidMessageException {
     message: String,
   }

   impl InvalidMessageException {
     pub fn new(message: impl Into<String>) -> Self {
       Self { message: message.into() }
     }

     /// Mirrors `InvalidMessageException("[null] is not an allowed message")`
     /// (`ActorSystemAdapter.scala:71`, `ActorRefAdapter.scala:36`).
     pub fn null_message() -> Self {
       Self::new("[null] is not an allowed message")
     }

     pub fn message(&self) -> &str {
       &self.message
     }
   }
   ```
   - `fmt::Display` と `core::error::Error` を実装する。
   - `crates/fraktor-actor-kernel/src/kernel/actor.rs` で `mod invalid_message_exception; pub use invalid_message_exception::InvalidMessageException;` として配線する。
2. `crates/fraktor-actor-typed/src/actor_ref/actor_ref_value.rs`:
   ```rust
   /// Sends `Some(message)` to the actor, or rejects `None` with
   /// [`InvalidMessageException::null_message`].
   ///
   /// Mirrors `ActorRefAdapter.tell`'s `null` guard (`ActorRefAdapter.scala:36`),
   /// mapping Pekko's `null` to Rust's `Option::None` without weakening the
   /// type-safe [`tell`](Self::tell).
   pub fn try_tell(&self, message: Option<T>) -> Result<(), InvalidMessageException> {
     match message {
       | Some(message) => {
         self.tell(message);
         Ok(())
       },
       | None => Err(InvalidMessageException::null_message()),
     }
   }
   ```
3. `crates/fraktor-actor-typed/src/system/actor_system_value.rs`:
   ```rust
   /// Sends `Some(message)` to the user guardian, or rejects `None` with
   /// [`InvalidMessageException::null_message`].
   ///
   /// Mirrors `ActorSystemAdapter.tell`'s `null` guard (`ActorSystemAdapter.scala:71`).
   pub fn try_tell(&self, message: Option<T>) -> Result<(), InvalidMessageException> {
     self.guardian.try_tell(message)
   }
   ```

---

## 4. 移植ケース本文（全 6 ケース）

各ケースは実装完了まで `#[ignore = "https://github.com/fraktor-io/fraktor-rs/issues/NNNN"]` を付して配置し、該当 Issue を閉じる PR で `#[ignore]` を外す（`AGENTS.md` の `check_ignored_tests.py` 規約準拠）。

### 4.1 `crates/fraktor-testkit-typed/tests/typed_actor_system_spec.rs`（#1664、1 ケース）

原典: `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/ActorSystemSpec.scala:32-48`

```rust
use std::sync::Arc;
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  executor::ShardBoundary,
  message::Envelope,
  setup::{ActorSystemSetup, Setup},
};
use fraktor_actor_port::{supervision::FailureCatcher, WakeSignal};
use fraktor_actor_typed::{behavior::Behaviors, system::ActorSystem};

const FIXED_USER_NAME: &str = "fraktor-typed-test-user";

#[derive(Debug)]
struct JavaPropertyHome {
  home: String,
}

impl Setup for JavaPropertyHome {}

struct NamedUserBoundary {
  transport: ChannelBoundary,
}

impl ShardBoundary for NamedUserBoundary {
  fn user_name(&self) -> Option<String> {
    Some(String::from(FIXED_USER_NAME))
  }

  fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> {
    self.transport.failure_catcher()
  }

  fn monotonic_time(&self) -> Option<Duration> {
    self.transport.monotonic_time()
  }

  fn post(&self, envelope: Envelope) {
    self.transport.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.transport.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.transport.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.transport.has_pending()
  }

  fn wake_signal(&self) -> Option<Arc<dyn WakeSignal>> {
    self.transport.wake_signal()
  }

  fn close(&self) {
    self.transport.close();
  }
}

// ActorSystem: not include username in toString
// Original: actor-typed-tests/.../ActorSystemSpec.scala:32-48
#[test]
#[ignore = "https://github.com/fraktor-io/fraktor-rs/issues/1664"]
fn actor_system_should_not_include_username_in_to_string() {
  let user_name = String::from(FIXED_USER_NAME);
  let user_home = format!("/home/{FIXED_USER_NAME}");
  let boundary = Arc::new(NamedUserBoundary { transport: ChannelBoundary::new() });
  let setup = ActorSystemSetup::empty().with_setup(JavaPropertyHome { home: user_home.clone() });
  let mut system = ActorSystem::with_setup(Behaviors::empty::<String>(), "config-test-system", boundary, setup);

  let debug_text = system.settings().to_string();
  assert!(!debug_text.contains(&user_name), "settings must not contain username: {debug_text}");
  assert!(!debug_text.contains(&user_home), "settings must not contain user.home: {debug_text}");
  assert!(debug_text.contains("<username>"), "settings must include <username> marker: {debug_text}");

  system.terminate();
}
```

---

### 4.2 `crates/fraktor-testkit-typed/tests/actor_system_spec.rs`（#1662 4 ケース + #1663 1 ケース）

原典: `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/internal/ActorSystemSpec.scala:147-208`

```rust
use std::sync::{mpsc, Arc};
use std::thread;
use std::time::Duration;

use fraktor_actor::adaptor::{attach_wait_driver, ChannelBoundary};
use fraktor_actor_kernel::kernel::actor::{
  dispatch_settings::MailboxSemantics, InvalidMessageException,
};
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::Behaviors,
  props::MailboxSelector,
  system::ActorSystem,
};
use fraktor_testkit_typed::test_probe::TestProbe;

fn start_system<T: Send + 'static>(
  name: &str,
  guardian: fraktor_actor_typed::behavior::Behavior<T>,
) -> ActorSystem<T> {
  let system = ActorSystem::new(guardian, name, Arc::new(ChannelBoundary::new()));
  attach_wait_driver(system.classic());
  system
}

// An ActorSystem must: report its uptime
// Original: internal/ActorSystemSpec.scala:147-153
#[test]
#[ignore = "https://github.com/fraktor-io/fraktor-rs/issues/1662"]
fn an_actor_system_must_report_its_uptime() {
  let mut sys = start_system("adapter-uptime", Behaviors::empty::<String>());
  assert!(sys.uptime() < 1, "expected uptime < 1 immediately after start, got {}", sys.uptime());
  thread::sleep(Duration::from_secs(1));
  assert!(sys.uptime() >= 1, "expected uptime >= 1 after 1s sleep, got {}", sys.uptime());
  sys.terminate();
}

// An ActorSystem must: have a working thread factory
// Original: internal/ActorSystemSpec.scala:155-163
#[test]
#[ignore = "https://github.com/fraktor-io/fraktor-rs/issues/1662"]
fn an_actor_system_must_have_a_working_thread_factory() {
  let mut sys = start_system("adapter-thread", Behaviors::empty::<String>());
  let factory = sys.thread_factory().expect("std boundary provides a ThreadFactory");
  let (tx, rx) = mpsc::channel::<i32>();
  factory.spawn(Box::new(move || {
    tx.send(42).expect("receiver must stay alive");
  }));
  let value = rx.recv_timeout(Duration::from_secs(3)).expect("thread factory task must complete");
  assert_eq!(value, 42);
  sys.terminate();
}

// An ActorSystem must: be able to run Futures
// Original: internal/ActorSystemSpec.scala:165-170
#[test]
#[ignore = "https://github.com/fraktor-io/fraktor-rs/issues/1662"]
fn an_actor_system_must_be_able_to_run_futures() {
  let mut sys = start_system("adapter-futures", Behaviors::empty::<String>());
  let ec = sys.execution_context();
  let (tx, rx) = mpsc::channel::<i32>();
  ec.execute(Box::new(move || {
    tx.send(42).expect("receiver must stay alive");
  }));
  let value = rx.recv_timeout(Duration::from_secs(3)).expect("execution context task must complete");
  assert_eq!(value, 42);
  sys.terminate();
}

// An ActorSystem must: not allow null messages
// Original: internal/ActorSystemSpec.scala:172-178
#[test]
#[ignore = "https://github.com/fraktor-io/fraktor-rs/issues/1663"]
fn an_actor_system_must_not_allow_null_messages() {
  let mut sys = start_system("adapter-null-messages", Behaviors::empty::<String>());
  let err = sys.try_tell(None).expect_err("Option::None (null message) must be rejected");
  assert_eq!(err, InvalidMessageException::null_message());
  assert_eq!(err.to_string(), "[null] is not an allowed message");
  sys.terminate();
}

struct WhatsYourMailbox {
  reply_to: ActorRef<MailboxSemantics>,
}

// An ActorSystem must: use a custom mailbox type for the user guardian
// Original: internal/ActorSystemSpec.scala:187-208
#[test]
#[ignore = "https://github.com/fraktor-io/fraktor-rs/issues/1662"]
fn an_actor_system_must_use_a_custom_mailbox_type_for_the_user_guardian() {
  let guardian = Behaviors::receive::<WhatsYourMailbox>(|context, message| {
    message.reply_to.tell(context.mailbox_semantics());
    Behaviors::same()
  });
  let mut sys = ActorSystem::with_props(
    guardian,
    "adapter-guardian-mailbox",
    Arc::new(ChannelBoundary::new()),
    MailboxSelector::bounded(5),
  );
  attach_wait_driver(sys.classic());

  let probe = TestProbe::<MailboxSemantics>::new(&sys);
  sys.tell(WhatsYourMailbox { reply_to: probe.ref_handle().clone() });
  assert_eq!(probe.expect_message(MailboxSemantics::Bounded), MailboxSemantics::Bounded);

  sys.terminate();
}
```

---

## 5. 検証コマンドとチェックリスト

実装 PR 時の確認コマンド：

```sh
# 1. no_std / thumbv7em 互換（kernel・typed とも std 混入がないこと）
cargo check -p fraktor-actor-kernel --no-default-features --target thumbv7em-none-eabihf
cargo check -p fraktor-actor-typed --no-default-features --target thumbv7em-none-eabihf

# 2. 対象テスト実行
heavy-queue run -- cargo test -p fraktor-testkit-typed --test typed_actor_system_spec
heavy-queue run -- cargo test -p fraktor-testkit-typed --test actor_system_spec
heavy-queue run -- cargo test -p fraktor-actor --test actor_creation_configuration_test

# 3. PR 前ゲート（syn-check / hygiene / aislop / license）
bash scripts/check_pr.sh
```

- [ ] `fraktor-actor-typed` は `#![no_std]` を維持し、`std` や adaptor へ依存しないこと
- [ ] 新規公開型（`InvalidMessageException`・`ThreadFactory`・`StdThreadFactory`・`Props`・`MailboxSelector`）はすべて 1 ファイル 1 型＋直属親モジュール配線を守ること
- [ ] `bounded-capacity:<N>` 対応と同時に `actor_creation_configuration_test.rs:238` を更新し、不正容量（`0`・非数値）が引き続き `ConfigurationException` になることを検証すること
- [ ] 実装 PR で `#[ignore]` を外し、`ledger/nodes.yaml` の対象 2 ノードを更新すること

---

## 6. 実装で原典に合わせて直した点（2026-12-07）

上のメモは原典だけから書いた。実装の前に原典とリポジトリの今の形に照らし、次の点を直した。

| メモの記述 | 直した形 | 根拠 |
|---|---|---|
| `settings()` は kernel の `Settings` を返す（§3.1） | typed の `fraktor_actor_typed::system::Settings` を足し、classic の `Settings` を包んで返す。`classic_settings`・`name`・`setup` と、classic と同じ伏せ字の `Display` を持つ。`config` と `RestartStashCapacity` は HOCON が無いので持たない | 原典は typed の `Settings` を別のクラスにしている（`ActorSystem.scala:339-354`）。`ActorSystemAdapter` は `new Settings(classicSystem.settings)` で作る（`ActorSystemAdapter.scala:112`） |
| `ThreadFactory` を `kernel::executor` に、`StdThreadFactory` を `fraktor-actor` の adaptor に置く（§3.3） | trait は `fraktor-actor-port` の `ThreadFactory`、実装は `fraktor-actor-adaptor-std` の `StdThreadFactory`。`ShardBoundary::thread_factory(&self, system_name)` で系の名前を渡し、系は起動時に1回だけ受け取って持つ | 原典の `threadFactory` は系が自分の名前で作る `MonitorableThreadFactory`（`ActorSystem.scala:926-927`）で、スレッド名は `<name>-<n>`（`ThreadPoolBuilder.scala:251`）。境界は系の名前を知らないので、名前は引数で渡す。port と adaptor の分け方は `DispatcherExecutor`／`ThreadPoolExecutor` と同じ |
| `uptime` は `Executor` に `started_at` を持ち、`set_clock` で基準を書き換える（§3.2） | classic の `ActorSystem` に起動時の境界の単調時刻を持ち、`uptime` は境界の単調時刻だけで数える。`set_clock` で入れた時計は見ない。境界が時刻を持たないときは 0 | 原典の `uptime` は壁時計の経過秒（`ActorSystem.scala:571,576`）。`set_clock` はタイマーのための手動の時計で、実時間の経過ではない |
| `bounded-capacity:0` と非数値は設定エラー、明示登録を先に見る（§3.4） | 接頭辞を設定より先に見る。正の数のときだけ容量 N の bounded にし、それ以外（空・0・負・非数値）は未設定と同じく作成の失敗にする | 原典は接頭辞を設定より先に見る（`Mailboxes.scala:221-225`）。`split(':')(1).toInt` が数でなければ投げ、0 は `LinkedBlockingQueue` の生成で投げ、負は `BoundedMailbox` が投げる（`Mailbox.scala:737`）。どれもアクターの作成が失敗する。kernel の解決は #1679 が先に原典どおり（`i32` で読む）入れたので、#1662 ではそれを使い、接頭辞を `DispatchSettings::BOUNDED_CAPACITY_PREFIX` として公開するだけにした |
| `MailboxSelector::{Default, Bounded, FromConfig}`（§3.4） | `Bounded` と `FromConfig` の2つ。`default_mailbox()` は `FromConfig("pekko.actor.typed.default-mailbox")` を返し、kernel にその id を組み込みの unbounded として足す | 原典の `MailboxSelector.default()` は `fromConfig("pekko.actor.typed.default-mailbox")`（`Props.scala:213`）。`Props` の公開 API は `withMailboxFromConfig`（`Props.scala:90`） |
| guardian のメールボックスは `ActorContext::mailbox_semantics()` で観測する（§3.4） | context に API を足さず、容量5の guardian に走る前に6通送り、6通目が dead letters に回ることで観測する。既定のメールボックスでは6通とも扱う負の対照を同じケースに置く | 原典はキューのクラス名を見る。port にはキューのクラスが無いので、bounded(5) の振る舞いそのものを見るほうが強い |
| 各ケースは `#[ignore]` を付けて置く（§4） | 実装と同じ PR でケースを足し、`#[ignore]` は付けない | 実装を先に入れたため |
