# ホスト駆動・シングルスレッド Browser Wasm `ActorSystem` (#765)

[English](./issue-765-browser-wasm-actor-system.md) | 日本語

[Issue #765](https://github.com/fraktor-io/fraktor-rs/issues/765)（M8 WebAssembly support: ブラウザ WebAssembly 上でホスト駆動・シングルスレッドの classic `ActorSystem` を動かす）の一次調査、不足能力一覧、`#751` との依存境界、および非破壊プロトタイプ設計の記録である。

調査対象コミット: `b4b548003ed977da08d7299281d9463d0850ecdb`（`origin/main`）。

状態: [`tools/wasm-browser-prototype`](../../tools/wasm-browser-prototype/README.ja.md) で実装済み。採った判断と、5 章・6 章からの相違は 7 章に記録する。

## 1. 目標と範囲

`#751` の承認済み Wasm 登録経路を用いて、ワーカー・スレッド、ブロッキング待機、テスト専用クロックに頼らず、`wasm32-unknown-unknown` 上で実物の classic `ActorSystem` をシングルスレッドのブラウザ・ホストから駆動する。

本文書はカーネルや公開 API 変更を提案する前に必要な一次調査を完了する。
- `b4b54800` の実コードで、ホスト境界・経過時間ソース・有界ポンプ・クリーンアップを検証する。
- 不足能力を正確な `file:line` 付きで列挙する。
- `#751` と衝突せず外部 Cargo 依存を増やさない非破壊プロトタイプ設計を定義する。

スコープ外: スレッド付きディスパッチャ、ネットワーク・トランスポート、本番パッケージング、自動 Ready 遷移、CI ポリシー変更。

## 2. 一次コード調査（`b4b54800`）

### 2.1 ホスト境界

- **プロセス単位の `ExecutionHost` リンク規約**: `fraktor-actor-port` は `ExecutionHost`（`crates/fraktor-actor-port/src/host.rs:49-133`）と `define_execution_host!`（`crates/fraktor-actor-port/src/host.rs:335-364`）を定義し、最終バイナリに 1 つだけリンクする。
  - `fraktor-actor-kernel` を `blocking-api` 無効でビルドする場合は `define_execution_host!(Host)` だけでリンクできる（`crates/fraktor-actor-port/src/host.rs:200-202`）。
  - `blocking-api` 有効時は `ActorSystem::try_start` が `#[cfg(feature = "blocking-api")]` 下で無条件に `deadline_timer()` を呼ぶため `define_execution_host!(Host, deadlines)` が必須になる（`crates/fraktor-actor-kernel/src/kernel/actor/actor_system/actor_system_startup.rs:181-182`）。
  - すべての `ActorSystem` 起動は `execution_host::random_u64()` から UID を生成する（`crates/fraktor-actor-kernel/src/kernel/actor/actor_system/system_uid.rs:38`、`crates/fraktor-actor-kernel/src/kernel/execution_host.rs:75-77`）。
  - `receive` からの再入判定は `execution_host::context_id().or_else(|| self.boundary_reentry_context_id())` で行う（`crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs:6130`、`crates/fraktor-actor-kernel/src/kernel/event/event_stream.rs:861`）。
- **既存の `fraktor-actor` の `no_std` ホストは Wasm では使えない**: `std` 無効の `fraktor-actor` がリンクする `NoopExecutionHost`（`crates/fraktor-actor/src/lib.rs:43-84`）は以下の制約を持つ。
  - `random_u64()` が必ずパニックする（`crates/fraktor-actor/src/lib.rs:75-80`）。
  - `context_id()` が `None` を返す（`crates/fraktor-actor/src/lib.rs:68-70`）ため、`ShardBoundary::reentry_context_id()` が `Some(...)` を返さない限り再入が拒否される。
  - `crates/fraktor-actor/Cargo.toml:22` が `links = "fraktor_actor_execution_host"` を宣言しているため、独自の Wasm ホストを定義するバイナリは `fraktor-actor` バンドルではなく `fraktor-actor-kernel`（`default-features = false`）と `fraktor-actor-port` に直接依存する必要がある。
- **システム単位の `ShardBoundary`**: `ShardBoundary`（`crates/fraktor-actor-kernel/src/kernel/executor/shard_boundary.rs:36-228`）はスレッド・OS 系フックをすべて既定で `None` にしている。
  - `thread_factory`（`shard_boundary.rs:86-88`）が `None` のとき、`LightArrayRevolverScheduler::start_background` はスレッドを起動しない（`crates/fraktor-actor-kernel/src/kernel/actor/actor_system/actor_system_startup.rs:309-312`）。
  - `default_dispatcher_executor_factory`、`internal_dispatcher_executor_factory`、`blocking_io_dispatcher_executor_factory`（`shard_boundary.rs:98-112`）が `None` のとき、すべてのメールボックス実行はシングルスレッドの手動ディスパッチャ（`ManualExecutor`）上に留まる。
  - `reentry_context_id`（`shard_boundary.rs:188-190`）で `Some(1)` を返せば、単一スレッドの `receive` からの再入が許可される。
  - `wake_signal`（`shard_boundary.rs:208-210`）は、`ManualExecutor` が実行可能状態へ遷移したとき（`crates/fraktor-actor-kernel/src/kernel/dispatch/manual_executor.rs:270-272, 482-487`）とタイマー登録時（`crates/fraktor-actor-kernel/src/kernel/actor/scheduler/light_array_revolver_scheduler.rs:124-130, 305`）に通知される。

### 2.2 経過時間ソース

- **本番用の単調増加クロック経路は `test-support` なしで既に存在する**:
  - `ShardBoundary::monotonic_time(&self) -> Option<Duration>`（`crates/fraktor-actor-kernel/src/kernel/executor/shard_boundary.rs:49-51`）が本番のプラットフォーム単調クロック・ポートである。
  - `LightArrayRevolverScheduler::new_with_catcher` は `SchedulerClock::new(ClockBase::System(boundary))` を構築し（`crates/fraktor-actor-kernel/src/kernel/actor/scheduler/light_array_revolver_scheduler.rs:656`）、`boundary.monotonic_time().unwrap_or(Duration::ZERO)` を読む（`light_array_revolver_scheduler.rs:112`）。
  - `Executor::clock_now` は設定済みのクロックを読み、なければ `self.boundary.monotonic_time()` にフォールバックする（`crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs:2549-2551`）。
  - `ActorSystem::uptime()` も `boundary.monotonic_time()` を直接読む（`crates/fraktor-actor-kernel/src/kernel/actor/actor_system/platform.rs:37-40`）。
- **`test-support` なしでのスケジューラ進行**:
  - `ActorSystem::advance_scheduler_tick(&self) -> TickOutcome` は `#[cfg(feature = "test-support")]` でゲートされている（`crates/fraktor-actor-kernel/src/kernel/actor/actor_system/actor_system_value.rs:406-410`）。
  - 一方で本番 API の `ActorSystem::run_one()`（`actor_system_value.rs:524-528`）および `ActorSystem::run_until_idle()`（`actor_system_value.rs:513-516`）は、`test-support` なしで `self.scheduler.fire_due_tasks()`（`light_array_revolver_scheduler.rs:783-789`）を呼ぶ。
  - 正の遅延を持つタスクの起算点は `ingest_queue` がホイールへ投入したティックになる（`light_array_revolver_scheduler.rs:617-621`、`crates/fraktor-actor-kernel/src/kernel/actor/scheduler/wheel_state.rs:89-114`）。投入は `fire_due_tasks()` / `next_tick()` の中で行われる。
- **次タイマーまでの待機時間取得はクレート内限定**:
  - `ActorSystem::next_async_wait(&self) -> Option<Duration>`（`actor_system_value.rs:547-552`）は `Executor::time_until_next_timer()`（`executor_value.rs:2562-2565`）と `LightArrayRevolverScheduler::time_until_next_tick()`（`crates/fraktor-actor-kernel/src/kernel/actor/scheduler/light_array_revolver_scheduler.rs:791-805`）の最小値を返す。
  - しかし可視性が `pub(super)`（`async_drive.rs:84, 113` の `ActorSystem::drive_async` 専用）のため、外部の Wasm ホストは固定周期ポーリングなしで次回の `setTimeout` 遅延を取得できない。
  - また `time_until_next_tick()` は最長 1 `tick_duration` 先の次ティックまでの時間を返し、将来のバケットにある最短タスク期限そのものではない（`light_array_revolver_scheduler.rs:798-803`、`wheel_state.rs:82-85`）。

### 2.3 有界ポンプ

- **1 メッセージ単位のステップ実行**:
  - `ActorSystem::run_one(&mut self) -> bool`（`actor_system_value.rs:524-528`）と `WeakActorSystem::run_one(&self) -> bool`（`weak_actor_system.rs:840-848`）は最大 1 件の通常メッセージまたは境界エンベロープを処理する（`Throughput::new(1)`、`executor_value.rs:6896-6917`）。
  - ホスト側で 1 ターンあたり最大 `N` 回 `run_one()` を呼び、`has_more` が真なら `setTimeout(0)` / `MessageChannel` / `queueMicrotask` でブラウザへ制御を返せる。
- **`fire_due_tasks()` の無界キャッチアップ・ループ**:
  - `LightArrayRevolverScheduler::fire_due_tasks()` は `while self.inner.has_scheduled() && self.next_tick() == TickOutcome::Advanced {}` を回す（`light_array_revolver_scheduler.rs:788`）。
  - ホイールが空なら `skip_idle_ticks()` が O(1) で `now` へ追いつく（`light_array_revolver_scheduler.rs:318-333, 787`）。
  - ホイールにタスクが 1 件以上載った状態でブラウザ・タブが長時間スロットルされると、`fire_due_tasks()` は 1 回の `run_one()` 呼び出しの中で経過した全ティックを同期的に進め、その間ブラウザへ制御を返さない。
- **残作業の判定**:
  - `ManualExecutor::has_runnable(&self) -> bool`（`crates/fraktor-actor-kernel/src/kernel/dispatch/manual_executor.rs:447-449`）は `pub(crate)` である。外部ホストはステップ上限到達（`steps == max_steps`）または `WakeSignal::notify()` のエッジで継続要否を判定する。

### 2.4 クリーンアップと世代分離

- **非ブロッキング終了**:
  - `ActorSystem::terminate(&self) -> TerminationFuture`（`actor_system_value.rs:587-605`）は終了を開始するだけでブロックしない。
  - シングルスレッドの手動ディスパッチャでは、`when_terminated().is_completed()`（`termination_future.rs:118-120`）が `true` になるまでホストが `run_one()` を有界に駆動する。
  - **`ActorSystem::terminate_and_run()` の注意点**: `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/terminate_and_run.rs:31-39` は無界の `drain_end_until_idle()` を呼び、`while ... { hint::spin_loop(); }`（`terminate_and_run.rs:35-37`）で待つ。ブラウザ・ホストでは `terminate_and_run()` を使わず、`terminate()` と有界の `run_one()` を使う。
- **カーネル終了時に閉じられる資源**:
  - 最終クローズ（`executor_value.rs:7930-7961`）で、`custom_scheduler` と `self.scheduler` のクローズ（`LightArrayRevolverScheduler::close()` は `runs_on_close` でない保留タスクを破棄、`light_array_revolver_scheduler.rs:418-444`）、function-ref 境界のクローズ、全メールボックスのクローズ、`ManualExecutor` のクローズ（`manual.close()` は以後の投入を拒否、`manual_executor.rs:616-618`）、および内部テーブルの解放を行う。
  - `Executor::close` が閉じるのは function-ref 境界（`executor_value.rs:7934-7938`）である。システム自身の `ShardBoundary` はホスト側が所有するため、古い外部ポストが溜まらないよう、終了完了時にホスト側からも明示的に `close()` して切り離す必要がある。
- **`ActorSystem` の破棄**:
  - `Drop for ActorSystem`（`actor_system_value.rs:657-681`）は `terminate()`、`final_terminate()` を呼び、保留中の内部タスクを消去して `run_end_until_idle()` を実行する。終了済みの `ActorSystem` の破棄は高速でブロックしない。
- **世代分離・古いコールバック拒否はホスト層に未実装**:
  - カーネルが所有するのはアクター・システムの状態であり、ブラウザのタイマー ID（`setTimeout` ハンドル）や JS のポンプ・コールバックは所有しない。
  - ブラウザのタイマー ID やポンプ・コールバックの解放、および同一 Wasm インスタンス内での世代 `G` から `G+1` への再作成時に古いコールバックを拒否する仕組みは、新規のホスト／プロトタイプ層で担う必要がある。すべての Wasm 入口でホスト側の世代トークン（`GenerationId(u64)`）を確認し、世代 `G` の終了と世代 `G+1` の開始後に `G` の古いタイマー／起床コールバックを拒否する。

## 3. 不足能力の一覧

| # | 領域 | 不足能力・リスク | コード位置（`b4b54800`） | 分類 |
|---|---|---|---|---|
| G1 | 登録 | Wasm 向け名前付き拡張登録（`wasm_library_extensions!`、`fraktor.extensions.v1`、承認ローダ経路）が `b4b54800` 時点で未整備だった。`#751`（PR #815、`339beefb`）で `main` に反映済み。 | `crates/fraktor-actor-kernel/src/kernel/actor/extension/library_extension.rs`、`crates/fraktor-actor-kernel/src/kernel/actor/extension/wasm_manifest.rs` | `#751` で解消済み |
| G2 | ホスト境界 | `wasm32-unknown-unknown` 用 `ExecutionHost` 実装がない。`fraktor-actor` の `NoopExecutionHost::random_u64()` はパニックし、`context_id()` は `None`。 | `crates/fraktor-actor/src/lib.rs:43-84`、`crates/fraktor-actor-port/src/host.rs:49-133` | ホスト／プロトタイプ |
| G3 | ホスト境界 | ブラウザ単調時計と起床通知に接続された非ブロッキング単一スレッド `ShardBoundary` 実装がない。 | `crates/fraktor-actor-kernel/src/kernel/executor/shard_boundary.rs:36-228` | ホスト／プロトタイプ |
| G4 | 経過時間 | `ActorSystem::next_async_wait(&self) -> Option<Duration>` が `pub(super)` のため、外部ホストはポーリングなしでは、タイマー／スケジューラ・ティックの保留有無も、次のブラウザ・タイマーを設定する時期も取得できない。 | `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/actor_system_value.rs:547-552`、`light_array_revolver_scheduler.rs:791-805` | カーネル公開 API（要レビュー） |
| G5 | 有界ポンプ | `LightArrayRevolverScheduler::fire_due_tasks()` が `run_one()` 内で無界にティックを消費するため、タブ・スロットル復帰時に 1 ターンが長大化し得る。 | `crates/fraktor-actor-kernel/src/kernel/actor/scheduler/light_array_revolver_scheduler.rs:783-789` | カーネル挙動（要レビュー） |
| G6 | 有界ポンプ | `ActorSystem::advance_scheduler_tick()` は `#[cfg(feature = "test-support")]`。本番では `ShardBoundary::monotonic_time()` + `run_one()` で進める方針を明文化する必要がある。 | `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/actor_system_value.rs:406-410, 524-528` | 設計・文書化 |
| G7 | クリーンアップ | `ActorSystem::terminate_and_run()` は無界ドレインと `hint::spin_loop()` を含むため、ブラウザでは `terminate()` + 有界 `run_one()` で駆動する必要がある。 | `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/terminate_and_run.rs:31-39` | ホスト／プロトタイプ |
| G8 | 世代分離 | 終了時にホスト・コールバックを解放し、世代 `G` の古いコールバック／参照／タイマーが世代 `G+1` に影響しないことを示す、Wasm インスタンス単位の世代スロットと古いコールバックのゲートが存在しない。 | 該当なし（新規プロトタイプ／ホスト層） | ホスト／プロトタイプ |
| G9 | 検証 | 同一 Wasm 成果物に対する Browser／Node 別レポート出力と、Rust `xtask` / `xtask-domain` による検証ロジックが未整備。 | 該当なし（新規プロトタイプ + `xtask` 層） | 検証・グルー |

## 4. `#751` との依存境界（非衝突の確認）

`#751` はクローズ済みで、修正は `339beefb`（PR #815）として `main` にマージされた。変更対象は以下に限定されている。
- `crates/fraktor-actor-kernel/src/kernel/actor/extension.rs`
- `crates/fraktor-actor-kernel/src/kernel/actor/extension/{library_extension.rs,wasm_manifest.rs}`
- `crates/fraktor-actor-kernel/tests/{extension_registry_mbt_test.rs,extension_registry*_traces.json}` と `crates/fraktor-actor-kernel/tests/support/wasm_registration/*`
- `crates/fraktor-actor/specs/extension_registry.qnt`、`mbt-replays/extension-registry*.json`、`scripts/quint_fixtures/extension_registry.py`
- `crates/fraktor-testkit/tests/library_extension_from_another_crate_test.rs`
- `tools/wasm-registration/{README.md,loader.cjs,replay.sh}`
- `docs/design/original-apache.tsv`、`docs/verification/public-api-coverage.tsv`、`docs/verification/public-api-evidence.json`

`#765` の `#751` への依存点は次の 3 点のみであり、変更ファイルは完全に分離できる。
1. 最終 Wasm プロトタイプ・クレートで `fraktor_actor_kernel::wasm_library_extensions!(0;);`（外部拡張がある場合は名前付きエントリ）を宣言し、手動初期化時は `__wasm_call_ctors` を呼ぶ `initialize()` を公開する。
2. 最終成果物に `fraktor.extensions.v1` カスタムセクションを保持し、予約名前空間 `fraktor_loader_v1` からのインポートを行わない。
3. マージ済みの登録経路をそのまま利用し、`extension.rs`、`library_extension.rs`、`wasm_manifest.rs`、`tools/wasm-registration/*` には一切手を入れない。

## 5. 非破壊プロトタイプ設計

### 5.1 依存・フィーチャ方針

- 新規の外部 Cargo 依存は追加しない。
- `fraktor-actor-kernel` は `default-features = false`（`blocking-api` 無効、`test-support` 無効）で構築する。
- `fraktor_actor_port::define_execution_host!(WasmExecutionHost)`（1 引数形式。`blocking-api` 無効時は `DeadlineTimer` 不要）で専用の Wasm ホストをリンクする。

### 5.2 中核データ構造と状態遷移

1. **`WasmExecutionHost`**（`fraktor_actor_port::ExecutionHost` 実装）:
   - `catch(&self, body)`: `body()` を直接呼ぶ（`wasm32-unknown-unknown` の `panic = "abort"` では、パニックは Wasm 境界でトラップする）。
   - `resume(&self, _payload)`: 静的メッセージでパニックする。
   - `context_id(&self) -> Option<usize>`: `Some(1)` を返す（シングルスレッドの Wasm メインスレッド）。
   - `random_u64(&self) -> u64`: ホスト・インポート `env::host_random_u64() -> u64`（Browser／Node 双方で `crypto.getRandomValues` を使う）を呼ぶ。固定値は返さず、`no_std` では `std::collections::hash_map::RandomState` も使わない。
   - `wait_time(&self) -> Option<Duration>`: `None`（ブロッキング待機はしない）。
   - `new_wait_signal(&self) -> Option<Box<dyn WakeSignal>>`: `None`。
   - `new_completion_signal(&self) -> Option<Box<dyn CompletionSignal>>`: `None`。

2. **`HostMonotonicClock`**（`fraktor_actor_port::Clock` を実装し、`ShardBoundary::monotonic_time` に供給する）:
   - ホスト・インポート `env::host_monotonic_nanos() -> u64`（Browser では `performance.now()`、Node では `performance.now()` / `process.hrtime.bigint()`）を読む。
   - `last_nanos: AtomicU64` を持ち、`fetch_max` で `max(last, sample)` を適用する。浮動小数点の丸めやホストの揺らぎで時刻が逆行することはない。
   - 本番経路ではテスト専用の手動クロックを使わない。

3. **`HostWakeSignal`**（`fraktor_actor_port::WakeSignal` 実装）:
   - `notify(&self)`: アトミックな `pending_wakeup` フラグを立て、アイドルから稼働への遷移ごとに 1 回だけ `env::host_request_pump(generation_id)` を呼ぶ（同一ターン内の繰り返し通知はまとめる）。
   - `wait(&self, _max: Duration) -> bool`: 即座に `false` を返す（ブロックしない）。

4. **`SingleThreadBoundary`**（`ShardBoundary` 実装）:
   - 非ブロッキングの `LockCell<(bool, VecDeque<Envelope>)>` キュー。
   - `monotonic_time()` -> `Some(self.clock.monotonic())`。
   - `reentry_context_id()` -> `Some(1)`。
   - `wake_signal()` -> `Some(Arc::clone(&self.wake))`。
   - `thread_factory()` とすべてのディスパッチャ用エグゼキュータ・ファクトリ -> `None`。

5. **`InstanceSlot` 世代ステートマシン**:
   ```text
   Empty
     --[create(gen)]--> Running { gen, system, boundary, actors, metrics }
     --[request_stop(gen)]--> Stopping { gen, system, boundary, when_terminated, metrics }
     --[pump_turn(gen) observes when_terminated.is_completed()]-->
         boundary.close(); drop(system); host_cancel_timers(gen); -> Empty
   ```
   - すべてのエクスポート入口（`pump_turn`, `send_ping`, `schedule_delayed`, `request_stop`, `on_timer_fired`）は `gen: u64` を受け取る。
   - `gen != active_gen` の場合、呼び出しは現行の `ActorSystem` に**触れず**、`stale_callback_rejections` を加算して `StaleGeneration` を返す。
   - これにより、同一 Wasm インスタンス内で世代 `G` から `G+1` へ再作成する際の、受け入れ基準 4 の古いコールバックに対する負の対照（negative control）を直接実装する。

### 5.3 有界ターン・ポンプ・プロトコル

ホストは各ターン（`MessageChannel` / `setTimeout` でスケジュールする）で次を呼ぶ。
- `pump_turn(gen: u64, max_steps: u32) -> PumpResult`
  - `system.run_one()` を最大 `max_steps` 回実行する。
  - 各ステップの後に `when_terminated.is_completed()` を確認する。
  - 次のいずれかを返す。
    - `Progress { steps_run, has_more: true }` -> ホストはブラウザのイベント・ループに制御を返し、次のターンを即座にスケジュールする。
    - `Idle { next_timer_ms: Option<u32> }` -> `next_timer_ms` が `Some` なら、ホストはブラウザの `setTimeout(gen, delay)` を最大 1 つだけ設定する（そうでなければ `host_request_pump` を待つ）。
    - `Terminated` -> ホストは `gen` の保留中ブラウザ・タイマーを取り消し、コールバックを解放し、完了を記録する。
    - `StaleGeneration` -> 何もしない。負の対照カウンタを加算する。

### 5.4 ブラウザ・グルーと検証の分離

- **ブラウザ・グルー**: 最小限の独立した ES/HTML グルーを `crates/` と CI 判定ロジックの外に置く（`Keep browser glue separate`）。
- **同一成果物、別レポート**: 同一の `.wasm` バイナリ（`#751` の inventory／approval 経路で検証済み）を Node とヘッドレス Browser の両方で実行し、`runtime: "node"` と `runtime: "browser"` の 2 つの構造化レポートを出力する（AC5）。レポートは AC1〜AC4 の指標（アクター識別子、ペイロード往復、配送数、有界ターン数、タイマーの早期配送なし、遅延配送がちょうど 1 回、終了の観測、世代 `G+1` の分離、古いコールバックの拒否数）を含む。
- **CI ロジック**: 自動レポート検証やオーケストレーションのロジックは Rust（`xtask` と純粋な `xtask-domain` の判定ロジック）で書き、Python や JS の CI スクリプトは新規作成しない。

## 6. 実装前にレビューが必要な判断事項

| 論点 | 選択肢 | 推奨 |
|---|---|---|
| **D1: 次タイマー遅延の取得（G4）** | (A) `ActorSystem` に `pub fn next_timer_delay(&self) -> Option<Duration>` を追加し既存の `next_async_wait()`（`actor_system_value.rs:547-552`）へ委譲する。(B) カーネル API は無変更のまま、タイマー登録中はブラウザ側で `tick_duration` 周期でポーリングする。 | **(A)** は内部実装済みの読み取り専用メソッドを 1 つ公開するだけで、不要なブラウザ起床を避けられる。`fraktor-actor-kernel` を編集する前に公開 API レビューが必要。 |
| **D2: スケジューラの有界キャッチアップ（G5）** | (A) `LightArrayRevolverScheduler` に有界ティック予算のオプションまたは `fire_due_tasks_bounded(max_ticks)` を追加し、タブ・スロットル復帰時のキャッチアップをブラウザのターンをまたいで分割できるようにする。(B) `#765` の 5pt スコープでは `fire_due_tasks()` を無変更とし、タブ・スロットル復帰時の有界化は後続 issue として切る。 | **(B)** で `#765` の最小スコープ（5pt）に収めてカーネル差分をほぼゼロに保つ。プロトタイプを超えてタブ・スロットル復帰時の対応が必要なら、追跡用の後続 issue を起票する。 |
| **D3: プロトタイプ・クレートの配置** | (A) `tools/wasm-browser-prototype/` に独立配置（`tools/wasm-registration/` と同様、既定ワークスペース外）。(B) `crates/fraktor-actor-adaptor-wasm/` をワークスペースへ追加。 | **(A)**（本番パッケージングは `#765` のスコープ外）。ブラウザでの挙動が安定した後にのみ、ワークスペースのアダプタ・クレートへ昇格する。 |

## 7. 採った判断と実装

### 7.1 判断

- **D1: どちらの選択肢も採らない。** カーネル API は追加しない。`ActorSystem::drive_async` が次の期限（`next_async_wait()`）を `AsyncWakeSignal::wait_async(limit)` に渡すので、既存のポートを実装するホストは問い合わせなしでタイマーを張る時刻を知ることができる。
  - スパイクで測ると、期限はどれもスケジューラの 1 ティック（既定 10 ms）以下だった。`next_async_wait()` が `time_until_next_tick()` を含むためである。公開の `next_timer_delay` も同じ値を返すので、起床回数は減らない。
  - 待ちの future に課される `Send` 境界は `unsafe` なしで満たせる。待ちは数値のトークンだけを持ち、`setTimeout` のハンドルは JavaScript のホストがそのトークンの下に持つ。
- **D2 = B。** `fire_due_tasks()` は変えない。
- **D3 = A。** クレートはルートのワークスペース外の `tools/wasm-browser-prototype` に置く。actor の kernel と port 以外に実行時の依存はない。

### 7.2 5 章との対応

| 5 章の形 | 実装 |
|---|---|
| `WasmExecutionHost` | `src/execution_host.rs`。乱数はホストの import `host_random_u64`（`crypto.getRandomValues`）から取る。 |
| `HostMonotonicClock` | `Host::now`。`host_now_ms`（`performance.now()`）から取り、時刻が戻らないようにする。`HostBoundary::monotonic_time` がこれを読む。 |
| `HostWakeSignal` | `HostWakeSignal` が `WakeSignal` と `AsyncWakeSignal` を実装する。待ちはホストのタイマーを高々 1 つ張り、待ちが終わればそれを消す。`wait` はブロックしない。 |
| `SingleThreadBoundary` | `HostBoundary`。 |
| 有界ターン・ポンプ（5.3） | `HostTaskSpawner` が `drive_async` の各ターンをその場で実行し、ホストへ 1 度制御を返す。そのため export の `pump` 1 回で進むのは高々 1 ターンである。`Driver` は `host_request_pump` でホストにポンプを頼む。`max_steps` 引数はない。 |
| `InstanceSlot` | `src/instance_slot.rs` の `InstanceSlot`。export と、コールバックを予約する import のすべてが世代を運ぶ。他の世代を名指す呼び出しは数えるだけで何も変えない。世代は増える一方である。 |
| スレッド | `atomics` ターゲット機能を有効にしたビルドは `compile_error!` で止まる。アダプタは共有メモリのない Wasm インスタンスの単一スレッドを前提にするためである。 |

### 7.3 検証

- 待ちとタイマーの手順（`specs/wasm_host_signal.qnt`）と世代スロット（`specs/wasm_instance_slot.qnt`）の Quint モデル。それぞれ `quint-verify/` に Apalache の登録を持ち、実コードを駆動する 1:1 の MBT 再生と負の対照を持つ。
- 偽のホスト上で実際の `ActorSystem` を動かす端から端までの試験。古いコールバックを伴う再起動と、世代の確認を迂回する負の対照を含む。
- 同じ `.wasm` を、`tools/wasm-registration/loader.cjs` 経由で読み込む Node と、同じ承認記録に対してローダーと同じ確認を繰り返す headless Chrome とで動かす。実行環境ごとに、世代ごとのイベントログを含む報告を別々に出す。

コマンドと報告の読み方はクレートの README にある。

