# ホスト駆動・シングルスレッド Browser Wasm `ActorSystem` (#765)

[English](./issue-765-browser-wasm-actor-system.md) | 日本語

[Issue #765](https://github.com/fraktor-io/fraktor-rs/issues/765)（M8 WebAssembly support: ブラウザ WebAssembly 上でホスト駆動・シングルスレッドの classic `ActorSystem` を動かす）の一次調査、不足能力一覧、`#751` との依存境界、および非破壊プロトタイプ設計の記録である。

調査対象コミット: `b4b548003ed977da08d7299281d9463d0850ecdb`（`origin/main`）。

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
  - `blocking-api` 有効時は `ActorSystem::try_start` が無条件に `deadline_timer()` を呼ぶため `define_execution_host!(Host, deadlines)` が必須になる（`crates/fraktor-actor-kernel/src/kernel/actor/actor_system/actor_system_startup.rs:181-182`）。
  - すべての `ActorSystem` 起動は `execution_host::random_u64()` から UID を生成する（`crates/fraktor-actor-kernel/src/kernel/actor/actor_system/system_uid.rs:38`、`crates/fraktor-actor-kernel/src/kernel/execution_host.rs:75-77`）。
  - `receive` からの再入判定は `execution_host::context_id().or_else(|| self.boundary_reentry_context_id())` で行う（`crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs:6130`、`crates/fraktor-actor-kernel/src/kernel/event/event_stream.rs:861`）。
- **既存の `fraktor-actor` の `no_std` ホストは Wasm では使えない**: `std` 無効の `fraktor-actor` がリンクする `NoopExecutionHost`（`crates/fraktor-actor/src/lib.rs:43-84`）は以下の制約を持つ。
  - `random_u64()` が必ずパニックする（`crates/fraktor-actor/src/lib.rs:75-80`）。
  - `context_id()` が `None` を返す（`crates/fraktor-actor/src/lib.rs:68-70`）ため、`ShardBoundary::reentry_context_id()` が `Some(...)` を返さない限り再入が拒否される。
  - `fraktor-actor/Cargo.toml:22` が `links = "fraktor_actor_execution_host"` を宣言しているため、独自の Wasm ホストを定義するバイナリは `fraktor-actor` バンドルではなく `fraktor-actor-kernel`（`default-features = false`）と `fraktor-actor-port` に直接依存する必要がある。
- **システム単位の `ShardBoundary`**: `ShardBoundary`（`crates/fraktor-actor-kernel/src/kernel/executor/shard_boundary.rs:36-228`）はスレッド・OS 系フックをすべて既定で `None` にしている。
  - `thread_factory`（`shard_boundary.rs:86-88`）が `None` のとき、`LightArrayRevolverScheduler::start_background` はスレッドを起動しない（`actor_system_startup.rs:309-312`）。
  - `default_dispatcher_executor_factory` 等の 3 メソッド（`shard_boundary.rs:98-112`）が `None` のとき、すべてのメールボックス実行はシングルスレッドの `ManualExecutor` 上に留まる。
  - `reentry_context_id`（`shard_boundary.rs:188-190`）で `Some(1)` を返せば、単一スレッドの `receive` からの再入が許可される。
  - `wake_signal`（`shard_boundary.rs:208-210`）は、`ManualExecutor` が実行可能状態へ遷移したとき（`manual_executor.rs:270-272, 482-487`）とタイマー登録時（`light_array_revolver_scheduler.rs:124-130, 305`）に通知される。

### 2.2 経過時間ソース

- **本番用の単調増加クロック経路は `test-support` なしで既に存在する**:
  - `ShardBoundary::monotonic_time(&self) -> Option<Duration>`（`crates/fraktor-actor-kernel/src/kernel/executor/shard_boundary.rs:49-51`）が本番のプラットフォーム単調クロック・ポートである。
  - `LightArrayRevolverScheduler::new_with_catcher` は `SchedulerClock::new(ClockBase::System(boundary))` を構築し（`light_array_revolver_scheduler.rs:656`）、`boundary.monotonic_time().unwrap_or(Duration::ZERO)` を読む（`light_array_revolver_scheduler.rs:112`）。
  - `Executor::clock_now` も `self.boundary.monotonic_time()` にフォールバックする（`executor_value.rs:2549-2551`）。
  - `ActorSystem::uptime()` も `boundary.monotonic_time()` を直接読む（`crates/fraktor-actor-kernel/src/kernel/actor/actor_system/platform.rs:37-40`）。
- **`test-support` なしでのスケジューラ進行**:
  - `ActorSystem::advance_scheduler_tick(&self) -> TickOutcome` は `#[cfg(feature = "test-support")]` でゲートされている（`actor_system_value.rs:406-410`）。
  - 一方で本番 API の `ActorSystem::run_one()`（`actor_system_value.rs:524-528`）および `ActorSystem::run_until_idle()`（`actor_system_value.rs:513-516`）は、`test-support` なしで `self.scheduler.fire_due_tasks()`（`light_array_revolver_scheduler.rs:783-789`）を呼ぶ。
  - 正の遅延を持つタスクの起算点は `ingest_queue` がホイールへ投入したティックになる（`light_array_revolver_scheduler.rs:617-621`、`wheel_state.rs:89-114`）。
- **次タイマーまでの待機時間取得はクレート内限定**:
  - `ActorSystem::next_async_wait(&self) -> Option<Duration>`（`actor_system_value.rs:547-552`）は `Executor::time_until_next_timer()`（`executor_value.rs:2562-2565`）と `LightArrayRevolverScheduler::time_until_next_tick()`（`light_array_revolver_scheduler.rs:791-805`）の最小値を返す。
  - しかし可視性が `pub(super)`（`async_drive.rs:84, 113` 専用）のため、外部の Wasm ホストは固定周期ポーリングなしで次回の `setTimeout` 遅延を取得できない。
  - また `time_until_next_tick()` は最長 1 `tick_duration` 先の次ティックまでの時間を返し、将来のバケットにある最短タスク期限そのものではない（`light_array_revolver_scheduler.rs:798-803`、`wheel_state.rs:82-85`）。

### 2.3 有界ポンプ

- **1 メッセージ単位のステップ実行**:
  - `ActorSystem::run_one(&mut self) -> bool`（`actor_system_value.rs:524-528`）と `WeakActorSystem::run_one(&self) -> bool`（`weak_actor_system.rs:840-848`）は最大 1 件の通常メッセージまたは境界エンベロープを処理する（`Throughput::new(1)`、`executor_value.rs:6896-6917`）。
  - ホスト側で 1 ターンあたり最大 `N` 回 `run_one()` を呼び、残作業があれば `setTimeout(0)` / `MessageChannel` 等でブラウザへ制御を返せる。
- **`fire_due_tasks()` の無界キャッチアップ・ループ**:
  - `LightArrayRevolverScheduler::fire_due_tasks()` は `while self.inner.has_scheduled() && self.next_tick() == TickOutcome::Advanced {}` を回す（`light_array_revolver_scheduler.rs:788`）。
  - ホイールが空なら `skip_idle_ticks()` が O(1) で現在時刻へ追いつく（`light_array_revolver_scheduler.rs:318-333, 787`）が、タスクが 1 件でも載った状態でブラウザ・タブが長時間スロットルされると、1 回の `run_one()` 内で経過した全ティックを同期実行してメインスレッドを占有し得る。
- **残作業の判定**:
  - `ManualExecutor::has_runnable(&self) -> bool`（`manual_executor.rs:447-449`）は `pub(crate)` である。外部ホストはステップ上限到達（`steps == max_steps`）または `WakeSignal::notify()` のエッジで継続要否を判定する。

### 2.4 クリーンアップと世代分離

- **非ブロッキング終了**:
  - `ActorSystem::terminate(&self) -> TerminationFuture`（`actor_system_value.rs:587-605`）は終了を開始するだけでブロックしない。
  - シングルスレッドの手動ディスパッチャでは、`when_terminated().is_completed()`（`termination_future.rs:118-120`）が `true` になるまでホストが `run_one()` を有界に駆動する。
  - **`ActorSystem::terminate_and_run()` の注意点**: `terminate_and_run.rs:31-39` は無界ドレインと `hint::spin_loop()`（`terminate_and_run.rs:35-37`）を含むため、ブラウザ・ホストでは使用せず `terminate()` と有界 `run_one()` を使う。
- **カーネル終了時に閉じられる資源**:
  - 最終クローズ（`executor_value.rs:7930-7961`）で、`custom_scheduler` と `self.scheduler` のクローズ（`runs_on_close` でない保留タスクの破棄、`light_array_revolver_scheduler.rs:418-444`）、function-ref 境界のクローズ、全メールボックスのクローズ、`ManualExecutor::close()`（以後の投入を拒否、`manual_executor.rs:616-618`）、および内部テーブルの解放を行う。
  - システム自身の `ShardBoundary` はホスト側が所有するため、終了完了時にホスト側からも明示的に `close()` して切り離す必要がある。
- **世代分離・古いコールバック拒否はホスト層に未実装**:
  - ブラウザのタイマー ID やポンプ・コールバックの解放、および同一 Wasm インスタンス内での世代 `G` から `G+1` への再作成時に古いコールバックを拒否する仕組みは、新規のホスト／プロトタイプ層で担う必要がある。

## 3. 不足能力の一覧

| # | 領域 | 不足能力・リスク | コード位置（`b4b54800`） | 分類 |
|---|---|---|---|---|
| G1 | 登録 | Wasm 向け名前付き拡張登録（`wasm_library_extensions!`、`fraktor.extensions.v1`、承認ローダ経路）が `main` 未反映。 | `crates/fraktor-actor-kernel/src/kernel/actor/extension/library_extension.rs`（`#751` 未マージ） | `#751` 依存 |
| G2 | ホスト境界 | `wasm32-unknown-unknown` 用 `ExecutionHost` 実装がない。`fraktor-actor` の `NoopExecutionHost::random_u64()` はパニックし、`context_id()` は `None`。 | `crates/fraktor-actor/src/lib.rs:43-84`、`crates/fraktor-actor-port/src/host.rs:49-133` | ホスト／プロトタイプ |
| G3 | ホスト境界 | ブラウザ単調時計と起床通知に接続された非ブロッキング単一スレッド `ShardBoundary` 実装がない。 | `crates/fraktor-actor-kernel/src/kernel/executor/shard_boundary.rs:36-228` | ホスト／プロトタイプ |
| G4 | 経過時間 | `ActorSystem::next_async_wait(&self) -> Option<Duration>` が `pub(super)` のため、外部ホストがポーリングなしで次回タイマー遅延を取得できない。 | `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/actor_system_value.rs:547-552`、`light_array_revolver_scheduler.rs:791-805` | カーネル公開 API（要レビュー） |
| G5 | 有界ポンプ | `LightArrayRevolverScheduler::fire_due_tasks()` が `run_one()` 内で無界にティックを消費するため、タブ・スロットル復帰時に 1 ターンが長大化し得る。 | `crates/fraktor-actor-kernel/src/kernel/actor/scheduler/light_array_revolver_scheduler.rs:783-789` | カーネル挙動（要レビュー） |
| G6 | 有界ポンプ | `ActorSystem::advance_scheduler_tick()` は `#[cfg(feature = "test-support")]`。本番では `ShardBoundary::monotonic_time()` + `run_one()` で進める方針を明文化する必要がある。 | `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/actor_system_value.rs:406-410, 524-528` | 設計・文書化 |
| G7 | クリーンアップ | `ActorSystem::terminate_and_run()` は無界ドレインと `hint::spin_loop()` を含むため、ブラウザでは `terminate()` + 有界 `run_one()` で駆動する必要がある。 | `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/terminate_and_run.rs:31-39` | ホスト／プロトタイプ |
| G8 | 世代分離 | 同一 Wasm インスタンス内での世代管理と、古い世代のコールバック／タイマーを拒否する負の対照（negative control）が未実装。 | 該当なし（新規プロトタイプ層） | ホスト／プロトタイプ |
| G9 | 検証 | 同一 Wasm 成果物に対する Browser／Node 別レポート出力と、Rust `xtask` / `xtask-domain` による検証ロジックが未整備。 | 該当なし（新規プロトタイプ + `xtask` 層） | 検証・グルー |

## 4. `#751` との依存境界（非衝突の確認）

`j5ik2o/issue-751-wasm-registration` ブランチ（`b4b54800` から 2 コミット: `095247d8`, `c3479567`）の変更対象は以下に限定されている。
- `crates/fraktor-actor-kernel/src/kernel/actor/extension.rs`
- `crates/fraktor-actor-kernel/src/kernel/actor/extension/library_extension.rs`
- `crates/fraktor-actor-kernel/tests/support/wasm_registration/*`
- `crates/fraktor-testkit/tests/integration/library_extension_from_another_crate_test.rs`
- `tools/wasm-registration/{README.md,loader.cjs,replay.sh}`
- `docs/design/original-apache.tsv`、`docs/verification/public-api-coverage.tsv`、`docs/verification/public-api-evidence.json`

`#765` の `#751` への依存点は次の 3 点のみであり、変更ファイルは完全に分離できる。
1. 最終 Wasm プロトタイプ・クレートで `fraktor_actor_kernel::wasm_library_extensions!(0;);`（外部拡張がある場合は名前付きエントリ）を宣言し、手動初期化時は `__wasm_call_ctors` を呼ぶ `initialize()` を公開する。
2. 最終成果物に `fraktor.extensions.v1` カスタムセクションを保持し、予約名前空間 `fraktor_loader_v1` からのインポートを行わない。
3. `#751` の変更ファイルには一切手を入れず、`#751` のカーネル修正を独立に保つ。

## 5. 非破壊プロトタイプ設計

### 5.1 依存・フィーチャ方針

- 新規の外部 Cargo 依存は追加しない。
- `fraktor-actor-kernel` は `default-features = false`（`blocking-api` 無効、`test-support` 無効）で構築する。
- `fraktor_actor_port::define_execution_host!(WasmExecutionHost)`（1 引数形式）で単一の Wasm ホストをリンクする。

### 5.2 中核データ構造と状態遷移

1. **`WasmExecutionHost`**（`ExecutionHost` 実装）:
   - `catch`: `body()` を直接実行（`wasm32-unknown-unknown` の `panic = "abort"` では Wasm 境界でトラップ）。
   - `context_id`: `Some(1)`（単一スレッドのメインコンテキスト）。
   - `random_u64`: ホスト輸入 `env::host_random_u64()`（Browser／Node 双方の `crypto.getRandomValues` 由来）。
   - `wait_time` / `new_wait_signal` / `new_completion_signal`: すべて `None`。
2. **`HostMonotonicClock`**（`Clock` および `ShardBoundary::monotonic_time`）:
   - ホスト輸入 `env::host_monotonic_nanos() -> u64`（Browser の `performance.now()`、Node の `performance.now()` / `process.hrtime.bigint()`）を読み、`AtomicU64::fetch_max` で単調非減少を保証する。
3. **`HostWakeSignal`**（`WakeSignal` 実装）:
   - `notify()`: アトミック・フラグを立て、アイドルから稼働への遷移時のみ `env::host_request_pump(generation_id)` を呼ぶ。
   - `wait()`: ブロックせず即座に `false` を返す。
4. **`SingleThreadBoundary`**（`ShardBoundary` 実装）:
   - 非ブロッキング `LockCell<(bool, VecDeque<Envelope>)>`、`monotonic_time()`、`reentry_context_id() -> Some(1)`、`wake_signal()` を提供し、スレッド／エグゼキュータ系ファクトリはすべて `None` を返す。
5. **`InstanceSlot` 世代ステートマシン**:
   - `Empty -> Running { gen, system, boundary, ... } -> Stopping { gen, ... } -> Empty`。
   - すべての Wasm エクスポート（`pump_turn`, `send_ping`, `schedule_delayed`, `request_stop`, `on_timer_fired`）が `gen: u64` を受け取り、`gen != active_gen` の場合は現行システムに触れず `stale_callback_rejections` を加算して `StaleGeneration` を返す（AC4 の負の対照）。

### 5.3 ブラウザ・グルーと検証の分離

- ブラウザ実行用の最小グルーは `crates/` および CI ロジックから分離して配置する（`Keep browser glue separate`）。
- 同一の `.wasm` 成果物を Node とブラウザで個別に実行し、`runtime: "node"` と `runtime: "browser"` として別々にレポートする（AC5）。
- 今後の CI 判定・検証ロジックは Rust の `xtask` と純粋な `xtask-domain` に置き、Python/JS の CI ロジックは新規作成しない。

## 6. 実装前にレビューが必要な判断事項

| 論点 | 選択肢 | 推奨 |
|---|---|---|
| **D1: 次タイマー遅延の取得（G4）** | (A) `ActorSystem::next_timer_delay(&self) -> Option<Duration>` を公開し既存の `next_async_wait()`（`actor_system_value.rs:547-552`）へ委譲する。(B) カーネル API は無変更のまま、タイマー登録中はブラウザ側で `tick_duration` 周期でポーリングする。 | **(A)** が不要なブラウザ起床を避けられるが公開 API 変更のため、カーネル編集前にオーナー承認を得る。 |
| **D2: スケジューラの有界キャッチアップ（G5）** | (A) `LightArrayRevolverScheduler` に有界ティック上限を追加する。(B) `#765` の 5pt スコープでは `fire_due_tasks()` を無変更とし、タブ・スロットル復帰時の有界化は後続 issue として切る。 | **(B)** で `#765` のカーネル差分を最小に抑え、必要に応じて後続 issue 化する。 |
| **D3: プロトタイプ・クレートの配置** | (A) `tools/wasm-browser-prototype/` に独立配置（`tools/wasm-registration/` と同様、既定ワークスペース外）。(B) `crates/fraktor-actor-adaptor-wasm/` をワークスペースへ追加。 | **(A)**（本番パッケージングは `#765` のスコープ外）。 |
