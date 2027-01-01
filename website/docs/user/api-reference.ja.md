# API リファレンス

[English](api-reference.md) | 日本語

このページでは、ワークスペース内の各クレート、`no_std` 対応状況、主要な公開モジュールを一覧で示します。

## Rustdoc

このページの一覧にあるクレートのうち、`fraktor-testkit-pbt` を除くすべての [rustdoc](https://docs.fraktor.io/api/) を公開しています。`main` から 1 日に 1 回作り直します。

リリース済みの各クレートの API ドキュメントは、docs.rs の `https://docs.rs/<crate>/latest/<crate_module>/` にあります。`<crate_module>` は、クレート名の `-` を `_` に置き換えたものです。たとえば [`fraktor-actor-typed`](https://crates.io/crates/fraktor-actor-typed) のドキュメントは [docs.rs/fraktor-actor-typed](https://docs.rs/fraktor-actor-typed/latest/fraktor_actor_typed/) にあります。「ワークスペースクレート一覧」の各表の「リンク」列から、公開済みの各クレートの crates.io と docs.rs を開けます。上の rustdoc は `main` に、docs.rs は最新のリリースに対応します。

手元で作る場合は、リポジトリのルートで次のコマンドを実行します。`fraktor_actor::adaptor` の `TokioRuntimeSetup`、`TracingLogger`、`fraktor_remote` の両方の通信バンドル、`fraktor_persistence` の両方のバンドル、`fraktor_edge` の `client` と `gateway` の入口が API ドキュメントに含まれます。

```sh
cargo doc --workspace --no-deps --features fraktor-actor/tokio,fraktor-actor/tracing,fraktor-remote/tokio,fraktor-persistence/tokio,fraktor-edge/client,fraktor-edge/gateway,fraktor-actor-adaptor-embassy/embassy-time --open
```

## インポート規約

下の表で「未公開」としたものを除き、各クレートは crates.io で公開しています。1.0 までは API が変わることがあります。便宜的な一括再エクスポートに頼らず、各型を定義元のクレートパスから直接インポートしてください。

- 型付きアクター: `fraktor_actor_typed_kernel::{actor_ref, actor_system, behavior, context, stash, timer, ...}`
- クラシックアクター: `fraktor_actor_kernel::kernel::actor::...`
- 標準ライブラリ / Tokio アダプター: `fraktor_actor::adaptor::...`、`fraktor_actor_adaptor_std::...`、`fraktor_actor_adaptor_tokio::...`
- ストリーム: `fraktor_stream_kernel::kernel::{attributes, boundary, dsl, error, materializer}` および `fraktor_stream::dsl`
- 型付きストリーム: `fraktor_stream_typed_kernel::{actor_flow, actor_sink, actor_source, materializer, pub_sub}`

## ActorSystem の起動、ランタイム、ドライバー

### 統一コンストラクタ

型付きとクラシックの両方の `ActorSystem` が、同じ失敗可能な起動エントリポイントを提供します。`ActorSystemSetup` はすべての `Setup` に対して `From<S>` を実装しているため、単一のランタイム setup を直接渡すことも、`.and(...)` や `.with_setup(...)` で複数の setup を組み合わせることもできます。2 つ目のランタイム setup を追加すると先のものが置き換わります。

| API | 型パス | コンストラクタ | エラー型 |
| :--- | :--- | :--- | :--- |
| Typed | `fraktor_actor_typed_kernel::actor_system::ActorSystem<T>` | `create(guardian, name)`、`create_with_setup(guardian, name, setup)`、`create_with_setup_and_props(guardian, name, setup, props)`、`try_create_with_setup(guardian, name, setup)` | `ExtensionError` |
| Classic | `fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem` | `create(name)`、`create_with_setup(name, setup)`、`try_create_with_setup(name, setup)` | `ConfigurationError` |

明示的に境界を渡すコンストラクタ（`new`、`with_setup`、`try_with_setup`、および型付きの `with_props` / `with_setup_and_props`、クラシックの `try_new`）は、`ShardBoundary` を直接接続する用途向けに引き続き利用できます。ただし、`setup` にもランタイム setup が含まれる場合は設定エラーを返します。

### ランタイム setup

| Setup | 定義パス | フィーチャ / 実行環境 | コンストラクタ |
| :--- | :--- | :--- | :--- |
| `StdRuntimeSetup` | `fraktor_actor::adaptor::StdRuntimeSetup` | `std`（既定、`DEFAULT_RUNTIMES` に登録） | ユニット構造体（`StdRuntimeSetup`） |
| `ManualRuntimeSetup` | `fraktor_actor::adaptor::ManualRuntimeSetup` | `std` | `new()`、`with_clock(Arc<dyn Clock>)` |
| `TokioRuntimeSetup` | `fraktor_actor::adaptor::TokioRuntimeSetup` | `tokio` | `current()`、`try_current()`、`new(Handle)` |
| `EmbassyRuntimeSetup` | `fraktor_actor_adaptor_embassy::EmbassyRuntimeSetup` | `no_std` + `alloc`（`embassy`） | `new(Arc<dyn EmbassyHost>)`、`with_profile(EmbassyProfile)`、`with_boundary_capacity(usize)` |
| `WasmRuntimeSetup` | `fraktor_actor_adaptor_wasm::WasmRuntimeSetup` | シングルスレッド Wasm（`wasm`） | `new(Arc<dyn Host>)` |
| `BoundaryRuntimeSetup` | `fraktor_actor_kernel::kernel::runtime_setup::BoundaryRuntimeSetup` | `no_std` + `alloc` | `new(Arc<dyn ShardBoundary>)`（1 システムにつき 1 回限り） |

### ドライバー、ポンプ、ランタイム拡張ポイント

バックグラウンドスレッドを持たないシングルスレッドホストでは、アプリケーションが `ActorSystem` の所有権を保持したまま、弱参照ドライバーを通じて協調的にシステムを駆動します。

| 型 / シンボル | 定義パス | 役割 |
| :--- | :--- | :--- |
| `SystemDriver`、`DriveStep`、`DriveEnd`、`DriverAttachError` | `fraktor_actor_kernel::kernel::actor::system_driver` | 弱参照の協調ドライバー（`attach`、`step`、`poll_end`、`when_terminated`） |
| `EmbassyPump` | `fraktor_actor_adaptor_embassy::EmbassyPump` | `SystemDriver` を包む Embassy 用ポンプ（`attach`、`pump`、`on_timer`、`wake_signal`） |
| `WasmPump` | `fraktor_actor_adaptor_wasm::WasmPump` | `SystemDriver` を包むシングルスレッド Wasm 用ポンプ（`attach`、`pump`、`on_timer`、`wake_signal`） |
| `RuntimeSource`、`PreparedBoundary`、`DEFAULT_RUNTIMES`、`ManualRuntimeRequired` | `fraktor_actor_kernel::kernel::runtime_setup` | `Setup::runtime_source` を支えるカーネルトレイトとリンク時既定ランタイムスライス |

## ワークスペースクレート一覧

### 型付きアクター層

| クレート | リンク | `no_std` | 主な公開モジュール |
| :--- | :--- | :--- | :--- |
| `fraktor-actor-typed-kernel` | [crates.io](https://crates.io/crates/fraktor-actor-typed-kernel) · [docs.rs](https://docs.rs/fraktor-actor-typed-kernel/latest/fraktor_actor_typed_kernel/) | 対応（`alloc`） | `actor_ref`、`actor_system`、`adapter`、`behavior`、`context`、`delivery`、`eventstream`、`extension`、`logging`、`pattern`、`props`、`pubsub`、`receptionist`、`routing`、`scheduler`、`spawn_protocol`、`stash`、`timer` |
| `fraktor-actor-typed-domain` | [crates.io](https://crates.io/crates/fraktor-actor-typed-domain) · [docs.rs](https://docs.rs/fraktor-actor-typed-domain/latest/fraktor_actor_typed_domain/) | 対応（Cargo 依存なし、`alloc` 使用） | Lean 4 検証のために `fraktor-actor-typed-kernel` から抽出した純粋な判定ロジック |

### アクターコア・ポート層

| クレート | リンク | `no_std` | 主な公開モジュール |
| :--- | :--- | :--- | :--- |
| `fraktor-actor-port` | [crates.io](https://crates.io/crates/fraktor-actor-port) · [docs.rs](https://docs.rs/fraktor-actor-port/latest/fraktor_actor_port/) | 対応（`alloc`） | `ExecutionHost`、`Clock`、`Transport`、`TaskSpawner`、`ThreadSpawner`、`ThreadFactory`、`DispatcherExecutor`、`Runnable`、`dns`、`id`、`scheduler`、`supervision`、`sync` |
| `fraktor-actor-kernel` | [crates.io](https://crates.io/crates/fraktor-actor-kernel) · [docs.rs](https://docs.rs/fraktor-actor-kernel/latest/fraktor_actor_kernel/) | 対応（`alloc`） | `kernel`（クラシック `actor`、`actor::system_driver`、`executor`、`message`、`runtime_setup`、`actor::scheduler`、`sync` ほか） |
| `fraktor-actor-domain` | [crates.io](https://crates.io/crates/fraktor-actor-domain) · [docs.rs](https://docs.rs/fraktor-actor-domain/latest/fraktor_actor_domain/) | 対応（Cargo 依存なし、`alloc` 使用） | Lean 4 検証のために `fraktor-actor-kernel` から抽出した純粋ドメインモデルと判定ロジック |

### アクターアダプター・バンドル

| クレート | リンク | `std` / ランタイム | 役割 |
| :--- | :--- | :--- | :--- |
| `fraktor-actor` | [crates.io](https://crates.io/crates/fraktor-actor) · [docs.rs](https://docs.rs/fraktor-actor/latest/fraktor_actor/) | 選択可（既定 `std`、`tokio`・`tracing`・`wasm`・`embassy` は任意） | `adaptor`（`StdRuntimeSetup`、`ManualRuntimeSetup`、`TokioRuntimeSetup`、`ChannelBoundary`、`TracingLogger`）を公開し、`ExecutionHost` を 1 つだけリンクするバンドル（`links = "fraktor_actor_execution_host"`） |
| `fraktor-actor-typed` | [crates.io](https://crates.io/crates/fraktor-actor-typed) · [docs.rs](https://docs.rs/fraktor-actor-typed/latest/fraktor_actor_typed/) | 選択可（既定 `std`、`tokio`・`tracing`・`wasm`・`embassy` は任意） | `fraktor-actor` をリンクするバンドルクレート。`use fraktor_actor_typed as _;` でリンクし、`ActorSystem::create` でシステムを起動する |
| `fraktor-actor-adaptor-std` | [crates.io](https://crates.io/crates/fraktor-actor-adaptor-std) · [docs.rs](https://docs.rs/fraktor-actor-adaptor-std/latest/fraktor_actor_adaptor_std/) | `std` | 標準ライブラリ向けのポート実装（`StdExecutionHost`、`SystemClock`、`ChannelBoundary`） |
| `fraktor-actor-adaptor-tokio` | [crates.io](https://crates.io/crates/fraktor-actor-adaptor-tokio) · [docs.rs](https://docs.rs/fraktor-actor-adaptor-tokio/latest/fraktor_actor_adaptor_tokio/) | Tokio | Tokio ランタイム統合（`TokioClock`, `TokioSpawner`, `TokioChannel`） |
| `fraktor-actor-adaptor-wasm` | [crates.io](https://crates.io/crates/fraktor-actor-adaptor-wasm) · [docs.rs](https://docs.rs/fraktor-actor-adaptor-wasm/latest/fraktor_actor_adaptor_wasm/) | シングルスレッドの Wasm | ブラウザーと Node のイベントループとの統合（`WasmExecutionHost`、`Host`、`WasmRuntimeSetup`、`WasmPump`、`HostWakeSignal`） |
| `fraktor-actor-adaptor-embassy` | [crates.io](https://crates.io/crates/fraktor-actor-adaptor-embassy) · [docs.rs](https://docs.rs/fraktor-actor-adaptor-embassy/latest/fraktor_actor_adaptor_embassy/) | `no_std` + `alloc` | Cortex-M 向けの Embassy 統合（`EmbassyExecutionHost`、`EmbassyHost`、`EmbassyRuntimeSetup`、`EmbassyPump`、`EmbassyProfile`） |

### ストリーム層

| クレート | リンク | `no_std` / ランタイム | 主な公開モジュール・役割 |
| :--- | :--- | :--- | :--- |
| `fraktor-stream-port` | [crates.io](https://crates.io/crates/fraktor-stream-port) · [docs.rs](https://docs.rs/fraktor-stream-port/latest/fraktor_stream_port/) | 対応（Cargo 依存なし、`alloc` 使用） | `fraktor-stream-kernel` とホスト IO・コーデックを結ぶポートトレイト |
| `fraktor-stream-typed-kernel` | [crates.io](https://crates.io/crates/fraktor-stream-typed-kernel) · [docs.rs](https://docs.rs/fraktor-stream-typed-kernel/latest/fraktor_stream_typed_kernel/) | 対応 (`alloc`) | `actor_flow`, `actor_sink`, `actor_source`, `materializer`, `pub_sub` |
| `fraktor-stream-domain` | [crates.io](https://crates.io/crates/fraktor-stream-domain) · [docs.rs](https://docs.rs/fraktor-stream-domain/latest/fraktor_stream_domain/) | 対応（依存ゼロ） | Lean 4 検証のために抽出した純粋値オブジェクトと判定ロジック |
| `fraktor-stream-kernel` | [crates.io](https://crates.io/crates/fraktor-stream-kernel) · [docs.rs](https://docs.rs/fraktor-stream-kernel/latest/fraktor_stream_kernel/) | 対応（`alloc`） | `kernel`（`async_map`、`async_time`、`attributes`、`boundary`、`dsl`、`error`、`materializer`） |
| `fraktor-stream-adaptor-std` | [crates.io](https://crates.io/crates/fraktor-stream-adaptor-std) · [docs.rs](https://docs.rs/fraktor-stream-adaptor-std/latest/fraktor_stream_adaptor_std/) | `std` | `fraktor-stream-port` を実装する標準ライブラリ IO アダプター |
| `fraktor-stream-adaptor-tokio` | [crates.io](https://crates.io/crates/fraktor-stream-adaptor-tokio) · [docs.rs](https://docs.rs/fraktor-stream-adaptor-tokio/latest/fraktor_stream_adaptor_tokio/) | `std` + Tokio | `tcp`（`fraktor-stream-port` を実装する Tokio TCP ストリームアダプター） |
| `fraktor-stream-adaptor-deflate` | [crates.io](https://crates.io/crates/fraktor-stream-adaptor-deflate) · [docs.rs](https://docs.rs/fraktor-stream-adaptor-deflate/latest/fraktor_stream_adaptor_deflate/) | `no_std` + `alloc` | `fraktor-stream-port` を実装する Deflate コーデックアダプター |
| `fraktor-stream-adaptor-zstd` | [crates.io](https://crates.io/crates/fraktor-stream-adaptor-zstd) · [docs.rs](https://docs.rs/fraktor-stream-adaptor-zstd/latest/fraktor_stream_adaptor_zstd/) | `std` | `fraktor-stream-port` を実装する Zstd コーデックアダプター |
| `fraktor-stream` | [crates.io](https://crates.io/crates/fraktor-stream) · [docs.rs](https://docs.rs/fraktor-stream/latest/fraktor_stream/) | `std` | 標準アダプターを接続した `dsl` を提供するストリームバンドル |
| `fraktor-stream-typed` | [crates.io](https://crates.io/crates/fraktor-stream-typed) · [docs.rs](https://docs.rs/fraktor-stream-typed/latest/fraktor_stream_typed/) | `std` | `StreamTypedBundle`（`system_materializer`、`actor_materializer`。`config` では `actor_system_setup` も提供） |

### リモート層

| クレート | リンク | 実行環境 | 公開 API |
| :--- | :--- | :--- | :--- |
| `fraktor-remote-port` | [crates.io](https://crates.io/crates/fraktor-remote-port) · [docs.rs](https://docs.rs/fraktor-remote-port/latest/fraktor_remote_port/) | `no_std` | Artery リモートトランスポート向けのポートトレイト |
| `fraktor-remote-domain` | [crates.io](https://crates.io/crates/fraktor-remote-domain) · [docs.rs](https://docs.rs/fraktor-remote-domain/latest/fraktor_remote_domain/) | `no_std` | Lean 4 検証のために抽出した純粋プロトコル判定 |
| `fraktor-remote-kernel` | [crates.io](https://crates.io/crates/fraktor-remote-kernel) · [docs.rs](https://docs.rs/fraktor-remote-kernel/latest/fraktor_remote_kernel/) | `no_std` + `alloc`（`std` は任意） | `kernel`（TCP フレーミング、エンベロープヘッダ、ハンドシェイク、圧縮テーブルの sans-IO 状態機械）と、アクターシステム上で動くタイマー（`SchedulerRemoteTimer`）と `FlushOnShutdown` アクター |
| `fraktor-remote-adaptor-std` | [crates.io](https://crates.io/crates/fraktor-remote-adaptor-std) · [docs.rs](https://docs.rs/fraktor-remote-adaptor-std/latest/fraktor_remote_adaptor_std/) | `std` | `StdTcpListener`, `StdTcpConnection`, `StdRemoteClock` |
| `fraktor-remote-adaptor-tokio` | [crates.io](https://crates.io/crates/fraktor-remote-adaptor-tokio) · [docs.rs](https://docs.rs/fraktor-remote-adaptor-tokio/latest/fraktor_remote_adaptor_tokio/) | `std` + Tokio | `TokioTcpListener`, `TokioTcpConnection`, `TokioRemoteClock` |
| `fraktor-remote` | [crates.io](https://crates.io/crates/fraktor-remote) · [docs.rs](https://docs.rs/fraktor-remote/latest/fraktor_remote/) | `std` / Tokio | 既定で `StdRemoteBundle`、`tokio` で `TokioRemoteBundle` も提供 |

### 永続化

| クレート | リンク | 実行環境 | 公開 API |
| :--- | :--- | :--- | :--- |
| `fraktor-persistence-domain` | [crates.io](https://crates.io/crates/fraktor-persistence-domain) · [docs.rs](https://docs.rs/fraktor-persistence-domain/latest/fraktor_persistence_domain/) | `no_std` | `at_least_once_delivery`、`effector`（`EventsourcedMode`）、`event_sourcing`（`Recovery`、`SequenceNr`、`SnapshotSelectionCriteria`）、`journal`、`plugin_drain`、`slice`、`DurableStateRevision`、`QueryCursor`、`TimeUuid` |
| `fraktor-persistence-typed-domain` | [crates.io](https://crates.io/crates/fraktor-persistence-typed-domain) · [docs.rs](https://docs.rs/fraktor-persistence-typed-domain/latest/fraktor_persistence_typed_domain/) | `no_std` | `durable_state`、`effector`（`EffectorLifecycle`、`TypedStashOverflowStrategy`）、`event_sourcing`（`RetentionCriteria`）、`state_effector` |
| `fraktor-persistence-port` | [crates.io](https://crates.io/crates/fraktor-persistence-port) · [docs.rs](https://docs.rs/fraktor-persistence-port/latest/fraktor_persistence_port/) | `no_std` + `alloc` | `JournalPort`, `SnapshotStorePort`, `DurableStateStorePort`, `ReadJournalPort` |
| `fraktor-persistence-kernel` | [crates.io](https://crates.io/crates/fraktor-persistence-kernel) · [docs.rs](https://docs.rs/fraktor-persistence-kernel/latest/fraktor_persistence_kernel/) | `no_std` + `alloc` | `adapter`、`classic`、`delivery`、`durable_state`、`extension`（`DurableStateStoreRegistry`、`Persistence`、`PersistenceSetup`、`PluginSettings`）、`journal`、`lifecycle`、`permitter`、`replay`、`snapshot` |
| `fraktor-persistence-typed-kernel` | [crates.io](https://crates.io/crates/fraktor-persistence-typed-kernel) · [docs.rs](https://docs.rs/fraktor-persistence-typed-kernel/latest/fraktor_persistence_typed_kernel/) | `no_std` + `alloc` | `behavior`、`durable_state`、`signal`、`state`、`EventSourcedEffector`、`EventSourcedEffectorConfig` |
| `fraktor-persistence-adaptor-std` | [crates.io](https://crates.io/crates/fraktor-persistence-adaptor-std) · [docs.rs](https://docs.rs/fraktor-persistence-adaptor-std/latest/fraktor_persistence_adaptor_std/) | `std` | `driver`（`BlockingPortFuture`）、`storage`（`FileJournal`、`LocalSnapshotStore`、`FileDurableStateStore`） |
| `fraktor-persistence-adaptor-tokio` | [crates.io](https://crates.io/crates/fraktor-persistence-adaptor-tokio) · [docs.rs](https://docs.rs/fraktor-persistence-adaptor-tokio/latest/fraktor_persistence_adaptor_tokio/) | `std` + Tokio | `TokioPluginExecutor`、`TokioJournal`、`TokioSnapshotStore`、`TokioPortFuture` |
| `fraktor-persistence` | [crates.io](https://crates.io/crates/fraktor-persistence) · [docs.rs](https://docs.rs/fraktor-persistence/latest/fraktor_persistence/) | `std` / Tokio | `PersistenceBundle`（`file_persistence_setup`、`file_journal_plugin`、`local_snapshot_store_plugin`。`tokio` では `tokio_journal_plugin` と `tokio_snapshot_store_plugin` も提供） |
| `fraktor-persistence-typed` | [crates.io](https://crates.io/crates/fraktor-persistence-typed) · [docs.rs](https://docs.rs/fraktor-persistence-typed/latest/fraktor_persistence_typed/) | `std` 任意 | `PersistenceTypedBundle` |
| `fraktor-persistence-query` | [crates.io](https://crates.io/crates/fraktor-persistence-query) · [docs.rs](https://docs.rs/fraktor-persistence-query/latest/fraktor_persistence_query/) | `no_std` + `alloc` | `PersistenceQuery`、`ReadJournal`、`PortReadJournal`、`RegistryReadJournal`、`DurableStateStoreQuery`、`EventEnvelope`、`Offset`、`PersistenceId` |

#### Tokio を使う永続化プラグイン

1 以上のワーカースレッド数を指定して `TokioPluginExecutor` を作り、
`TokioJournal::owned_plugin_settings` と `TokioSnapshotStore::owned_plugin_settings` に参照を渡します。
アクターが新しい処理を受け付ける間は、この実行器を保持してください。
プラグインを生成するときと、呼び出しの中で `tokio::spawn`、`tokio::task::spawn_blocking`、
`Handle::current()` を使うときは、fraktor が所有するランタイムが使われます。
接続もこの環境で作成してください。アプリケーション側のランタイムに結び付いた接続は、
そのランタイムの停止後に使えなくなることがあります。

実行器を破棄すると、新しい呼び出しを断り、受け付けた処理の完了を別スレッドで待ちます。
終了を同期的に待つ場合は、ポートが返した処理を最後まで進めるか破棄してから、独立したスレッドで
`shutdown_and_wait()` を呼びます。完了しない処理があると待ち続けます。
`Handle` を渡す `new` と `plugin_settings` では、アプリケーションがランタイムを停止します。
最後の処理が終わるまでランタイムを保持してください。

### 設定

`fraktor-config-*` クレートは [config-rs](https://github.com/fraktor-io/config-rs) で開発しており、crates.io から取得します。

| クレート | リンク | 実行環境 | 公開 API |
| :--- | :--- | :--- | :--- |
| `fraktor-config-port` | [crates.io](https://crates.io/crates/fraktor-config-port) · [docs.rs](https://docs.rs/fraktor-config-port/latest/fraktor_config_port/) | `no_std` + `alloc` | `ConfigSource`、`EnvError`、`EnvProvider`、`IncludeError`、`IncludeKind`、`IncludeOutcome`、`IncludeRequest`、`IncludeResolver`、`SourceSyntax` |
| `fraktor-config-domain` | [crates.io](https://crates.io/crates/fraktor-config-domain) · [docs.rs](https://docs.rs/fraktor-config-domain/latest/fraktor_config_domain/) | `no_std` | `concat`、`env`、`include`、`literal`、`merge`、`resolve`、`text`、`units` |
| `fraktor-config-kernel` | [crates.io](https://crates.io/crates/fraktor-config-kernel) · [docs.rs](https://docs.rs/fraktor-config-kernel/latest/fraktor_config_kernel/) | `no_std` + `alloc` | `Config`、`ConfigError`、`include`、`render`、`resolve`、`value` |

### コーディネーション・クラスタードメイン

| クレート | リンク | 実行環境 | 公開 API |
| :--- | :--- | :--- | :--- |
| `fraktor-coordination-domain` | [crates.io](https://crates.io/crates/fraktor-coordination-domain) · [docs.rs](https://docs.rs/fraktor-coordination-domain/latest/fraktor_coordination_domain/) | `no_std` | `LeaseHolder`、`can_acquire`、`holds_lease`、`heartbeat_interval` |
| `fraktor-coordination` | [crates.io](https://crates.io/crates/fraktor-coordination) · [docs.rs](https://docs.rs/fraktor-coordination/latest/fraktor_coordination/) | `no_std` + `alloc` | `lease` |
| `fraktor-cluster-domain` | 未公開 | `no_std` | `app_version`、`member` |
| `fraktor-cluster-sharding-domain` | 未公開 | `no_std` | `allocation`、`coordinator`、`entity` |
| `fraktor-distributed-data-domain` | 未公開 | `no_std` | `lww_register`、`pruning_state`、`version_vector`、`majority_size` |

### エッジ

| クレート | リンク | 実行環境 | 公開 API |
| :--- | :--- | :--- | :--- |
| `fraktor-edge-port` | [crates.io](https://crates.io/crates/fraktor-edge-port) · [docs.rs](https://docs.rs/fraktor-edge-port/latest/fraktor_edge_port/) | `no_std` + `alloc` | `EdgeLinkPort`、`EdgeCodecPort`、`EdgeClockPort`、`EdgeTimerPort`、`frame` |
| `fraktor-edge-domain` | [crates.io](https://crates.io/crates/fraktor-edge-domain) · [docs.rs](https://docs.rs/fraktor-edge-domain/latest/fraktor_edge_domain/) | `no_std` | `EdgeProfile`、`EdgeCreditBudget`、`EdgeReconnectBackoff`、`offline`、`sequence`、`session`、`wire` |
| `fraktor-edge-kernel` | [crates.io](https://crates.io/crates/fraktor-edge-kernel) · [docs.rs](https://docs.rs/fraktor-edge-kernel/latest/fraktor_edge_kernel/) | `no_std` + `alloc` | `EdgeClientBridge`、`EdgeGatewayProxy`、`message`、`wire` |
| `fraktor-edge-adaptor-tokio` | [crates.io](https://crates.io/crates/fraktor-edge-adaptor-tokio) · [docs.rs](https://docs.rs/fraktor-edge-adaptor-tokio/latest/fraktor_edge_adaptor_tokio/) | `std` + Tokio | `hub`、`TokioEdgeGateway` |
| `fraktor-edge` | [crates.io](https://crates.io/crates/fraktor-edge) · [docs.rs](https://docs.rs/fraktor-edge/latest/fraktor_edge/) | `no_std` | `EdgeConfig`（`client` と `gateway` の feature で入口を追加） |

### テストキット

| クレート | リンク | `std` | 主な公開モジュール |
| :--- | :--- | :--- | :--- |
| `fraktor-testkit-typed` | [crates.io](https://crates.io/crates/fraktor-testkit-typed) · [docs.rs](https://docs.rs/fraktor-testkit-typed/latest/fraktor_testkit_typed/) | `std` | `actor_test_kit`、`behavior_test_kit`、`logging_test_kit`、`test_probe`、`TestKitSettings` |
| `fraktor-testkit` | [crates.io](https://crates.io/crates/fraktor-testkit) · [docs.rs](https://docs.rs/fraktor-testkit/latest/fraktor_testkit/) | `std` | `fraktorspec`、`test_kit`、`test_actor_ref`、`test_fsm_ref`、`event_filter`、`manual_scheduler`、`DefaultTimeout`、`ImplicitSender` |
| `fraktor-stream-testkit` | [crates.io](https://crates.io/crates/fraktor-stream-testkit) · [docs.rs](https://docs.rs/fraktor-stream-testkit/latest/fraktor_stream_testkit/) | `std` | `testkit`（`TestSubscriber`、`TestPublisher`、`TestSink`、`GraphSourceProbe`） |
| `fraktor-remote-testkit` | [crates.io](https://crates.io/crates/fraktor-remote-testkit) · [docs.rs](https://docs.rs/fraktor-remote-testkit/latest/fraktor_remote_testkit/) | `std` | `FakeClock`、`FakeTimer`、`FakeTransport` |
| `fraktor-persistence-testkit` | [crates.io](https://crates.io/crates/fraktor-persistence-testkit) · [docs.rs](https://docs.rs/fraktor-persistence-testkit/latest/fraktor_persistence_testkit/) | `std` | `memory`、`fault` |
| `fraktor-persistence-tck` | [crates.io](https://crates.io/crates/fraktor-persistence-tck) · [docs.rs](https://docs.rs/fraktor-persistence-tck/latest/fraktor_persistence_tck/) | `std` | `JournalTck`、`SnapshotStoreTck`、`DurableStateStoreTck`、`TckMode`、`drive_port_future`、`file_dispatcher` |
| `fraktor-testkit-itf`（`tools/`） | 未公開 | `std` | `cache`、`replay` |
| `fraktor-testkit-pbt`（`tools/`） | 未公開 | `std` | `boundary`、`corpus`、`rng`、`runner`、`shrink` |

## 関連ページ

- [はじめに](getting-started.ja.md)
- [コンセプト](concepts.ja.md)
- [ガイド](guides.ja.md)
- [サンプル](examples.ja.md)
