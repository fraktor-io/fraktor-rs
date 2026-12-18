# API リファレンス

[English](api-reference.md) | 日本語

このページでは、ワークスペース内の各クレート、`no_std` 対応状況、主要な公開モジュールを一覧で示します。

## Rustdoc

リポジトリのルートで次のコマンドを実行すると、`fraktor_actor::adaptor` の `spawn_system`、`SpawnedActorSystem`、`TracingLogger` と、`fraktor_remote` の両方の通信バンドルが API ドキュメントに含まれます。

```sh
cargo doc --workspace --no-deps --features fraktor-actor/tokio,fraktor-actor/tracing,fraktor-remote/tokio --open
```

## インポート規約

リリース前の API 安定化期間中は、すべてのワークスペースクレートで `publish = false` を設定しています。便宜的な一括再エクスポートに頼らず、各型を定義元のクレートパスから直接インポートしてください。

- 型付きアクター: `fraktor_actor_typed::{actor_ref, actor_system, behavior, context, stash, timer, ...}`
- クラシックアクター: `fraktor_actor_kernel::kernel::actor::...`
- 標準ライブラリ / Tokio アダプター: `fraktor_actor::adaptor::...`、`fraktor_actor_adaptor_std::...`、`fraktor_actor_adaptor_tokio::...`
- ストリーム: `fraktor_stream_kernel::kernel::{attributes, boundary, dsl, error, materializer}` および `fraktor_stream::dsl`
- 型付きストリーム — `fraktor_stream_typed::{actor_flow, actor_sink, actor_source, materializer}`

## ワークスペースクレート一覧

### 型付きアクター層

| クレート | `no_std` | 主な公開モジュール |
| :--- | :--- | :--- |
| `fraktor-actor-typed` | 対応（`alloc`） | `actor_ref`、`actor_system`、`adapter`、`behavior`、`context`、`eventstream`、`extension`、`logging`、`pattern`、`props`、`pubsub`、`receptionist`、`routing`、`scheduler`、`spawn_protocol`、`stash`、`timer` |
| `fraktor-actor-typed-domain` | 対応（Cargo 依存なし、`alloc` 使用） | Lean 4 検証のために `fraktor-actor-typed` から抽出した純粋な判定ロジック |

### アクターコア・ポート層

| クレート | `no_std` | 主な公開モジュール |
| :--- | :--- | :--- |
| `fraktor-actor-port` | 対応（`alloc`） | `ExecutionHost`、`Clock`、`Transport`、`TaskSpawner`、`ThreadFactory`、`DispatcherExecutor`、`DeadlineTimer`、`dns`、`id`、`scheduler`、`supervision`、`sync` |
| `fraktor-actor-kernel` | 対応（`alloc`） | `kernel`（クラシック `actor`、`executor`、`message`、`actor::scheduler`、`sync` ほか） |
| `fraktor-actor-kernel-domain` | 対応（Cargo 依存なし、`alloc` 使用） | Lean 4 検証のために `fraktor-actor-kernel` から抽出した純粋ドメインモデルと判定ロジック |

### アクターアダプター・バンドル

| クレート | `std` / ランタイム | 役割 |
| :--- | :--- | :--- |
| `fraktor-actor` | 選択可（既定 `std`、`tokio` と `tracing` は任意） | `adaptor` モジュールを公開し、`ExecutionHost` を 1 つだけリンクするバンドル（`links = "fraktor_actor_execution_host"`） |
| `fraktor-actor-adaptor-std` | `std` | 標準ライブラリ向けのポート実装（`StdExecutionHost`、`SystemClock`、`ChannelBoundary`） |
| `fraktor-actor-adaptor-tokio` | Tokio | Tokio ランタイム統合（`TokioClock`, `TokioSpawner`, `TokioChannel`） |

### ストリーム層

| クレート | `no_std` / ランタイム | 主な公開モジュール・役割 |
| :--- | :--- | :--- |
| `fraktor-stream-port` | 対応（Cargo 依存なし、`alloc` 使用） | `fraktor-stream-kernel` とホスト IO・コーデックを結ぶポートトレイト |
| `fraktor-stream-typed` | 対応 (`alloc`) | `actor_flow`, `actor_sink`, `actor_source`, `materializer` |
| `fraktor-stream-kernel-domain` | 対応（依存ゼロ） | Lean 4 検証のために抽出した純粋値オブジェクトと判定ロジック |
| `fraktor-stream-kernel` | 対応（`alloc`） | `kernel`（`attributes`、`boundary`、`dsl`、`error`、`materializer`）、`async_map`、`async_time` |
| `fraktor-stream-adaptor-std` | `std` | `fraktor-stream-port` を実装する標準ライブラリ IO アダプター |
| `fraktor-stream-adaptor-deflate` | `no_std` + `alloc` | `fraktor-stream-port` を実装する Deflate コーデックアダプター |
| `fraktor-stream-adaptor-zstd` | `std` | `fraktor-stream-port` を実装する Zstd コーデックアダプター |
| `fraktor-stream` | `std` | 標準アダプターを接続した `dsl` を提供するストリームバンドル |

### リモート層

| クレート | 実行環境 | 公開 API |
| :--- | :--- | :--- |
| `fraktor-remote-port` | `no_std` | Artery リモートトランスポート向けのポートトレイト |
| `fraktor-remote-kernel-domain` | `no_std` | Lean 4 検証のために抽出した純粋プロトコル判定 |
| `fraktor-remote-kernel` | `no_std` + `alloc`（`std` は任意） | `kernel`（TCP フレーミング、エンベロープヘッダ、ハンドシェイク、圧縮テーブルの sans-IO 状態機械） |
| `fraktor-remote-adaptor-std` | `std` | `StdTcpListener`, `StdTcpConnection`, `StdRemoteClock`, `StdRemoteTimer` |
| `fraktor-remote-adaptor-tokio` | `std` + Tokio | `TokioTcpListener`, `TokioTcpConnection`, `TokioRemoteClock`, `TokioRemoteTimer` |
| `fraktor-remote` | `std` / Tokio | 既定で `StdRemoteBundle`、`tokio` で `TokioRemoteBundle` も提供 |

### 永続化

| クレート | 実行環境 | 公開 API |
| :--- | :--- | :--- |
| `fraktor-persistence-domain` | `no_std` | イベントソーシング、少なくとも 1 回の配信、`DurableStateRevision` |
| `fraktor-persistence-port` | `no_std` + `alloc` | `JournalPort`, `SnapshotStorePort`, `DurableStateStorePort`, `ReadJournalPort` |

### テストキット

| クレート | `std` | 主な公開モジュール |
| :--- | :--- | :--- |
| `fraktor-testkit-typed` | `std` | `actor_test_kit`、`behavior_test_kit`、`logging_test_kit`、`test_probe`、`TestKitSettings` |
| `fraktor-testkit` | `std` | `fraktorspec`、`test_kit`、`test_actor_ref`、`test_fsm_ref`、`event_filter`、`manual_scheduler`、`default_timeout`、`implicit_sender` |
| `fraktor-stream-testkit` | `std` | `testkit`（`TestSubscriber`、`TestPublisher`、`TestSink`、`GraphSourceProbe`） |
| `fraktor-remote-testkit` | `std` | `FakeClock`、`FakeTimer`、`FakeTransport` |

## 関連ページ

- [はじめに](getting-started.ja.md)
- [コンセプト](concepts.ja.md)
- [ガイド](guides.ja.md)
- [サンプル](examples.ja.md)
