# 概要

[English](overview.md) | 日本語

`fraktor-rs` は [Apache Pekko](https://pekko.apache.org/) v2.0.0 のクリーンルーム Rust 移植です。`no_std` のコアはクラシックアクターと型付きアクター、リアクティブストリーム、Artery プロトコル、永続化、HOCON 設定、エッジゲートウェイのセッションを扱います。

> **開発状況:** `fraktor-rs` は開発中で、1.0 までは API が変わることがあります。ライブラリクレートは `0.4.0` から [crates.io](https://crates.io/search?q=fraktor-) で公開しています。`cluster`・`cluster-sharding`・`distributed-data` のドメイン専用クレートは、現在も `publish = false` です。

ワークスペースには、`crates/<group>/<role>` に置いた 53 個のライブラリクレートがあります（たとえば `fraktor-actor-kernel` は `crates/actor/kernel` にあります）。ほかに、`examples/` の `fraktor-examples` と、`tools/` にあるテスト支援クレート `fraktor-testkit-itf`・`fraktor-testkit-pbt` を含みます。

グループごとの成熟度は[クレートの状況一覧](crate-status-matrix.ja.md)で確認できます。

## 主な目標

### `no_std` を前提としたランタイム

アクター・ストリーム・リモートの各カーネルは、Rust 標準ライブラリや非同期ランタイムを直接呼び出しません。ワークスペース内の依存先は、`*-port` クレートのトレイト境界、外部依存を持たない `*-domain` クレート、下位のカーネル（ストリームカーネルはアクターカーネルの上に載ります）に限られます。`core` と `alloc` 以外の外部依存は、`linkme`、`portable-atomic`、`spin`、`critical-section` などの小さな `no_std` クレートです。そのため、同じカーネルコードが標準ライブラリ環境だけでなく `thumbv7em-none-eabihf` のような組み込みターゲットでもビルドできます。

### Apache Pekko v2.0.0 との互換性

実行時の振る舞いは Apache Pekko v2.0.0（Akka 由来）に合わせます。実装に先立って上流のテスト仕様を移植し、既定の振る舞いが Pekko と一致することを確かめます。Rust や `no_std` の制約により異なる設計を選ぶ箇所は、理由とともに明示的に記録します。互換性の方針と記録の仕組みは [Pekko との違い](pekko-differences.ja.md) を参照してください。

### 形式検証との組み合わせ

`fraktor-rs` では、Rust 実装に次の 3 つの検証層を組み合わせています。

- **Quint 仕様（`.qnt`）**: アクターのライフサイクル、スーパービジョン、ストリームのバックプレッシャー、リモート接続のハンドシェイクを状態機械として記述します。
- **モデルベーステスト（MBT）**: Quint が生成したトレースを Rust ランタイム上で直接再生し、壊れた遷移を検出できることを確認するネガティブコントロールと併用します。
- **Aeneas 経由の Lean 4 証明**: 外部依存を持たない `*-domain` クレートから純粋なドメインモデルと判定関数を抽出し、Lean 4 で性質を証明します。

## ワークスペースのクレート構成

ワークスペースはサブシステムと層ごとにクレートを分けています。層どうしの依存方向は [アーキテクチャ](architecture.ja.md) で説明します。

「リンク」列から、公開済みの各クレートの crates.io のページと、docs.rs にある最新リリースの API ドキュメントを開けます。`publish = false` のクレートは「未公開」としています。

### アクターサブシステム

| クレート | リンク | 役割 | 実行環境 |
|:---|:---|:---|:---|
| `fraktor-actor-port` | [crates.io](https://crates.io/crates/fraktor-actor-port) · [docs.rs](https://docs.rs/fraktor-actor-port/latest/fraktor_actor_port/) | 実行ホスト、時計、スポーナー、ログなどのポートトレイト | `no_std` |
| `fraktor-actor-domain` | [crates.io](https://crates.io/crates/fraktor-actor-domain) · [docs.rs](https://docs.rs/fraktor-actor-domain/latest/fraktor_actor_domain/) | Lean 4 検証向けの純粋なアクタードメイン型と判定ロジック | `no_std` |
| `fraktor-actor-kernel` | [crates.io](https://crates.io/crates/fraktor-actor-kernel) · [docs.rs](https://docs.rs/fraktor-actor-kernel/latest/fraktor_actor_kernel/) | `fraktor-actor-port` に対して実装されたクラシックアクターカーネル | `no_std` + `alloc` |
| `fraktor-actor-typed-domain` | [crates.io](https://crates.io/crates/fraktor-actor-typed-domain) · [docs.rs](https://docs.rs/fraktor-actor-typed-domain/latest/fraktor_actor_typed_domain/) | Lean 4 検証向けの純粋な型付きアクター判定ロジック | `no_std` |
| `fraktor-actor-typed-kernel` | [crates.io](https://crates.io/crates/fraktor-actor-typed-kernel) · [docs.rs](https://docs.rs/fraktor-actor-typed-kernel/latest/fraktor_actor_typed_kernel/) | 型付きアクター API（`Behavior<T>`、`Behaviors`、`ActorRef<T>`、`ActorContext`、タイマー、スタッシュ） | `no_std` + `alloc` |
| `fraktor-actor-adaptor-std` | [crates.io](https://crates.io/crates/fraktor-actor-adaptor-std) · [docs.rs](https://docs.rs/fraktor-actor-adaptor-std/latest/fraktor_actor_adaptor_std/) | 標準ライブラリによる `fraktor-actor-port` 実装 | `std` |
| `fraktor-actor-adaptor-tokio` | [crates.io](https://crates.io/crates/fraktor-actor-adaptor-tokio) · [docs.rs](https://docs.rs/fraktor-actor-adaptor-tokio/latest/fraktor_actor_adaptor_tokio/) | Tokio による `fraktor-actor-port` 実装 | `std` + Tokio |
| `fraktor-actor-adaptor-wasm` | [crates.io](https://crates.io/crates/fraktor-actor-adaptor-wasm) · [docs.rs](https://docs.rs/fraktor-actor-adaptor-wasm/latest/fraktor_actor_adaptor_wasm/) | ブラウザーや Node のイベントループで動くシングルスレッドの WebAssembly ホスト | スレッドなしの Wasm |
| `fraktor-actor-adaptor-embassy` | [crates.io](https://crates.io/crates/fraktor-actor-adaptor-embassy) · [docs.rs](https://docs.rs/fraktor-actor-adaptor-embassy/latest/fraktor_actor_adaptor_embassy/) | Cortex-M マイコン向けの Embassy シングルエグゼキューターホスト | `no_std` + `alloc` |
| `fraktor-actor` | [crates.io](https://crates.io/crates/fraktor-actor) · [docs.rs](https://docs.rs/fraktor-actor/latest/fraktor_actor/) | 実行ホストをリンクする公開バンドル（既定で `std`、任意で `tokio`・`tracing`・`wasm`・`embassy`） | `std` 任意 |
| `fraktor-actor-typed` | [crates.io](https://crates.io/crates/fraktor-actor-typed) · [docs.rs](https://docs.rs/fraktor-actor-typed/latest/fraktor_actor_typed/) | 型付きアプリケーション向けのバンドル。`fraktor-actor` をリンクし、`std` では `ActorSystem::create` がその既定のランタイムを使う | `std` 任意 |

### ストリームサブシステム

| クレート | リンク | 役割 | 実行環境 |
|:---|:---|:---|:---|
| `fraktor-stream-port` | [crates.io](https://crates.io/crates/fraktor-stream-port) · [docs.rs](https://docs.rs/fraktor-stream-port/latest/fraktor_stream_port/) | ストリームカーネルをコーデックやホスト I/O から切り離すポートトレイト | `no_std` |
| `fraktor-stream-domain` | [crates.io](https://crates.io/crates/fraktor-stream-domain) · [docs.rs](https://docs.rs/fraktor-stream-domain/latest/fraktor_stream_domain/) | Lean 4 検証向けの純粋な値オブジェクトと判定ロジック | `no_std` |
| `fraktor-stream-kernel` | [crates.io](https://crates.io/crates/fraktor-stream-kernel) · [docs.rs](https://docs.rs/fraktor-stream-kernel/latest/fraktor_stream_kernel/) | リアクティブストリーム実行カーネル（`Source`、`Flow`、`Sink`、`Graph`、マテリアライザー） | `no_std` + `alloc` |
| `fraktor-stream-adaptor-std` | [crates.io](https://crates.io/crates/fraktor-stream-adaptor-std) · [docs.rs](https://docs.rs/fraktor-stream-adaptor-std/latest/fraktor_stream_adaptor_std/) | 標準ライブラリによる `fraktor-stream-port` 実装 | `std` |
| `fraktor-stream-adaptor-tokio` | [crates.io](https://crates.io/crates/fraktor-stream-adaptor-tokio) · [docs.rs](https://docs.rs/fraktor-stream-adaptor-tokio/latest/fraktor_stream_adaptor_tokio/) | `fraktor-stream-port` を実装する Tokio TCP ストリームアダプター | `std` + Tokio |
| `fraktor-stream-adaptor-deflate` | [crates.io](https://crates.io/crates/fraktor-stream-adaptor-deflate) · [docs.rs](https://docs.rs/fraktor-stream-adaptor-deflate/latest/fraktor_stream_adaptor_deflate/) | `miniz_oxide` を使う deflate・gzip コーデックアダプター | `no_std` + `alloc` |
| `fraktor-stream-adaptor-zstd` | [crates.io](https://crates.io/crates/fraktor-stream-adaptor-zstd) · [docs.rs](https://docs.rs/fraktor-stream-adaptor-zstd/latest/fraktor_stream_adaptor_zstd/) | `zstd` を使う Zstandard コーデックアダプター | `std` |
| `fraktor-stream-typed-kernel` | [crates.io](https://crates.io/crates/fraktor-stream-typed-kernel) · [docs.rs](https://docs.rs/fraktor-stream-typed-kernel/latest/fraktor_stream_typed_kernel/) | 型付きアクターとストリームの連携（`ActorSource`、`ActorSink`、型付きマテリアライザー、型付き配送） | `no_std` + `alloc` |
| `fraktor-stream` | [crates.io](https://crates.io/crates/fraktor-stream) · [docs.rs](https://docs.rs/fraktor-stream/latest/fraktor_stream/) | ストリームカーネルとアダプターを束ねる公開バンドル | `std` |
| `fraktor-stream-typed` | [crates.io](https://crates.io/crates/fraktor-stream-typed) · [docs.rs](https://docs.rs/fraktor-stream-typed/latest/fraktor_stream_typed/) | `StreamTypedBundle`：型付きアクターシステムのストリーム設定とマテリアライザー | `std` |

### リモートサブシステム

| クレート | リンク | 役割 | 実行環境 |
|:---|:---|:---|:---|
| `fraktor-remote-port` | [crates.io](https://crates.io/crates/fraktor-remote-port) · [docs.rs](https://docs.rs/fraktor-remote-port/latest/fraktor_remote_port/) | 依存を持たない sans-IO リモート境界トレイト | `no_std` |
| `fraktor-remote-domain` | [crates.io](https://crates.io/crates/fraktor-remote-domain) · [docs.rs](https://docs.rs/fraktor-remote-domain/latest/fraktor_remote_domain/) | Lean 4 検証向けの純粋なリモートプロトコルモデルと判定ロジック | `no_std` |
| `fraktor-remote-kernel` | [crates.io](https://crates.io/crates/fraktor-remote-kernel) · [docs.rs](https://docs.rs/fraktor-remote-kernel/latest/fraktor_remote_kernel/) | Artery 方式のリモートプロトコルカーネル | `no_std` + `alloc` |
| `fraktor-remote-adaptor-std` | [crates.io](https://crates.io/crates/fraktor-remote-adaptor-std) · [docs.rs](https://docs.rs/fraktor-remote-adaptor-std/latest/fraktor_remote_adaptor_std/) | TCP、時計、タイマー、フライトレコーダー | `std` |
| `fraktor-remote-adaptor-tokio` | [crates.io](https://crates.io/crates/fraktor-remote-adaptor-tokio) · [docs.rs](https://docs.rs/fraktor-remote-adaptor-tokio/latest/fraktor_remote_adaptor_tokio/) | 非同期 TCP、時計、タイマー | `std` + Tokio |
| `fraktor-remote` | [crates.io](https://crates.io/crates/fraktor-remote) · [docs.rs](https://docs.rs/fraktor-remote/latest/fraktor_remote/) | 既定で `StdRemoteBundle`、`tokio` で `TokioRemoteBundle` も提供 | `std` / Tokio |

### 永続化

| クレート | リンク | 役割 | 実行環境 |
|:---|:---|:---|:---|
| `fraktor-persistence-domain` | [crates.io](https://crates.io/crates/fraktor-persistence-domain) · [docs.rs](https://docs.rs/fraktor-persistence-domain/latest/fraktor_persistence_domain/) | classic のイベントソーシング、少なくとも 1 回の配信、クエリのカーソル、`DurableStateRevision` | `no_std` |
| `fraktor-persistence-typed-domain` | [crates.io](https://crates.io/crates/fraktor-persistence-typed-domain) · [docs.rs](https://docs.rs/fraktor-persistence-typed-domain/latest/fraktor_persistence_typed_domain/) | 型付きの永続化の振る舞いが使うエフェクト、保持期間、失敗時のバックオフ、状態を保存するエフェクター | `no_std` |
| `fraktor-persistence-port` | [crates.io](https://crates.io/crates/fraktor-persistence-port) · [docs.rs](https://docs.rs/fraktor-persistence-port/latest/fraktor_persistence_port/) | ジャーナル、スナップショット、永続状態、クエリのプラグイン契約 | `no_std` + `alloc` |
| `fraktor-persistence-kernel` | [crates.io](https://crates.io/crates/fraktor-persistence-kernel) · [docs.rs](https://docs.rs/fraktor-persistence-kernel/latest/fraktor_persistence_kernel/) | 特定のエグゼキューターに依存しない、イベントソーシングの復旧、配信、永続状態の処理 | `no_std` + `alloc` |
| `fraktor-persistence-typed-kernel` | [crates.io](https://crates.io/crates/fraktor-persistence-typed-kernel) · [docs.rs](https://docs.rs/fraktor-persistence-typed-kernel/latest/fraktor_persistence_typed_kernel/) | 型付きのイベントソーシングと永続状態のビヘイビア（`EventSourcedEffector`、`behavior`、`durable_state`、`signal`） | `no_std` + `alloc` |
| `fraktor-persistence-adaptor-std` | [crates.io](https://crates.io/crates/fraktor-persistence-adaptor-std) · [docs.rs](https://docs.rs/fraktor-persistence-adaptor-std/latest/fraktor_persistence_adaptor_std/) | ブロッキング I/O の橋渡しと、ファイルに保存するジャーナル・スナップショット・永続状態ストア | `std` |
| `fraktor-persistence-adaptor-tokio` | [crates.io](https://crates.io/crates/fraktor-persistence-adaptor-tokio) · [docs.rs](https://docs.rs/fraktor-persistence-adaptor-tokio/latest/fraktor_persistence_adaptor_tokio/) | Tokio を使うジャーナルとスナップショットストアのプラグインを、Tokio ランタイムのコンテキスト内で動かすアダプター | `std` + Tokio |
| `fraktor-persistence` | [crates.io](https://crates.io/crates/fraktor-persistence) · [docs.rs](https://docs.rs/fraktor-persistence/latest/fraktor_persistence/) | `PersistenceBundle`：既定でファイル保存のプラグイン設定、`tokio` で Tokio を使うプラグイン設定も提供 | `std` / Tokio |
| `fraktor-persistence-typed` | [crates.io](https://crates.io/crates/fraktor-persistence-typed) · [docs.rs](https://docs.rs/fraktor-persistence-typed/latest/fraktor_persistence_typed/) | `PersistenceTypedBundle`：型付き永続化ビヘイビア向けにジャーナルとスナップショットプラグインを接続 | `std` 任意 |
| `fraktor-persistence-query` | [crates.io](https://crates.io/crates/fraktor-persistence-query) · [docs.rs](https://docs.rs/fraktor-persistence-query/latest/fraktor_persistence_query/) | `PersistenceQuery`、`ReadJournal`、`DurableStateStoreQuery`、`EventEnvelope` のクエリ API | `no_std` + `alloc` |

### 設定

`fraktor-config-*` クレートは [config-rs](https://github.com/fraktor-io/config-rs) で開発しており、crates.io から取得します。

| クレート | リンク | 役割 | 実行環境 |
|:---|:---|:---|:---|
| `fraktor-config-port` | [crates.io](https://crates.io/crates/fraktor-config-port) · [docs.rs](https://docs.rs/fraktor-config-port/latest/fraktor_config_port/) | include 解決（`IncludeResolver`）と環境変数読み取り（`EnvProvider`）のポートトレイト | `no_std` + `alloc` |
| `fraktor-config-domain` | [crates.io](https://crates.io/crates/fraktor-config-domain) · [docs.rs](https://docs.rs/fraktor-config-domain/latest/fraktor_config_domain/) | HOCON のリテラル・パス・include・マージ・解決の値オブジェクトと判定ロジック | `no_std` |
| `fraktor-config-kernel` | [crates.io](https://crates.io/crates/fraktor-config-kernel) · [docs.rs](https://docs.rs/fraktor-config-kernel/latest/fraktor_config_kernel/) | HOCON と JSON のパーサー、解決器、レンダラー、パス指定の型付き読み取り | `no_std` + `alloc` |

### コーディネーション・クラスタードメイン

| クレート | リンク | 役割 | 実行環境 |
|:---|:---|:---|:---|
| `fraktor-coordination-domain` | [crates.io](https://crates.io/crates/fraktor-coordination-domain) · [docs.rs](https://docs.rs/fraktor-coordination-domain/latest/fraktor_coordination_domain/) | Lean 4 検証向けの純粋なリース所有権・ハートビート判定ルール | `no_std` |
| `fraktor-coordination` | [crates.io](https://crates.io/crates/fraktor-coordination) · [docs.rs](https://docs.rs/fraktor-coordination/latest/fraktor_coordination/) | `Lease` と `LeaseProvider` のコーディネーション API | `no_std` + `alloc` |
| `fraktor-cluster-domain` | 未公開 | Lean 4 検証向けの純粋なクラスターメンバーシップと `AppVersion` ドメイン型 | `no_std` |
| `fraktor-cluster-sharding-domain` | 未公開 | Lean 4 検証向けの純粋なシャーディングエンティティ・コーディネーター・割り当てルール | `no_std` |
| `fraktor-distributed-data-domain` | 未公開 | Lean 4 検証向けの純粋な CRDT（`LwwRegister`、`VersionVector`、`PruningState`、過半数判定）モデル | `no_std` |

### エッジ

| クレート | リンク | 役割 | 実行環境 |
|:---|:---|:---|:---|
| `fraktor-edge-port` | [crates.io](https://crates.io/crates/fraktor-edge-port) · [docs.rs](https://docs.rs/fraktor-edge-port/latest/fraktor_edge_port/) | リンク、コーデック、時計、タイマーのポートトレイトと、通信フレームの型 | `no_std` + `alloc` |
| `fraktor-edge-domain` | [crates.io](https://crates.io/crates/fraktor-edge-domain) · [docs.rs](https://docs.rs/fraktor-edge-domain/latest/fraktor_edge_domain/) | セッション、シーケンス、クレジット、オフラインキューの判定ロジック | `no_std` |
| `fraktor-edge-kernel` | [crates.io](https://crates.io/crates/fraktor-edge-kernel) · [docs.rs](https://docs.rs/fraktor-edge-kernel/latest/fraktor_edge_kernel/) | I/O を持たない `EdgeClientBridge` と `EdgeGatewayProxy`、フレームのバイト形式 | `no_std` + `alloc` |
| `fraktor-edge-adaptor-tokio` | [crates.io](https://crates.io/crates/fraktor-edge-adaptor-tokio) · [docs.rs](https://docs.rs/fraktor-edge-adaptor-tokio/latest/fraktor_edge_adaptor_tokio/) | Tokio TCP ハブと `TokioEdgeGateway` アダプター | `std` + Tokio |
| `fraktor-edge` | [crates.io](https://crates.io/crates/fraktor-edge) · [docs.rs](https://docs.rs/fraktor-edge/latest/fraktor_edge/) | `EdgeConfig` から `client` と `gateway` の入口を作るバンドル | `no_std` |

### テストキット

| クレート | リンク | 役割 | 実行環境 |
|:---|:---|:---|:---|
| `fraktor-testkit` | [crates.io](https://crates.io/crates/fraktor-testkit) · [docs.rs](https://docs.rs/fraktor-testkit/latest/fraktor_testkit/) | クラシックアクターカーネル向けのテストアクターとプローブ | `std` |
| `fraktor-testkit-typed` | [crates.io](https://crates.io/crates/fraktor-testkit-typed) · [docs.rs](https://docs.rs/fraktor-testkit-typed/latest/fraktor_testkit_typed/) | `BehaviorTestKit`、`ActorTestKit`、`TestProbe`、`LoggingTestKit` | `std` |
| `fraktor-stream-testkit` | [crates.io](https://crates.io/crates/fraktor-stream-testkit) · [docs.rs](https://docs.rs/fraktor-stream-testkit/latest/fraktor_stream_testkit/) | `TestSubscriber`、`TestPublisher`、`TestSink` のストリームプローブ | `std` |
| `fraktor-remote-testkit` | [crates.io](https://crates.io/crates/fraktor-remote-testkit) · [docs.rs](https://docs.rs/fraktor-remote-testkit/latest/fraktor_remote_testkit/) | `FakeClock`、`FakeTimer`、`FakeTransport` | `std` |
| `fraktor-persistence-testkit` | [crates.io](https://crates.io/crates/fraktor-persistence-testkit) · [docs.rs](https://docs.rs/fraktor-persistence-testkit/latest/fraktor_persistence_testkit/) | 永続アクターのテストに使うインメモリのプラグインと障害の注入 | `std` |
| `fraktor-persistence-tck` | [crates.io](https://crates.io/crates/fraktor-persistence-tck) · [docs.rs](https://docs.rs/fraktor-persistence-tck/latest/fraktor_persistence_tck/) | 外部の永続化プラグイン向けの適合テスト（TCK） | `std` |

## 関連ページ

- [アーキテクチャ](architecture.ja.md) — 層別クレート設計、依存方向、`no_std` 境界。
- [Pekko との違い](pekko-differences.ja.md) — 互換性の方針、Rust 向けの適応、差異の管理方法。
- [用語集](glossary.ja.md) — アクター・ストリーム・リモート・永続化に関する基本用語。
