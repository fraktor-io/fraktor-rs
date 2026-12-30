# 概要

[English](overview.md) | 日本語

`fraktor-rs` は [Apache Pekko](https://pekko.apache.org/) v2.0.0 のクリーンルーム Rust 移植です。`no_std` のコアはクラシックアクターと型付きアクター、リアクティブストリーム、Artery プロトコル、永続化、HOCON 設定、エッジゲートウェイのセッションを扱います。

> **開発状況:** `fraktor-rs` は開発中です。ワークスペースの各クレートは現在 `publish = false` であり、crates.io には公開していません。

ワークスペースには、`crates/<group>/<role>` に置いた 55 個のライブラリクレートがあります（たとえば `fraktor-actor-kernel` は `crates/actor/kernel` にあります）。ほかに、`examples/` の `fraktor-examples` と、`tools/` にあるテスト支援クレート `fraktor-testkit-itf`・`fraktor-testkit-pbt` を含みます。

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

### アクターサブシステム

| クレート | 役割 | 実行環境 |
|:---|:---|:---|
| `fraktor-actor-port` | 実行ホスト、時計、スポーナー、ログなどのポートトレイト | `no_std` |
| `fraktor-actor-domain` | Lean 4 検証向けの純粋なアクタードメイン型と判定ロジック | `no_std` |
| `fraktor-actor-kernel` | `fraktor-actor-port` に対して実装されたクラシックアクターカーネル | `no_std` + `alloc` |
| `fraktor-actor-typed-domain` | Lean 4 検証向けの純粋な型付きアクター判定ロジック | `no_std` |
| `fraktor-actor-typed-kernel` | 型付きアクター API（`Behavior<T>`、`Behaviors`、`ActorRef<T>`、`ActorContext`、タイマー、スタッシュ） | `no_std` + `alloc` |
| `fraktor-actor-adaptor-std` | 標準ライブラリによる `fraktor-actor-port` 実装 | `std` |
| `fraktor-actor-adaptor-tokio` | Tokio による `fraktor-actor-port` 実装 | `std` + Tokio |
| `fraktor-actor-adaptor-wasm` | ブラウザーや Node のイベントループで動くシングルスレッドの WebAssembly ホスト | スレッドなしの Wasm |
| `fraktor-actor-adaptor-embassy` | Cortex-M マイコン向けの Embassy シングルエグゼキューターホスト | `no_std` + `alloc` |
| `fraktor-actor` | 実行ホストをリンクする公開バンドル（既定で `std`、任意で `tokio`・`tracing`・`wasm`・`embassy`） | `std` 任意 |
| `fraktor-actor-typed` | 型付きアプリケーション向けのバンドル。`fraktor-actor` をリンクし、`std` では `ActorSystem::create` がその既定のランタイムを使う | `std` 任意 |

### ストリームサブシステム

| クレート | 役割 | 実行環境 |
|:---|:---|:---|
| `fraktor-stream-port` | ストリームカーネルをコーデックやホスト I/O から切り離すポートトレイト | `no_std` |
| `fraktor-stream-domain` | Lean 4 検証向けの純粋な値オブジェクトと判定ロジック | `no_std` |
| `fraktor-stream-kernel` | リアクティブストリーム実行カーネル（`Source`、`Flow`、`Sink`、`Graph`、マテリアライザー） | `no_std` + `alloc` |
| `fraktor-stream-adaptor-std` | 標準ライブラリによる `fraktor-stream-port` 実装 | `std` |
| `fraktor-stream-adaptor-tokio` | `fraktor-stream-port` を実装する Tokio TCP ストリームアダプター | `std` + Tokio |
| `fraktor-stream-adaptor-deflate` | `miniz_oxide` を使う deflate・gzip コーデックアダプター | `no_std` + `alloc` |
| `fraktor-stream-adaptor-zstd` | `zstd` を使う Zstandard コーデックアダプター | `std` |
| `fraktor-stream-typed-kernel` | 型付きアクターとストリームの連携（`ActorSource`、`ActorSink`、型付きマテリアライザー、型付き配送） | `no_std` + `alloc` |
| `fraktor-stream` | ストリームカーネルとアダプターを束ねる公開バンドル | `std` |
| `fraktor-stream-typed` | `StreamTypedBundle`：型付きアクターシステムのストリーム設定とマテリアライザー | `std` |

### リモートサブシステム

| クレート | 役割 | 実行環境 |
|:---|:---|:---|
| `fraktor-remote-port` | 依存を持たない sans-IO リモート境界トレイト | `no_std` |
| `fraktor-remote-domain` | Lean 4 検証向けの純粋なリモートプロトコルモデルと判定ロジック | `no_std` |
| `fraktor-remote-kernel` | Artery 方式のリモートプロトコルカーネル | `no_std` + `alloc` |
| `fraktor-remote-adaptor-std` | TCP、時計、タイマー、フライトレコーダー | `std` |
| `fraktor-remote-adaptor-tokio` | 非同期 TCP、時計、タイマー | `std` + Tokio |
| `fraktor-remote` | 既定で `StdRemoteBundle`、`tokio` で `TokioRemoteBundle` も提供 | `std` / Tokio |

### 永続化

| クレート | 役割 | 実行環境 |
|:---|:---|:---|
| `fraktor-persistence-domain` | classic のイベントソーシング、少なくとも 1 回の配信、クエリのカーソル、`DurableStateRevision` | `no_std` |
| `fraktor-persistence-typed-domain` | 型付きの永続化の振る舞いが使うエフェクト、保持期間、失敗時のバックオフ、状態を保存するエフェクター | `no_std` |
| `fraktor-persistence-port` | ジャーナル、スナップショット、永続状態、クエリのプラグイン契約 | `no_std` + `alloc` |
| `fraktor-persistence-kernel` | 特定のエグゼキューターに依存しない、イベントソーシングの復旧、配信、永続状態の処理 | `no_std` + `alloc` |
| `fraktor-persistence-typed-kernel` | 型付きのイベントソーシングと永続状態のビヘイビア（`EventSourcedEffector`、`behavior`、`durable_state`、`signal`） | `no_std` + `alloc` |
| `fraktor-persistence-adaptor-std` | ブロッキング I/O の橋渡しと、ファイルに保存するジャーナル・スナップショット・永続状態ストア | `std` |
| `fraktor-persistence-adaptor-tokio` | Tokio を使うジャーナルとスナップショットストアのプラグインを、Tokio ランタイムのコンテキスト内で動かすアダプター | `std` + Tokio |
| `fraktor-persistence` | `PersistenceBundle`：既定でファイル保存のプラグイン設定、`tokio` で Tokio を使うプラグイン設定も提供 | `std` / Tokio |
| `fraktor-persistence-typed` | `PersistenceTypedBundle`：型付き永続化ビヘイビア向けにジャーナルとスナップショットプラグインを接続 | `std` 任意 |
| `fraktor-persistence-query` | `PersistenceQuery`、`ReadJournal`、`DurableStateStoreQuery`、`EventEnvelope` のクエリ API | `no_std` + `alloc` |

### 設定

`fraktor-config-*` クレートは [config-rs](https://github.com/fraktor-io/config-rs) で開発しており、crates.io から取得します。

| クレート | 役割 | 実行環境 |
|:---|:---|:---|
| `fraktor-config-port` | include 解決（`IncludeResolver`）と環境変数読み取り（`EnvProvider`）のポートトレイト | `no_std` + `alloc` |
| `fraktor-config-domain` | HOCON のリテラル・パス・include・マージ・解決の値オブジェクトと判定ロジック | `no_std` |
| `fraktor-config-kernel` | HOCON と JSON のパーサー、解決器、レンダラー、パス指定の型付き読み取り | `no_std` + `alloc` |

### コーディネーション・クラスタードメイン

| クレート | 役割 | 実行環境 |
|:---|:---|:---|
| `fraktor-coordination-domain` | Lean 4 検証向けの純粋なリース所有権・ハートビート判定ルール | `no_std` |
| `fraktor-coordination` | `Lease` と `LeaseProvider` のコーディネーション API | `no_std` + `alloc` |
| `fraktor-cluster-domain` | Lean 4 検証向けの純粋なクラスターメンバーシップと `AppVersion` ドメイン型 | `no_std` |
| `fraktor-cluster-sharding-domain` | Lean 4 検証向けの純粋なシャーディングエンティティ・コーディネーター・割り当てルール | `no_std` |
| `fraktor-distributed-data-domain` | Lean 4 検証向けの純粋な CRDT（`LwwRegister`、`VersionVector`、`PruningState`、過半数判定）モデル | `no_std` |

### エッジ

| クレート | 役割 | 実行環境 |
|:---|:---|:---|
| `fraktor-edge-port` | リンク、コーデック、時計、タイマーのポートトレイトと、通信フレームの型 | `no_std` + `alloc` |
| `fraktor-edge-domain` | セッション、シーケンス、クレジット、オフラインキューの判定ロジック | `no_std` |
| `fraktor-edge-kernel` | I/O を持たない `EdgeClientBridge` と `EdgeGatewayProxy`、フレームのバイト形式 | `no_std` + `alloc` |
| `fraktor-edge-adaptor-tokio` | Tokio TCP ハブと `TokioEdgeGateway` アダプター | `std` + Tokio |
| `fraktor-edge` | `EdgeConfig` から `client` と `gateway` の入口を作るバンドル | `no_std` |

### テストキット

| クレート | 役割 | 実行環境 |
|:---|:---|:---|
| `fraktor-testkit` | クラシックアクターカーネル向けのテストアクターとプローブ | `std` |
| `fraktor-testkit-typed` | `BehaviorTestKit`、`ActorTestKit`、`TestProbe`、`LoggingTestKit` | `std` |
| `fraktor-stream-testkit` | `TestSubscriber`、`TestPublisher`、`TestSink` のストリームプローブ | `std` |
| `fraktor-remote-testkit` | `FakeClock`、`FakeTimer`、`FakeTransport` | `std` |
| `fraktor-persistence-testkit` | 永続アクターのテストに使うインメモリのプラグインと障害の注入 | `std` |
| `fraktor-persistence-tck` | 外部の永続化プラグイン向けの適合テスト（TCK） | `std` |

## 関連ページ

- [アーキテクチャ](architecture.ja.md) — 層別クレート設計、依存方向、`no_std` 境界。
- [Pekko との違い](pekko-differences.ja.md) — 互換性の方針、Rust 向けの適応、差異の管理方法。
- [用語集](glossary.ja.md) — アクター・ストリーム・リモート・永続化に関する基本用語。
