# コンセプト

[English](concepts.md) | 日本語

このページでは、`fraktor-rs` の設計思想と主要なランタイム概念を説明します。

## 型優先のアクターモデル

アプリケーションコードの主軸は `fraktor-actor-typed-kernel` です。すべてのアクターは単一のメッセージ型 `T` を受け取る `Behavior<T>` で定義され、呼び出し側は型付きの `ActorRef<T>` を通じてメッセージを送ります。メッセージ型をコンパイル時に検査するため、未対応のメッセージ送信は実行時ではなくビルド時に検出できます。

状態遷移と初期化には `Behaviors` のコンストラクタ群を使います。

- `Behaviors::setup` は `ActorContext<T>` を受け取って子アクターの起動やメッセージアダプターの登録などを行い、初期ビヘイビアを返します。
- `Behaviors::receive` と `Behaviors::receive_message` はメッセージを受信し、次の `Behavior<T>`（`Behaviors::same()`、新しい状態を保持したビヘイビア、`Behaviors::stopped()`、`Behaviors::unhandled()`）を返します。
- `Behaviors::receive_signal` と `Behaviors::receive_with_signal` は、`Signal::PreRestart`、`Signal::PostStop`、`Signal::Terminated` などのライフサイクルシグナルを処理します。
- `Behaviors::try_receive_message` は `Result<Behavior<T>, ActorError>` を返すハンドラを受け付け、スーパービジョン戦略が型付きエラーに応答できるようにします。

`fraktor-actor-typed-kernel` の下層では、クラシックカーネル（`fraktor-actor-kernel`）がアクターセル、メールボックス、パス、ディスパッチャ、ライフサイクル遷移を管理します。必要に応じてクラシック層を直接扱うことも、型付きシステムから `ActorSystem::classic` で参照することもできます。

## アクター階層とスーパービジョン

`ActorSystem<T>` は、ルートの `Behavior<T>` を動かすユーザーガーディアンから始まります。各アクターは `ActorContext::spawn` や `ActorContext::spawn_anonymous` で子アクターを生成し、スーパービジョンツリーを構成します。

`fraktor-actor-typed-kernel` では、捕捉されないエラーが発生すると既定でそのアクターが停止します。想定される障害から回復させるには、ビヘイビアを `Behaviors::supervise` で包み、`SupervisorStrategy` を指定します。

- `SupervisorStrategy::restart()` はアクターを初期ビヘイビアへ再起動します（`with_limit` による回数制限や `restart_with_backoff` による指数バックオフも指定可能です）。
- `SupervisorStrategy::resume()` は現在の状態を保ったまま後続メッセージの処理を続けます。
- `SupervisorStrategy::stop()` はアクターを停止します。

既定では、型付きアクターの再起動時に子アクターも停止します。親の再起動をまたいで子アクターを維持したい場合は、再起動戦略に `with_stop_children(false)` を指定します。子アクターの終了は `ctx.watch(&child)`（`Signal::Terminated` を受信）または `ctx.watch_with(&child, custom_message)` で監視します。

## Port & Adaptor と `no_std` カーネル

アクターとストリームのカーネル群（`fraktor-actor-kernel`、`fraktor-actor-typed-kernel`、`fraktor-stream-kernel`）は `#![no_std]` クレートであり、`alloc` と対応するポートクレート（`fraktor-actor-port`、`fraktor-stream-port`）を使います。`std` や非同期ランタイムを直接呼び出すことはありません。

この分離により、標準ライブラリ環境、Tokio アプリケーション、WebAssembly、`thumbv7em-none-eabihf` のようなベアメタル組み込みターゲットの間で同一のカーネルコードを共有できます。どの実行環境でも統一された `ActorSystem::create` または `ActorSystem::create_with_setup` API でシステムを起動し、`Setup` でランタイムを選択します。

- `fraktor-actor-port` は `ExecutionHost`、`Clock`、`TaskSpawner`、`ThreadSpawner`、`DispatcherExecutor` などの環境トレイトを定義します。
- `fraktor-actor-adaptor-std` は標準ライブラリ上の実装（`StdExecutionHost`、`SystemClock`、`ChannelBoundary`）を提供します。既定の `std` フィーチャ付きで `fraktor-actor`（または `fraktor-actor-typed`）をリンクすると `StdRuntimeSetup` が `DEFAULT_RUNTIMES` に登録され、`ActorSystem::create` が手動駆動不要のフォークジョインプールで動きます。決定論的な手動駆動には `ManualRuntimeSetup` を使います。
- `fraktor-actor-adaptor-tokio` は `TokioRuntimeSetup` を通じて Tokio と統合し（`TokioClock`、`TokioSpawner`、`TokioChannel`）、Tokio ワーカー上（単一ワーカー構成ではランタイムに入った専用スレッド上）でアクターを実行します。
- `fraktor-actor-adaptor-wasm` は `WasmRuntimeSetup` と、`SystemDriver` に基づく弱参照の `WasmPump` を使って、ブラウザーや Node のシングルスレッドのイベントループでアクターを動かします。
- `fraktor-actor-adaptor-embassy` は `EmbassyRuntimeSetup` と、`SystemDriver` に基づく弱参照の `EmbassyPump` を使って、Cortex-M マイコン向けの Embassy エグゼキューターでアクターを動かします。
- `BoundaryRuntimeSetup`（`fraktor_actor_kernel::kernel::runtime_setup`）を使うと、独自の `ShardBoundary` も同じ `ActorSystem::create_with_setup` の起動経路に組み込めます。
- `fraktor-actor` は `links = "fraktor_actor_execution_host"` を宣言します。Cargo は同じ依存グラフ内で同じ値を宣言するパッケージの重複を拒否します。キーを省略した実装は検出できません。このリポジトリでは、テスト以外でホストのシンボルを定義するパッケージがこのキーを宣言しているかを `scripts/check_execution_host_definers.py` で検査します。

## リアクティブストリームとバックプレッシャ

`fraktor-stream-kernel` は Apache Pekko Streams に準拠した `no_std` リアクティブストリームランタイムです。パイプラインは次の 3 要素を組み合わせて構築します。

- `Source` は下流へ要素を供給します。
- `Flow` は上流入力と下流出力の間で要素を変換します。
- `Sink` は要素を消費し、マテリアライズされた値を返します。

`Source` と `Sink`（必要に応じて 1 つ以上の `Flow` を経由）を接続すると `RunnableGraph` になります。`graph.run(&materializer)` または `source.run_with(&sink, &materializer)` を呼ぶと、マテリアライザーの `StreamSupervisor` の下でアクターが起動し、ステージを実行します。スーパーバイザーがない場合、どちらもエラーを返します。`async_boundary()` を使うと、グラフの一部を別のアクターで実行できます。

`Subscriber` は `on_subscribe` で `Subscription` を受け取ります。`Subscription::request(n)` を呼ぶと、追加で最大 `n` 件の要素を受け取れます。この仕組みで配送件数を制限しても、メモリ使用量に上限が付くわけではありません。非同期境界は、購読者が要素を要求する前に入力バッファの分だけ先に要求します。

`StreamMaterializer::shutdown` は実行中のストリームを中断し、新たなマテリアライズを拒否します。購読中のサブスクライバーには `AbruptTerminationError` が届くことがあります。すべての要素が必要な場合は、ストリームの完了を待ってからマテリアライザを終了してください。

型付きアクターでは、`fraktor-stream-typed-kernel` の `ActorSource` と `ActorSink` でメッセージとストリームをつなぎます。各入力に対する応答が必要なステージでは `ActorFlow::ask` を使います。

## Apache Pekko v2.0.0 互換性と形式検証

`fraktor-rs` は Apache Pekko v2.0.0 の挙動をクリーンルームの Apache-2.0 実装として再現しています。既知の挙動差はリポジトリ内の `docs/pekko-differences/` で追跡しています。

並行処理や状態機械の不変条件をリファクタリング後も維持するため、次の 3 層で検証しています。

- **Quint 仕様**: アクターのライフサイクル、スーパービジョン、タイマー、ルーティング、ストリームのプロトコルを状態機械として記述します。
- **モデルベーステスト（MBT）**: Quint のトレースを Rust 実装に対して直接リプレイします。
- **Lean 4 と Aeneas による証明**: 依存関係ゼロのドメインクレート（`fraktor-actor-domain`、`fraktor-actor-typed-domain`、`fraktor-stream-domain`、`fraktor-persistence-domain`、`fraktor-persistence-typed-domain`、`fraktor-remote-domain`、`fraktor-edge-domain`）に抽出した純粋な判定ロジックを形式証明します。

## 関連ページ

- [はじめに](getting-started.ja.md)
- [ガイド](guides.ja.md)
- [サンプル](examples.ja.md)
- [API リファレンス](api-reference.ja.md)
