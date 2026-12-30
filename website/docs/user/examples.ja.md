# サンプル

[English](examples.md) | 日本語

ワークスペースクレート `fraktor-examples`（`examples/`）は、型付きアクター、クラシックアクター、リアクティブストリーム、Artery によるリモート通信、実行アダプター、独自ポートを扱う実行可能なサンプルを提供しています。表の後に `no_std` ライブラリの確認方法と統合テストを紹介します。

## サンプルの実行方法

バイナリサンプルは名前を指定して実行します。

```sh
cargo run -p fraktor-examples --example <example-name>
```

Tokio アダプターを使うサンプルは `--features tokio` を付けます。

```sh
cargo run -p fraktor-examples --example typed_adaptor_tokio_hello --features tokio
cargo run -p fraktor-examples --example adaptor_tokio_hello --features tokio
```

共通の統合テスト内のモジュールを絞り込むか、独立したテストターゲットを指定します。

```sh
cargo test -p fraktor-examples --test integration typed_sync_testing::
cargo test -p fraktor-examples --test typed_aggregator_test
```

全サンプルの標準出力を `examples/expected/**/*.out` の期待出力と照合するには次を実行します。

```sh
cargo test -p fraktor-examples
```

## 型付きアクターのサンプル

| サンプル | 内容 | レベル |
| :--- | :--- | :--- |
| `typed_intro_hello_world` | `Behaviors::setup` と `ActorSystem` を使った `HelloWorld` / `HelloWorldBot` / `HelloWorldMain` | 入門 |
| `typed_request_response` | fire-and-forget と `message_adapter` による `reply_to` リクエスト・レスポンス | 入門 |
| `typed_style_guide` | enum プロトコル、公開・非公開メッセージ分離、ファクトリ、関数型スタイル | 初級 |
| `typed_logging` | `LoggingTestKit` による `ActorContext::log().info` の出力検証 | 初級 |
| `typed_mailbox_selection` | `spawn_with_props` による容量指定・設定名指定のメールボックス選択 | 初級 |
| `typed_dispatcher_selection` | 子アクターのディスパッチャ選択（既定、親と同一、名前付き設定） | 初級 |
| `typed_adapted_response` | `message_adapter` で開始・進捗・完了メッセージを変換する応答パターン | 中級 |
| `typed_actor_ask` | `ActorContext::ask` で応答を自メッセージへ変換するパターン | 中級 |
| `typed_actor_ask_with_status` | `ActorContext::ask_with_status` による `StatusReply` の処理 | 中級 |
| `typed_standalone_ask` | アクターシステムの外からの `AskPattern::ask` と、`ignore_ref` による応答の破棄 | 中級 |
| `typed_standalone_ask_with_status` | アクターシステムの外からの `AskPattern::ask_with_status` による `StatusReply` の処理 | 中級 |
| `typed_pubsub_topic` | 型付き `Topic` への発行と購読 | 中級 |
| `typed_lifecycle_watch` | `Behaviors::stopped`、`stop`、`watch`、`watch_with`、`Terminated`、`PostStop` | 中級 |
| `typed_supervision_strategies` | `restart` と `resume` の比較、エラー型ごとの戦略、再起動回数制限 | 中級 |
| `typed_supervision_lifecycle` | 再起動時の子停止・維持と `PreRestart` / `PostStop` シグナル | 中級 |
| `typed_supervision_backoff` | `restart_with_backoff` による指数バックオフ再起動 | 中級 |
| `typed_supervision_bubbling` | 未処理の `Terminated` が `DeathPactException` として親階層へ伝播する挙動 | 中級 |
| `typed_fsm_buncher` | ビヘイビア切り替えによる FSM と明示的 `Flush` | 中級 |
| `typed_stash_buffer` | `Behaviors::with_stash` と `unstash_all` による有界 `StashBuffer` | 中級 |
| `typed_timer_buncher` | 単発タイマーによるタイムアウト・最大件数でのバッチフラッシュ | 中級 |
| `typed_mini_rate_limiter` | 固定遅延タイマーによるトークン補充と FIFO 待機 | 中級 |
| `typed_mini_chatroom` | 複数アクターによるチャットルーム（`ChatRoom`、`Session`、`Gabbler`、`Main`） | 中級 |
| `typed_mini_bank_account` | インメモリ銀行口座（開設、入金、出金、残高照会、解約） | 中級 |
| `typed_behavior_interceptor` | `Behaviors::intercept` と `BehaviorInterceptor` による部分ハンドラ合成 | 応用 |
| `typed_tail_chopping` | 遅延フォールバック問い合わせと最初の応答・タイムアウト返却 | 応用 |
| `typed_aggregator` | 期限まで複数の応答を集約 | 応用 |
| `typed_event_stream` | デッドレターの購読 | 応用 |
| `typed_per_session_child` | リクエストごとに子アクターを起動 | 応用 |
| `typed_pipe_to_self` | 非同期処理の結果をメッセージとして処理 | 応用 |
| `typed_receptionist` | サービスの登録と一覧の購読 | 応用 |
| `typed_routers` | プールとグループによるルーティング | 応用 |
| `typed_iot_tutorial` | 多段 IoT 階層（`IotSupervisor`、`Device`、`DeviceGroup`、`DeviceManager`、`DeviceGroupQuery`） | 応用 |
| `typed_scheduler` | `ActorContext::schedule_once` でメッセージ送信を予約する | 応用 |
| `typed_receive_timeout` | 受信タイムアウトを設定・解除する | 応用 |
| `typed_graceful_stop` | ワーカーの終了を待って親を停止する | 応用 |
| `typed_coordinated_shutdown` | キャンセル可能な終了タスクを登録する | 応用 |

## クラシックアクターのサンプル

| サンプル | 内容 | レベル |
| :--- | :--- | :--- |
| `smoke_hello` | 最小のクラシック `ActorSystem` 起動、送受信、終了 | 入門 |
| `classic_01_hello` | アクター生成、`Props`、`actor_of`、`tell` | 入門 |
| `classic_02_request_response_ask` | `sender` 返信、`forward`、`ask_with_timeout`、`pipe_to`、`StatusReply` | 初級 |
| `classic_03_selection_identify` | `ActorSelection`、ワイルドカード、`Identify` / `ActorIdentity` | 初級 |
| `classic_lifecycle_stop_watch` | ライフサイクルフック、`stop`、`PoisonPill`、`Kill`、`watch` / `Terminated` | 基本 |
| `classic_hotswap_become` | HotSwap（`change_behavior`、`push_behavior`、`pop_behavior`） | 基本 |
| `classic_stash_protocol` | ビヘイビアスタックと `stash` / `unstash_all` | 基本 |
| `classic_receive_timeout` | `ReceiveTimeout` と `NotInfluenceReceiveTimeout` | 基本 |
| `classic_supervision_strategies` | `OneForOneStrategy` と `AllForOneStrategy`、各ディレクティブ、エスカレーション | 中級 |
| `classic_coordinated_shutdown` | `CoordinatedShutdown` のフェーズ実行、タスク登録、アクター終了タスク | 中級 |
| `classic_event_bus` | `EventBus` の 4 分類器（`LookupEventBus`、`SubchannelClassification`、`ScanningEventBus`、`ActorEventBus`） | 中級 |
| `classic_event_stream_dead_letter` | `EventStream`、`DeadLetter` 購読、`DeadLetterSuppression` | 中級 |
| `classic_timers` | アクター `Timers`（単発、キー上書き、固定遅延周期、キャンセル） | 中級 |
| `classic_scheduler` | `ActorSystem::scheduler()` による単発・周期タスク | 中級 |
| `classic_fsm_buncher` | クラシック `Fsm`（`StateTimeout`、遷移フック、終了フック） | 中級 |
| `classic_router_pool_group` | RoundRobin / Random / Broadcast / ScatterGatherFirstCompleted / SmallestMailbox ルーター | 中級 |
| `classic_consistent_hashing_router` | `ConsistentHashable` と `ConsistentHashableEnvelope` によるキャッシュシャーディング | 中級 |
| `classic_worker_pool` | 組み込み `Router` を持つ Master と終了ワーカーの自動補充 | 中級 |
| `classic_graceful_stop` | `graceful_stop_with` とカスタム `Shutdown` による段階的停止 | 中級 |
| `classic_backoff_supervisor` | `BackoffSupervisor` と `BackoffOpts` による指数バックオフ再起動 | 中級 |
| `classic_fault_handling_sample` | エンドツーエンド障害回復アプリ（`Listener`、`Worker`、`CounterService`、`Counter`、`Storage`） | 実践 |
| `classic_mini_rate_limiter` | トークン補充と超過拒否を行うレートリミッター | 応用 |
| `classic_custom_routing_logic` | 独自の `RoutingLogic`（`RedundancyRoutingLogic`） | 上級 |
| `classic_dispatcher_selection` | `Props::with_dispatcher` でディスパッチャーを選ぶ | 応用 |
| `classic_mailbox_selection` | `Props::with_mailbox` でメールボックスを選ぶ | 応用 |
| `classic_logging` | `EventFilter` でログイベントを確認する | 応用 |
| `classic_aggregator` | タイムアウトまでホテルの見積もりを集める | 応用 |
| `classic_per_session_child` | セッションごとに子を作る | 応用 |
| `classic_pipe_to` | `AskFuture::pipe_to` でストレージの応答を送る | 応用 |
| `classic_tail_chopping` | 応答が遅いときに予備のレプリカへ問い合わせる | 応用 |
| `classic_iot_tutorial` | デバイスをグループ単位で管理する | 応用 |
| `classic_mini_bank_account` | 口座残高をメモリ上で管理する | 応用 |
| `classic_mini_chatroom` | チャットセッションを処理する | 応用 |

## ストリームのサンプル

| サンプル | 内容 | レベル |
| :--- | :--- | :--- |
| `stream_quickstart_sample` | `Source`、`Flow`、`Sink`、`RunnableGraph`、需要駆動配信、`StreamMaterializer::shutdown` | 入門 |
| `stream_materializer_attributes_sample` | `StreamMaterializer`、`Attributes`、マテリアライズ値合成、フュージングと非同期境界 | 初級 |
| `stream_custom_graph_stage_sample` | 独自の `StageLogic`（`InHandler` / `OutHandler`）、`GraphInterpreter`、`DetacherLogic` | 中級 |

## リモート通信のサンプル

`remote_testkit_multi_node` と `remote_diagnostics_and_quarantine` はソケットを使いません。ほかのサンプルは、OS が選んだポートで `127.0.0.1` の TCP ソケットを開きます。

| サンプル | 内容 | レベル |
| :--- | :--- | :--- |
| `remote_ping_pong` | 2 つのクラシック `ActorSystem` が `StdRemoteBundle` を使って Artery TCP でメッセージを交換 | 中級 |
| `remote_actor_selection` | Artery TCP での `SelectionEnvelope` の送受信と、ノード間の `Identify` / `ActorIdentity` | 中級 |
| `remote_association_lifecycle` | アソシエーションの確立、`RemoteDeathWatch` のハートビート、隔離、相手ノードの再起動、終了 | 中級 |
| `remote_serializer_and_envelope` | 独自の `RemoteSerializerPort` 実装と `InboundEnvelope` のヘッダー | 中級 |
| `remote_diagnostics_and_quarantine` | `PhiAccrualFailureDetector`、`QuarantineAssociation`、`RecordingFlightRecorder`、`RollingEventLog` | 中級 |
| `remote_testkit_multi_node` | `FakeClock`、`FakeTimer`、`FakeTransport` によるネットワーク分断とハンドシェイクの復旧 | 中級 |

## アダプターとポート

| サンプル | 内容 | 実行コマンド |
| :--- | :--- | :--- |
| `typed_adaptor_std_hello` | 既定の `std` ランタイムで `typed_adaptor_greeter` を動かす型付き `ActorSystem`（`AskPattern::ask` と `when_terminated`） | `cargo run -p fraktor-examples --example typed_adaptor_std_hello` |
| `typed_adaptor_tokio_hello` | `TokioRuntimeSetup` と `ActorSystem::create_with_setup` で同じ `typed_adaptor_greeter` を動かす型付き `ActorSystem` | `cargo run -p fraktor-examples --example typed_adaptor_tokio_hello --features tokio` |
| `adaptor_std_hello` | 既定の `std` ランタイムで `ActorSystem::create_with_setup` を使うクラシックアクター（`tell` と同期 `ask`） | `cargo run -p fraktor-examples --example adaptor_std_hello` |
| `adaptor_tokio_hello` | `TokioRuntimeSetup` と `ActorSystem::create_with_setup` を使うクラシックアクター（非同期 `.await`） | `cargo run -p fraktor-examples --example adaptor_tokio_hello --features tokio` |
| `custom_port_minimal` | 仮想クロックと手動駆動ループによる独自 `fraktor-actor-port` 実装 | `cargo run -p fraktor-examples --example custom_port_minimal` |

## `no_std` ライブラリの確認

`no_std_minimal` は `examples/src/no_std_minimal.rs` にあるライブラリモジュールです。組み込みターゲット向けにライブラリをチェックし、ホスト上で統合テストを実行します。

```sh
cargo check -p fraktor-examples --lib --no-default-features --target thumbv7em-none-eabihf
cargo test -p fraktor-examples --test no_std_minimal_test
```

## 統合テスト形式のサンプル（`examples/tests/`）

- `typed_sync_testing`: `BehaviorTestKit` と `TestInbox` による同期テスト。
- `typed_async_testing`: `ActorTestKit` と `TestProbe` による非同期テスト。
- `classic_testkit_guide`: クラシック TestKit（`FraktorSpec`、`TestProbe`、`within`、`TestActorRef`、`TestFsmRef`、`EventFilter`）。
- `typed_timer_patterns`、`typed_logging`、`typed_mailbox_selection`、`typed_dispatcher_selection`、`classic_consistent_hashing_router`、`classic_graceful_stop`、`classic_backoff_supervisor`: 対応するサンプルをエンドツーエンドで検証するテストスイート。
