# fraktor-examples

[English](README.md) | 日本語

`fraktor-examples` は、`crates/` の外に独立して配置したサンプル専用ワークスペースクレートです。
各サンプルは再エクスポートに頼らず、型を定義元のクレートパス（`fraktor_actor_port::...`・`fraktor_actor_kernel::...`・`fraktor_actor_adaptor_std::...`・`fraktor_actor_typed_kernel::...` 等）から直接 import します。

## フォルダ構成

`examples/examples/` のフォルダは、`crates/<group>/<role>` の分け方に合わせています。

| フォルダ | 内容 |
|---|---|
| `actor/classic/` | Classic アクター |
| `actor/typed/` | Typed アクター |
| `actor/adaptor/` | 実行アダプタ・独自ポート・最小の疎通サンプル |
| `persistence/typed/` | Typed の永続化 |
| `stream/classic/` | `fraktor-stream` と `fraktor-stream-kernel` の API を使うストリーム |
| `stream/typed/` | Typed のストリーム API |
| `coordination/` | `fraktor-coordination` のリース |
| `edge/` | エッジのゲートウェイとデバイス |
| `remote/` | Artery TCP リモート通信 |

次のフォルダは予定です。最初のサンプルを追加するときに作ります。

| フォルダ | 内容 |
|---|---|
| `persistence/classic/` | Classic の永続化 |
| `config/` | 設定 |
| `cluster/` | クラスタ |
| `wasm/` | WebAssembly |

サンプルを追加する手順:

1. `examples/examples/<group>/<role>/<example-name>.rs`（`remote/`・`config/`・`edge/`・`coordination/`・`cluster/`・`wasm/` のようにロール階層が無いグループでは `examples/examples/<group>/<example-name>.rs`）を作る。
2. 期待する標準出力を同じ相対パスの `examples/expected/<group>/<role>/<example-name>.out`（ロール階層が無いグループでは `examples/expected/<group>/<example-name>.out`）に置く。
3. `examples/Cargo.toml` に、`name` と `path` を書いた `[[example]]` を追加する。Cargo はサンプルを自動では見つけない（`autoexamples = false`）。
4. 新しいフォルダなら、`examples/tests/example_pair_matrix.rs` の `FOLDERS` に加える。Classic か Typed のサンプルなら、[ペア一覧](#ペア一覧)にも加える。

## 実行方法

```sh
cargo run -p fraktor-examples --example <example-name>
```

最小の疎通サンプル:

```sh
cargo run -p fraktor-examples --example smoke_hello
```

`std` アダプタと `tokio` アダプタの比較サンプル:

```sh
cargo run -p fraktor-examples --example adaptor_std_hello
cargo run -p fraktor-examples --example adaptor_tokio_hello --features tokio
cargo run -p fraktor-examples --example typed_adaptor_std_hello
cargo run -p fraktor-examples --example typed_adaptor_tokio_hello --features tokio
```

`fraktor-actor-port` 自前実装サンプル:

```sh
cargo run -p fraktor-examples --example custom_port_minimal
```

Artery TCP リモート通信サンプル（エフェメラル `127.0.0.1:0` ループバックソケット）:

```sh
cargo run -p fraktor-examples --example remote_ping_pong
cargo run -p fraktor-examples --example remote_actor_selection
cargo run -p fraktor-examples --example remote_association_lifecycle
```

エッジゲートウェイのサンプル（メモリ内リンクと仮想時計を使い、ソケットは使わない）:

```sh
cargo run -p fraktor-examples --example edge_gateway_lifecycle
```

`fraktor-coordination` のリースの取得と解放:

```sh
cargo run -p fraktor-examples --example coordination_lease_lifecycle
```

ストリーム入出力サンプル（TCP のサンプルは空いているループバックポートを使う）:

```sh
cargo run -p fraktor-examples --example stream_io_framing_compression
cargo run -p fraktor-examples --example stream_tcp_echo
```

永続化サンプル（インメモリのジャーナル・スナップショットストア・状態ストア）:

```sh
cargo run -p fraktor-examples --example persistence_event_sourced_typed
cargo run -p fraktor-examples --example persistence_durable_state_typed
```

## `no_std`・組込みビルドの検証

`examples/src/no_std_minimal.rs` は `std` と `fraktor-actor-adaptor-std` を使わず、`alloc` だけで `fraktor-actor-kernel` を駆動する最小例です。
実行ファイルは持たず、ライブラリのモジュールと結合試験（`examples/tests/no_std_minimal_test.rs`）で構成します。
`fraktor-examples` の既定の feature `std` を外すと、ライブラリは `no_std` でビルドされ、`no_std_minimal` だけが残ります。
`std` を外したビルドで確かめるのはライブラリ（組込みターゲット `thumbv7em-none-eabihf` 向けの `cargo check`）と、`no_std_minimal_test` だけです。
ほかの example と試験は `std` が前提なので、`--no-default-features` に `--examples` や `--tests` を付けたビルドは通りません。
組込みターゲット向けのビルド確認とホスト側テストは以下で実行します（ホスト側テストは `--no-default-features` を付けても付けなくても通ります）。

```sh
cargo check -p fraktor-examples --no-default-features --target thumbv7em-none-eabihf
cargo test -p fraktor-examples --test no_std_minimal_test
cargo test -p fraktor-examples --no-default-features --test no_std_minimal_test
```

組込みターゲット向けの `cargo check` は、CI の `cargo check (no_std, thumbv7em)` と `scripts/check_pr.sh` の `[rust 4/7] cargo check (no_std, thumbv7em)` でも流れます（警告も失敗として扱います）。

## 出力照合の検証

各サンプルの期待標準出力は `examples/expected/<group>/<role>/<example-name>.out` に置きます。
以下のどちらでも、全サンプルの実行結果と期待出力の一致を検証できます（feature 必須サンプルを含める場合は `--all-features` を付けます）。

```sh
cargo test -p fraktor-examples
uv run python3 scripts/check_examples_output.py --all-features
```

## Classic と Typed の対応表

共通の題材とミニアプリについて、Classic と Typed のサンプルを並べて比較できます。

| 題材 | Classic | Typed | 主な違い |
|---|---|---|---|
| 入門・アクター生成 | [`classic_01_hello`](examples/actor/classic/classic_01_hello.rs) | [`typed_intro_hello_world`](examples/actor/typed/typed_intro_hello_world.rs) | `Props`・`actor_of`・型なし `tell` と、guardian `Behavior`・型付き `ActorRef<T>` |
| リクエスト応答・ask | [`classic_02_request_response_ask`](examples/actor/classic/classic_02_request_response_ask.rs) | [`typed_request_response`](examples/actor/typed/typed_request_response.rs), [`typed_actor_ask`](examples/actor/typed/typed_actor_ask.rs), [`typed_actor_ask_with_status`](examples/actor/typed/typed_actor_ask_with_status.rs), [`typed_standalone_ask`](examples/actor/typed/typed_standalone_ask.rs), [`typed_standalone_ask_with_status`](examples/actor/typed/typed_standalone_ask_with_status.rs) | 暗黙の `sender()`・`ask_with_timeout` と、明示の `reply_to`・`ActorContext::ask` / `ask_with_status`、アクターシステム外からの `AskPattern::ask` / `ask_with_status` |
| 非同期結果の転送（pipe） | [`classic_pipe_to`](examples/actor/classic/classic_pipe_to.rs) | [`typed_pipe_to_self`](examples/actor/typed/typed_pipe_to_self.rs) | `AskFuture::pipe_to` と `ActorContext::pipe_to_self` |
| セッション別子アクター | [`classic_per_session_child`](examples/actor/classic/classic_per_session_child.rs) | [`typed_per_session_child`](examples/actor/typed/typed_per_session_child.rs) | 依頼ごとの子生成（`context.actor_of` と `ActorContext::spawn_anonymous`） |
| 応答集約（Aggregator） | [`classic_aggregator`](examples/actor/classic/classic_aggregator.rs) | [`typed_aggregator`](examples/actor/typed/typed_aggregator.rs) | 受信タイムアウト付きの複数応答集約（Typed は `message_adapter` を使用） |
| テールチョッピング | [`classic_tail_chopping`](examples/actor/classic/classic_tail_chopping.rs) | [`typed_tail_chopping`](examples/actor/typed/typed_tail_chopping.rs) | 遅延時に予備へ問い合わせ、最初の応答または最終タイムアウトを返す |
| 生存期間・停止・監視 | [`classic_lifecycle_stop_watch`](examples/actor/classic/classic_lifecycle_stop_watch.rs) | [`typed_lifecycle_watch`](examples/actor/typed/typed_lifecycle_watch.rs) | 生存期間フック・`PoisonPill` / `Kill` と、`Behaviors::stopped`・`watch_with`・`PostStop` / `Terminated` シグナル |
| グレースフル停止 | [`classic_graceful_stop`](examples/actor/classic/classic_graceful_stop.rs) | [`typed_graceful_stop`](examples/actor/typed/typed_graceful_stop.rs) | 独自の `Shutdown` メッセージと振る舞い切り替えによる `graceful_stop_with` |
| CoordinatedShutdown | [`classic_coordinated_shutdown`](examples/actor/classic/classic_coordinated_shutdown.rs) | [`typed_coordinated_shutdown`](examples/actor/typed/typed_coordinated_shutdown.rs) | フェーズ実行とアクター停止タスク（Typed は `TypedActorRefOps::to_classic` を経由） |
| 監督戦略・障害処理 | [`classic_supervision_strategies`](examples/actor/classic/classic_supervision_strategies.rs), [`classic_fault_handling_sample`](examples/actor/classic/classic_fault_handling_sample.rs) | [`typed_supervision_strategies`](examples/actor/typed/typed_supervision_strategies.rs), [`typed_supervision_lifecycle`](examples/actor/typed/typed_supervision_lifecycle.rs), [`typed_supervision_bubbling`](examples/actor/typed/typed_supervision_bubbling.rs) | 親の `SupervisorStrategy` と、`Behaviors::supervise` によるラップ・`DeathPactError` の伝播 |
| バックオフ監督 | [`classic_backoff_supervisor`](examples/actor/classic/classic_backoff_supervisor.rs) | [`typed_supervision_backoff`](examples/actor/typed/typed_supervision_backoff.rs) | `BackoffSupervisor`・`BackoffOpts` と `SupervisorStrategy::restart_with_backoff` |
| アクタータイマー | [`classic_timers`](examples/actor/classic/classic_timers.rs) | [`typed_timer_buncher`](examples/actor/typed/typed_timer_buncher.rs) | Classic の `Timers` と `Behaviors::with_timers` |
| スケジューラ | [`classic_scheduler`](examples/actor/classic/classic_scheduler.rs) | [`typed_scheduler`](examples/actor/typed/typed_scheduler.rs) | `ActorSystem::scheduler()` による単発・固定遅延・固定レート実行とキャンセル |
| 受信タイムアウト | [`classic_receive_timeout`](examples/actor/classic/classic_receive_timeout.rs) | [`typed_receive_timeout`](examples/actor/typed/typed_receive_timeout.rs) | `ReceiveTimeout` メッセージと `ActorContext::set_receive_timeout` / `cancel_receive_timeout` |
| 振る舞い切り替え・FSM | [`classic_hotswap_become`](examples/actor/classic/classic_hotswap_become.rs), [`classic_fsm_buncher`](examples/actor/classic/classic_fsm_buncher.rs) | [`typed_hotswap_become`](examples/actor/typed/typed_hotswap_become.rs), [`typed_fsm_buncher`](examples/actor/typed/typed_fsm_buncher.rs) | `change_behavior` / `push_behavior`・`Fsm` と、次の `Behavior` を返す設計 |
| スタッシュ | [`classic_stash_protocol`](examples/actor/classic/classic_stash_protocol.rs) | [`typed_stash_buffer`](examples/actor/typed/typed_stash_buffer.rs) | `stash` / `unstash_all` と `Behaviors::with_stash`・`StashBuffer` |
| EventStream・DeadLetter | [`classic_event_stream_dead_letter`](examples/actor/classic/classic_event_stream_dead_letter.rs) | [`typed_event_stream`](examples/actor/typed/typed_event_stream.rs) | `EventStream` による `DeadLetter` と親チャネルの購読 |
| ルータ | [`classic_router_pool_group`](examples/actor/classic/classic_router_pool_group.rs), [`classic_consistent_hashing_router`](examples/actor/classic/classic_consistent_hashing_router.rs), [`classic_custom_routing_logic`](examples/actor/classic/classic_custom_routing_logic.rs), [`classic_worker_pool`](examples/actor/classic/classic_worker_pool.rs) | [`typed_routers`](examples/actor/typed/typed_routers.rs), [`typed_consistent_hashing_router`](examples/actor/typed/typed_consistent_hashing_router.rs) | Classic の pool / group / コンシステントハッシュ / カスタム `RoutingLogic` と、`Routers::pool` / `Routers::group` |
| ロギング | [`classic_logging`](examples/actor/classic/classic_logging.rs) | [`typed_logging`](examples/actor/typed/typed_logging.rs) | `Props::diagnostic`・`EventFilter` と `ActorContext::log()`・`LoggingTestKit` |
| メールボックス選択 | [`classic_mailbox_selection`](examples/actor/classic/classic_mailbox_selection.rs) | [`typed_mailbox_selection`](examples/actor/typed/typed_mailbox_selection.rs) | `Props::with_mailbox` と `spawn_with_props` によるメールボックス指定 |
| ディスパッチャー選択 | [`classic_dispatcher_selection`](examples/actor/classic/classic_dispatcher_selection.rs) | [`typed_dispatcher_selection`](examples/actor/typed/typed_dispatcher_selection.rs) | `Props::with_dispatcher` と `spawn_with_props` によるディスパッチャー指定 |
| テスト（TestKit） | [`classic_testkit_guide`](tests/classic_testkit_guide.rs)（結合試験） | [`typed_sync_testing`](tests/typed_sync_testing.rs), [`typed_async_testing`](tests/typed_async_testing.rs), [`typed_manual_time_test`](tests/typed_manual_time_test.rs)（結合試験） | `FraktorSpec`・`TestProbe`・`TestActorRef` と `BehaviorTestKit`・`ActorTestKit`、および `ManualTime` による決定的な時刻制御 |
| ミニアプリ：レートリミッター | [`classic_mini_rate_limiter`](examples/actor/classic/classic_mini_rate_limiter.rs) | [`typed_mini_rate_limiter`](examples/actor/typed/typed_mini_rate_limiter.rs) | トークン補充・FIFO 待機キュー・満杯時の拒否 |
| ミニアプリ：銀行口座 | [`classic_mini_bank_account`](examples/actor/classic/classic_mini_bank_account.rs) | [`typed_mini_bank_account`](examples/actor/typed/typed_mini_bank_account.rs) | メモリ上の開設・入金・出金・照会・閉鎖と残高・上限チェック |
| ミニアプリ：チャットルーム | [`classic_mini_chatroom`](examples/actor/classic/classic_mini_chatroom.rs) | [`typed_mini_chatroom`](examples/actor/typed/typed_mini_chatroom.rs) | `ChatRoom`・`Session`・`Gabbler` のブロードキャストプロトコル |
| チュートリアル：IoT デバイス階層 | [`classic_iot_tutorial`](examples/actor/classic/classic_iot_tutorial.rs) | [`typed_iot_tutorial`](examples/actor/typed/typed_iot_tutorial.rs) | `IotSupervisor`・`Device`・`DeviceGroup`・`DeviceManager`・`DeviceGroupQuery` |

### モデル固有の対応と Typed 専用パターン

片方のモデル固有の仕組みや、別の機構に置き換わるパターンの対応です。

| 概念 | Classic | Typed | 備考 |
|---|---|---|---|
| アクター発見 | [`classic_03_selection_identify`](examples/actor/classic/classic_03_selection_identify.rs)（`ActorSelection` / `Identify`） | [`typed_receptionist`](examples/actor/typed/typed_receptionist.rs)（`Receptionist`） | Typed ではパス検索の代わりに型付きサービス登録・購読を使う |
| Publish-Subscribe | [`classic_event_bus`](examples/actor/classic/classic_event_bus.rs)（`EventBus`） | [`typed_pubsub_topic`](examples/actor/typed/typed_pubsub_topic.rs)（`Topic`） | Classic は `EventBus` で分類し、Typed は型付き `Topic` アクターを使う |
| プロトコル変換 | 不要（型なし `Message` を受信） | [`typed_adapted_response`](examples/actor/typed/typed_adapted_response.rs)（`message_adapter`） | 外部アクターの応答型を自分のコマンド enum に変換する |
| 振る舞いのインターセプト | なし（Classic は `Actor` トレイトのメソッドで実装） | [`typed_behavior_interceptor`](examples/actor/typed/typed_behavior_interceptor.rs)（`Behaviors::intercept`） | 再利用可能な部分ハンドラで型付き `Behavior` をラップする（fraktor の拡張） |
| Typed スタイルガイド | なし（Typed 固有） | [`typed_style_guide`](examples/actor/typed/typed_style_guide.rs) | enum プロトコル設計・可視性境界・ファクトリ関数・関数型スタイル |

### ペア一覧

上の表は題材ごとの比較です。この一覧は、Classic と Typed のサンプルをちょうど 1 回ずつ載せます。
`examples/tests/example_pair_matrix.rs` が、一覧と実際のファイルの一致を検査します。サンプルを追加・改名・削除したら、このテストと両方の README を直してください。

#### 名前がそろっているペア

<a id="pairs-same-name"></a>

名前の違いは `classic_` と `typed_` の接頭辞だけです。

| 用途 | Classic | Typed |
|---|---|---|
| 応答の集約 | [`classic_aggregator`](examples/actor/classic/classic_aggregator.rs) | [`typed_aggregator`](examples/actor/typed/typed_aggregator.rs) |
| コンシステントハッシュルーター | [`classic_consistent_hashing_router`](examples/actor/classic/classic_consistent_hashing_router.rs) | [`typed_consistent_hashing_router`](examples/actor/typed/typed_consistent_hashing_router.rs) |
| 協調シャットダウン | [`classic_coordinated_shutdown`](examples/actor/classic/classic_coordinated_shutdown.rs) | [`typed_coordinated_shutdown`](examples/actor/typed/typed_coordinated_shutdown.rs) |
| ディスパッチャの選択 | [`classic_dispatcher_selection`](examples/actor/classic/classic_dispatcher_selection.rs) | [`typed_dispatcher_selection`](examples/actor/typed/typed_dispatcher_selection.rs) |
| 有限状態機械 | [`classic_fsm_buncher`](examples/actor/classic/classic_fsm_buncher.rs) | [`typed_fsm_buncher`](examples/actor/typed/typed_fsm_buncher.rs) |
| グレースフルストップ | [`classic_graceful_stop`](examples/actor/classic/classic_graceful_stop.rs) | [`typed_graceful_stop`](examples/actor/typed/typed_graceful_stop.rs) |
| 実行中の振る舞いの入れ替え | [`classic_hotswap_become`](examples/actor/classic/classic_hotswap_become.rs) | [`typed_hotswap_become`](examples/actor/typed/typed_hotswap_become.rs) |
| IoT チュートリアル | [`classic_iot_tutorial`](examples/actor/classic/classic_iot_tutorial.rs) | [`typed_iot_tutorial`](examples/actor/typed/typed_iot_tutorial.rs) |
| ログ出力 | [`classic_logging`](examples/actor/classic/classic_logging.rs) | [`typed_logging`](examples/actor/typed/typed_logging.rs) |
| メールボックスの選択 | [`classic_mailbox_selection`](examples/actor/classic/classic_mailbox_selection.rs) | [`typed_mailbox_selection`](examples/actor/typed/typed_mailbox_selection.rs) |
| ミニアプリ：銀行口座 | [`classic_mini_bank_account`](examples/actor/classic/classic_mini_bank_account.rs) | [`typed_mini_bank_account`](examples/actor/typed/typed_mini_bank_account.rs) |
| ミニアプリ：チャットルーム | [`classic_mini_chatroom`](examples/actor/classic/classic_mini_chatroom.rs) | [`typed_mini_chatroom`](examples/actor/typed/typed_mini_chatroom.rs) |
| ミニアプリ：流量制限 | [`classic_mini_rate_limiter`](examples/actor/classic/classic_mini_rate_limiter.rs) | [`typed_mini_rate_limiter`](examples/actor/typed/typed_mini_rate_limiter.rs) |
| セッションごとの子アクター | [`classic_per_session_child`](examples/actor/classic/classic_per_session_child.rs) | [`typed_per_session_child`](examples/actor/typed/typed_per_session_child.rs) |
| 受信タイムアウト | [`classic_receive_timeout`](examples/actor/classic/classic_receive_timeout.rs) | [`typed_receive_timeout`](examples/actor/typed/typed_receive_timeout.rs) |
| スケジューラ | [`classic_scheduler`](examples/actor/classic/classic_scheduler.rs) | [`typed_scheduler`](examples/actor/typed/typed_scheduler.rs) |
| 監督戦略 | [`classic_supervision_strategies`](examples/actor/classic/classic_supervision_strategies.rs) | [`typed_supervision_strategies`](examples/actor/typed/typed_supervision_strategies.rs) |
| テイルチョッピング | [`classic_tail_chopping`](examples/actor/classic/classic_tail_chopping.rs) | [`typed_tail_chopping`](examples/actor/typed/typed_tail_chopping.rs) |

#### 名前が異なるペア

<a id="pairs-different-name"></a>

用途は同じですが、接頭辞を除いた名前が異なります。

| 用途 | Classic | Typed |
|---|---|---|
| 入門・アクター生成 | [`classic_01_hello`](examples/actor/classic/classic_01_hello.rs) | [`typed_intro_hello_world`](examples/actor/typed/typed_intro_hello_world.rs) |
| リクエストと応答 | [`classic_02_request_response_ask`](examples/actor/classic/classic_02_request_response_ask.rs) | [`typed_request_response`](examples/actor/typed/typed_request_response.rs) |
| 間隔を延ばしながらの再起動 | [`classic_backoff_supervisor`](examples/actor/classic/classic_backoff_supervisor.rs) | [`typed_supervision_backoff`](examples/actor/typed/typed_supervision_backoff.rs) |
| イベントストリームとデッドレター | [`classic_event_stream_dead_letter`](examples/actor/classic/classic_event_stream_dead_letter.rs) | [`typed_event_stream`](examples/actor/typed/typed_event_stream.rs) |
| ライフサイクル・停止・監視 | [`classic_lifecycle_stop_watch`](examples/actor/classic/classic_lifecycle_stop_watch.rs) | [`typed_lifecycle_watch`](examples/actor/typed/typed_lifecycle_watch.rs) |
| 非同期の結果をアクターへ送る | [`classic_pipe_to`](examples/actor/classic/classic_pipe_to.rs) | [`typed_pipe_to_self`](examples/actor/typed/typed_pipe_to_self.rs) |
| プールルーターとグループルーター | [`classic_router_pool_group`](examples/actor/classic/classic_router_pool_group.rs) | [`typed_routers`](examples/actor/typed/typed_routers.rs) |
| メッセージの退避 | [`classic_stash_protocol`](examples/actor/classic/classic_stash_protocol.rs) | [`typed_stash_buffer`](examples/actor/typed/typed_stash_buffer.rs) |
| アクターのタイマー | [`classic_timers`](examples/actor/classic/classic_timers.rs) | [`typed_timer_buncher`](examples/actor/typed/typed_timer_buncher.rs) |

#### 仕組みが異なるペア

<a id="pairs-different-mechanism"></a>

同じ必要に、それぞれのモデル固有の仕組みで応えます。

| 用途 | Classic | Typed |
|---|---|---|
| アクターの発見：パスの選択とサービス登録 | [`classic_03_selection_identify`](examples/actor/classic/classic_03_selection_identify.rs) | [`typed_receptionist`](examples/actor/typed/typed_receptionist.rs) |
| Publish-Subscribe：イベントの分類とトピックアクター | [`classic_event_bus`](examples/actor/classic/classic_event_bus.rs) | [`typed_pubsub_topic`](examples/actor/typed/typed_pubsub_topic.rs) |

#### Classic だけのサンプル

<a id="classic-only"></a>

1 対 1 で対応する Typed のサンプルはありません。

| サンプル | 用途 | 近い相手側のサンプル |
|---|---|---|
| [`classic_custom_routing_logic`](examples/actor/classic/classic_custom_routing_logic.rs) | 独自のルーティング | なし |
| [`classic_fault_handling_sample`](examples/actor/classic/classic_fault_handling_sample.rs) | 障害処理の通しアプリ | `typed_supervision_strategies` |
| [`classic_worker_pool`](examples/actor/classic/classic_worker_pool.rs) | 停止したワーカーを補充するプール | `typed_routers` |
| [`stream_custom_graph_stage_sample`](examples/stream/classic/stream_custom_graph_stage_sample.rs) | 独自のストリームステージ | なし |
| [`stream_graph_dsl`](examples/stream/classic/stream_graph_dsl.rs) | ストリームのグラフ DSL | なし |
| [`stream_io_framing_compression`](examples/stream/classic/stream_io_framing_compression.rs) | フレーミング・圧縮・ファイル入出力 | なし |
| [`stream_kill_switch_hub`](examples/stream/classic/stream_kill_switch_hub.rs) | ストリームのキルスイッチとハブ | なし |
| [`stream_linear_operators_cookbook`](examples/stream/classic/stream_linear_operators_cookbook.rs) | ストリームの線形オペレーターとシンク | なし |
| [`stream_materializer_attributes_sample`](examples/stream/classic/stream_materializer_attributes_sample.rs) | ストリームのマテリアライザと属性 | なし |
| [`stream_quickstart_sample`](examples/stream/classic/stream_quickstart_sample.rs) | ストリーム入門 | なし |
| [`stream_supervision_error_handling`](examples/stream/classic/stream_supervision_error_handling.rs) | ストリームの監督とエラー処理 | なし |
| [`stream_tcp_echo`](examples/stream/classic/stream_tcp_echo.rs) | TCP エコーサーバーとクライアント | なし |

#### Typed だけのサンプル

<a id="typed-only"></a>

1 対 1 で対応する Classic のサンプルはありません。`persistence/classic/` にはまだサンプルがないため、永続化のサンプルもここに載せます。

| サンプル | 用途 | 近い相手側のサンプル |
|---|---|---|
| [`persistence_durable_state_typed`](examples/persistence/typed/persistence_durable_state_typed.rs) | 最新の状態をリビジョン付きで保存 | なし |
| [`persistence_event_sourced_typed`](examples/persistence/typed/persistence_event_sourced_typed.rs) | イベントとスナップショットを保存 | なし |
| [`stream_typed_actor_flow_ask`](examples/stream/typed/stream_typed_actor_flow_ask.rs) | ストリームから型付きアクターへの問い合わせ | なし |
| [`stream_typed_actor_sink_ack`](examples/stream/typed/stream_typed_actor_sink_ack.rs) | 状態を持つ型付きアクターへのストリームの送信 | なし |
| [`stream_typed_actor_source_backpressure`](examples/stream/typed/stream_typed_actor_source_backpressure.rs) | 型付きアクターからのストリームへの供給 | なし |
| [`stream_typed_interop`](examples/stream/typed/stream_typed_interop.rs) | 型付きアクターとストリームの連携 | なし |
| [`stream_typed_pubsub_materializer`](examples/stream/typed/stream_typed_pubsub_materializer.rs) | ストリームでのトピックの利用とマテリアライザーの寿命 | なし |
| [`typed_actor_ask`](examples/actor/typed/typed_actor_ask.rs) | アクターの中からの問い合わせ | `classic_02_request_response_ask` |
| [`typed_actor_ask_with_status`](examples/actor/typed/typed_actor_ask_with_status.rs) | `StatusReply` を使うアクターの中からの問い合わせ | `classic_02_request_response_ask` |
| [`typed_adapted_response`](examples/actor/typed/typed_adapted_response.rs) | 外部プロトコルの変換 | なし |
| [`typed_behavior_interceptor`](examples/actor/typed/typed_behavior_interceptor.rs) | 振る舞いのインターセプト | なし |
| [`typed_standalone_ask`](examples/actor/typed/typed_standalone_ask.rs) | アクターシステムの外からの問い合わせ | `classic_02_request_response_ask` |
| [`typed_standalone_ask_with_status`](examples/actor/typed/typed_standalone_ask_with_status.rs) | `StatusReply` を使うアクターシステムの外からの問い合わせ | `classic_02_request_response_ask` |
| [`typed_style_guide`](examples/actor/typed/typed_style_guide.rs) | 型付きプロトコルのスタイルガイド | なし |
| [`typed_supervision_bubbling`](examples/actor/typed/typed_supervision_bubbling.rs) | 階層を上へ伝わる失敗 | `classic_supervision_strategies` |
| [`typed_supervision_lifecycle`](examples/actor/typed/typed_supervision_lifecycle.rs) | 再起動をまたぐ子アクター | `classic_supervision_strategies` |

## サンプル索引

| 番号 | サンプル名 | 題材 | 難易度 | 区分 | Pekko v2.0.0 原典パス |
|---|---|---|---|---|---|
| 00 | `smoke_hello` | 最小疎通（`ActorSystem` 起動・送受信・終了） | 入門 | classic | Pekko 原典なし（fraktor の拡張） |
| 01 | `classic_01_hello` | アクター生成・`Props`・`actor_of`・`tell` | 入門 | classic | `docs/src/test/scala/docs/actor/ActorDocSpec.scala`（`#my-actor`, `#creating-props`, `#props-factory`, `#system-actorOf`, `#context-actorOf`, `#tell`） |
| 02 | `classic_02_request_response_ask` | `sender` 返信・`forward`・`ask_with_timeout`・`pipe_to`・`Status::failure`・`StatusReply` | 初級 | classic | `docs/src/test/scala/docs/actor/ActorDocSpec.scala`（`#reply-with-sender`, `#ask-pipeTo`, `#forward`, `#using-explicit-timeout`, `#reply-exception`）、`docs/src/test/scala/docs/future/FutureDocSpec.scala`（`#pipe-to-usage`） |
| 03 | `classic_03_selection_identify` | `ActorSelection`・ワイルドカード・`Identify` / `ActorIdentity` | 初級 | classic | `docs/src/test/scala/docs/actor/ActorDocSpec.scala`（`#selection-local`, `#selection-wildcard`, `#identify`） |
| 04 | `classic_lifecycle_stop_watch` | 生存期間フック（`pre_start` / `post_stop` / `pre_restart` / `post_restart`）・初期化・停止（`stop` / `PoisonPill` / `Kill`）・`watch` / `Terminated` | 基礎 | classic | `docs/src/test/scala/docs/actor/ActorDocSpec.scala`, `docs/src/test/scala/docs/actor/InitializationDocSpec.scala` |
| 05 | `classic_supervision_strategies` | 監督戦略（`OneForOneStrategy` / `AllForOneStrategy`・4 決定・エスカレーション・既定 decider フォールバック） | 中級 | classic | `docs/src/test/scala/docs/actor/FaultHandlingDocSpec.scala` |
| 06 | `classic_fault_handling_sample` | 監督完成アプリ（`Listener`・`Worker`・`CounterService`・`Counter`・`Storage`・再起動上限と再接続） | 実践 | classic | `docs/src/test/scala/docs/actor/FaultHandlingDocSample.scala` |
| 07 | `classic_coordinated_shutdown` | `CoordinatedShutdown`（フェーズ実行・`add_task`・`add_cancellable_task`・`add_actor_termination_task`・カスタム `Reason`） | 中級 | classic | `docs/src/test/scala/docs/actor/typed/CoordinatedActorShutdownSpec.scala`, `docs/src/test/scala/docs/actor/ActorDocSpec.scala` |
| 08 | `classic_event_bus` | `EventBus` 4 分類器（`LookupEventBus`・`SubchannelClassification`・`ScanningEventBus`・`ActorEventBus`） | 中級 | classic | `docs/src/test/scala/docs/event/EventBusDocSpec.scala` |
| 09 | `classic_event_stream_dead_letter` | `EventStream` 親クラス購読・`DeadLetter` 購読と `DeadLetterSuppression` 抑制 | 中級 | classic | `docs/src/test/scala/docs/event/LoggingDocSpec.scala` |
| 10 | `classic_testkit_guide`（結合試験） | classic TestKit（`FraktorSpec`・`TestProbe`・`within`・`TestActorRef`・`TestFsmRef`・`EventFilter`・親子試験） | 中級 | classic | `docs/src/test/scala/docs/testkit/TestkitDocSpec.scala`, `docs/src/test/scala/docs/testkit/ParentChildSpec.scala` |
| 11 | `classic_timers` | アクター `Timers`（単発・キー置換・固定遅延周期・キャンセル） | 中級 | classic | `docs/src/test/scala/docs/actor/TimerDocSpec.scala`（`#timers`） |
| 12 | `classic_scheduler` | `ActorSystem::scheduler()`（単発メッセージ・クロージャ・固定遅延/固定レート周期・キャンセル） | 中級 | classic | `docs/src/test/scala/docs/actor/SchedulerDocSpec.scala`（`#schedule-one-off-message`・`#schedule-one-off-thunk`・`#schedule-recurring`） |
| 13 | `classic_hotswap_become` | HotSwap（`change_behavior` / `push_behavior` / `pop_behavior`） | 基本 | classic | `docs/src/test/scala/docs/actor/ActorDocSpec.scala`（`#hot-swap-actor`, `#swapper`） |
| 14 | `classic_fsm_buncher` | classic `Fsm`（Buncher・`StateTimeout`・`on_transition_with_data`・`when_unhandled`・`on_termination`） | 中級 | classic | `docs/src/test/scala/docs/actor/FSMDocSpec.scala`（`#simple-fsm`, `#simple-state`, `#simple-events`, `#when-syntax`, `#transition-syntax`, `#unhandled-syntax`, `#termination-syntax`） |
| 15 | `classic_stash_protocol` | `stash` / `unstash_all` と振る舞いスタック | 基本 | classic | `docs/src/test/scala/docs/actor/ActorDocSpec.scala`（`#stash`） |
| 16 | `classic_receive_timeout` | `ReceiveTimeout` と `NotInfluenceReceiveTimeout` | 基本 | classic | `docs/src/test/scala/docs/actor/ActorDocSpec.scala`（`#receive-timeout`） |
| 17 | `typed_intro_hello_world` | Typed 入門（`HelloWorld`・`HelloWorldBot`・`HelloWorldMain`） | 入門 | typed | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/IntroSpec.scala` |
| 18 | `typed_request_response` | Typed 相互作用（fire-and-forget・`reply_to` Request-Response） | 入門 | typed | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/InteractionPatternsSpec.scala` |
| 19 | `typed_style_guide` | Typed Style Guide（enum プロトコル・可視性による公開/非公開・factory・functional style） | 初級 | typed | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/StyleGuideDocExamples.scala` |
| 20 | `stream_quickstart_sample` | `Source`・`Flow`・`Sink`・`RunnableGraph`・需要駆動配送・完了とエラー伝播・`StreamMaterializer::shutdown` | 入門 | stream | `docs/src/test/scala/docs/stream/QuickStartDocSpec.scala` |
| 21 | `stream_materializer_attributes_sample` | `StreamMaterializer`・`Attributes`（入力バッファ・名前・設定継承）・materialized value 合成・fusing / 非同期境界 | 初級 | stream | `docs/src/test/scala/docs/stream/CompositionDocSpec.scala`, `docs/src/test/scala/docs/stream/StreamBuffersRateSpec.scala` |
| 22 | `stream_custom_graph_stage_sample` | `StageLogic`（`InHandler` / `OutHandler`）によるカスタム変換ステージ（偶数フィルタ・累積集計）・`GraphInterpreter`・`DetacherLogic` | 中級 | stream | `docs/src/test/scala/docs/stream/customization/CustomLinearProcessingSpec.scala` |
| 23 | `classic_router_pool_group` | ルータ（RoundRobin / Random / Broadcast / ScatterGatherFirstCompleted の pool・group、SmallestMailbox の pool と直接選択、routee 管理・`Broadcast(PoisonPill)`） | 中級 | classic | `docs/src/test/scala/docs/routing/RouterDocSpec.scala` |
| 24 | `classic_custom_routing_logic` | カスタム `RoutingLogic`（`RedundancyRoutingLogic`）と `CustomRoutee` テスト | 上級 | classic | `docs/src/test/scala/docs/routing/CustomRouterDocSpec.scala` |
| 25 | `classic_worker_pool` | ワーカープール（`Master` 内蔵 `Router` と `Terminated` 時の自動補充） | 中級 | classic | `docs/src/test/scala/docs/routing/RouterDocSpec.scala`（`#router-in-actor`） |
| 26 | `classic_mini_rate_limiter` | ミニアプリ：rate limiter（`Limiter` アクターによるトークン補充・待機・拒否） | 応用 | classic | `docs/src/test/scala/docs/stream/cookbook/RecipeGlobalRateLimit.scala`（`#global-limiter-actor`） |
| 27 | `adaptor_std_hello` | 既定の `std` ランタイムで動かす Classic `ActorSystem`（ランタイム指定なし、hello + `ask`） | 入門 | classic | Pekko 原典なし（fraktor の拡張） |
| 28 | `adaptor_tokio_hello` | `TokioRuntimeSetup` を使う Classic `ActorSystem::create_with_setup`（hello + `#[tokio::main] async fn main` の中で `ask` を `.await`、`--features tokio`） | 入門 | classic | Pekko 原典なし（fraktor の拡張） |
| 29 | `typed_fsm_buncher` | Behavior 切り替え FSM（`Buncher`・明示 `Flush`） | 中級 | typed | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/FSMDocSpec.scala`（`#simple-events`, `#simple-state`, `#storing-state`） |
| 30 | `typed_stash_buffer` | `Behaviors::with_stash`・`StashBuffer::stash` / `unstash_all`（`DataAccess`） | 中級 | typed | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/StashDocSpec.scala`（`#stashing`） |
| 31 | `typed_lifecycle_watch` | 生存期間（`Behaviors::stopped`・`stop`・`watch`・`watch_with`・`Terminated` / `PostStop`） | 中級 | typed | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/GracefulStopDocSpec.scala`（`#master-actor`, `#worker-actor`, `#master-actor-watch`, `#master-actor-watchWith`） |
| 32 | `typed_behavior_interceptor` | `Behaviors::intercept`・`BehaviorInterceptor` による部分ハンドラ合成 | 応用 | typed | Pekko 原典なし（fraktor の拡張） |
| 33 | `typed_mini_chatroom` | ミニアプリ：チャットルーム（`ChatRoom`・`Session`・`Gabbler`・`Main`） | 中級 | typed | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/IntroSpec.scala`（`#chatroom-protocol`, `#chatroom-behavior`, `#chatroom-gabbler`, `#chatroom-main`） |
| 34 | `typed_mini_bank_account` | ミニアプリ：銀行口座（永続化なし・開設・入金・出金・残高不足拒否・照会・閉鎖） | 中級 | typed | Pekko 原典なし（fraktor の拡張） |
| 35 | `typed_iot_tutorial` | IoT チュートリアル（階層・`IotSupervisor`・`Device`・`DeviceGroup`・`DeviceManager`・`DeviceGroupQuery`） | 応用 | typed | `docs/src/test/scala/typed/tutorial_1/`〜`tutorial_5/` |
| 36 | `custom_port_minimal` | `fraktor-actor-port` 自前実装（仮想時計・手動駆動ループ） | 中級 | port / extension | Pekko 原典なし（fraktor の拡張） |
| 37 | `no_std_minimal`（結合試験） | `std` なし・`alloc` だけの組込みビルド（`thumbv7em-none-eabihf`） | 中級 | no_std / extension | Pekko 原典なし（fraktor の拡張） |
| 38 | `typed_adapted_response` | `message_adapter` で開始・進捗・完了を受け取り、翻訳結果を依頼元へ返す | 中級 | typed | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/InteractionPatternsSpec.scala`（`#adapted-response`） |
| 39 | `typed_actor_ask` | `ActorContext::ask` で応答を自分宛てのメッセージに変換し、依頼 ID を保持する | 中級 | typed | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/InteractionPatternsSpec.scala`（`#actor-ask`） |
| 40 | `typed_actor_ask_with_status` | `ActorContext::ask_with_status` で `StatusReply` から成功値と拒否理由を取り出す | 中級 | typed | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/InteractionPatternsSpec.scala`（`#actor-ask-with-status`） |
| 41 | `typed_supervision_strategies` | `restart` と `resume` で失敗後の状態を比べ、エラー型ごとの監督と再起動の上限を確かめる | 中級 | typed | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/supervision/SupervisionCompileOnly.scala`（`#restart`、`#resume`、`#restart-limit`、`#multiple`、`#wrap`、`#top-level`） |
| 42 | `typed_supervision_lifecycle` | 再起動時に子を作り直す場合と維持する場合を比べ、`PreRestart` と `PostStop` を受け取る | 中級 | typed | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/supervision/SupervisionCompileOnly.scala`（`#restart-stop-children`、`#restart-keep-children`、`#restart-PreRestart-signal`） |
| 43 | `typed_supervision_backoff` | ローカルアクターで `restart_with_backoff` の再起動間隔が伸びることを確かめる | 中級 | typed | `cluster-typed/src/test/scala/docs/org/apache/pekko/cluster/typed/SingletonCompileOnlySpec.scala`（`#backoff` の監督戦略） |
| 44 | `typed_supervision_bubbling` | `Terminated` を処理しない親が `DeathPactError` で順に失敗し、最上位のアクターが再起動する | 中級 | typed | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/FaultToleranceDocSpec.scala`（`#bubbling-example`） |
| 45 | `typed_timer_buncher` | 最初のメッセージから単発タイマーを開始し、期限か上限件数でバッチを送る | 中級 | typed | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/InteractionPatternsSpec.scala`（`#timer`） |
| 46 | `typed_tail_chopping` | 応答が来ないときに予備の宛先へ問い合わせ、最初の応答か最終タイムアウトを返す | 応用 | typed | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/TailChopping.scala`（`#behavior`） |
| 47 | `typed_mini_rate_limiter` | 固定遅延タイマーで許可を 1 件ずつ補充し、待機順に渡す。待機枠が満杯なら拒否する | 中級 | typed | Pekko 原典なし（fraktor の拡張） |
| 48 | `typed_logging` | `ActorContext::log()` で出したログを `LoggingTestKit` で確認する。ロガー名、プレースホルダー、`Behaviors::log_messages`、`Behaviors::with_mdc`、`ActorTags`、条件を組み合わせた照合も扱う | 初級 | typed | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/LoggingDocExamples.scala`（`#context-log`, `#test-logging`, `#logger-name`, `#info2`, `#infoN`, `#logMessages`, `#withMdc`, `#tags`, `#test-logging-criteria`） |
| 49 | `typed_mailbox_selection` | `spawn_with_props` で子のメールボックスを容量または設定名で選び（ディスパッチャーも併せて指定する）、各子が受け取ったメッセージを表示する | 初級 | typed | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/MailboxDocSpec.scala`（`#select-mailbox`, `#interoperability-with-dispatcher`） |
| 50 | `typed_dispatcher_selection` | 子のディスパッチャーを選び、暗黙と明示の既定、親と同じ指定、名前付き設定、設定のメールボックスも指定した親と同じ指定でメッセージを処理するワーカーを比較する | 初級 | typed | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/DispatchersDocSpec.scala`（`#spawn-dispatcher`, `#interoperability-with-mailbox`） |
| 51 | `classic_consistent_hashing_router` | 鍵の consistent hash で routee を選ぶ pool に cache を分け、`ConsistentHashable`・hash mapping・`ConsistentHashableEnvelope` の 3 通りで鍵を渡す | 中級 | classic | `docs/src/test/scala/docs/routing/ConsistentHashingRouterDocSpec.scala`（`#cache-actor`, `#consistent-hashing-router`） |
| 52 | `classic_graceful_stop` | `graceful_stop_with` と独自の停止メッセージ（`Shutdown`）でコーディネーターを止める。コーディネーターはワーカーを `watch` して `PoisonPill` で止め、`change_behavior` で停止中の振る舞いに切り替えて新しい仕事を断り、ワーカーの `Terminated` で自分を止める | 中級 | classic | `docs/src/test/scala/docs/actor/ActorDocSpec.scala`（`#gracefulStop-actor`, `#gracefulStop`） |
| 53 | `classic_backoff_supervisor` | `BackoffSupervisor` と `BackoffOpts`（`on_stop` / `on_failure`・手動/自動リセット・カスタム監督戦略）で止まった子・失敗した子を指数バックオフで作り直す | 中級 | classic | `docs/src/test/scala/docs/pattern/BackoffSupervisorDocSpec.scala`（`#backoff-stop`, `#backoff-fail`, `#backoff-custom-stop`, `#backoff-custom-fail`） |
| 54 | `typed_per_session_child` | リクエストごとに匿名のセッション子アクターを `spawn_anonymous` で起動し、`Keys` と `Wallet` の応答が揃ったら返信して自身を停止する | 中級 | typed | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/InteractionPatternsSpec.scala`（`#per-session-child`） |
| 55 | `typed_pipe_to_self` | `ActorContext::pipe_to_self` で非同期 `Future` の結果をアクターのメッセージループへ安全に戻し、同時実行数を上限で制御する | 中級 | typed | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/InteractionPatternsSpec.scala`（`#pipeToSelf`） |
| 56 | `typed_receptionist` | `Receptionist` による型付きサービス発見（`Register`・`Subscribe`・`message_adapter` を用いた `Find`・`Deregister`） | 中級 | typed | `cluster-typed/src/test/scala/docs/org/apache/pekko/cluster/typed/ReceptionistExample.scala`（`#ping-service`, `#pinger`, `#pinger-guardian`, `#find`, `#deregister`） |
| 57 | `typed_event_stream` | 型付き `EventStream` の `DeadLetter` 購読と `AllDeadLetters` 親チャネル購読（`DeadLetter`・`Dropped`・`SuppressedDeadLetter`・`UnhandledMessage`） | 中級 | typed | `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/eventstream/EventStreamDocSpec.scala`（`#listen-to-dead-letters`, `#listen-to-super-class`） |
| 58 | `typed_routers` | 型付き `Routers`（`Routers::pool`・`PoolRouter::with_broadcast_predicate`・`Receptionist` 連携の `Routers::group`・ラウンドロビン/コンシステントハッシュ/ランダムの各ルーティング戦略・`PoolRouter::with_routee_props` によるブロッキング用ディスパッチャーでのルーティー実行・コンシステントハッシュのグループ） | 中級 | typed | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/RouterSpec.scala`（`#routee`, `#pool`, `#broadcast`, `#group`, `#strategy`, `#pool-dispatcher`, `#consistent-hashing`） |
| 59 | `typed_aggregator` | `message_adapter` で複数アクターから応答を集め、`ActorContext::set_receive_timeout` で部分結果を返す汎用 `aggregator` と、それを 2 種類のホテルのプロトコルで使う顧客 | 中級 | typed | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/Aggregator.scala`（`#behavior`）、`AggregatorSpec.scala`（`#usage`） |
| 60 | `classic_pipe_to` | `AskFuture::pipe_to` で保存結果を元の依頼者に返し、同時に処理する更新を 10 件までに制限する | 中級 | classic | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/InteractionPatternsSpec.scala` (`#pipeToSelf`), `actor/src/main/scala/org/apache/pekko/pattern/PipeToSupport.scala` |
| 61 | `classic_dispatcher_selection` | `Props::with_dispatcher` で classic の子のディスパッチャーを選び（暗黙の既定、`DEFAULT_DISPATCHER_ID` の明示、名前付き）、処理したワーカーのスレッドを比べる。名前を付けない子は、親が別のディスパッチャーで動いていても既定のディスパッチャーで動く | 初級 | classic | `docs/src/test/scala/docs/dispatcher/DispatcherDocSpec.scala`（`#defining-dispatcher-in-code`） |
| 62 | `classic_mailbox_selection` | `Props::with_mailbox` で classic の子に名前付きの有界メールボックスを選び、各子が受け取った数を表示する | 初級 | classic | `docs/src/test/scala/docs/dispatcher/DispatcherDocSpec.scala`（`#defining-mailbox-in-code`） |
| 63 | `classic_logging` | `Props::diagnostic` で渡したログから classic のアクターが DEBUG・INFO・WARNING を出し、`EventFilter` と `FraktorSpec::intercept` で確かめる | 初級 | classic | `docs/src/test/scala/docs/event/LoggingDocSpec.scala`（`#my-actor`） |
| 64 | `classic_aggregator` | ホテルの見積もりを価格順にまとめる。応答しないホテルがあるときは受信タイムアウトで届いた分だけを返す。 | 中級 | classic | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/Aggregator.scala` (`#behavior`) |
| 65 | `classic_per_session_child` | 依頼ごとに子アクターを起動して鍵と財布を集める。依頼者が待ち時間に上限を設けても、ほかの依頼は独立して完了する。 | 中級 | classic | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/InteractionPatternsSpec.scala` (`#per-session-child`) |
| 66 | `classic_tail_chopping` | 主系の応答が遅ければ予備にも問い合わせ、先に届いた結果を返す。両方から応答がなければタイムアウトを通知する。 | 中級 | classic | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/TailChopping.scala` (`#behavior`) |
| 67 | `typed_coordinated_shutdown` | 型付き `CoordinatedShutdown`（フェーズ実行・`add_task`・`add_cancellable_task`・`TypedActorRefOps::to_classic` 経由の `add_actor_termination_task`・カスタム `Reason`・`ActorSystem::terminate`） | 中級 | typed | `docs/src/test/scala/docs/actor/typed/CoordinatedActorShutdownSpec.scala`, `docs/src/test/scala/docs/actor/ActorDocSpec.scala` |
| 68 | `typed_scheduler` | 型付き `ActorSystem::scheduler()` と `ActorContext::schedule_once`（単発メッセージ・クロージャ・固定遅延/固定レート周期・キャンセル） | 中級 | typed | `docs/src/test/scala/docs/actor/SchedulerDocSpec.scala`（`#schedule-one-off-message`・`#schedule-one-off-thunk`・`#schedule-recurring`） |
| 69 | `typed_graceful_stop` | `graceful_stop_with` と `CoordinatorCommand::Shutdown` で型付きコーディネーターを止める。コーディネーターはワーカーを `watch` して `ActorContext::stop` で止め、停止中の振る舞いで新しい仕事を断り、`Signal::Terminated` で `Behaviors::stopped` を返す | 中級 | typed | `docs/src/test/scala/docs/actor/ActorDocSpec.scala`（`#gracefulStop-actor`, `#gracefulStop`） |
| 70 | `typed_receive_timeout` | 型付き `ActorContext::set_receive_timeout` と `ActorContext::cancel_receive_timeout`（初期タイムアウト・更新・メッセージによるリセット・キャンセル） | 基本 | typed | `docs/src/test/scala/docs/actor/ActorDocSpec.scala`（`#receive-timeout`） |
| 71 | `classic_mini_bank_account` | ミニアプリ：銀行口座（永続化なし・開設・入金・出金・残高不足と上限超過の拒否・照会・閉鎖） | 中級 | classic | Pekko 原典なし（fraktor の拡張） |
| 72 | `classic_mini_chatroom` | ミニアプリ：チャットルーム（`ChatRoom`・`Session`・`Gabbler`、名前検証とブロードキャスト） | 中級 | classic | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/IntroSpec.scala`（`#chatroom-protocol`, `#chatroom-behavior`, `#chatroom-gabbler`, `#chatroom-main`） |
| 73 | `classic_iot_tutorial` | IoT チュートリアル（階層・`IotSupervisor`・`Device`・`DeviceGroup`・`DeviceManager`・`DeviceGroupQuery`） | 応用 | classic | `docs/src/test/scala/docs/tutorial_1/`〜`tutorial_5/` |
| 74 | `typed_standalone_ask` | アクターシステムの外部からスタンドアロン `AskPattern::ask` で型付き応答を問い合わせ、成功応答と拒否応答を扱う。応答の要らない依頼は `ignore_ref` に返させる | 中級 | typed | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/InteractionPatternsSpec.scala`（`#standalone-ask`, `#standalone-ask-fail-future`, `#ignore-reply`） |
| 75 | `typed_standalone_ask_with_status` | アクターシステムの外部からスタンドアロン `AskPattern::ask_with_status` で `StatusReply` の成功値と `ErrorMessage` 拒否理由を取り出す | 中級 | typed | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/InteractionPatternsSpec.scala`（`#standalone-ask-with-status`, `#standalone-ask-with-status-fail-future`） |
| 76 | `typed_pubsub_topic` | 型付き PubSub `Topic`（`Topic::create`・`Topic::subscribe`・`Topic::unsubscribe`・`Topic::publish`・`Topic::get_topic_stats`・`Receptionist` 経由の複数インスタンス配信） | 中級 | typed | `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/pubsub/PubSubExample.scala`（`#start-topic`, `#subscribe`, `#publish`） |
| 77 | `remote_testkit_multi_node` | `fraktor-remote-testkit`（`FakeClock`・`FakeTimer`・`FakeTransport`）を使った決定的なマルチノードリモーティング（擬似分断・メッセージ欠落・タイマー駆動のハンドシェイク復旧） | 中級 | remote | Pekko 原典なし（fraktor の拡張） |
| 78 | `remote_serializer_and_envelope` | カスタム `RemoteSerializerPort` レジストリ（JSON とコンパクトバイナリ）、`InboundEnvelope` ヘッダ検査、シリアライズ失敗時の送信ドロップ計数、`StdRemoteBundle` によるループバック TCP（`127.0.0.1:0`）往復 | 中級 | remote | Pekko 原典なし（fraktor の拡張） |
| 79 | `remote_diagnostics_and_quarantine` | `PhiAccrualFailureDetector` と `RemoteDeathWatch` による決定的なノード障害検知、通常隔離と無害隔離（`QuarantineAssociation`）の対比、`RecordingFlightRecorder` と `RollingEventLog` の診断記録 | 中級 | remote | Pekko 原典なし（fraktor の拡張） |
| 80 | `remote_ping_pong` | エフェメラル `127.0.0.1:0` ポートで起動した 2 つの classic `ActorSystem` 間の Artery TCP ping-pong（`StdRemoteBundle`・`ArteryAssociation`・`ControlConnection`・`InboundConnection`） | 中級 | remote | Pekko 原典なし（fraktor の拡張） |
| 81 | `remote_actor_selection` | Artery TCP 上での Protobuf `SelectionEnvelope` 伝送、受信バイト列からの `ActorSelectionQueueDistributor` 送受信レーン計算、およびノード間の `Identify` / `ActorIdentity` 解決 | 中級 | remote | Pekko 原典なし（fraktor の拡張） |
| 82 | `remote_association_lifecycle` | Artery TCP のアソシエーション確立、TCP 上のハートビートと決定的 `ManualClock` による `RemoteDeathWatch` / `PhiAccrualFailureDetector`、クォランティン強制、置換 TCP ピアによる再生成、およびトランスポート終了イベント駆動の `ArteryTransportShutdown` | 中級 | remote | Pekko 原典なし（fraktor の拡張） |
| 83 | `edge_gateway_lifecycle` | 2 台のデバイスをつなぐハブアンドスポーク型のエッジゲートウェイ。登録、`EdgeActorId` による転送、オフライン中の両端でのメッセージ保持、待ち時間後の再接続、終了時の未配信メッセージの報告（`EdgeClientBridge`・`EdgeGatewaySession`・自前の `EdgeLinkPort`） | 中級 | edge | Pekko 原典なし（fraktor の拡張） |
| 84 | `coordination_lease_lifecycle` | `CoordinationSetup`・`LeaseProvider::get_lease`・メモリ上の `Lease` 実装によるリースの一巡（取得、2 つの所有者の相互排他、`check_lease`、解放、別の所有者への引き継ぎ、リース喪失の通知） | 基本 | coordination | `docs/src/test/scala/docs/coordination/LeaseDocSpec.scala`（`#lease-example`, `#lease-usage`, `#lost-callback`） |
| 85 | `stream_linear_operators_cookbook` | 線形オペレーター（`map`・`filter`・`fold`・`grouped`・`scan`・`mapConcat`・`take`）と値を返すシンク（`Sink.fold`・`Sink.seq`・`Sink.foreach`）をアクターシステム上で実行 | 初級 | stream | `docs/src/test/scala/docs/stream/operators/Map.scala`（`#map`）, `docs/src/test/scala/docs/stream/operators/sourceorflow/Filter.scala`（`#filter`）, `docs/src/test/scala/docs/stream/operators/sourceorflow/Fold.scala`（`#histogram`, `#fold`）, `docs/src/test/scala/docs/stream/operators/sourceorflow/Grouped.scala`（`#grouped`）, `docs/src/test/scala/docs/stream/operators/sourceorflow/Scan.scala`（`#scan`）, `docs/src/test/scala/docs/stream/operators/sourceorflow/MapConcat.scala`（`#map-concat`）, `docs/src/test/scala/docs/stream/operators/sourceorflow/Take.scala`（`#take`）, `docs/src/test/scala/docs/stream/operators/sink/Fold.scala`（`#fold`）, `docs/src/test/scala/docs/stream/operators/sink/Collection.scala`（`#collection`） |
| 86 | `stream_supervision_error_handling` | ストリームの失敗処理：既定の停止、グラフ全体または一部の区間への `SupervisionDecider` による `Resume`・`Restart`、`recover`、`recoverWithRetries` | 中級 | stream | `docs/src/test/scala/docs/stream/FlowErrorDocSpec.scala`（`#stop`, `#resume`, `#resume-section`, `#restart-section`, `#recover`, `#recoverWithRetries`） |
| 87 | `stream_graph_dsl` | `GraphDsl` による分岐（`Broadcast`）と合流（`Merge`）・同じ Flow の再利用と 2 つの materialized value・未接続ポートのエラー | 初級 | stream | `docs/src/test/scala/docs/stream/GraphDSLDocSpec.scala`（`#simple-graph-dsl`, `#graph-dsl-reusing-a-flow`, `#simple-graph`） |
| 88 | `stream_kill_switch_hub` | `KillSwitches::single` / `KillSwitches::shared` の `shutdown` と `abort`・実行中の消費側へ生産側をつなぐ `MergeHub`・実行中の生産側へ消費側をつなぐ `BroadcastHub`・両者をつないだ publish-subscribe チャネル | 中級 | stream | `docs/src/test/scala/docs/stream/KillSwitchDocSpec.scala`（`#unique-shutdown`, `#unique-abort`, `#shared-shutdown`, `#shared-abort`）, `docs/src/test/scala/docs/stream/HubsDocSpec.scala`（`#merge-hub`, `#broadcast-hub`, `#pub-sub-1`, `#pub-sub-2`） |
| 89 | `stream_io_framing_compression` | `Framing::delimiter` による分割されたバイト列からの行の取り出し、`Compression` による gzip と deflate の圧縮・展開、`FileIO` による gzip ファイルの書き込みと読み取り、長すぎる行と gzip でない入力の失敗 | 初級 | stream | `docs/src/test/scala/docs/stream/cookbook/RecipeParseLines.scala`（`#parse-lines`）, `docs/src/test/scala/docs/stream/cookbook/RecipeDecompress.scala`（`#decompress-gzip`）, `docs/src/test/scala/docs/stream/io/StreamFileDocSpec.scala`（`#file-source`, `#file-sink`） |
| 90 | `stream_tcp_echo` | 空いているループバックポート上の TCP エコーサーバーとクライアント（エコーの `Flow` とつないだ `TcpConnectionStage`、両側のフレーミング、ハーフクローズ、長すぎる行）。`fraktor-stream` にはまだ `Tcp.bind` と `Tcp.outgoingConnection` がないため、ソケットはサンプル自身が開く | 中級 | stream | `docs/src/test/scala/docs/stream/io/StreamTcpDocSpec.scala`（`#echo-server-simple-handle`） |
| 91 | `stream_typed_interop` | `fraktor-stream-typed` による型付きアクターとストリームの連携：確認応答の有無それぞれの `ActorSource` と `ActorSink`・`ActorFlow::ask` / `ask_with_status`・型付き `Topic` 上の `PubSub` | 中級 | stream | `stream-typed/src/test/scala/docs/org/apache/pekko/stream/typed/ActorSourceSinkExample.scala`（`#actor-source-ref`, `#actor-source-with-backpressure`, `#actor-sink-ref`, `#actor-sink-ref-with-backpressure`）, `stream-typed/src/test/scala/docs/scaladsl/ActorFlowSpec.scala`（`#ask-actor`, `#ask`）, `stream-typed/src/test/scala/org/apache/pekko/stream/typed/scaladsl/PubSubSpec.scala` |
| 92 | `persistence_event_sourced_typed` | イベントソーシングのショッピングカート（`EventSourcedBehavior`）。ジャーナルへの保存後の応答、3 イベントごとのスナップショット、新しいアクターでのスナップショットと以降のイベントからの復旧 | 中級 | persistence | `persistence-typed/src/test/scala/docs/org/apache/pekko/persistence/typed/BasicPersistentBehaviorCompileOnly.scala`（`#behavior`, `#recovery`, `#snapshottingPredicate`） |
| 93 | `persistence_durable_state_typed` | 最新の状態を保存する在庫エントリ（`DurableStateBehavior`）。リビジョンが増えていく書き込み・更新・削除と、新しいアクターでの状態とリビジョンの復旧 | 中級 | persistence | `persistence-typed/src/test/scala/docs/org/apache/pekko/persistence/typed/DurableStatePersistentBehaviorCompileOnly.scala`（`#behavior`, `#command-handler`） |
| 94 | `typed_consistent_hashing_router` | 鍵の consistent hash で選んだルーティーに型付きキャッシュを分け、`PoolRouter::with_consistent_hashing_routing` に渡す 1 つの関数ですべてのコマンドの鍵を決める | 中級 | typed | `docs/src/test/scala/docs/routing/ConsistentHashingRouterDocSpec.scala`（`#cache-actor`, `#consistent-hashing-router`） |
| 95 | `typed_hotswap_become` | 次の `Behavior` を返す型付き HotSwap。`push_behavior` / `pop_behavior` の代わりに、前の `Behavior` を値として持って返す | 基本 | typed | `docs/src/test/scala/docs/actor/ActorDocSpec.scala`（`#hot-swap-actor`, `#swapper`） |
| 96 | `stream_typed_actor_flow_ask` | `ActorFlow`：逆順に答えるアクターへの `ask`・`ask_with_context`・拒否で失敗する `ask_with_status`・再開する監督戦略で拒否を飛ばす `ask_with_status_and_context` | 中級 | stream | `stream-typed/src/test/scala/docs/scaladsl/ActorFlowSpec.scala`（`#ask-actor`, `#ask`） |
| 97 | `stream_typed_actor_source_backpressure` | 完了・失敗・2 種類のあふれ戦略を示す `ActorSource::actor_ref` と、消費側が要求した分だけ送り、取り消しにも気づく供給アクターを使う `ActorSource::actor_ref_with_backpressure` | 中級 | stream | `stream-typed/src/test/scala/docs/org/apache/pekko/stream/typed/ActorSourceSinkExample.scala`（`#actor-source-ref`, `#actor-source-with-backpressure`） |
| 98 | `stream_typed_actor_sink_ack` | `ActorSink::actor_ref` と、まとまりを保存し終えるまで確認応答を保留する、状態を持つ書き込みアクターを使う `ActorSink::actor_ref_with_backpressure` | 中級 | stream | `stream-typed/src/test/scala/docs/org/apache/pekko/stream/typed/ActorSourceSinkExample.scala`（`#actor-sink-ref`, `#actor-sink-ref-with-backpressure`） |
| 99 | `stream_typed_pubsub_materializer` | 型付き `Topic` 上の `PubSub::source` と `PubSub::sink` を、`StreamTypedBundle` のシステム用とアクター用のマテリアライザーで動かし、それぞれが終わるときのストリームの扱いを示す | 中級 | stream | `stream-typed/src/test/scala/org/apache/pekko/stream/typed/scaladsl/PubSubSpec.scala`, `stream-typed/src/test/scala/org/apache/pekko/stream/typed/scaladsl/MaterializerForTypedSpec.scala` |
| 100 | `typed_adaptor_std_hello` | 既定の `std` ランタイムで `typed_adaptor_greeter` を動かす Typed `ActorSystem`（ランタイム指定なし、hello + `AskPattern::ask` + `when_terminated`） | 入門 | typed | Pekko 原典なし（fraktor の拡張） |
| 101 | `typed_adaptor_tokio_hello` | `TokioRuntimeSetup` で同じ `typed_adaptor_greeter` ガーディアンを動かす Typed `ActorSystem::create_with_setup`（hello + `#[tokio::main] async fn main` の中で `AskPattern::ask` と `when_terminated` を `.await`、`--features tokio`） | 入門 | typed | Pekko 原典なし（fraktor の拡張） |

### テスト例（`examples/tests/`）

- `typed_sync_testing`: `BehaviorTestKit` / `TestInbox` による同期テスト例（原典: `actor-testkit-typed/src/test/scala/docs/org/apache/pekko/actor/testkit/typed/scaladsl/SyncTestingExampleSpec.scala`）
- `typed_async_testing`: `ActorTestKit` / `TestProbe` による非同期テスト例（原典: `actor-testkit-typed/src/test/scala/docs/org/apache/pekko/actor/testkit/typed/scaladsl/AsyncTestingExampleSpec.scala`）
- `typed_timer_patterns`: 上のタイマー 3 例と同じアクターを `ActorTestKit` で起動し、実際のタイマー発火と応答を確認する（`cargo test -p fraktor-examples --test integration typed_timer_patterns`）
- `typed_logging`: 実行例と同じアクターを実際の `ActorSystem` で動かし、INFO ログ、起動時に設定したロガー名、`info2`・`info_n` のプレースホルダー、`log_messages` の TRACE ログ、固定と受信ごとの MDC、タグ付きの子の `pekkoTags`、ASCII でない入力 2 件の拒否を原因・正規表現・マーカー・件数で照合し、ASCII の入力では拒否のログが出ないことを確認する（`cargo test -p fraktor-examples --test integration typed_logging`）
- `typed_mailbox_selection` は実行例と同じ親子を起動する。各子が処理を始める前に 3 件ずつ送り、容量 2 の子が `[1, 2]`、名前付き設定で容量 1 を指定した子が `[1]` を受け取ることを、どちらも既定のディスパッチャーを併せて指定した状態で確認する（`cargo test -p fraktor-examples --test integration typed_mailbox_selection`）。
- `typed_dispatcher_selection` は実行例と同じ親子にメッセージを送り、各子の応答を既定ディスパッチャーのタスクと親の応答に照らして、どのワーカーが処理したかを確かめる。容量 1 の `your-mailbox` を指定した親と同じディスパッチャーの子が、親の唯一のワーカーで動き、親がそのワーカーを使っている間に送った `[1, 2, 3]` のうち `[1]` だけを受け取り、その後に `[4]` を受け取ることも確かめる（`cargo test -p fraktor-examples --test integration typed_dispatcher_selection`）。
- `classic_consistent_hashing_router` は実行例と同じ pool を起動し、40 個の鍵を `ConsistentHashableEnvelope` で入れてから `Get` で全部読め、半分を `Evict` したあとに消した鍵だけが `None` になることを確かめる（`cargo test -p fraktor-examples --test integration classic_consistent_hashing_router`）。
- `classic_graceful_stop` は実行例と同じコーディネーターを起動し、停止前の仕事には断りが返らないこと、`Shutdown` の後に届いた仕事が 2 件とも断られること、ワーカーと自分が止まって `graceful_stop_with` の結果が `true` になることを確かめる（`cargo test -p fraktor-examples --test integration classic_graceful_stop`）。
- `classic_backoff_supervisor` は実行例と同じ 4 つの `BackoffSupervisor` 設定を起動し、`on_stop`・`on_failure` での子への転送と 3 秒未満の待機・3.6 秒までの再生成、手動リセットと 10 秒自動リセット、`#backoff-custom-fail` で `Kill` が親へエスカレートし既定の `#backoff-fail` ではしないことを確かめる（`cargo test -p fraktor-examples --test integration classic_backoff_supervisor`）。
- `typed_per_session_child_test` は `ActorTestKit` 上で `home` と `prepare_to_leave_home` を起動し、`Keys` 先着・`Wallet` 先着の両順序での応答組み立て、複数セッションの匿名起動、および完了後の子アクター停止を確かめる（`cargo test -p fraktor-examples --test typed_per_session_child_test`）。
- `typed_pipe_to_self_test` は `ActorTestKit` 上で `customer_repository` を起動し、`UpdateSuccess`・`UpdateFailure`、`MAX_OPERATIONS_IN_PROGRESS`（10 件）到達時の拒否、および進行中 Future 完了後の回復を確かめる（`cargo test -p fraktor-examples --test typed_pipe_to_self_test`）。
- `typed_receptionist_test` は実行例と同じ `guardian`・`ping_responder`・`pinger`・`ping_coordinator` を `ActorTestKit` 上で起動し、`Subscribe`・`message_adapter` を使った `Find`・`Deregister` による一覧更新を確かめる（`cargo test -p fraktor-examples --test typed_receptionist_test`）。
- `typed_event_stream_test` は実行例と同じ `dead_letter_listener`・`all_dead_letter_listener`・`unhandled_worker` を `ActorTestKit` 上で起動し、`DeadLetter`・`Dropped`・`SuppressedDeadLetter`・`UnhandledMessage` の受信と型付きペイロード取り出しを確かめる（`cargo test -p fraktor-examples --test typed_event_stream_test`）。
- `typed_routers_test` は実行例と同じ `log_pool`・`broadcast_pool`・`group_router`・`round_robin_group_router`・`consistent_hashing_pool`・`random_pool`・`blocking_pool`・`consistent_hashing_group` を `ActorTestKit` 上で起動し、ラウンドロビン分散、ブロードキャスト配信、`Receptionist` 連携グループルーティング、プールとグループでのコンシステントハッシュの同一キー固定、およびルーティーがブロッキング用ディスパッチャーのスレッドで動くことを確かめる（`cargo test -p fraktor-examples --test typed_routers_test`）。
- `typed_aggregator_test` は `ActorTestKit` 上で `aggregator` と `aggregate_quotes` を起動し、全応答の集約、`expected_replies` 件揃うまでの待機、`set_receive_timeout` による部分集約・空集約、`expected_replies` が 0 のときに受信タイムアウトまでに届いた応答をすべて集約すること、および完了後の自己停止を確かめる。`hotel_customer` が見積もりのホテルと価格のホテルから最安の申し出、タイムアウトまでに届いた申し出、または `N/A` をログに出すことも確かめる（`cargo test -p fraktor-examples --test typed_aggregator_test`）。
- `classic_dispatcher_selection` は実行例と同じ親子をディスパッチャーごとに 1 スレッドのプールで動かし、暗黙と明示の既定の子がシステム既定のワーカーで、`my-dispatcher` の子が親のワーカーで動くことを確かめる（`cargo test -p fraktor-examples --test integration classic_dispatcher_selection`）。
- `classic_mailbox_selection` は実行例と同じ親を起動し、どちらの子も動く前に 3 件ずつ送り、既定のメールボックスの子が `[1, 2, 3]`、名前付きの容量 1 のメールボックスの子が `[1]` を受け取ることを確かめる（`cargo test -p fraktor-examples --test integration classic_mailbox_selection`）。
- `classic_logging` は同じアクターを `FraktorSpec` 上で作り、DEBUG の `Starting`、INFO の `Received test`、WARNING の `Received unknown message: <text>` を `EventFilter` で捕まえる（`cargo test -p fraktor-examples --test integration classic_logging`）。
- `typed_coordinated_shutdown` はフェーズ実行、キャンセル済みタスクのスキップ、`add_actor_termination_task` による型付きワーカー停止、カスタム `Reason` と `ActorSystem::terminate`、および不明フェーズ・空タスク名の拒否を確かめる（`cargo test -p fraktor-examples --test integration typed_coordinated_shutdown`）。
- `typed_scheduler` は `ActorContext::schedule_once`・`Scheduler::schedule_with_fixed_delay`・`Scheduler::schedule_at_fixed_rate`・キャンセル、および 0 周期・終了後スケジュールの拒否を確かめる（`cargo test -p fraktor-examples --test integration typed_scheduler`）。
- `typed_graceful_stop` は `Shutdown` 前の仕事転送、停止中の仕事拒否、ワーカー終了後のコーディネーター停止、および `Shutdown` を無視するアクターでの `AskError::AskTimedOut` を確かめる（`cargo test -p fraktor-examples --test integration typed_graceful_stop`）。
- `typed_receive_timeout` は初期タイムアウト設定、`Hello` での更新、`Ping` でのリセット、`IdleTimeout` 発火とキャンセル、および `cancel_receive_timeout` 後の古い `ReceiveTimeout` 破棄を確かめる（`cargo test -p fraktor-examples --test integration typed_receive_timeout`）。
- `typed_standalone_ask_test` は `ActorTestKit` 上で `cookie_fabric` と `cookie_fabric_with_status` を起動し、スタンドアロン `AskPattern::ask` と `AskPattern::ask_with_status` の成功応答に加え、上限（5 件以上）での拒否と無応答アクターでの `AskError::AskTimedOut` を負の対照として確かめる。`ignore_ref` に返した応答がデッドレターにならないことも確かめる（`cargo test -p fraktor-examples --test typed_standalone_ask_test`）。
- `typed_pubsub_topic_test` は実行例と同じ `topic_behavior` と `subscriber` を `ActorTestKit` 上で起動し、ローカルの複数購読者への配信、複数トピックインスタンス間の配信、別トピック隔離、および `Topic::unsubscribe` を確かめる（`cargo test -p fraktor-examples --test typed_pubsub_topic_test`）。
- `typed_manual_time_test` は `ManualTime::config()` を設定した `ActorTestKit` 上で `single_tick_actor`・`repeated_tick_actor`・`replaceable_timer_actor` を起動し、単発ティック、固定遅延の繰り返しティック、およびタイマー置換時の古いティック破棄を確かめる（原典: `actor-testkit-typed/src/test/scala/docs/org/apache/pekko/actor/testkit/typed/scaladsl/ManualTimerExampleSpec.scala`、`cargo test -p fraktor-examples --test typed_manual_time_test`）。
- `typed_actor_ask_test` は `ActorTestKit` 上で `hal` と `dave` を起動し、`ActorContext::ask` の応答 2 件が変換され、2 件目だけが依頼 ID `1` を持つこと、無応答の HAL への問い合わせがタイムアウトして `Request failed` になることを確かめる（`cargo test -p fraktor-examples --test integration typed_actor_ask_test`）。
- `typed_actor_ask_with_status_test` は `ActorTestKit` 上で `hal` と `dave` を起動し、`ActorContext::ask_with_status` が成功をその値に、`ErrorMessage` を `Request denied: <理由>` に、タイムアウトを拒否ではなく `Request failed: <エラー>` に変換することを確かめる（`cargo test -p fraktor-examples --test integration typed_actor_ask_with_status_test`）。
- `typed_adapted_response_test` は `ActorTestKit` 上で `backend` と `frontend` を起動し、翻訳結果がそれぞれの依頼元に届くこと、変換した開始・進捗・完了の報告がジョブ ID ごとにログに出ること、完了済みのジョブへの 2 度目の完了が届かないことを確かめる（`cargo test -p fraktor-examples --test integration typed_adapted_response_test`）。
- `typed_supervision_strategies_test` は `ActorTestKit` 上でカウンターを動かし、再起動で数が `1` に戻ること、再開では数が残ること、負の加算で再起動するカウンターが止まること、再起動の上限に達した 3 回目の失敗で止まることを確かめる（`cargo test -p fraktor-examples --test integration typed_supervision_strategies_test`）。
- `typed_supervision_lifecycle_test` は `ActorTestKit` 上で 2 つの親を動かし、`PreRestart` と `PostStop` が届くこと、監督の内側で作った子は再起動で止まって作り直されること、外側で作った子は同じ子のまま数も残ることを確かめる（`cargo test -p fraktor-examples --test integration typed_supervision_lifecycle_test`）。
- `typed_supervision_bubbling_test` は `ActorTestKit` 上で `boss` を動かし、ワーカーの失敗が 2 段の監視を通って `DeathPactError` としてボスに届くこと、ボスが再起動すること、作り直した系統がまた応答することを確かめる（`cargo test -p fraktor-examples --test integration typed_supervision_bubbling_test`）。
- `typed_supervision_backoff_test` は `ActorTestKit` 上で `backoff_health_responder` を動かし、1 回目の再起動が最小の待ち時間以上、2 回目がその 2 倍以上待つこと、その後に `ready` と応答することを確かめる（`cargo test -p fraktor-examples --test integration typed_supervision_backoff_test`）。
- `remote_testkit_examples` は `fraktor-remote-testkit` による決定的な分断・再試行・復旧、カスタム `RemoteSerializerPort` の送信ドロップと不一致マニフェスト拒否、および `PhiAccrualFailureDetector`・`RemoteDeathWatch`・`QuarantineAssociation`・`RecordingFlightRecorder`・`RollingEventLog` の診断を確かめる（`cargo test -p fraktor-examples --test integration remote_testkit_examples`）。
- `remote_ping_pong_test` はエフェメラル `127.0.0.1:0` ポートで 2 つの Artery TCP リスナーを起動し、双方向ハンドシェイク、ping-pong メッセージ交換、およびソケットのクリーン終了を確かめる（`cargo test -p fraktor-examples --test integration remote_ping_pong_test`）。
- `remote_actor_selection_test` は `SelectionEnvelope` の Protobuf 往復、複数パスにわたる `ActorSelectionQueueDistributor` の非定数な送受信レーン分散、および 2 ノード Artery TCP 間での `SelectionEnvelope` による `Identify` / `ActorIdentity` 解決と配信を確かめる（`cargo test -p fraktor-examples --test integration remote_actor_selection_test`）。
- `remote_association_lifecycle_test` は `PhiAccrualFailureDetector` を伴う `RemoteDeathWatch`、`QuarantineAssociation` の遷移、`ArteryTransportShutdown` の `Terminated` フェーズ収束、および実 TCP 上のクォランティン拒否・置換ピア再生成・終了イベント駆動シャットダウンを確かめる（`cargo test -p fraktor-examples --test integration remote_association_lifecycle_test`）。
- `edge_gateway_lifecycle_test` はサンプルのハブとデバイスを動かし、双方向の転送、再接続後の順序どおりの配信、ハブのキューが満杯のときに失われるメッセージ、未登録デバイスの拒否、送信キューの満杯・リンクの切断・宛先に大きすぎるメッセージがあってもほかのメッセージを失わないこと、終了時に返る未配信メッセージを確かめる（`cargo test -p fraktor-examples --test integration edge_gateway_lifecycle_test`）。
- `edge_gateway_lifecycle_mbt_test` は Quint モデル `crates/edge/kernel/specs/impl/edge_gateway_lifecycle_example_impl.qnt` の実行列をサンプルのハブとデバイスで再生し、規則を1つずつ壊したモデルとは、その規則の箇所で食い違うことを確かめる（`FRAKTOR_MBT_MODE=cache cargo test -p fraktor-examples --test edge_gateway_lifecycle_mbt_test -- --ignored`）。
- `coordination_lease_test` は `LeaseProvider` からメモリ上のリースを取得し、相互排他、解放と 2 番目の所有者への引き継ぎ、保持者だけがリースを解放できること、リースの喪失が保持者に理由付きで 1 度だけ届くことを確かめる（`cargo test -p fraktor-examples --test integration coordination_lease_test`）。
- `coordination_lease_mbt_test` は Quint モデル `crates/coordination/domain/specs/impl/coordination_lease_example_impl.qnt` の実行列を例のリースと調停役で再生し、規則を 1 つずつ破ったモデルとは、破った規則の所で食い違うことも確かめる（`FRAKTOR_MBT_MODE=cache cargo test -p fraktor-examples --test coordination_lease_mbt_test -- --ignored`）。
- `stream_linear_operators_cookbook_test` は実行例と同じグラフを実際の `ActorSystem` 上で動かし、各オペレーターとシンクが届ける要素、別のフィルター条件・グループの大きさ・`take` の件数での結果、2 回目の実行でも新しい結果が得られることを確かめる（`cargo test -p fraktor-examples --test integration stream_linear_operators_cookbook_test`）。
- `stream_supervision_error_handling_test` は実行例と同じグラフを実際の `ActorSystem` 上で動かし、各戦略の結果を確かめる。負の対照として、合わない判定関数、一致しない `recover` の関数、試行回数 0 でも動かす（`cargo test -p fraktor-examples --test integration stream_supervision_error_handling_test`）。
- `stream_graph_dsl_test` は実行例と同じグラフを動かし、両方の分岐が `Merge` に届くこと、要求した数だけ配送されること、2 つの Sink の materialized value が残ること、下流のない `Zip` が拒否されることを確かめる（`cargo test -p fraktor-examples --test integration stream_graph_dsl_test`）。
- `stream_kill_switch_hub_test` は実行例と同じグラフを動かし、`shutdown` と `abort` がそのスイッチのストリームだけを完了・失敗させること、使用済みの `SharedKillSwitch` が後から始めたストリームも終わらせること、`MergeHub` が生産側の失敗後も動き続けること、`BroadcastHub` がバッファの範囲内で全要素を各消費側へ届け、完了と失敗を後から来た消費側にも伝えること、publish-subscribe チャネルに購読側が出入りできること、不正なバッファサイズが拒否されることを確かめる（`cargo test -p fraktor-examples --test integration stream_kill_switch_hub_test`）。
- `stream_io_framing_compression_test` は実行例と同じパイプラインを動かし、チャンクの境界をまたぐ行、gzip と deflate の圧縮・展開、gzip ファイルの読み書きを確かめる。失敗する例として、`maximum_frame_length` を超える行、空の区切り、圧縮されていない入力、書き換えた gzip のチェックサム、存在しないファイルも確かめる。一時ディレクトリが既存のパスを使わないことと、所有者がパニックしても削除されることも確かめる（`cargo test -p fraktor-examples --test integration stream_io_framing_compression_test`）。
- `stream_tcp_echo_test` は実行例と同じエコーサーバーとクライアントを空いているループバックポートで動かし、応答と両側の終了を、5,000 行の順序も含めて確かめる。ソケットの中断 (`Abort`) が相手に接続のリセットとして届き、通常の終了と区別されることも確かめる。失敗や切断の例として、最大長を超える行、行の途中または接続直後に閉じるクライアント、拒否された接続も確かめる（`cargo test -p fraktor-examples --test integration stream_tcp_echo_test`）。
- `stream_tcp_echo_mbt_test` は Quint モデル `crates/stream/kernel/specs/impl/stream_tcp_echo_example_impl.qnt` の実行列を、サンプルのソケットと実際のループバック接続で再生し、規則を1つずつ壊したモデルとは、その規則の箇所で食い違うことを確かめる（`FRAKTOR_MBT_MODE=cache cargo test -p fraktor-examples --test stream_tcp_echo_mbt_test -- --ignored`）。
- `stream_typed_interop_test` は実行例と同じアクターとストリームの部品を `ActorTestKit` 上で動かし、完了、失敗メッセージ、バッファあふれと `DropHead`、確認応答より前に送った要素、`Ack` ごとの待機、返信の順序、ask のタイムアウト、相手アクターの停止、`StatusReply` のエラー、取り消しによる `Topic` の購読解除、および `OverflowStrategy::Backpressure` に対する型付きエラーを確かめる（`cargo test -p fraktor-examples --test integration stream_typed_interop_test`）。
- `persistence_event_sourced_typed_test` は `ActorTestKit` とインメモリのジャーナル・スナップショットストアで同じカートを動かし、新しいアクターでの復旧、ジャーナルを消した後のスナップショットだけからの復旧、拒否したコマンドがイベントを保存しないことを確かめる（`cargo test -p fraktor-examples --test integration persistence_event_sourced_typed_test`）。
- `persistence_durable_state_typed_test` は `ActorTestKit` とインメモリのストアで同じ在庫エントリを動かし、書き込みと削除のリビジョン、状態とリビジョンの復旧、書き込みの失敗時に応答がなく保存済みの状態が残ることを確かめる（`cargo test -p fraktor-examples --test integration persistence_durable_state_typed_test`）。
- `persistence_examples_mbt_test` は `crates/persistence-typed/kernel/specs/impl/` の Quint モデル `persistence_cart_example_impl.qnt` と `persistence_stock_example_impl.qnt` の実行列を、再起動と書き込みの失敗も含めて、永続化サンプル 2 件のカートと在庫エントリで再生し、規則を 1 つずつ破ったモデルとは、破った規則の所で食い違うことも確かめる（`FRAKTOR_MBT_MODE=cache cargo test -p fraktor-examples --test persistence_examples_mbt_test -- --ignored`）。
- `typed_consistent_hashing_router_test` は `ActorTestKit` 上で `cache_pool` を動かし、入れた 37 個の鍵がすべて読めること、`Evict` した鍵だけが消えること、同じ鍵が常に同じルーティーに届き、鍵全体は複数のルーティーに分かれることを確かめる（`cargo test -p fraktor-examples --test integration typed_consistent_hashing_router_test`）。
- `typed_consistent_hashing_router_mbt_test` は Quint モデル `crates/actor-typed/kernel/specs/boundary/typed_consistent_hashing_cache_example_boundary.qnt` の経路を `cache_pool` で再生し（2 つの鍵は同じルーティー、3 つ目は別のルーティー）、壊したモデルとはそれぞれ壊した項目・応答の所で食い違うことを確かめる（`FRAKTOR_MBT_MODE=cache cargo test -p fraktor-examples --test typed_consistent_hashing_router_mbt_test -- --ignored`）。
- `typed_hotswap_become_test` は `ActorTestKit` 上で `hot_swap` と `swapper` を動かし、最初のコマンドには応答しないこと、今の気分と同じコマンドにだけ応答すること、`swapper` が `Ho` のたびに前の振る舞いへ戻ることを確かめる（`cargo test -p fraktor-examples --test integration typed_hotswap_become_test`）。
- `typed_hotswap_become_mbt_test` は Quint モデル `crates/actor-typed/kernel/specs/boundary/typed_hotswap_example_boundary.qnt` の経路を `hot_swap` と `swapper` で再生し、壊したモデルとはそれぞれ壊した応答・気分・言葉の所で食い違うことを確かめる（`FRAKTOR_MBT_MODE=cache cargo test -p fraktor-examples --test typed_hotswap_become_mbt_test -- --ignored`）。
- `stream_typed_actor_flow_ask_test` は実行例と同じアクターとフローを動かし、いくつかの並列数での返信の順序、同時に送る質問の上限、文脈の受け渡し、拒否のエラー、再開、ask のタイムアウト、相手アクターの停止、1 未満の並列数の拒否を確かめる（`cargo test -p fraktor-examples --test integration stream_typed_actor_flow_ask_test`）。
- `stream_typed_actor_flow_ask_mbt_test` は Quint モデル `crates/stream-typed/kernel/specs/impl/stream_typed_price_desk_example_impl.qnt` の実行列を、実際のストリームが `quote_flow` から質問し、テスト用プローブも質問する `price_desk` で再生し、回答の前の完了も確かめる。規則を 1 つずつ破ったモデルとは、破った規則の回答、価格、終了の所で食い違うことも確かめる（`FRAKTOR_MBT_MODE=cache cargo test -p fraktor-examples --test stream_typed_actor_flow_ask_mbt_test -- --ignored`）。
- `stream_typed_actor_source_backpressure_test` は実行例と同じソースと供給アクターを動かし、完了、失敗、2 種類のあふれ戦略、供給側が消費側より最大 1 件しか先に進まないこと、取り消し、2 種類の完了戦略、確認応答より前に送った仕事でストリームが失敗することを確かめる（`cargo test -p fraktor-examples --test integration stream_typed_actor_source_backpressure_test`）。
- `stream_typed_actor_source_backpressure_mbt_test` は Quint モデル `crates/stream-typed/kernel/specs/impl/stream_typed_job_feeder_example_impl.qnt` の実行列を、実際のストリームを動かす `job_feeder` で再生し、空の待ち行列、取り消し、早すぎる仕事、停止後の確認応答も確かめる。規則を 1 つずつ破ったモデルとは、破った規則の仕事、報告、停止の所で食い違うことも確かめる（`FRAKTOR_MBT_MODE=cache cargo test -p fraktor-examples --test stream_typed_actor_source_backpressure_mbt_test -- --ignored`）。
- `stream_typed_actor_sink_ack_test` は実行例と同じシンクとアクターを動かし、終了のメッセージ、各行が確認応答を待つこと、いくつかのまとまりの大きさ、失敗で捨てられる行、書き込みアクターの停止、マテリアライザーの停止を確かめる（`cargo test -p fraktor-examples --test integration stream_typed_actor_sink_ack_test`）。
- `stream_typed_actor_sink_ack_mbt_test` は Quint モデル `crates/stream-typed/kernel/specs/impl/stream_typed_row_writer_example_impl.qnt` の実行列を、実際のストリームが `row_sink` から行を送る `row_writer` で再生し、確認応答を保留している間の完了と失敗も確かめる。規則を 1 つずつ破ったモデルとは、破った規則の報告か停止の所で食い違うことも確かめる（`FRAKTOR_MBT_MODE=cache cargo test -p fraktor-examples --test stream_typed_actor_sink_ack_mbt_test -- --ignored`）。
- `stream_typed_auditor_mbt_test` は Quint モデル `crates/stream-typed/kernel/specs/impl/stream_typed_auditor_example_impl.qnt` の実行列を、実際のストリームが `audit_sink` から送る `auditor` で再生し、失敗、ストリームより先の停止、停止後の記録も確かめる。規則を 1 つずつ破ったモデルとは、破った規則の報告か停止の所で食い違うことも確かめる（`FRAKTOR_MBT_MODE=cache cargo test -p fraktor-examples --test stream_typed_auditor_mbt_test -- --ignored`）。
- `stream_typed_pubsub_materializer_test` は実行例と同じストリームとアクターを動かし、複数の購読側と発行側、遅い読み手に残る最新 2 件、デスクを閉じても自分のストリームだけが中断されること、停止時にトピックの購読者がいなくなること、マテリアライザーを作れない場合を確かめる（`cargo test -p fraktor-examples --test integration stream_typed_pubsub_materializer_test`）。
- `stream_typed_pubsub_materializer_mbt_test` は Quint モデル `crates/stream-typed/kernel/specs/impl/stream_typed_news_desk_example_impl.qnt` の実行列を、システムのマテリアライザーのストリームと並んで実際のトピックを読む `news_desk` で再生し、デスクを開始できない 2 通りの場合も確かめる。規則を 1 つずつ破ったモデルとは、破った規則の報告、ストリーム、購読の所で食い違うことも確かめる（`FRAKTOR_MBT_MODE=cache cargo test -p fraktor-examples --test stream_typed_pubsub_materializer_mbt_test -- --ignored`）。

結合試験形式のサンプルは `cargo test -p fraktor-examples --test integration classic_testkit_guide` で個別に実行できます。
後続のサンプル追加 PR では、末尾の番号の次から順に追記してください。
原典が存在しないサンプルには「Pekko 原典なし（fraktor の拡張）」と記載します。
