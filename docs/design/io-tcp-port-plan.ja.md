# IO 共通基盤と TCP の移植設計

[English](./io-tcp-port-plan.md) | 日本語

TCP の状態と公開メッセージは `no_std` のアクター側に置き、ソケット操作と準備完了の待機は Port 経由でホストに任せる。`TcpConnection` はアクターの受信ターン内で非ブロッキングの読み書きを試みる。接続、accept、準備完了の待機、登録解除はアダプターから通知する。組込み環境とテストも同じコマンドを使い、ホストに合った `TcpTransport` を注入する。[Issue #1756][issue]

着手の時期と段の順は設計裁定（オーナー承認、2026-12-11）に従う。classic の `IO(Tcp)` は Pekko v2.0.0 でも非推奨ではない正式 API のため `do_not_port` にせず、台帳では `unported` のまま保持し、**`stream`・`remote`・`Serialization`（#1759）の後段**で計画管理する。着手後の実装順は **W1 共通基盤 → W2 接続と通常のデータ転送 → W3 Pull Mode と半閉鎖 → W4 std・W5 Tokio → W6 ファイル転送** とする。W4 と W5 は W3 から独立して分岐できる。W6 の共通部分は W3 に依存し、両実ソケットでの完了確認には W4 と W5 が要る。各 Wave の実装範囲と完了条件は[段階実装](#段階実装)に記す。UDP は #1757、DNS は #1758、Serialization は #1759 で扱う。TLS は Stream と Remote の責務とする。

## 原典と現行コード

原典は Apache Pekko v2.0.0 の `9fbd2283b1cf701c90a1223bf621942c191db61f`。以下の Scala と Java の行番号はこのコミットを指す。本リポジトリの行番号は設計時の `874f3feeb86abe2018b7cbdc5f8c6e0c6d666086` を指す。

| 設計の根拠 | Pekko v2.0.0 | fraktor の接続先 |
| --- | --- | --- |
| 拡張の取得と `/system/IO-TCP` | [`IO.scala:24–36`][io]、[`Tcp.scala:608–668`][tcp-settings] | 型で一意になる拡張登録 [`actor_system_extensions.rs:66–115`](../../crates/actor/kernel/src/kernel/actor/actor_system/extensions.rs#L66) と [`system_actor_of`][system-actor] |
| ソケット登録、準備完了通知、容量 | [`SelectionHandler.scala:59–81,161–197,255–279,367–384`][selection] | Port の `core::net` 利用例 [`nameserver_address_parser.rs:66`](../../crates/actor/port/src/dns/nameserver_address_parser.rs#L66)。kernel に [`io.rs:1–3`](../../crates/actor/kernel/src/kernel/io.rs#L1) がある |
| ローカルの子アクター、送信者、DeathWatch、タイマー | [`TcpManager.scala:57–69`][tcp-manager]、[`TcpIncomingConnection.scala:30–45`][tcp-incoming]、[`TcpOutgoingConnection.scala:52–62,108–152`][tcp-outgoing] | [`ActorContext::watch`][watch]、[`Scheduler::schedule_once_message`][scheduler]、[`ActorRef::tell`][tell] |
| 読み書きのバイト列とメッセージ | [`TcpConnection.scala:263–306,439–504`][connection] | [`ByteString::from_array`][bytes]、[`ByteString::copy_to_buffer_from`][bytes-copy]、[`Message::new`][message] と [`Message::is_same_instance`][message-identity] |
| ホスト実装を差し替える境界 | [`SelectionHandler.scala:151–163`][selection] | std の [`ChannelBoundary::post`][std-boundary]、Tokio の [`TokioChannel::post`][tokio-boundary] と [`TokioTaskSpawner`][tokio-spawner]。いずれも Port の契約を実装する |

## クレート配置と API

`fraktor-actor-kernel → fraktor-actor-port ← fraktor-actor-adaptor-{std,tokio}` と `fraktor-actor-kernel → fraktor-actor-domain` の依存を保つ。既存の `fraktor-actor` または利用アプリケーションが具体アダプターを組み立てる。kernel、kernel-domain、port は `no_std`。port は `alloc` を使え、kernel-domain は標準ライブラリ、ヒープ、他クレートへの依存を持たない。現行の構成は各 [kernel][kernel-manifest]、[kernel-domain][domain-manifest]、[std][std-manifest]、[Tokio][tokio-manifest] のマニフェストで確認できる。

以下の API 名と配置を実装案とする。公開型は 1 型 1 ファイルに置き、配置表のパスから参照する。`io.rs` と `tcp.rs` は子モジュールを宣言する。追加の再エクスポートは 0 件。たとえば `fraktor_actor_port::io::tcp_transport::TcpTransport` を定義パスで import する。アクターと状態遷移の配線は kernel 内に閉じ、外部の利用者はコマンドとイベント、拡張、設定、必要なら Port を使う。

| クレート・新設パス | 主な型・関数 | 責務 |
| --- | --- | --- |
| port `src/io/{tcp_transport,io_selector,io_event_sink,io_event}.rs` | `TcpTransport`、`IoSelector`、`IoEventSink`、`IoEvent` | チャネル世代と操作番号を持つ登録、準備完了と完了通知 |
| port `src/io/{tcp_listener_channel,tcp_stream_channel,accepted_tcp_stream,io_error}.rs` | `TcpListenerChannel`、`TcpStreamChannel`、`AcceptedTcpStream`、`IoError` | accept 要求と非ブロッキング操作、移管するソケットの排他的な所有、段階付きのエラー |
| port `src/io/{inet_socket_option,tcp_socket_option,socket_option,file_transfer_channel}.rs` | `InetSocketOption`、`TcpSocketOption`、`SocketOption`、`FileTransferChannel` | ホスト間で共通のソケット設定値とオプションのファイル読み出し |
| kernel-domain `src/io/` | `selector_capacity.rs`、`buffer_pool_state.rs`、`accept_credit.rs`、`read_state.rs`、`write_state.rs`、`connection_phase.rs`、`half_close.rs` | 型付きの状態、遷移の事前条件、次の操作の判定。ホストに公開する API は kernel 側で定義する |
| kernel `src/kernel/io/` | `io_extension.rs`、`selection_handler.rs`、`buffer_pool.rs`、`buffer_lease.rs` | 拡張取得、容量予約とアクターへの通知、バッファの所有権 |
| kernel `src/kernel/io/tcp/` | `tcp_extension_id.rs`、`tcp_ext.rs`、`tcp_settings.rs`、`tcp_command.rs`、`tcp_event.rs`、`write_command.rs`、`write_ack.rs`、`connection_closed.rs` | 公開プロトコルと設定 |
| 同 kernel | `tcp_manager.rs`、`tcp_listener.rs`、`tcp_incoming_connection.rs`、`tcp_outgoing_connection.rs`、`tcp_connection.rs` | 実際の受信、子の生成と監視、Port 呼び出し、返信。入出の接続確立後は共通の `TcpConnection` を使う |
| adaptor-std `src/io/` | `std_tcp_transport.rs`、`std_io_selector.rs`、`std_tcp_listener_channel.rs`、`std_tcp_stream_channel.rs`、`std_file_transfer_channel.rs` | `StdTcpTransport::new() -> Self`。非ブロッキングソケット、OS の準備完了待ち、ファイルの範囲読み出し |
| adaptor-tokio `src/io/` | `tokio_tcp_transport.rs`、`tokio_io_selector.rs`、`tokio_tcp_listener_channel.rs`、`tokio_tcp_stream_channel.rs`、`tokio_file_transfer_channel.rs` | `TokioTcpTransport::new(runtime: tokio::runtime::Handle) -> Self`。I/O を有効にした runtime 上で待機とファイル処理を開始する |

### Port の契約

トレイトオブジェクトは `Send + Sync`。採番、要求値、イベント、エラーは各定義モジュールに置く。以下の `Result<(), IoError>` は要求を受理したかどうかを表す。受理した非同期要求には、成功・失敗・取消しのいずれかの完了を対応づける。同期操作の戻り値は呼び出し元がそのターンで処理する。

| 型 | シグネチャ案 |
| --- | --- |
| `TcpTransport` | `open_selector(&self, id: SelectorId, sink: Box<dyn IoEventSink>) -> Result<Box<dyn IoSelector>, IoError>`、`open_file(&self, path: &FilePath) -> Result<Box<dyn FileTransferChannel>, IoError>`。既定の `open_file` は `Unsupported` |
| `IoSelector` | `bind(&self, key: ChannelKey, op: OperationId, request: ListenRequest) -> Result<Box<dyn TcpListenerChannel>, IoError>`、`connect(&self, key: ChannelKey, op: OperationId, request: ConnectRequest) -> Result<Box<dyn TcpStreamChannel>, IoError>`、`finish_connect(&self, key: ChannelKey, op: OperationId) -> Result<(), IoError>`。接続確認の結果は `Connected`、`ConnectFailed` または `ConnectPending` で通知する |
| `IoSelector` | `take_accepted(&self, id: AcceptedId) -> Option<Box<dyn AcceptedTcpStream>>`、`adopt(&self, key: ChannelKey, op: OperationId, stream: Box<dyn AcceptedTcpStream>, options: SocketOptions) -> Result<Box<dyn TcpStreamChannel>, IoError>`、`set_interest(&self, key: ChannelKey, kind: Interest, op: Option<OperationId>) -> Result<(), IoError>`、`cancel_and_close(&self, key: ChannelKey, mode: CloseMode)`、`shutdown(&self)` |
| `TcpListenerChannel` | `accept(&self, op: OperationId, mode: AcceptMode) -> Result<(), IoError>` と `cancel_accept(&self, op: OperationId)`。成功は 1 ソケットの `AcceptedId`。`Wait` は準備完了を待ち、`Try` は直ちに accept できなければ `WouldBlock` を通知する |
| `TcpStreamChannel` | `try_read(&mut self, dst: &mut [u8]) -> Result<usize, IoError>`、`try_write(&mut self, src: &[u8]) -> Result<usize, IoError>`、`shutdown_write(&mut self) -> Result<(), IoError>` |
| `IoEventSink` | `post(&self, event: IoEvent)`。メールボックスに値を送る。ソケット、actor context、利用者へのコールバックは引数に含めない |
| `FileTransferChannel` | `read_chunk(&mut self, offset: u64, dst: &mut [u8]) -> Result<usize, IoError>`。確保した範囲だけ読み出す。ブロッキング可。ファイルは `Drop` で閉じる |

`ChannelKey` は selector・スロット・世代を持つ。`OperationId` は登録内で使い回さない。完了通知は `Bound`、`Connected`、確立失敗、`Accepted`、accept 失敗または取消し、`Closed` を運ぶ。`Ready(Read/Write, op)` は通知時点の観測であり、次の呼び出しで `WouldBlock` が返りうる。受信したバイト数と 0 バイトの EOF を区別するため、read に空のバッファを渡さない。非空の write で異常な 0 バイト完了が返った場合は `WriteZero` として閉じる。標準的な待機は `WouldBlock` として扱う。`IoError` には種類、処理段階、診断用の OS コードと説明を持たせる。OS のエラー文字列では分岐しない。

bind、connect、adopt はハンドルを返し、利用可能になった時点で実アドレスを通知する。失敗でハンドルを返せない場合は、部分確保した資源を返却前に閉じる。ハンドルは制御用で、ネイティブソケットの寿命は selector 側が管理する。`AcceptedId` のソケットは取得まで元の selector が所有する。`take_accepted` は一回限りで、取得後は `adopt` か手放したときの `Drop` が所有権を引き取る。同じ transport の selector 間だけで移管する。listener を閉じると未取得の accept 結果も閉じる。accept 結果や OS ハンドルを共有ペイロードの `Message` に格納しない。[`Message` の所有形][message]

`set_interest` は種別ごとにひとつの通知を予約する。`None` で解除し、同じ種別の予約を変更する場合は新しい番号を使う。read の準備完了は、同じ世代なら番号が古くても捨てず、kernel が処理時点の停止フラグで判定する（原典の `ChannelReadable` は予約の番号を持たない。[Pull Mode](#pull-mode-の受付残量read-の予約と読み取り予算)）。close は予約の解除、ソケットを使っている進行中の操作の終了、OS ハンドルの破棄の順に進める。`Closed(key)` はこの後に一度だけ通知する。要求受理後の遅い完了が別世代に届いても、新しい登録には効かない。重複した close は同じ終了処理に合流する。アクターの停止で完了の送り先が消えた場合も selector が資源を回収する。[`SelectionHandler.scala:202–238,255–279`][selection-register]

### アクター API と設定

| 公開型 | シグネチャまたはメッセージ |
| --- | --- |
| `IoExtension` | `trait IoExtension: Extension { fn manager(&self) -> ActorRef; }`。`io_extension.rs` の `manager<E: ExtensionId>(system: &mut ActorSystem, id: &E) -> Result<ActorRef, ExtensionError> where E::Ext: IoExtension` が既存の `register_extension` を呼ぶ |
| `TcpExtensionId`、`TcpExt` | `TcpExtensionId::new(settings: TcpSettings, transport: Box<dyn TcpTransport>) -> Self`。型ごとに初回だけ初期化する。`TcpExt::manager(&self) -> ActorRef` で `/system/IO-TCP` を取得する |
| `TcpSettings` | `TcpSettings::try_new(config: TcpSettingsConfig) -> Result<Self, TcpSettingsError>`。値の形式・範囲を検証してから worker を作る |
| `TcpCommand` | `Bind { handler: ActorRef, local: SocketAddr, backlog: i32, options: SocketOptions, pull_mode: bool }`、`Connect { remote: TcpEndpoint, local: Option<SocketAddr>, options: SocketOptions, timeout: Option<Duration>, pull_mode: bool }`、`Register { handler: ActorRef, keep_open_on_peer_closed: bool, use_resume_writing: bool }` |
| 同 `TcpCommand` | `Unbind`、`ResumeAccepting { batch_size: i32 }`、`SuspendReading`、`ResumeReading`、`Write(WriteCommand)`、`ResumeWriting`、`Close`、`ConfirmedClose`、`Abort` |
| `WriteCommand`、`WriteAck` | `Bytes { data: ByteString, ack: WriteAck }`、`Path(WritePath)`、`Compound(Vec<WriteElement>)`。`WritePath::try_new(path: FilePath, position: u64, count: NonZeroU64, ack: WriteAck) -> Result<Self, WriteRangeError>`。`WriteAck::Ack(Message)` はそのペイロードを返信し、`NoAck(Option<Message>)` は失敗時の照合用トークンを保持する |
| `TcpEvent`、`ConnectionClosed` | `Bound(SocketAddr)`、`Unbound`、`Connected { remote: SocketAddr, local: SocketAddr }`、`Received(ByteString)`、`CommandFailed { command: Message, cause: Option<IoError> }`、`WritingResumed` と `ConnectionClosed` の `Closed`、`Aborted`、`ConfirmedClosed`、`PeerClosed`、`ErrorClosed(IoError)` |

`ActorRef::tell(command, sender)` で送る。管理アクターが受け取るのは `Bind` と `Connect`。`Bound` の送信者は listener、`Connected` の送信者は connection とする。失敗時は受信した `Message` を複製してペイロードの同一性を保つ。バイト列の接続先は `core::net::SocketAddr`。ホスト名付きの `TcpEndpoint` は解決済みアドレスを返す kernel 側の注入点を使う。試験では決定的な結果を返し、実 DNS の接続は #1758 に従う。数字アドレスの接続経路は解決器を経由しない。Pekko の未解決ホスト名は接続前に解決され、接続タイムアウトの対象にもなる。[`TcpManager.scala:61–69`][tcp-manager]、[`TcpOutgoingConnection.scala:74–108`][tcp-outgoing-resolve]

設定値は `pekko.io.tcp.*` のキーと対応させ、既存の [`DnsSettingsConfig`][dns-settings] と同様に型付き設定から検証する。HOCON の解釈はホストの設定層が担う。タイマーは kernel の `ActorContext::set_receive_timeout` とスケジューラを使う。通知には接続の世代を対応づけ、登録や終了の後に古いタイマーが効かないようにする。[`Tcp.scala:611–651`][tcp-settings]、[`ActorContext::set_receive_timeout`][receive-timeout]

| キー | Pekko の既定値と実装時の扱い |
| --- | --- |
| `nr-of-selectors`、`max-channels`、`selector-association-retries` | `1`、`256000` または `unlimited`、`10`。selector 数と有限上限は正、再試行回数は 0 以上 |
| `batch-accept-limit`、`direct-buffer-size`、`direct-buffer-pool-limit` | `10`、`128 KiB`、`1000`。`batch-accept-limit` は正、`direct-buffer-size` とプール上限は 0 以上（プール上限 0 は再利用なし） |
| `register-timeout`、`max-received-message-size`、`trace-logging` | `5s`、`unlimited`、`off`。登録期限は `infinite` 可。有限の read 上限は 0 以上で 1 ターンに使えるバイト数 |
| `selector-dispatcher`、`worker-dispatcher`、`management-dispatcher` | `pekko.io.pinned-dispatcher`、`pekko.actor.internal-dispatcher`、`pekko.actor.internal-dispatcher`。std の selector は専用スレッドで動かす。Tokio は指定した I/O runtime を使う。worker と manager は既存の名前解決を使う |
| `file-io-dispatcher`、`file-io-transferTo-limit` | `pekko.actor.default-blocking-io-dispatcher`、`512 KiB` または `unlimited`。ファイル読み出しは指定されたブロッキング実行器に渡す |
| `finish-connect-retries`、`windows-connection-abort-workaround-enabled` | `5`、`off`。`finish-connect-retries` は正。Windows の `on/off/auto` は値として読めるようにし、`on/auto` で必要になる RST の検出経路は実ソケットで確認して対応範囲を決める |

Pekko の `getIntBytes` は `direct-buffer-size`・`max-received-message-size`・`file-io-transferTo-limit` に 0 を許す（`Tcp.scala:619,625–634,646–651`）。「これら 3 設定の 0 を設定時に一律拒否する案」は採らない（Pekko の既定と結果が変わるため）。0 が指定されたときの進捗不能や空バッファ read 回避など互換を保てない点が残る場合は、選択肢ではなく「エスカレーション論点」として扱う。`Bind` の backlog の既定値は 100、pull は `false`。`Connect` のローカルアドレスとタイムアウトは省略可、pull は `false`。`Register` は `keep_open_on_peer_closed=false`、`use_resume_writing=true`。#1511 の internal と blocking の登録は既にある。pinned の既定動作は std の selector スレッドで満たす。任意の `selector-dispatcher` を同名の設定だけで受理して無視する実装は避け、対応するホスト構成がなければ起動時に設定エラーを返す。[`reference.conf:982–1077`][defaults]、[`Tcp.scala:133–187`][commands]、[組み込み dispatcher][dispatchers]

### ソケットオプションを適用する段階

オプションは順序を持つ値の列として渡す。アダプターが各段階で適用し、対応していない明示指定は `Unsupported` を返す。`ReceiveBufferSize` と `SendBufferSize` は正の値、`TrafficClass` は `u8`。指定が複数あれば同じ段階で入力順に適用する。接続済みの設定は成功通知より先に完了させる。[`Inet.scala:37–81,110–169`][inet]、[`Tcp.scala:67–103`][tcp-options]

| 段階 | 適用する値と失敗時の動作 |
| --- | --- |
| listener の bind 前と outgoing の connect 前 | `ReceiveBufferSize`、`ReuseAddress`、`ReusePort`。outgoing の任意ローカル bind もこの後。設定失敗は元の `Bind` または `Connect` を含む `CommandFailed` と資源回収 |
| listener の bind 後 | `SocketOptionV2.afterBind` に相当する段階を確保する。表の標準 TCP 設定値に bind 後の処理はない |
| outgoing 確立後と incoming の adopt 時 | 既定の `TcpNoDelay(true)` を試し、明示された `SendBufferSize`、`TrafficClass`、`KeepAlive`、`OOBInline`、`TcpNoDelay` を適用する。既定の `TcpNoDelay` の設定エラーは原典と同様に記録して続行する。accept 済みソケットに bind 前の設定を繰り返さない |

Pekko は JVM の生ソケットを受け取る利用者定義のフックも通す。Rust 案では phase と値を公開し、フックの失敗・回収は同じ段階で失敗させる試験アダプターで検証する。**決定（#3745、2026-12-30）**：`Bind` と `Connect` は標準オプションの値列だけを受け取り、段階ごとに適用する。生ソケットを触るフックは、各ホストの拡張点に置く。[`TcpListener.scala:64–93`][listener-bind]、[`TcpConnection.scala:220–246`][complete-connect]、[`TcpIntegrationSpec.scala:188–207`][integration-spec]

## 準備完了の待機とソケットの所有権

Pekko の selector は ready を通知する前に該当 interest を解除する。同時に read と write が準備済みなら write が先。fraktor でも同種の通知は予約 1 個につき 1 件とし、同一選択で両方立った場合は write を先に送る。受信ターンで進められる `Write` はその場で試し、書き切れずに残った時点で初めて保留スロットを占め続ける。すべての書き込みをワーカーに渡す設計では、すぐに書き切れた場合も完了通知まで次の `Write` を拒否してしまう。[`SelectionHandler.scala:161–197`][selection-ready]、[`TcpConnection.scala:159–183,475–504`][connection-write]

| 方式 | 待機と停止 | 依存・制約 |
| --- | --- | --- |
| `std::net` の周期走査 | `WouldBlock` のソケットを起床ごとに再試行する。未接続ソケットの完了判定、送信可能性と停止のために別の処理が要る | `std::net` だけではローカル bind 付き非ブロッキング connect、backlog、複数の bind 前ソケットオプションを揃えられない。周期ごとに待機全件を調べる費用もある |
| 既存の `libc` と `windows-sys` を直接使用 | Apple では `kqueue`、Windows では `WSAPoll`、ほかでは `poll` で待機し、制御キューの更新で起こす。std アダプタはこの方式で作った。macOS の `poll` は 10,240 個を超えるソケットを拒むので使わない | 新規依存は 0。wake、通知の解除、ソケット寿命と OS ごとのエラー分類を自前で保守する。既存の依存は [std のマニフェスト][std-manifest] にある |
| **std 推奨** `socket2` と `polling` | 非ブロッキングのソケットを selector ごとのスレッドで待機し、`Poller::notify` で制御キューを起こす。actor からの read/write は `std::net` の非ブロッキング I/O | `socket2` は接続・bind 前の設定と linger を担う。`polling` は epoll、kqueue、Windows 等の待機の差を吸収する。`add` の安全条件を満たすため登録所有者だけがソケットを解放し、先に `delete` を完了する。[socket2 のソケット API][socket2]、[polling の登録契約][polling] |
| **Tokio 推奨** 既存 runtime に `net` を追加 | `TcpListener` の accept を 1 要求分だけ待つ。バッチの続きは `poll_accept` を一度試し、`Pending` なら次の待機へ譲る。ストリームの待機は `ready` を使う。read/write は先に `try_io` を試し、準備完了の記録が無いときだけ下記の迂回を使う | 接続前に `socket2` で設定して `TcpSocket::from_std_stream` に渡す。完了後は Tokio に登録されたストリームを使う。待機の取消しと join は Tokio の I/O タスクが担う。[Tokio の接続 API][tokio-socket]、[Tokio の準備完了 API][tokio-stream] |

std には `mio` を導入しない。`parking_lot` は両アダプターの TCP 機能の依存グラフで禁止する。Tokio の `net` が使う間接依存は W5 で確認する。依存追加はホストのネットワーク機能に限定し、W4 と W5 の実装 PR で対象 OS ごとの `cargo tree -e normal,features` と採用した版を示す。直接 OS API 案との比較では、待機の OS 差分と終了処理を 1 つのアダプター内で検証できることを重視する。

設計時の macOS のループバック確認では、アイドルの接続で write は準備済みでも read は `WouldBlock` だった。片側が書き込みを shutdown すると、相手はデータに続いて EOF を読み、逆方向の送信は続けられた。この確認は待機を予約された操作に限る案と半閉鎖の分離を支える。Rust の両アダプターで readiness と終了が成立することは W4・W5 の実ソケット試験で検証する。

Tokio の `try_io` は準備完了の記録がなければ syscall を呼ばずに `WouldBlock` を返す（tokio 1.54.1 `src/runtime/io/registration.rs:194–213`）。actor がそのターンで read/write を試す契約を守るため、その場合は同じソケットで非ブロッキング syscall を一度試す（迂回）。`try_io` が syscall を呼んだ場合はその結果を使う。偽の ready に対する実際の `WouldBlock` は `try_io` で記録を解除する。迂回は記録を変えない。記録が無いのは、まだ通知が来ていないときか、`try_io` の中の実際の `WouldBlock` で記録を消した後に限る。消すときは通知の番号（tick）を照合するので、その後に届いた通知の記録は消えない（`src/runtime/io/scheduled_io.rs:218–239,372–377`）。epoll と kqueue の edge-triggered の登録では、記録を消した後に届いたデータと EOF が新しい通知を起こす。Windows と poll(2) の実装では、mio は `try_io` の中の `WouldBlock` で登録を付け直す（mio 1.2.5 `src/sys/windows/mod.rs:84–99`、`src/sys/unix/selector/registered_io_source.rs:67–83`）ので、記録が無い間は待機が付け直されている。したがって迂回の read が短く終わって残ったバイトと EOF は、次の待機の通知で届く。迂回の `WouldBlock` はそのまま read または write を予約し、正の結果は予約に触れない（pull で残った予約の扱いは [Pull Mode](#pull-mode-の受付残量read-の予約と読み取り予算) の規則に従う）。mio はすべての I/O を `do_io` に通すことを求めており（`src/io_source.rs:30–36`）、迂回はこの前提の外にある。そのため W5 で採用する tokio と mio の版でこの前提を確かめ、版を上げるたびに W5 の取りこぼしの試験で確かめ直す。W5 では準備完了通知の前に小さい write を連続で送り、両方が収まる条件で不要な `CommandFailed` が出ないことも検査する。直接の socket write では切断時の `SIGPIPE` もホスト内で処理する。[`TcpStream::try_io`][tokio-try-io]

std では reactor がソケットと登録の強参照を保持する。read/write は非ブロッキング syscall の間だけソケットを借りる。`delete` 後にソケットを破棄し、遅延イベントが新しい登録に届かないよう待機キーを世代と照合する。`delete` に失敗して有効な監視を解除できなければ、その reactor を停止して監視を解消してからソケットを破棄する。Tokio では read と write の待機を種別ごとに一つに絞る。`accept` と接続待ちは取消し可能な task が所有し、runtime 停止時も所有するハンドルを解放する。両者ともアクターを join の間ブロックしない。未着手の要求は破棄し、実行中の操作が所有するものは操作の回収を経て閉じる。

selector にはアクターの強参照を持たせない。kernel で `WeakActorRef` を使って通知をメールボックスへ渡す。`LockCell::with` またはホスト側のロック内では、値とハンドルを移動するだけにする。`tell`、wake、利用者のコード、外部値の `Drop` はロック解放後に行う。同期的な通知が戻る前に再入しても操作を受理済みにできるよう、要求番号と状態を先に記録する。アクターの状態更新と効果の実行を分け、効果の失敗は同じ状態機械への入力にする。[`WeakActorRef::upgrade`][weak-actor]、[`LockCell`][lock-cell]

## アクターの状態遷移

### 容量予約、listen、接続確立

1. `TcpManager` は元の `Message` と送信者を保ち、`SelectionHandler` に渡す。物理 reactor の数と logical selector ごとの容量を分ける。容量が有限なら logical selector ごとの上限は `max(1, max_channels / nr_of_selectors)`。listener、incoming、outgoing が各 1 枠を使う。最初の割当が満杯なら selector の選択を設定回数だけ再試行する。Pekko のランダム選択に従い、試験では選択列を固定して境界を再現する。全体の `max_channels` はこの丸めを含むソフト上限である。[`Tcp.scala:636–638`][tcp-settings]、[`SelectionHandler.scala:111–128,367–384`][selection-capacity]
2. 空き枠は子を生成する前に予約する。登録に失敗したら元の要求に失敗を返し、ハンドルを閉じる。失敗した accept の登録は受け取ったソケットを閉じる。Pekko は子の `Terminated` で枠を返す（`SelectionHandler.scala:327–337,367–384`）。Rust 側では取消しと登録解除を子の終了前に完了させて枠を解放する設計を基本とし、`Terminated` 直後の再割当で物理ソケット回収との差が残る場合は選択肢ではなく「エスカレーション論点」として扱う。[`SelectionHandler.scala:327–337,367–384`][selection-capacity]、[`TcpListener.scala:113–118`][listener-accept]
3. listener は bind オプション適用と登録完了後に `Bound` を bind 要求者へ返す。port 0 には実際に bind したポートを返す。`Unbind` は accept を取り消し、`Closed(key)` を受けて要求者に `Unbound` を返し listener を止める。すでに独立した connection は listener の解除後も使える。bind handler の終了で listener は停止する。[`TcpListener.scala:59–133`][listener-bind]
4. incoming は accept 済みソケットを登録する。outgoing は connect 前のオプション、任意のローカル bind、必要な名前解決を経て接続する。`ConnectPending` は準備完了を観測しても接続確認が未完了だった場合に限る。残回数を減らし、Pekko と同じ 1 ms の再確認タイマーで `finish_connect` を再要求する。拒否、残回数切れ、接続タイムアウトは `CommandFailed(Connect)`。`Connected` までは outgoing の commander または incoming の bind handler を監視する。[`TcpIncomingConnection.scala:30–45`][tcp-incoming]、[`TcpOutgoingConnection.scala:52–62,74–152`][tcp-outgoing]
5. 接続済みのオプションを適用して `Connected` を返し、`AwaitingRegister` に入る。`Register` を受けると受信タイムアウトを解除し、監視先を登録 handler に替える。登録なしで期限に達した場合は停止と abort 相当の回収を行う。元の `Connect` はすでに成功しているため、タイムアウトの観測は DeathWatch と相手ソケットで行う。登録前でも `Close`、`ConfirmedClose`、`Abort` を受け付ける。子の異常終了では停止を選び、ソケットを引き継いで再起動しない。[`TcpConnection.scala:74–107,220–246,404–437`][connection-register]

### Pull Mode の受付残量、read の予約と読み取り予算

| 入力・状態 | 残量の更新と観測結果 |
| --- | --- |
| push の listener | 初期 `batch_accept_limit`。最初の accept を `Wait`、同じバッチの続きは `Try` で要求する。バッチを使い切るか `WouldBlock` になったら既定値に戻して待機する |
| pull の listener | 初期 0。`ResumeAccepting(n)` は残量を `max(n, 0)` に置き換える。成功した accept ごとに 1 減り、adopt の容量拒否でも返却しない。`WouldBlock` は残量を保存する。`ResumeAccepting` は加算しない |
| accept 要求が処理中の `ResumeAccepting`、`Unbind` | 進行中の accept は 1 件まで。置換後に actor が受け取った成功は現在の残量から消費する。残量 0 への置換で待機を取り消す。すでに accept 済みの接続が届いた場合は、原典で backlog に残るのと同じく次の残量を待ち、listener と一緒に閉じる。unbind では待っている接続をすべて閉じる。原典の同期 accept にない競合として順序を Quint と MBT で固定する |
| 登録前の `ResumeReading` と `SuspendReading` | pull では停止フラグを外すか立てる（初期値は停止。何度送っても積み上がらない）。`Register` までは read しない。`Register` の時点で停止していなければ 1 回 read する。push では登録時に停止フラグを外して read を開始する（`TcpConnection.scala:53,84–97`） |
| 登録後で停止していない read | `min(buffer_size, remaining_budget)` バイトまで読み、正の結果ごとに `Received` を送る。push では満杯の読み取りが続けば同じターンの予算まで読む。短い結果または `WouldBlock` で待機し、予算を使い切れば自己メッセージで次のターンに譲る |
| pull の 1 回の read（`ResumeReading`、または停止していないときの `Ready(Read)`） | 1 回だけ読む。満杯または短い正の read は `Received` を 1 件送り、新しく予約しない。それより前の `WouldBlock` で立てた read の予約は取り消さず、その通知を処理したときに停止していなければもう一度 1 回読む。最初の `ResumeReading` が `WouldBlock`、次の `ResumeReading` がデータを読んだ場合も、次のデータは追加の `ResumeReading` なしに通知で届く。`WouldBlock` と偽の ready は read を予約する。予約が外れるのは通知を送ったときと `SuspendReading` だけ。EOF で半閉鎖へ遷移する。`ResumeReading` は受けるたびに直ちに 1 回読み、後のための回数を積み上げない（`TcpConnection.scala:249–256,263–296`、`SelectionHandler.scala:168–177`） |
| `SuspendReading` と進行中の通知 | 停止フラグを立て、read の予約を解除する。停止中に処理する `Ready(Read)` は syscall を起こさない（`TcpConnectionSpec.scala:363`）。解除の前に送られた通知を `ResumeReading` の後に処理した場合は、停止していないので原典と同じく 1 回読む。同じ世代の `Ready(Read)` は番号の新旧で捨てず、処理時点の停止フラグで判定する。read 自体はアクターの受信ターン内なので、古い通知に読み取り済みデータが付いてくる経路を作らない |

`ResumeAccepting(0)` の後に accept 済みのソケットが届くのは Rust 固有の競合である。listener が受け取るまでホストがソケットを保持するので、残量のない接続が利用者に見えることはなく、原典なら backlog に残る接続をクライアントが失うこともない。W3 の契約でこの 2 つと、listener が終わるときの資源の回収を確認する。`ResumeAccepting` が push の listener に来た場合も原典は一時的にバッチを上書きし、次の accept ターンの後に既定バッチへ戻る。[`TcpListener.scala:64–75,104–152`][listener-accept]、[`TcpConnection.scala:74–96,249–306`][connection-read]

### 1 個の保留書き込みと ACK

`WriteState` が保留中の 1 コマンド、処理した部分のバイト位置、停止フラグ、`ResumeWriting` の待ち手を持つ。実際のバイト列と返信先は kernel が保持する。大きい `Write` はバッファ単位で進め、短い write と `WouldBlock` では残りを保持して write を再予約する。次の `Write` は空の `Write` も含めて保留中は拒否し、`CommandFailed` に元の要求を入れる。`use_resume_writing=true` なら最初の満杯による失敗で書き込みを停止し、保留が空になっても `ResumeWriting` まで停止を続ける。`false` なら空になった後の書き込みはそのまま試せる。[`TcpConnection.scala:159–206`][connection-write]、[`TcpConnection.scala:439–504`][connection-buffer-write]

`ResumeWriting` は停止を解除する。空なら直ちに `WritingResumed`、保留があれば最初の 1 人を待ち手にする。二人目の要求は失敗する。保留が空になった時点で待ち手に一度だけ通知する。通知を待つのは単一 writer を前提とする。複数 writer と `use_resume_writing=true` の組み合わせで通知後のスロットを予約する機構は原典にない。[`TcpConnection.scala:184–199`][connection-write]

`CompoundWrite` はひとつの保留コマンドとして受理し、要素を順番に送る。部分 write が完了まで複数ターンにまたがっても、各要素について OS が全バイトを受け取った時点で sender に ACK を一度だけ返す。空の ACK 付き要素は順番が来た時点で直ちに ACK、`NoAck` はトークン付きでも送信しない。ACK が表すのは OS への引き渡しである。`CommandFailed` は受理を拒んだ場合、`ErrorClosed` は受理後の I/O エラーに使う。[`Tcp.scala:256–268,321–412`][tcp-write]、[`TcpConnection.scala:439–504`][connection-buffer-write]

### 半閉鎖と終了通知

| 状態・入力 | 遷移と通知 |
| --- | --- |
| 稼働中に `Close` | 保留分の ACK まで処理してから解除・close。`Closed` を handler と要求者に通知する |
| 稼働中に `ConfirmedClose` | 保留分を処理してから `shutdown_write` で FIN を送り、`AwaitingPeerFin` に遷移する。peer EOF 後に解除・close して `ConfirmedClosed`。peer EOF をすでに見ていれば待機せず閉じる。原典が peer の終了とみなす shutdown 時の socket エラーも互換試験の対象 |
| peer が先に EOF | `keep_open_on_peer_closed=true` なら `PeerClosed` を一度通知して read を終え、write を継続する。その後の `Close`、`ConfirmedClose` はそれぞれの完了通知を返す。既定の `false` なら残りの write を処理して `PeerClosed` で終える |
| write 排出中に peer EOF | 原典は `handleClose(PeerClosed)` を再適用する。keep-open が偽なら排出後の通知は `PeerClosed`。真なら `PeerClosed` を送り write 可能な状態へ戻る。先行した close 要求との競合を単独の例として固定する |
| `AwaitingPeerFin` に `Close` | 待機を終えて `Closed`。通知先には原典と同じ先行 confirmed close の要求者を使う |
| `Abort`、`RST` または I/O エラー | `Abort` は保留を排出せず `SO_LINGER=0` を試して解除・close し、`Aborted`。peer RST などは `ErrorClosed`。いずれも未完了部分に成功 ACK を送らない |
| handler または commander が停止、システム停止 | 状態に応じて監視を外して登録を回収する。明示の close が排出に移った後は handler が先に止まっても排出を続けられる。関心のあるアクターが消えても資源解放は継続する |

`AwaitingPeerFin` でも read の suspend と resume を処理する。終端通知は登録解除が完了した後に送る。同じ actor が handler・close 要求者・未完了 write の sender を兼ねる場合は一度にまとめる。`PeerClosed` を送って write を開いたままにした接続は、後で別の終端通知を一度受け取れる。接続失敗の原因と実ソケットによる EOF/RST の違いは型で保持する。[`TcpConnection.scala:118–157,292–306,315–433`][connection-close]

### バッファと WritePath

`BufferPool` は拡張で共有し、一定長の `Box<[u8]>` を LIFO で最大 `direct-buffer-pool-limit` 個保持する。空ならロックの外で確保する。上限は再利用待ちの個数にかかり、使用中の個数はその外にある。初期化と長さの制約を保った `BufferLease` を、read、書き込みの途中状態、必要な場合はファイル読み出し要求に一度に一か所だけ所有させる。`Received` の `ByteString` は lease を返しても変化しない。明示返却と `Drop` は同じ一度限りの処理を通る。満杯またはプールがすでに停止していれば、回収対象をロック外で破棄する。[`DirectByteBufferPool.scala:38–82`][pool]、[`ByteString::from_array`][bytes]

`WritePath` は `position + count` のオーバーフローを検査する。Port の `FilePath` は初回は UTF-8 のパスとして定義する。OS のパス型はホストへ閉じ込める。ディスパッチャーの名前解決には既存の内部設定を使い、ファイルの open・read・close は指定されたブロッキング実行器で行う。接続側はファイルの残量と高々 1 個の chunk を管理し、ファイル側はソケットを借りない。chunk の上限は転送設定と使用可能なバッファ長の小さい方。書き切るまでは次の chunk を要求しない。中断時は完了を待たず次の取得を止め、処理中のファイルまたは buffer はその所有者が回収する。完了通知は操作番号を照合し、close 後の完了で ACK を送らない。

ファイル能力を提供しないホストでは `CommandFailed(WritePath)` と `Unsupported` を返す。`CompoundWrite` 内にファイル項目がある場合は能力を受理時に確認し、拒否後に先頭要素だけが送信される状態を避ける。受理後の I/O 読み出しエラーは原典の `WriteFileFailed`（`TcpConnection.scala:545–547`）に合わせて `ErrorClosed` とする。「要求範囲での早い EOF を独断で `ErrorClosed` に切り替える案」は採らない（Pekko の既定と結果が変わるため）。原典は `FileChannel.transferTo` で残量があれば `UpdatePendingWriteAndThen` 経由で再試行するため（`TcpConnection.scala:534–544`）、早い EOF 時の再試行打ち切りとファイル完了時の `WritingResumed` の挙動差は選択肢ではなく「エスカレーション論点」として整理する。[`Tcp.scala:374–387`][tcp-write]、[`TcpConnection.scala:201–206,506–547`][connection-file]

## 形式検証と実経路 MBT

### 副作用のない遷移を Lean 4 で証明する

kernel-domain には Rust の値と、その値を受け取って次の状態・効果の種類を決める関数を置く。例えば `ReadState::on_result(&mut self, signal: ReadSignal) -> ReadDecision` は通知要否と再予約を返し、実 read は kernel が呼ぶ。`WriteState::advance(&mut self, written: u64) -> Result<WriteDecision, WriteProgressError>` は長さと cursor を扱う。実バッファ、`ActorRef`、`IoError` の診断文字列、I/O、ロックを証明対象の型に含めない。個体状態は接続アクターが所有し、終端・失敗の処理で接続の資源を一括して取り出す。ソケットは再起動に引き継がない。[`fraktor-actor-domain/src/lib.rs:17–26`][domain-lib]、[Lean 4 / Aeneas ガイド][lean-guide]

下表の名前は Quint の action と不変条件を実装時に命名するための案である。対応する .qnt を先に検証し、その事前・事後条件を `Spec.lean` に翻訳する。Charon と Aeneas の抽出結果に対して証明する。

| Wave・モデル | Lean 4 の証明義務 |
| --- | --- |
| W1 `SelectorCapacity` | `reserve/release` が `live + closing ≤ limit` を保存する。全失敗と取消しで予約が一度だけ減る。満杯の再割当で残回数が単調に減る。別世代の解放は無効果 |
| W1 `BufferPoolState` | `acquire` で再利用か新規割当を一意に選ぶ。失敗した新規割当は計数を元に戻す。`release` で `cached ≤ limit` を保存する。空・満杯・上限 0 でも不足やオーバーフローが起きない。貸出から返却まで個数が保存され、破棄で対応する分だけ減る |
| W2 `ConnectionPhase` | `Connected` の後にだけ `Register` を受理する。成功、失敗、期限のどれかに確定した世代で二重に確定しない。終端状態に書き込み処理を戻さない |
| W2 `WriteState` | 保留は高々 1 件。`accepted + remaining = length` を保ち、進捗が範囲内で単調。完了した要素だけ ACK を一度許可し、`NoAck`・拒否・abort には成功 ACK を出さない。未処理の要素を飛ばさない。`ResumeWriting` は一人だけ待機し、空のときだけ `WritingResumed` を決める |
| W3 `AcceptCredit`、`ReadGate`、`ReadBudget` | accept 残量は置換した値以下。成功時に 1 減り、`WouldBlock` で保存。`ReadGate` はモードと停止フラグを持ち、`ReadBudget` は 1 回の read の次を決め、read の予約は登録が持つ。read を試せるのは登録後で停止していないときに限る。pull では `WouldBlock` だけが予約を立て、正の read は予約を立てず既存の予約も消さない。予約が外れるのは通知と `SuspendReading` だけ。停止中に処理した `Ready(Read)` は無効果 |
| W3 `HalfClose` | 出力 shutdown は排出後。EOF が先に来た場合と後に来た場合の終端条件を示す。keep-open で read が終わっても write は許可。abort は残りの送信を打ち切り、一つの世代で終端の確定は一度だけ |
| W6 ファイル範囲と write の進捗 | `offset + remaining` は検証済み範囲内。chunk 完了とソケットへの書き込み完了を区別し、部分送信、失敗、古い操作番号で ACK を早く出さない |

追加した純粋判定はその Wave の PR で `tools/lean/targets/<Name>.json` に 1 ターゲット 1 ファイルで登録する（`tools/lean/lakefile.lean` と `.github/workflows/lean-verify.yml` は編集しない）。予定ターゲットは `IoSelection`、`IoBufferPool`、`TcpConnection`（pull を含む）、`TcpHalfClose`、`TcpWritePath`。抽出再生成との差分がなく、`lake build` に `sorry` が 0 件、`Axioms.lean` の `#print axioms` に `sorryAx` と追加公理が 0 件で合格とする。この検査には `tools/lean/scripts/build.sh` を通す。OS の通知配送、Future の取消し、`Drop` の実行と actor の寿命は Quint と MBT で扱う。[Lean 4 / Aeneas ガイド][lean-guide]、[`scripts/check_pr.sh:59–151`][full-check]

### Quint の action を本番の入口に 1 対 1 で接続する

Pekko 相当の action はタグの実装と Spec から書き、各 action に原典の `file:line` を記す。Rust の資源寿命に固有の action はその旨と理由を .qnt と PR 本文に記す。`crates/actor/bundle/specs/` で kernel のモデルを管理する。表の再生は対応するクレートの `tests/<名前>_mbt_test.rs` に置く。kernel の非公開型を駆動する場合は `tools/kernel-source-tests` で source test として再生する。[試験・Spec・Quint / MBT ガイド][testing-guide]、[MBT の構造基準][mbt-guide]

| Wave・`.qnt` → Rust の再生 | action と本番で照合するもの | 有限モデルの初期上限と負の対照 |
| --- | --- | --- |
| W1 `io_selection` → `io_selection_mbt_test` | `reserve, ready, disarm, cancel, closed, ownerStops, lateReady`。本番 `SelectionHandler` の受信と Port の要求、世代、枠、通知数 | selector 2、各 2 枠、世代 2、再試行 2。解除を無視する変異を旧 `ready` 後の再通知で検出 |
| W1 `io_buffer_pool` → `io_buffer_pool_mbt_test` | `acquire, allocateFails, release, drop, shutdown`。本番 `BufferPool` と lease の手渡し、貸出・再利用・破棄数 | 上限 0～2、lease 3。満杯時に cache する変異を最後の `release` で検出 |
| W2 `tcp_connection` → `tcp_connection_mbt_test` | `bind, connect, accept, connected, register, timeout, write, writeReady, resumeWriting, close, abort, error, terminated`。本番 `IO(Tcp)` 相当の manager と子にメッセージを送り、保留・書き込み位置・送信者・イベントを照合 | 接続 2、writer 2、compound 3 要素、要素 0～3 byte、再試行 2。短い write で早く ACK する変異を `writeReady` で検出 |
| W3 `tcp_pull_mode` → `tcp_pull_mode_mbt_test` | `arrive, resumeAccepting, acceptBreaks, unbind, register, resumeReading, suspendReading, peerSends, peerCloses` と、コマンドがホストの通知を追い越す順序。`nextTurn, resumeAcceptingBetweenTurns, unbindBetweenTurns` は、0 件と言われた push の listener の、accept の回と回の境目を扱う。処理中の accept、待っている接続・動いている接続・閉じた接続、read の予約、未読のバイト数、通知を照合 | listener 1、枠 1～2、accept 残量 -1～3、未読 0～3 byte。残量を足す変異、残量と一緒に接続を失う変異、要求なしに読み続ける変異、push の listener が見送るべき回で accept する変異 2 種など、計 8 種 |
| `tcp_half_close` → `tcp_half_close_mbt_test` | `eof, confirmedClose, localFin, peerFin`。socket shutdown と通知を照合 | FIN 後に EOF を待たない変異を `localFin` で検出 |
| W4 `std_tcp_selector` → `std_tcp_selector_mbt_test` | `add, arm, wake, dispatch, delete, completed, dropOwner`。std の本番 selector を起動し、待機だけを制御するテスト Port またはループバックから通知と OS ハンドルの寿命を照合 | 登録 2、read/write 各 1 待機、通知の再入 1 回。解除前に close 済みを送る変異を `completed` で検出 |
| W5 `tokio_tcp_bridge` → `tokio_tcp_bridge_mbt_test` | `spawn, poll, cancel, dropBeforePoll, deliver, stopRuntime`。実 Tokio runtime で本番ブリッジを動かし、起動、完了・取消しと資源の回収を照合 | 接続 2、操作種別ごとに 1 task、世代 2。未ポーリングの task で終了通知を失う変異を `dropBeforePoll` で検出 |
| W6 `tcp_write_path` → `tcp_write_path_mbt_test` | `startFile, readChunk, partialWrite, complete, fail, abort, lateFileDone`。本番 `TcpConnection` のファイル処理、元の write と ACK、close 後の資源を照合 | ファイル 1、chunk 2、残量 0～3 byte、世代 2。終了後の ACK を `lateFileDone` で検出 |

テスト用 transport は Port の返り値・通知・時刻だけを制御する。再生するのは本番アクターまたは本番アダプターである。ファイルアダプターに新たな状態・並行処理を足す場合は、各ホストの既存 .qnt と対応する再生へ file action を同じ W6 で足す。再生は毎ステップで状態と出力を比較し、未対応の action で失敗する。正の再生と負の対照を `mbt-replays/` に、run の対応を `ledger/mbt-targets/` に、検証範囲を `quint-verify/` に登録する。`io-adaptor` の状態を持つファイルは実経路で駆動し、`target_files` に紐づける。[`dispatcher-inheritance.json` の登録例][mbt-example]

| Rust 固有の異常遷移 | 入力順と観測する結果 |
| --- | --- |
| `in-flight` / `deferred` | accept 受理 → unbind → accept 完了、または file read の開始 → abort → file 完了。保持者が結果を一度破棄し、`Connected` と ACK は増えず、枠は解除完了まで再利用されない |
| 未完了での `Drop` | bind/connect の Future を初回 poll 前に落とす、または通知前に receiver が止まる。スロット、待機 task、ファイル、バッファの各回収数が取得数に一致し、古いキーで再生成しない |
| コールバック再入 | readiness 通知中に解除を要求し、解放した値の `Drop` から再入する。破棄はロックの外で起き、先にコミットした状態を観測し、二重 close や重複通知が起きない。循環参照の試験では停止と完了後に `Weak::upgrade().is_none()` を確認する |

モデル検査では表の上限に加えて探索ステップ数と未探索範囲を各 `quint-verify` 登録に書く。OS の時間分布、実バイト列、FD 実装、上限を超える数の接続は MBT の有限状態で捨象する。実ソケット・実ファイルのケースで補う。各 action を 1 回以上通し、変異ごとに最初に差が出る action と値を記録する。手順は [試験ガイドの Quint 合格条件][testing-guide] に従う。

## 原典 Spec 全ケースの対応表

対象は `actor-tests/src/test/scala/org/apache/pekko/io/` 直下のうち #1756 が列挙した 6 ノード。定義は **65 件**。`in` が 64 件、`ignore` が 1 件で、`in` には実行時に `pending` になるケースもある。`TcpConnectionSpec` に限ると `in` 36 件と `ignore` 1 件。`TcpIntegrationSpecSupport.scala` は試験補助で、独立したケースを定義しない。Stream、Remote、DNS クライアントの TCP 利用側の Spec はそれぞれの機能で扱う。6 ノードの現在値は `unported` で、`cases.total` は未確定。[`ledger/nodes.yaml:2004`][ledger-cleaner]、[`:2315`][ledger-capacity]、[`:3953`][ledger-inet]、[`:6198`][ledger-tcp]

表の W は最初に振る舞いを検証する Wave。実ソケットでの対応は W4 と W5 の共通契約試験で照合する。行番号はケースの宣言位置。計数は原典を一時ディレクトリに取り出して再現できる。

~~~bash
pekko_checkout="${pekko_checkout:-./pekko}"
for spec in CapacityLimitSpec InetSocketOptionSpec TcpConnectionSpec TcpIntegrationSpec TcpListenerSpec ByteBufferCleanerSpec; do
  git -C "$pekko_checkout" show "v2.0.0:actor-tests/src/test/scala/org/apache/pekko/io/$spec.scala" |
    rg -n '^[[:space:]]*"[^"]+" (in|ignore)([[:space:]]|$)'
done
~~~

### CapacityLimitSpec、InetSocketOptionSpec、ByteBufferCleanerSpec

| 原典 | Wave | Rust で再現する観測 |
| --- | --- | --- |
| [`CapacityLimitSpec.scala:29`][capacity-spec] | W2・#1390 | listener、incoming、outgoing と 2 個目の listener で 4 枠。追加 `Bind` と `Connect` が元のメッセージと同じペイロードを返す。枠を閉じて次が成功することも別に検査する |
| [`InetSocketOptionSpec.scala:33`][inet-spec] | W4・W5 | listener で bind 前に `ReusePort(true)` を設定。対応 OS はソケットの設定値を確認し、非対応 OS は型付きのエラーを確認する |
| [`InetSocketOptionSpec.scala:46`][inet-spec] | W4・W5 | outgoing の connect 前に `ReusePort(true)` を設定。同じ段階とソケットで観測する |
| [`InetSocketOptionSpec.scala:59`][inet-spec] | #1757 | UDP の bind 前適用。共通の `InetSocketOption` を使って UDP 側で検証する |
| [`InetSocketOptionSpec.scala:72`][inet-spec] | W1・#1757 | Java のファクトリーと値の等価性を、Rust の TCP と UDP で同じ Inet 値を使えることに置き換える案。UDP 側を含む原典 1 ケースの計上は両方の証拠を揃えて判断する |
| [`ByteBufferCleanerSpec.scala:28`][cleaner-spec] | W1 | JVM リフレクションによる direct buffer 解放。Rust では再利用上限での破棄と終了時の lease 回収を検査する。**オーナー判断が要る論点**：原典ケースの `do_not_port` 判定は未確定（根拠：`ByteBufferCleanerSpec.scala:28–32`・`ByteBufferCleaner.java:48–67`／推奨案：JVM 固有リフレクションのため `do_not_port` とし、回収目的は W1 の RAII 破棄試験で担保する） |

### TcpConnectionSpec

[`TcpConnectionSpec.scala:97–917`][connection-spec] の宣言順。

| 行 | Wave | Rust で再現する観測 |
| --- | --- | --- |
| 102 | W2 | 接続前に `ReuseAddress` を適用する |
| 110 | W2 | 原典は `ignore`。初期値に依存せず、確立後だけ `KeepAlive(false)` を適用し、その後に `Connected` が来ることを検査する |
| 123 | W2 | 連続したデータを登録した handler が順番どおり受け取る |
| 137 | W2 | データが残っていれば 1 回の read 通知でバッファ長と残りの 2 件が届く |
| 159 | W2 | 接続直後のデータは `Register` の後に届き、read を再予約できる |
| 180 | W2 | ACK の送信先は writer。トークンなしの write でも対向はデータを受け取る |
| 206 | W2 | 大きいバッファを分割して送信し、対向で全バイトを照合する |
| 228 | W2 | `NoAck` の書き込みでは返信を受け取らない |
| 236 | W2 | ACK 付きの空 write が直ちに ACK を返す |
| 244 | W2 | 空 write の `NoAck` とトークン付き `NoAck` の両方で返信がない |
| 254 | W6 | Jimfs の代わりに一時ファイルを使い、対向で指定範囲の全バイトと ACK を確認する |
| 278 | W2 | compound の実データ順を照合し、空の部分を含め ACK 1、3、4 を順に受け取る |
| 313 | W2 | 原典は無条件 `pending`。試験 Port で短い write と `WouldBlock` を強制し、後続と空 write の拒否、最初の ACK を検査する |
| 363 | W3 | suspend 後に遅い readable 通知を届け、読み取り 0 件。resume 後に保留データを受信 |
| 387 | W3 | pull は read の予約が残っていない状態で、`ResumeReading` 1 回につき 1 件。満杯・短い read と次のデータ到着を照合する |
| 427 | W2 | 保留を排出して ACK、handler と close 要求者の `Closed`、終了、対向 EOF |
| 454 | W2 | handler が要求者を兼ねる場合の `Closed` は一度 |
| 463 | W2・W4・W5 | `Abort` で `Aborted` と終了。対向は EOF と区別できる RST を観測する |
| 492 | W3 | 保留を排出し FIN、相手を閉じてから `ConfirmedClosed` |
| 523 | W3 | 原典は Windows で `pending`。FIN 前の ACK と peer EOF まで未完了であることを制御可能な Port で検査する |
| 558 | W2 | peer EOF で `PeerClosed` と終了 |
| 569 | W3 | peer EOF 後も write と ACK が成立し、通常 close が `Closed` を返す |
| 587 | W3 | peer EOF 後も write と ACK が成立し、confirmed close を待機なしで完了する |
| 605 | W2・W4・W5 | 対向 abort で `ErrorClosed` が一度。OS 別の文面は型付きの reset 原因で照合する |
| 619 | W2 | 対向 reset 後の write で handler と writer の両方に `ErrorClosed` |
| 635 | W2・W4・W5 | 拒否された接続が元の `Connect` を返し、停止する |
| 657 | W2・#1758 | 名前解決の注入点から失敗を返し、元の `Connect` と原因を確認する。実 DNS の組合せは #1758 で追跡 |
| 667 | W2 | 未確立の接続を仮想時刻でタイムアウトさせる |
| 679 | W2 | `Connected` を受け取った後、`Register` を送らず停止を確認する |
| 692 | W2 | 接続確立前に監視対象を止め、子の停止と回収を確認する |
| 703 | W2 | `finish_connect` の未完了を繰り返し、初回と設定回数の再確認の後に失敗する。原典が同じケースで許容する接続拒否も分けて再現する |
| 745 | W2 | 登録済みの handler が停止すると connection も停止する |
| 757 | W2 | 満杯中に `ResumeWriting` を送り、排出完了まで `WritingResumed` を待つ |
| 795 | W2 | 排出済みでも停止が残り、`ResumeWriting` で直ちに再開する |
| 831 | W2 | `useResumeWriting=false` でも満杯中は拒否し、空になれば再開命令なしで受理 |
| 864 | W2 | 同じ設定で排出済みの場合に後続の ACK が届く |
| 890 | W2・W4・W5 | `Register` 前に actor を止め、対向が RST を観測。原典の Windows `OP_CONNECT` と環境依存の `pending` は、ポートの順序検査とローカル OS 試験で置き換える |

### TcpIntegrationSpec

[`TcpIntegrationSpec.scala:42–227`][integration-spec] の宣言順。通常条件は W4・W5 とも実ループバックで駆動する。待機とエラーの発生順を制御するケースは W2 の actor 試験も用意する。

| 行 | Rust で再現する観測 |
| --- | --- |
| 44 | bind から実ローカルポートの `Bound` を受け取る |
| 46 | 双方を登録、client の `Closed`、server の `PeerClosed` と両方の停止 |
| 55 | client から abort。local `Aborted`、peer `ErrorClosed` と両方の停止 |
| 64 | 双方向で通信した後、client から同じ abort |
| 75 | server から abort。local `Aborted`、peer `ErrorClosed` と両方の停止 |
| 84 | 双方向で通信した後、server から同じ abort |
| 95 | client に `PoisonPill`。対向の `ErrorClosed` と両方の停止 |
| 104 | 双方向で通信した後、client に `PoisonPill` |
| 115 | server に `PoisonPill`。対向の `ErrorClosed` と両方の停止 |
| 124 | 双方向で通信した後、server に `PoisonPill` |
| 135 | 要求と応答のバイト列、各 ACK、`Closed` と `PeerClosed` |
| 157 | 小さいソケットバッファで大きい送信と ACK。Port で backpressure を決定的にも再現する |
| 178 | 接続が応答しない間、`Connected` が出ない。TEST-NET 宛への通信は試験 Port の未完了応答で代替する |
| 188 | connect 前の設定で失敗させ、原因と元のコマンド、一度のソケット回収を照合する |
| 210 | 接続 actor を登録前に停止し、対向の EOF またはエラー、DeathWatch と回収を確認する |

### TcpListenerSpec

[`TcpListenerSpec.scala:38–129`][listener-spec] の宣言順。

| 行 | Wave | Rust で再現する観測 |
| --- | --- | --- |
| 38 | W2 | listener を selector に登録する |
| 40 | W2 | 登録後に bind 要求者が listener を送信元とする `Bound` を受ける |
| 49 | W2 | accept したソケットを親に渡し、incoming の worker を作る |
| 69 | W2 | push では一度 accept した後も次を受け付ける |
| 85 | W3 | pull では次の `ResumeAccepting` まで追加の接続を通知しない |
| 119 | W2 | `Unbind` で OS の close 完了後に `Unbound` を返し、listener が停止する |
| 129 | W2 | selector への移管拒否で accept 済みソケットを閉じる |

### オーナー判断が要る論点とエスカレーション論点

以下は設計時点で決めず、着手または該当 Wave の前に判断を仰ぐ論点として整理する。#1757 と #1758 の担当分は依存として追跡し、実装 PR で対応する試験が通った時点でケース台帳と差異を更新する。[`ByteBufferCleaner.java:48–67`][cleaner]、[試験・台帳の計上規約][testing-guide]

**オーナー判断が要る論点**

- **`ByteBufferCleanerSpec` の `do_not_port` 判定**：JVM リフレクション（`invokeCleaner`）で direct buffer を解放する試験の扱い（根拠：`ByteBufferCleanerSpec.scala:28–32`・`ByteBufferCleaner.java:48–67`／推奨案：JVM 固有のため `do_not_port` とし、メモリ回収の目的は W1 の `BufferPool`・`BufferLease` の RAII 破棄試験で担保する）。
- **完全対応できない原典ケースの `excluded` 確定**：Java ファクトリー、OS ごとの `pending`、`SO_SNDBUF` の実効値、Windows の JDK 固有検知設定など、契約試験でも完全一致しないケースの計上方法（根拠：`InetSocketOptionSpec.scala:33–81`・`TcpConnectionSpec.scala:110,313,523,890`・`Tcp.scala:640–644`／推奨案：契約試験で確認できたケースのみ計上し、再現不能なケースは代替試験の `file:line` を添えてケース単位の承認を求める）。
- **W6 `WritePath` の範囲・パス表現・プラットフォーム差・除外候補**：UTF-8 パス表現、範囲境界、プラットフォーム差と除外候補の確定（根拠：`Tcp.scala:374–387`・`TcpConnection.scala:201–206,506–547`・`TcpConnectionSpec.scala:254`／推奨案：W6 着手前に上記論点の承認を得て、対応が成立したケースだけを台帳へ計上する）。

**エスカレーション論点（Pekko 互換を保てない点が残る箇所）**

- **サイズ設定 0 の扱い**：`direct-buffer-size`・`max-received-message-size`・`file-io-transferTo-limit` に 0 を渡したときの進捗不能・空 read 回避（根拠：`Tcp.scala:619,625–634,646–651`）。
- **子終了直後の収容枠解放タイミング**：`Terminated` 観測直後の再割当と物理ソケット登録解除の同期に差が残る場合の扱い（根拠：`SelectionHandler.scala:327–337,367–384`）。
- **`WritePath` の早い EOF と `WritingResumed`**：原典の `FileChannel.transferTo` 再試行経路（`UpdatePendingWriteAndThen`）と早い EOF 打ち切り・完了通知の差（根拠：`TcpConnection.scala:201–206,534–547`）。

## 段階実装

設計裁定（オーナー承認、2026-12-11）により、本計画の着手は **`stream`・`remote`・`Serialization`（#1759）の後段** とする（台帳は `unported` のまま維持）。各 PR は確認できる振る舞いと、その Wave で必要な証明・再生を一緒に入れる。原典ケースを採る場合は実装前に期待した理由で RED になることを確認する。共通の終了条件は `bash scripts/check_pr.sh`、`cargo check -p fraktor-actor --no-default-features --target thumbv7em-none-eabihf`、`python3 scripts/check_crate_dependencies.py`、必要な公開 API 差分の確認。後述の試験ファイル名と Lean ターゲット名は実装時に新設する予定名である。実行経路を含む PR のレビューでは各 Wave の観測値と原典ケースを照合する。次の Wave は先行 PR の検証済み契約を前提にする。

### W1 共通基盤と資源の寿命

- [ ] 着手時期は `stream`・`remote`・`Serialization`（#1759）の後段（コード上の依存は現行 main）。対象は port の IO 契約、kernel の `IoExtension`、selector の登録、バッファプール、kernel-domain の容量・割当、対応する検証登録。試験 actor で既存の `ExtensionId` と `/system` の生成を通す。この段階の公開機能は汎用の拡張取得と Port の契約。
- [ ] 本番の `SelectionHandler` と `BufferPool` に試験 Port をつなぎ、登録 → ready → 解除 → 枠再利用を駆動する。プール上限 0 と 2、確保失敗、満杯の解放も通す。観測は 1 予約 1 通知、cache 2 個以下、停止後の登録 0 件。
- [ ] `cargo test -p fraktor-actor --test io_extension_test`、`cargo test --manifest-path tools/kernel-source-tests/Cargo.toml --lib io_selection_mbt_test`、`cargo test --manifest-path tools/kernel-source-tests/Cargo.toml --lib io_buffer_pool_mbt_test`、`bash tools/lean/scripts/build.sh lake build IoSelection IoBufferPool`。

### W2 TCP の接続確立と push のデータ転送

- [ ] W1 の後。対象は kernel の manager・listener・incoming・outgoing・共通 connection、TCP の公開コマンド、確立と書き込みの判定、対応する Spec と MBT。起動は明示注入した transport を使う。
- [ ] `IO(Tcp)` 相当から bind、connect、accept、register し、双方向の Write と ACK、close、abort、unbind を試験 Port の実アクターで通す。4 枠目まで成功し、次の bind と connect が元のコマンドを返すことを確認する。混雑時に同時に保持する write は 1 件まで。出力は byte 単位で照合する。
- [ ] `cargo test -p fraktor-actor --test capacity_limit_spec --test tcp_push_mode_test --test tcp_connection_mbt_test`、`bash tools/lean/scripts/build.sh check TcpConnection`。
- 実装結果：`CapacityLimitSpec` は `green`。`TcpListenerSpec` は W3 から `green`。`TcpConnectionSpec` は半閉鎖も扱うため `unported` のまま。`Connect` が受け取るのは数値の `SocketAddr` だけで、ホスト名は DNS の名前解決と一緒に入れる。accept したソケットは 1 回だけ取り出せるハンドルで connection アクターへ渡し、使われなかったハンドルはソケットを閉じる。

### W3 Pull Mode と半閉鎖

- [x] W2 の後。既存 listener と connection の pull、read suspend、関連する domain、Spec と MBT。`AcceptCredit` と `ReadGate` をアクターの公開コマンドから通す。
- [ ] 半閉鎖。`ConfirmedClose`、`keepOpenOnPeerClosed` と `HalfClose` をアクターの公開コマンドから通す。これを必要とする `TcpConnectionSpec` と一緒に入れる。
- 実装結果：`TcpListenerSpec` と `TcpIntegrationSpec` は、試験用のメモリ上のネットワークで `green`。統合試験の両側は 1 つのアクターシステムで動く。同じケースを W4 と W5 のアダプタで loopback でも流す。
- [ ] push と pull で同じバイト列を送り、pull では `ResumeReading` と処理した `Ready(Read)` の 1 回ごとに `Received` が高々 1 件とし、最初の `ResumeReading` が `WouldBlock`、次の `ResumeReading` がデータを読んだ後に、次のデータが追加の `ResumeReading` なしに届くこと（原典の順序）を試験 Port で確認する。残量 0 の listener で accept 要求は 0 件とする。先に FIN を送る側を入れ替え、排出後で peer EOF より前の `ConfirmedClosed` は 0 件であることを確認する。
- [ ] `cargo test -p fraktor-actor --test tcp_connection_spec --test tcp_listener_spec --test tcp_integration_spec --test tcp_pull_mode_mbt_test --test tcp_half_close_mbt_test`、`bash tools/lean/scripts/build.sh lake build TcpConnection TcpHalfClose`。

### W4 std のホスト実装

- [ ] W3 の後。対象は std のネットワーク実装、ホスト依存と必要な組み立て、ループバック Spec・MBT。依存ツリーと、非ブロッキング connect、bind 前オプション、backlog、read/write・取消しの実証をレビューする。
- [ ] std アダプターを使って OS のループバックで bind、connect、送受信、片側 shutdown、RST、unbind 後の同一アドレス再 bind を通す。アイドル接続で read/write 要求が 0 件なら、その接続の I/O syscall と繰り返し通知も 0 件。selector の停止後の生きた FD は 0 件。
- [ ] `cargo test -p fraktor-actor-adaptor-std --test std_tcp_selector_mbt_test`、`cargo test -p fraktor-actor --test tcp_integration_spec --test inet_socket_option_spec`、`cargo tree -p fraktor-actor-adaptor-std -e normal,features`。Linux、macOS、Windows でパスと OS の対応オプションを確認する。

### W5 Tokio のホスト実装

- [ ] W3 の後。W4 との共用が必要な箇所は Port の試験契約とする。対象は Tokio のネットワーク実装と `net`、ホストの組み立て、Tokio のループバック Spec・MBT。
- [ ] 実 runtime に std と同じソケット契約を適用する。確立、accept、read/write を待っている状態と初回 poll 前の両方でタスクを止め、runtime 終了後のタスクと登録を 0 件にする。各接続の read/write の待機は方向ごとに 1 件まで。準備完了の記録を実際の `WouldBlock` で消した直後に対向がデータと FIN を送り、迂回の read を短く終わらせる（pull の 1 回の read と、push の短い read の両方）。残りのバイトと EOF が次の待機の通知で届き、待機が期限まで止まらないことを Linux・macOS・Windows で確かめる。負の対照は FIN を送らない場合で確かめる。Tokio は記録を消しても `READ_CLOSED` を残す（tokio 1.54.1 `src/runtime/io/scheduled_io.rs:372–377`）ので、FIN の後では記録を消す変異でも次の待機が通ってしまうためである。対向がデータだけを送り、残りのバイトがある状態で、正の read の後に記録を消す変異では、最初に食い違う段（短い read の後の次の待機）が期限で落ち、残りのバイトが届かないことを照合する。
- [ ] `cargo test -p fraktor-actor-adaptor-tokio --test tokio_tcp_bridge_mbt_test`、`cargo test -p fraktor-actor --features tokio --test tokio_tcp_integration_spec --test tokio_inet_socket_option_spec`、`cargo tree -p fraktor-actor-adaptor-tokio -e normal,features`。複数スレッド runtime でも終了順と再入を検査する。

### W6 WritePath と互換確認

- [ ] 共通の範囲・進捗は W3 から着手できる。両アダプターで実ファイルを使った完了確認は W4 と W5 の後。対象は `FileTransferChannel` の実装、ファイル段階の純粋判定、両アダプターのファイル処理と Spec・MBT。
- [ ] 一時ファイルの非ゼロ offset を含む範囲を送り、対向の byte 列と ACK、混合 compound の順を照合する。早い EOF、open 失敗、能力なし、abort と file 完了の競合も再現する。ファイルの未送信 chunk は高々 1 個。abort 後の ACK は 0 件。
- [ ] `cargo test -p fraktor-actor --features tokio --test tcp_write_path_spec --test tcp_write_path_mbt_test`、`bash tools/lean/scripts/build.sh lake build TcpWritePath`。範囲、文字列パス、file 完了時の通知、プラットフォーム差と除外候補は[オーナー判断が要る論点とエスカレーション論点](#オーナー判断が要る論点とエスカレーション論点)の承認を経て、対応が成立したケースだけを計上する。

待機の性能確認は W1–W3 の動作数を基準にする。W4・W5 では同一の OS とループバック条件で 1 接続、次に複数のアイドル・稼働接続を使い、初期実装の待機回数と CPU 使用量を記録する。連続通知、件数に比例するアイドル走査、close 後に残る資源は W4・W5 の検査で落とす。W6 では大きいファイルを低速の相手へ送り、chunk 上限とブロッキング実行器への分離を実測する。初期計測は実装 PR の作業であり、ここでは性能値を約束しない。

各 Wave の再生は、`mbt-replays/` の登録の `mode` に合わせて次のどちらかで用意する。fixture で再生する仕様（`mode: fixture`）は、`scripts/quint_fixtures/<fixture 名>.py` を足して `FIXTURE`（`spec`・`out`・`runs`・`fields`、負の対照の `mutants`）を定義し、`python3 scripts/quint_run_fixtures.py <fixture 名>` で `*_traces.json` を生成してから、`python3 scripts/quint_run_fixtures.py --check <fixture 名>` で差分が無いことを確かめる。モジュールが無い名前は `unknown fixture(s)` で終わる（exit 2）。登録には生成した `fixture` と `generator: scripts/quint_run_fixtures.py` を書く。W1 の 2 本のように `tools/kernel-source-tests` の source test で再生する仕様は、既存の source test と同じく `mode: quint-connect` とし、登録の test から quint-connect の runner を呼ぶ。fixture モジュールは作らず、`quint_run_fixtures.py` の対象にしない。どちらも `python3 scripts/check_mbt_gate.py --trace-rules`（トレースの読み込みと負の対照。#2306）を通す。レジストリ全体の `python3 scripts/check_mbt_gate.py` は #2175 の移行までは既存の違反で落ちるので、新しく足した登録の行に違反が出ないことを出力で見る。`check_pr.sh` の Quint Verify・Lean Verify と `MBT replays are selected` も確認する。依存追加、ソケットと runtime の寿命管理、公開 API の追加は該当 Wave のレビュー対象にする。

[issue]: https://github.com/fraktor-io/fraktor-rs/issues/1756
[io]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/IO.scala#L24-L36
[inet]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/Inet.scala#L37-L170
[selection]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala
[selection-ready]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala#L161-L197
[selection-register]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala#L202-L279
[selection-capacity]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala#L313-L386
[defaults]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/resources/reference.conf#L982-L1077
[pool]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/DirectByteBufferPool.scala#L38-L82
[cleaner]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/java/org/apache/pekko/io/ByteBufferCleaner.java#L48-L67
[tcp-settings]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/Tcp.scala#L608-L668
[tcp-options]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/Tcp.scala#L67-L103
[commands]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/Tcp.scala#L133-L187
[tcp-write]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/Tcp.scala#L256-L412
[tcp-manager]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/TcpManager.scala#L57-L69
[tcp-incoming]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/TcpIncomingConnection.scala#L30-L45
[tcp-outgoing]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/TcpOutgoingConnection.scala#L52-L152
[tcp-outgoing-resolve]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/TcpOutgoingConnection.scala#L74-L108
[listener-bind]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/TcpListener.scala#L59-L133
[listener-accept]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/TcpListener.scala#L104-L152
[complete-connect]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala#L220-L246
[connection]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala
[connection-register]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala#L74-L107
[connection-read]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala#L249-L306
[connection-write]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala#L159-L206
[connection-buffer-write]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala#L439-L504
[connection-close]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala#L292-L437
[connection-file]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala#L506-L547
[capacity-spec]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/io/CapacityLimitSpec.scala#L29-L48
[inet-spec]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/io/InetSocketOptionSpec.scala#L33-L81
[cleaner-spec]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/io/ByteBufferCleanerSpec.scala#L28-L32
[connection-spec]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala#L97-L917
[integration-spec]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/io/TcpIntegrationSpec.scala#L42-L227
[listener-spec]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/io/TcpListenerSpec.scala#L38-L144
[system-actor]: ../../crates/actor/kernel/src/kernel/actor/actor_system/guardians.rs#L103
[watch]: ../../crates/actor/kernel/src/kernel/actor/actor_context.rs#L721
[receive-timeout]: ../../crates/actor/kernel/src/kernel/actor/actor_context.rs#L875
[scheduler]: ../../crates/actor/kernel/src/kernel/actor/scheduler.rs#L112
[tell]: ../../crates/actor/kernel/src/kernel/actor/actor_ref/actor_ref_impl.rs#L489
[weak-actor]: ../../crates/actor/kernel/src/kernel/actor/actor_ref/weak_actor_ref.rs#L48
[lock-cell]: ../../crates/actor/kernel/src/kernel/sync/lock_cell.rs#L60
[message]: ../../crates/actor/kernel/src/kernel/message.rs#L163-L175
[message-identity]: ../../crates/actor/kernel/src/kernel/message.rs#L274-L275
[bytes]: ../../crates/actor/kernel/src/kernel/bytes/byte_string.rs#L183
[bytes-copy]: ../../crates/actor/kernel/src/kernel/bytes/byte_string.rs#L781
[dns-settings]: ../../crates/actor/kernel/src/kernel/io/dns/settings/dns_settings_config.rs#L49
[dispatchers]: ../../crates/actor/kernel/src/kernel/dispatch/dispatchers.rs#L33-L43
[domain-lib]: ../../crates/actor/domain/src/lib.rs#L17-L26
[kernel-manifest]: ../../crates/actor/kernel/Cargo.toml#L26-L37
[domain-manifest]: ../../crates/actor/domain/Cargo.toml#L9-L13
[std-manifest]: ../../crates/actor/adaptor-std/Cargo.toml#L12-L28
[tokio-manifest]: ../../crates/actor/adaptor-tokio/Cargo.toml#L12-L21
[std-boundary]: ../../crates/actor/adaptor-std/src/channel_boundary.rs#L109
[tokio-boundary]: ../../crates/actor/adaptor-tokio/src/tokio_channel.rs#L111
[tokio-spawner]: ../../crates/actor/adaptor-tokio/src/tokio_spawner.rs#L30-L47
[lean-guide]: ../guides/lean-aeneas.ja.md
[testing-guide]: ../guides/testing-and-verification.ja.md
[mbt-guide]: mbt-definition-and-gate.ja.md
[mbt-example]: ../../mbt-replays/dispatcher-inheritance.json
[full-check]: ../../scripts/check_pr.sh#L59-L151
[ledger-cleaner]: ../../ledger/nodes.yaml#L2004
[ledger-capacity]: ../../ledger/nodes.yaml#L2315
[ledger-inet]: ../../ledger/nodes.yaml#L3953
[ledger-tcp]: ../../ledger/nodes.yaml#L6198-L6297
[socket2]: https://docs.rs/socket2/0.6.5/socket2/struct.Socket.html
[polling]: https://docs.rs/polling/3.11.0/polling/struct.Poller.html#method.add
[tokio-socket]: https://docs.rs/tokio/1.54.1/tokio/net/struct.TcpSocket.html#method.from_std_stream
[tokio-stream]: https://docs.rs/tokio/1.54.1/tokio/net/struct.TcpStream.html#method.ready
[tokio-try-io]: https://docs.rs/tokio/1.54.1/tokio/net/struct.TcpStream.html#method.try_io
