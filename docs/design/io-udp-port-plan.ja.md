# UDP と接続型 UDP の移植設計

[English](./io-udp-port-plan.md) | 日本語

[fraktor-rs #1757](https://github.com/fraktor-io/fraktor-rs/issues/1757) の対象は Apache Pekko v2.0.0 の `IO(Udp)` と `IO(UdpConnected)`。両者のプロトコルを classic Actor API に載せ、同じ port で標準ライブラリと Tokio の UDP ソケットを扱う。アクターと純粋な状態遷移は `no_std` で動く。名前解決を経由しない接続を先に実装し、[#1758](https://github.com/fraktor-io/fraktor-rs/issues/1758) の DNS クライアントが数値アドレスで UDP を使えるようにする。

着手の時期と段の順は設計裁定（オーナー承認、2026-12-11）に従う。classic の `IO(Udp)`・`IO(UdpConnected)` は Pekko v2.0.0 でも非推奨ではない正式 API のため `do_not_port` にせず、台帳では `unported` のまま保持し、**`stream`・`remote`・`Serialization`（#1759）の後段**で [#1756](https://github.com/fraktor-io/fraktor-rs/issues/1756) に続いて計画管理する。着手後の実装は Wave 1（port とドメイン）、2（非接続型と std）、3（接続型と std）、4（Tokio）、5（名前解決）、6（互換性の確認と台帳）の順を基本とする。Wave 1 は #1756 の共通契約に依存する。依存関係は `stream・remote・Serialization (#1759) → #1756 → 1 → 2 → 3 → 4`、`3 + #1758 のリゾルバー契約 → 5`、`4 + 5 → 6`。Wave 4 と 5 は Wave 3 の着地後に別々に main から分岐できる。変更先と各 Wave の通過条件は末尾に記す。

原典の行番号は `git -C <pekko-clone> show v2.0.0:<path> | nl -ba` で確認した。タグのコミットは `9fbd2283b1cf701c90a1223bf621942c191db61f`。Scala のファイル名だけを記した箇所は `actor/src/main/scala/org/apache/pekko/io/` 配下を指す。移植先の現状は `141bb06048e6570f5e6be733734b5283e1313f60` で確認した。

## クレートと公開 API

以下のうち port、設定、純粋判定は Wave 1 で入れた形。Wave 2a で入れた形は [Wave 2a の実装結果](#wave-2a-の実装結果)にまとめ、ほかの節の案と違う場合はそちらを正とする。残りの型とシグネチャは実装案。共通契約の型名は #1756 の確定形に合わせる。`fraktor-actor` で利用者が使う port 実装を組み合わせ、kernel の拡張に渡す。

| クレート | 配置と責務 | 公開する型 |
|---|---|---|
| `fraktor-actor-port` | `src/io/udp.rs` と `src/io/udp/`。ソケット生成、接続、ノンブロッキング I/O、登録通知の契約。`no_std + alloc` | `udp::UdpTransport`、`udp::UdpSocketChannel`、`udp::UdpOpenRequest`、`udp::UdpSocketOption`、`udp::outcomes::UdpSendOutcome`、`udp::outcomes::UdpRecvOutcome` |
| `fraktor-actor-domain` | `src/io/udp/`。受信状態、送信スロット、バッチ上限、長さ判定、ライフサイクルの純粋な遷移。`no_std`、依存なし | kernel が `udp::UdpListenerState`、`udp::UdpSenderState`、`udp::UdpConnectionState`、`udp::UdpReadState`、`udp::UdpSendState` を参照。Wave 1 は `udp::UdpLimits`、`udp::UdpLimitsConfig`、`udp::UdpSetting`、`udp::ReceiveBudget`、`udp::DatagramBuffer` |
| `fraktor-actor-kernel` | `src/kernel/io/udp.rs` と `udp/`、`udp_connected.rs` と `udp_connected/`。設定、拡張、アクター、要求や通知の相関、バッファと応答の所有 | `udp::Udp`、`udp::UdpExt`、`udp::UdpCommand`、`udp::UdpEvent` と、`udp_connected::UdpConnected`、`udp_connected::UdpConnectedExt`、`udp_connected::UdpConnectedCommand`、`udp_connected::UdpConnectedEvent`。共用型は `udp::UdpSettings`、`udp::UdpAck`、`udp::UdpEndpoint` |
| `fraktor-actor-adaptor-std` | `src/io/udp.rs` と `udp/`。非ブロッキング `std::net::UdpSocket`、#1756 の selector、OS オプション | `udp::StdUdpTransport` と `udp::StdUdpSocketFactory` |
| `fraktor-actor-adaptor-tokio` | `src/io/udp.rs` と `udp/`。`tokio::net::UdpSocket` と reactor の readiness、キャンセル | `udp::TokioUdpTransport` |

依存は `kernel → port ← adaptor-{std,tokio}` と `kernel → kernel-domain`。domain はソケット、`ActorRef`、`ByteString`、クロックを持たない。port の共有型は `core::net::SocketAddr`、スライス、`alloc` の所有型で表す。kernel は `crate::kernel::sync::{Arc, Weak}` を使う。現在の依存は `crates/actor/kernel/Cargo.toml:28–38`、`crates/actor/port/Cargo.toml:1–10`、`crates/actor/domain/Cargo.toml:9–10`、両 adaptor の `Cargo.toml:12–15` で確認できる。`scripts/check_crate_dependencies.py:67–86` がワークスペース内の依存を検査する。

新規の型は 1 型 1 ファイルとし、型のファイル（末端モジュール）を直属の親が `mod x; pub use x::X;` で配線する。`module-wiring` が許す再エクスポートはこの形だけで、型の公開パスは `y::x::X` でなく `y::X` になる。たとえば `udp/udp_socket_option.rs` の `UdpSocketOption` は、`udp.rs` の `mod udp_socket_option; pub use udp_socket_option::UdpSocketOption;` で `udp::UdpSocketOption` になる。上の表の公開パスはすべてこの形で、末端の `pub mod` は置かない。既存の `kernel/io/dns.rs:4–48` と port の `dns.rs:4–14` が同じ形で配線している。親子関係の無い再エクスポート（孫のモジュールの型、別の crate の型、`self`・`super`・`crate` 経由、`as` での付け替え）は使わない。内部専用型は `pub use` しない。`pub use` で出せるのは末端のモジュールの型だけなので、コマンド生成、イベントの整形、登録操作、domain の遷移などの補助の `impl` は型のファイルに置き、公開する型のファイルに子モジュールを作らない。`mod.rs`、別名、空の子モジュールによる回避は構成に含めない。 [module-wiring.md:7–13, 36–42, 54–61](../../tools/syn-check/notes/module-wiring.md) · [dns.rs:4–48](../../crates/actor/kernel/src/kernel/io/dns.rs) · [port dns.rs:4–14](../../crates/actor/port/src/dns.rs)

### ソケット port

`UdpOpenRequest` は `Bind { local, options }`、`SimpleSender { options }`、`Connect { remote, local, options }`。`local` は接続時のみ `Option<SocketAddr>`、`remote` は解決済み `SocketAddr`、`options` は順序付きの `Vec<UdpSocketOption>`。`open` が bind、送信用ソケット生成、connect の三操作を受け持つ。

```rust
pub trait UdpTransport: Send + Sync {
	fn open_selector(&self, id: SelectorId, sink: Box<dyn IoEventSink>) -> Result<Box<dyn IoSelector>, IoError>;
	fn open(
		&self,
		key: ChannelKey,
		op: OperationId,
		request: UdpOpenRequest,
	) -> Result<Box<dyn UdpSocketChannel>, IoError>;
}

pub trait UdpSocketChannel: Send + Sync {
	fn try_send_to(&mut self, datagram: &[u8], target: SocketAddr) -> Result<UdpSendOutcome, IoError>;
	fn try_send(&mut self, datagram: &[u8]) -> Result<UdpSendOutcome, IoError>;
	fn try_recv(&mut self, buffer: &mut [u8]) -> Result<UdpRecvOutcome, IoError>;
}
```

各 I/O 呼び出しは一つのデータグラムを扱う。`try_send_to` は peer のないソケット、`try_send` は接続型、`try_recv` は両方で使い、送信元のアドレスも返す。interest、close、shutdown には TCP と共通の `IoSelector` を、通知には `IoEvent` を使う。`Bound` はリスナーと送信用ソケットの、`Connected` は接続型の実アドレスを運ぶ。結果の型は、`Sent` と `Received { len, peer }`（`len` は 0 もある）を `WouldBlock` と区別し、接続型の受信では OS のポート到達不能を `PeerUnreachable` に寄せる。ほかの失敗は `IoError` で、失敗した段階も示す。事後オプションは `open` の一部としてホストが適用し、その後に `Bound` か `Connected` を通知する。port は OS のエラー型やファイル記述子を公開しない。

### アクター API

| 用途 | 非接続型 `Udp` | 接続型 `UdpConnected` |
|---|---|---|
| 拡張の登録 | `Udp::new(settings: UdpSettings, transport: Box<dyn UdpTransport>, selector: Box<dyn IoSelector>) -> Udp` | 同じ引数の `UdpConnected::new(...) -> UdpConnected` |
| マネージャ参照 | `UdpExt::manager(&self) -> &ActorRef` | `UdpConnectedExt::manager(&self) -> &ActorRef` |
| マネージャ宛 | `Bind { handler: ActorRef, local: SocketAddr, options }`、`SimpleSender { options }` | `Connect { handler: ActorRef, remote: UdpEndpoint, local: Option<SocketAddr>, options }` |
| 子アクター宛 | `Send { payload: ByteString, target: UdpEndpoint, ack: UdpAck }`、リスナーに `SuspendReading` / `ResumeReading` / `Unbind` | `Send { payload: ByteString, ack: UdpAck }`、`SuspendReading` / `ResumeReading` / `Disconnect` |
| コマンド送信元への応答 | 子を送信元とする `Bound { local: SocketAddr }` / `SimpleSenderReady`。明示的な終了には `Unbound`。失敗は `CommandFailed(UdpCommand)` | 子を送信元とする `Connected`。明示的な終了には `Disconnected`。失敗は `CommandFailed(UdpConnectedCommand)` |
| handler への受信通知 | `Received { data: ByteString, peer: SocketAddr }` | `Received { data: ByteString }`。接続先の絞り込みは OS ソケットが行う |

`UdpEndpoint` は数値アドレスと `{ host: DomainName, port: u16 }` を区別する。既存 DNS の `DomainName` の使える範囲は #1758 と合わせ、検証は名前付きアドレスのコンストラクターで行う。`UdpAck` は `NoAck(Option<Message>)` と `Reply(Message)`。`Send` のコンストラクターは既定で `NoAck(None)` を選ぶ。相関用の `NoAck` トークンは `CommandFailed` が包む元コマンドに残す。Rust では両モードの ACK を既存の型消去済み `Message` に載せる。Pekko の接続型は任意の値、非接続型は `Udp.Event` を受け付けるため、後者の型制約は Rust 側で広がる。応答には指定されたメッセージそのものを使う。 [Udp.scala:64–104](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/Udp.scala#L64-L104) · [UdpConnected.scala:62–97](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/UdpConnected.scala#L62-L97)

`UdpManager` と `UdpConnectedManager` の役割は内部型 `UdpSupervisor` と `UdpConnectedSupervisor` が担う。`Manager` は `ambiguous-suffix` の禁止語。公開型 `Udp` と `UdpConnected` に `ExtensionId` を実装して `ActorSystem::register_extension` を通し、#1756 の `IO` API から同じ参照を取得する。`system_actor_of` で `/system/IO-UDP-FF` と `/system/IO-UDP-CONN` にローカルで生成し、各拡張の収容枠を独立させる。子の `Props` には worker dispatcher を設定する。子への案内が済むまでマネージャは元の依頼元とコマンドを保持する。状態と応答は子が所有し、障害時は子を停止する。 [Udp.scala:232–253](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/Udp.scala#L232-L253) · [UdpConnected.scala:172–189](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/UdpConnected.scala#L172-L189) · [SelectionHandler.scala:313–385](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala#L313-L385)

現行 kernel では `ExtensionId`、`ActorSystem::register_extension`、`system_actor_of` と `Props::with_dispatcher` が使える。ACK は kernel 内部の `ActorRef::send_message` に既存の `Message` を渡し、二重に包まず子を送信元にする。 [extension_id.rs:36–76](../../crates/actor/kernel/src/kernel/actor/extension/extension_id.rs) · [actor_system_extensions.rs:170–191](../../crates/actor/kernel/src/kernel/actor/actor_system/extensions.rs) · [actor_system_guardians.rs:84–112](../../crates/actor/kernel/src/kernel/actor/actor_system/guardians.rs) · [props.rs:298](../../crates/actor/kernel/src/kernel/actor/props.rs) · [actor_ref_impl.rs:510–526](../../crates/actor/kernel/src/kernel/actor/actor_ref/actor_ref_impl.rs#L510)

`kernel/io.rs:3` には DNS モジュールがあり、`kernel/io/dns.rs:23–41` に設定とワイヤー型がある。port の `HostDnsConfiguration` はホストの DNS 設定を読む。UDP の実行時名前解決には #1758 のリゾルバー契約を使う。 [io.rs:1–3](../../crates/actor/kernel/src/kernel/io.rs) · [dns.rs:23–41](../../crates/actor/kernel/src/kernel/io/dns.rs) · [host_dns_configuration.rs:38–54](../../crates/actor/port/src/dns/host_dns_configuration.rs)

## #1756 と共有する I/O 契約

### セレクターと収容枠

UDP が共有 port に求める操作は `ChannelRegistration::arm(interest, token)`、`disarm(interest, token)`、`cancel_and_close()` と、`IoEventSink::notify(IoEvent)`。`IoRegistrationRequest` に予約した selector と登録世代を渡す。interest の更新が拒否された場合に、受付時のエラーか同じ世代の失敗通知で worker が閉じられるようにする。UDP 側では selector の型を作り直さない。

- #1756 の `ChannelRegistry` 相当の契約で、登録 ID と世代を持つハンドルを払い出す。登録受付後に `Registered` または `RegistrationFailed` を一度送る。受信の監視は `Bound` / `Connected` を返せる段階で有効にする。送信専用チャネルの初期 interest は空。UDP の connect はソケットの peer 設定で完了するため、接続型も `Acceptable` / `Connectable` を使わない。 [SelectionHandler.scala:59–81, 202–221](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala#L59-L81)
- `Readable` と `Writable` は interest を消費する一回限りの通知。発行側は解除を確定してから通知する。同じ観測で両方が立った場合は `Writable` を先に渡す。通知は登録世代、方向、arm ごとの番号を持つ。終了（`Unbind`・`Disconnect`・handler の終了）で世代を無効にし、それより後に処理する通知は捨てる。`Readable` は同じ世代なら番号が古くても捨てない。原典の `ChannelReadable` は予約の番号を持たず、受けたアクターは読み取りの停止の有無にかかわらず受信して read を arm し直すためである（[送信スロットと受信バッチ](#送信スロットと受信バッチ)）。バッチ完了時や `WouldBlock` の後は必要な方向だけ arm する。 [SelectionHandler.scala:161–179](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala#L161-L179)
- `cancel_and_close` は interest を消して、selector の監視、各 I/O 借用、ソケットと複製ハンドルを解放する。完了通知 `Closed` はその後に一度発行する。アクター停止や通知先消滅でも実際の解放と収容枠の返却は進む。完了の直前に同じローカルアドレスへの bind が成功することは前提にせず、`Unbound` / `Disconnected` 受信直後に再 bind できることを試験する。 [SelectionHandler.scala:255–272](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala#L255-L272)
- #1756 の収容枠を子の生成前に取る。`max-channels = unlimited` は無制限、有限時は selector ごとに `max(1, floor(max-channels / nr-of-selectors))`。この式では selector の数が設定上限を超えると全体の枠数も超える。枠のない selector への割り当ては初回に加えて最大 `selector-association-retries` 回。リトライ対象は枠不足で、bind、オプション、I/O の失敗は元コマンドに対して処理する。起動失敗またはソケットの解放で枠を一度だけ戻す。 [Udp.scala:212–228](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/Udp.scala#L212-L228) · [SelectionHandler.scala:367–385](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala#L367-L385)

### ソケットオプションとホスト実装

`UdpSocketOption` は `Inet(InetSocketOption)` と `Broadcast(bool)`。利用者が特定の OS のソケット向けに書くフックは、そのホストの transport に置く（2026-12-30、#3745）。利用者が書く creator（`Inet.scala:93–108`）も同じ決定に従い、ソケットは transport が作る。`InetSocketOption` の `ReceiveBufferSize`、`ReuseAddress`、`ReusePort` は UDP の事前処理で適用する。原典の `SendBufferSize` と `TrafficClass` は共通の値だが TCP の `afterConnect(Socket)` にだけ実装がある。UDP で指定した場合は原典どおりソケットを変更しない。各適用段階では指定順を保つ。`SO_REUSEPORT` を備えない環境ではその指定に対して明示エラーを返す。`SO_BROADCAST` は明示値を送信に先立って適用する。 [Inet.scala:37–106, 110–171](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/Inet.scala#L37-L171) · [Udp.scala:199–208](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/Udp.scala#L199-L208)

| ソケット | 生成・事前オプション | 登録と事後オプション |
|---|---|---|
| リスナー | 最初に指定された creator プロファイル、または既定を一度呼ぶ。事前オプションを適用し、bind して実アドレスを取得 | 登録を依頼し、`afterBind` 相当を適用。両方の成功後に `Bound` を返し、読み取りを arm。 [UdpListener.scala:45–81](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/UdpListener.scala#L45-L81) |
| SimpleSender | 同じ creator 選択。事前オプションを適用し、送信時に使う一時ポートは OS に任せる | interest なしで登録。登録通知を受けて `afterConnect` 相当を適用してから `SimpleSenderReady`。読み取りを arm する経路はない。 [UdpSender.scala:43–81](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/UdpSender.scala#L43-L81) |
| 接続型 | 既定の creator を使い、事前オプション、任意のローカル bind、ソケット connect の順で適用 | 登録通知を受けて `afterConnect` 相当を適用してから `Connected`。 [UdpConnection.scala:82–101](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala#L82-L101) |

creator は生成方式とアドレスファミリーを識別する値とし、指定した factory は adaptor 内で解決する。原典の `SocketOption` / `SocketOptionV2` は利用者が定義でき、`Bind` ごとに `beforeDatagramBind`・`afterBind`・`afterConnect` で任意の処理を行える（`Inet.scala:37–77`）。multicast の参加もこの口で行う（`ScalaUdpMulticast.scala:34–48` の `MulticastGroup` は `afterBind` で `join` する）。既定はこれに合わせ、`Bind`・`SimpleSender`・`Connect` の各要求で利用者の事前・事後の処理を渡せる経路を持ち、原典と同じ順序で実行する。listener は bind の前に `beforeDatagramBind`、登録の依頼の後に `afterBind`（`UdpListener.scala:58,64–69`）。SimpleSender は登録の前に `beforeDatagramBind`、登録の通知を受けてから `afterConnect`（`UdpSender.scala:54–55,75–78`）。接続型は任意のローカル bind と connect の前に `beforeDatagramBind`、登録の通知を受けてから `afterConnect`（`UdpConnection.scala:86–89,96–99`）。multicast では、IPv4 のグループとインターフェースアドレス、IPv6 のグループとインターフェース index を `Bind` の要求で渡し、`afterBind` 相当で join する。送信側のインターフェース選択は初回送信前に行う。Wave 2 では、この経路で join した listener が multicast を受信する試験を置く。利用者のフックで生のソケットを扱うものは、ホストの transport を通す。コマンドは標準のオプションを運ぶ（2026-12-30、#3745）。multicast 用の別アクターやグループ管理コマンドは原典に無いので作らない。 [ScalaUdpMulticast.scala:27–48, 62–71](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/docs/src/test/scala/docs/io/ScalaUdpMulticast.scala#L27-L71)

- **std**。`StdUdpSocketFactory::prepare(&self, request: &UdpOpenRequest) -> Result<std::net::UdpSocket, IoError>` が非ブロッキングのソケットを返す。`finish(&self, socket: &std::net::UdpSocket, request: &UdpOpenRequest) -> Result<(), IoError>` は事後オプションを適用する。事前の OS 操作は既存 `libc` / `windows-sys` を使う #1756 のホスト実装に置く。専用待機は selector 単位。停止・interest 更新で待機を起こし、ソケットごとのスレッドを作らない。SimpleSender は未 bind で準備する。OS や登録方式が先行 bind を要求する場合は、事前オプションの後に wildcard と port 0 で bind する案を対象 OS で検証し、creator から観測できる差をレビューに出す。 [adaptor-std/Cargo.toml:12–28](../../crates/actor/adaptor-std/Cargo.toml)
- **Tokio**。`TokioUdpTransport::new(handle: &Handle, prepare: PrepareUdpSocket, finish: FinishUdpSocket) -> Self` に、上記と同じ入出力の `Send + Sync + 'static` なクロージャを合成側から渡す。各 adaptor は相手の crate を参照しない。選んだ runtime の I/O driver 上で `UdpSocket::from_std` し、`readable` / `writable` と `try_recv*` / `try_send*` を組み合わせる。事後処理が必要な場合だけ変換前にハンドルを複製し、処理直後かキャンセル時に閉じる。readiness 後の `WouldBlock` は通常の I/O 結果として扱い、arm していない方向は待たない。Tokio の `try_recv_from`・`try_recv`・`try_send_to`・`try_send` は、準備完了の記録が無いと syscall を呼ばずに `WouldBlock` を返す（tokio 1.54.1 `src/net/udp.rs:654–657,889–892,1272–1275,1442–1445`、`src/runtime/io/registration.rs:194–213`）。受信は `Readable` を受けてからだけ試すので（`UdpListener.scala:87`、`UdpConnection.scala:107`）、最初の `try_recv*` の時点では記録がある。実際の `WouldBlock` は `try_io` の中で記録を消す。上限でバッチを終えた場合と、接続型の空受信・`PeerUnreachable` で終えた場合は記録が残るので、次の arm の待機は新しい到着を待たずに通り、残ったデータグラムを取りこぼさない。受信には記録を通さない syscall を置かない。接続型の `send` も `Writable` を受けてから試すので記録がある（`UdpConnection.scala:124–128`）。一方、非接続型の送信は `Send` を受けたターンで一度試す（`WithUdpSend.scala:79–81,86–105`）。登録の直後など記録がまだ無いときの `try_send_to` は syscall を呼ばずに `WouldBlock` を返す。これを原典の 1 回目の失敗（0 バイト）と同じに数えると、送れるソケットで `Writable` を待つ間に後続の `Send` が `CommandFailed` になる（`WithUdpSend.scala:47–49`）。原典は 1 回目で送れるので、この失敗は起きない。既定は原典に合わせ、記録が無いときも 1 回目は実際に送る。その手段（同じソケットでの非ブロッキング syscall など）と、それが記録と待機に与える影響の根拠は Wave 4 で示し、この PR では手段を決めない。以上は tokio の実装を読んだ結果で、実機では確かめていない。runtime 終了時は待機タスクの破棄でも解放を進める。追加する Tokio feature は `net` のみとし、両 adaptor の依存方向と `parking_lot` が依存グラフに入らないことを検査する。 [adaptor-tokio/Cargo.toml:12–21](../../crates/actor/adaptor-tokio/Cargo.toml) · [Tokio 1.54.1 UdpSocket](https://docs.rs/tokio/1.54.1/tokio/net/struct.UdpSocket.html)

### 設定とデータグラム長

`UdpSettings::try_from(UdpSettingsConfig) -> Result<UdpSettings, UdpSettingsError>` で型付き設定を検証する。`UdpSettingsConfig` は `pekko.io.udp` と `pekko.io.udp-connected` から別々に読み出す。共通設定は #1756 の値型を用い、数値の検証は domain の `UdpLimits` が行い、`ReceiveBudget` と `DatagramBuffer` もここから得る。範囲外は起動時の構成エラーとして返す。

| 設定 | 既定値と検証 |
|---|---|
| `nr-of-selectors` / `max-channels` | `1` / `4096`。両方正数、`max-channels` のみ `unlimited` 可 |
| `select-timeout` / `selector-association-retries` | `infinite` / `10`。再試行は非負。原典のコードは `select-timeout` を読まないので、設定の型に欄を置かない。原典のレジストリは固定 10 秒で待機を一度解く。個別設定の適用と wakeup は #1756 の selector 契約に揃える |
| `receive-throughput` | `3`。受信バッチごとの上限（原典の `0` 受理と実コード差は[エスカレーション論点](#オーナー判断が要る論点とエスカレーション論点)で扱う） |
| `direct-buffer-size` / `direct-buffer-pool-limit` | `128 KiB` / `1000`。バッファサイズは `i32::MAX` 未満。原典は上限だけを見て `0` も受け付ける（`Udp.scala:216,224–227`）ので、既定は `0` も受け付ける。`0` を起動時に拒む案は[エスカレーション論点](#オーナー判断が要る論点とエスカレーション論点)に置き、この PR では決めない。プール保持数は非負。`0` は保持なし |
| `trace-logging` / dispatcher | `off`。`selector-dispatcher = "pekko.io.pinned-dispatcher"`、worker と management は `"pekko.actor.internal-dispatcher"`。#1511 の組み込み dispatcher と #1756 の selector 設定解決を利用する。Tokio の I/O 待機は選んだ runtime が担う |

[reference.conf:1080–1190](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/resources/reference.conf#L1080-L1190) · [SelectionHandler.scala:39–54, 84–90, 161–164](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala#L39-L54) · [Udp.scala:212–228](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/Udp.scala#L212-L228) · [dispatchers.rs:40, 140–158](../../crates/actor/kernel/src/kernel/dispatch/dispatchers.rs)

#1756 のバッファ再利用を使い、TCP の読み取りサイズと UDP のワイヤー上限は別の値で表す。UDP の通常の最大ペイロードは IPv4 で 65,507 B、IPv6 で 65,527 B。IPv4 の最小ヘッダー 20 B、UDP ヘッダー 8 B、16 bit の長さフィールドから算出する。IPv4-mapped IPv6 は IPv4 扱い。IP オプションや拡張ヘッダー、経路 MTU によって実際の上限は下がる。IPv6 jumbogram は対象外。 [RFC 768](https://www.rfc-editor.org/rfc/rfc768.html) · [RFC 791 §3.1](https://www.rfc-editor.org/rfc/rfc791.html#section-3.1) · [RFC 8200 §3](https://www.rfc-editor.org/rfc/rfc8200.html#section-3)

送信は `min(payload.len(), direct-buffer-size)` バイトの先頭部分を一つのデータグラムとして渡す。原典も `copyToBuffer` でこの長さに詰める。詰めた長さを OS が受け付けない場合（ファミリー上限の超過など）、原典では送信の例外が子に伝わり、親の監督方針で子が止まる。`CommandFailed` も ACK も返らない。数値の宛先の `doSend`（`WithUdpSend.scala:79–81,86–115`）と接続型の `doWrite`（`UdpConnection.scala:150–167`）は例外を捕まえず、親は例外で子を止める（`SelectionHandler.scala:341–345`）。キャッシュで名前を解決した直後の初回の送信だけは、例外を `CommandFailed` に変える（`WithUdpSend.scala:61–71`）。その後の `Writable` での再試行の例外は変換されず、子が止まる（同 `:83`。[DNS の成功・失敗とキャンセル](#dns-の成功失敗とキャンセル)）。既定はこれに合わせる。I/O の前にファミリー上限で判定して `CommandFailed` を返し、子を残す案は[エスカレーション論点](#オーナー判断が要る論点とエスカレーション論点)に置き、この PR では決めない。短い書き込みを返した port 実装には `CommandFailed` を返し、残りを別パケットで送らない。受信は一つのデータグラムから `direct-buffer-size` までを届ける。小さなバッファへ直接読んで切り詰めを報告できない OS では、adaptor の再利用バッファでワイヤー上限まで読んでから切り詰める。WinSock は小バッファで `WSAEMSGSIZE` を返すため、単純なエラーの読み替えでは送信元と先頭部分を保証できない。受信内容を `ByteString` に持たせてからバッファを返却する。接続型の空受信はイベントを返さずバッチを終え、非接続型は送信元付きで空の `Received` を返す。 [ByteString.scala:445–456](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/util/ByteString.scala#L445-L456) · [UdpListener.scala:102–120](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/UdpListener.scala#L102-L120) · [UdpConnection.scala:131–166](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala#L131-L166) · [WinSock recvfrom](https://learn.microsoft.com/en-us/windows/win32/api/winsock/nf-winsock-recvfrom#remarks)

## アクターの状態と障害時の処理

| アクター | 起動 | 稼働中 | 終了 |
|---|---|---|---|
| `UdpListener` | `Opening → Registering → Active`。handler を watch し、登録と事後オプション成功で依頼元に `Bound` | 送信スロット 1 件。読める間は `recv_from` の結果から handler に `Received` | `Unbind → Closing → Closed`。解放完了で依頼元へ `Unbound` を返して停止。handler 終了で解放して停止 |
| `UdpSender` | `Opening → Registering → Ready`。依頼元に `SimpleSenderReady` | 非接続型の送信スロットのみ | classic の停止操作またはシステム終了で閉じる |
| `UdpConnection` | handler を watch。名前付き peer は `Resolving` を経由し、数値 peer は `Opening → Registering → Connected` へ進む。依頼元に `Connected` | 受信は `recv`。送信は指定 peer へ `send`。受信時の `PeerUnreachable` はバッチを終えて再 arm する。ソケットは維持 | `Disconnect → Closing → Closed`。解放完了で依頼元へ `Disconnected` を返して停止。handler 終了で解放して停止 |

起動の失敗は、元コマンドを持つ `CommandFailed` を一度返して子を停止する。開始済みの登録も取り消す。稼働中の致命的な受信・登録障害は解放して停止する。`Disconnect` と `Unbind` は最初に受理した依頼の送信元を保持する。`Closing` 中は新しいコマンドや遅い通知で I/O を再開しない。終了で未完了の送信と ACK は破棄する。handler 終了やシステム停止には明示的な終了コマンドへの応答を合成しない。 [UdpListener.scala:72–100, 123–130](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/UdpListener.scala#L72-L130) · [UdpConnection.scala:104–128, 169–190](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala#L104-L128)

### 送信スロットと受信バッチ

1. 空きスロットの状態で空ペイロードを受理した場合は、I/O を行わずに要求された ACK を返す。スロット使用中は空ペイロードも含めて後続の `Send` に `CommandFailed` を返す。元のスロットは保持する。
2. 非接続型の listener と simple sender は、非空の要求で `send_to` を一度試す。`WouldBlock` なら `Writable` を一度 arm する。対応する通知で一度だけ再試行し、もう一度 `WouldBlock` なら失敗する。
3. 接続型は非空の要求を保持し、`Writable` で初回の `send` を試す。`WouldBlock`（原典の 0 バイト）なら `CommandFailed` を返してスロットを空にする（`UdpConnection.scala:157–165`）。接続先からの ICMP エラーを含む送信の例外では、原典どおり子が止まり、`CommandFailed` も ACK も返らない（`UdpConnection.scala:150–167`、`SelectionHandler.scala:341–345`）。`CommandFailed` を返して接続を維持する案は[エスカレーション論点](#オーナー判断が要る論点とエスカレーション論点)に置き、この PR では決めない。どの OS で ICMP エラーが送信に現れるかは Wave 3 で確かめる。
4. 全長の書き込みに成功した場合は指定された ACK を要求元に一度返す。ACK が表すのは OS が送信を受理した時点。失敗と ACK の両方を返す経路は作らない。相手への配送や順序は UDP の性質に従う。

[WithUdpSend.scala:33–83, 86–114](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/WithUdpSend.scala#L33-L114) · [UdpConnection.scala:116–128, 150–166](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala#L116-L166)

`SuspendReading` は read の interest を外すだけで、停止フラグを持たない（`UdpListener.scala:85`、`UdpConnection.scala:105`、`SelectionHandler.scala:282–291`）。`ResumeReading` は read を arm し、arm 済みなら何も変えない（`UdpListener.scala:86`、`UdpConnection.scala:106`、`SelectionHandler.scala:243–253`）。どちらも何度送っても積み上がらない。`ResumeReading` は自分では受信しない。受信は `Readable` からだけ起きる。selector が `SuspendReading` の処理より前に送った `Readable` は、停止の後に処理しても 1 バッチ受信し、終わりに read を arm し直す（`UdpListener.scala:87,115–120`、`UdpConnection.scala:107,139–147`）。そのため、`ResumeReading` なしに読み取りが再開する。既定はこの順序に合わせ、同じ世代の `Readable` を番号の新旧で捨てない。この再開を止めるかどうかは[エスカレーション論点](#オーナー判断が要る論点とエスカレーション論点)に置き、この PR では決めない。終了の後に処理する `Readable` は捨てる（`UdpListener.scala:95–100` の `unregistering` は `ChannelReadable` を受けない）。送信と書き込み interest は続けられる。受信キューは OS が保持し、満杯時の破棄も OS に委ねる（`Udp.scala:140–145`）。

`Readable` から受信を試みる。`WouldBlock`、接続型の `PeerUnreachable` / 空受信、または上限到達でターンを終え、稼働中なら read を arm する。原典はこの arm を `finally` で行い、停止の有無を見ない。原典の設定コメント（`reference.conf:1105–1108,1161–1164`）は上限 3 を示すが、実コードでは `UdpListener` が初回に加えて最大 `receive-throughput` 回読み（`UdpListener.scala:103–116`、`0` も受理）、`UdpConnection` はカウンタを減らすものの停止判定に使わない（`UdpConnection.scala:132–140`）。「原典実コードと異なる一律上限および `receive-throughput = 0` 拒否を独断で採用する案」は採らない（Pekko の既定と結果が変わるため）。設定コメントと実コードの食い違い、および無限ループ防止のため `UdpConnection` に上限を課すかは、選択肢ではなく[エスカレーション論点](#オーナー判断が要る論点とエスカレーション論点)として整理する。 [reference.conf:1105–1108, 1161–1164](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/resources/reference.conf#L1105-L1108) · [UdpListener.scala:84–87, 102–120](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/UdpListener.scala#L84-L120) · [UdpConnection.scala:104–107, 131–147](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala#L131-L147)

### DNS の成功・失敗とキャンセル

数値アドレスはリゾルバーを呼ばずに使う。名前付きの非接続 `Send` ではキャッシュ成功なら送信する。このとき原典は保持する `Send` の宛先を解決済みのアドレスに置き換える（`WithUdpSend.scala:59–63`）。そのため、`Writable` の後の再試行でも送れずに失敗した場合の `CommandFailed` は、宛先を置き換えた `Send` を包む（同 `:96–101`）。解決の直後の初回の送信で例外が起きた場合だけは、元の `Send` を包む `CommandFailed` を返す（同 `:61–71`）。`Writable` の後の再試行は、この `try` の外で `doSend` を呼ぶ（同 `:83`）。そのため、再試行で起きた例外では `CommandFailed` を返さず、子の障害として扱われて子が止まる（`SelectionHandler.scala:341–345`）。既定はこの 3 つの経路に合わせ、Wave 5 でそれぞれの結果（`CommandFailed` が包む宛先、または子の停止）を確かめる。否定キャッシュ、または非同期解決が必要な場合はその `Send` を失敗させ、スロットを空にする。非同期の結果はリゾルバーがキャッシュし、別の `Send` で利用できる。接続型 `Connect` は、キャッシュが無ければ `Resolving` で一度だけ結果を待つ。成功で open する。connect に渡すアドレスは次の段落の論点の結論に従い、この PR では決めない。否定応答・期限切れで元の `Connect` とともに失敗する。結果を登録世代と解決要求 ID で照合し、停止済みの接続や別の要求を進めない。DNS クライアントの UDP ソケットは数値 peer で開くので、名前解決を待つ依存循環が生じない。

原典の `UdpConnection.doConnect(address)` は解決済み `address` を引数に取るが、`channel.connect(remoteAddress)` に未解決の元アドレスを渡す（`UdpConnection.scala:82–88`）。移植も同じにする（2026-12-30）。名前を引いた後、接続は `CommandFailed` で失敗する。 [Dns.scala:38–45](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/Dns.scala#L38-L45) · [WithUdpSend.scala:55–81](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/WithUdpSend.scala#L55-L81) · [UdpConnection.scala:52–89](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala#L52-L89)

### 準備中・停止中の所有権

- アクターは要求元、元コマンド、ソケットハンドル、解決・登録・監視の ID を所有する。`UdpSendState` にも対応するスロット ID を持たせ、アクターが実データを保持する。アクターが同期 I/O の結果を受け取る単位はターン内の呼び出し一回。adaptor からの通知は mailbox に投入する。
- セレクターまたは reactor は登録を引き受けた時点でソケットの解放責任を持つ。アクター側ハンドルの I/O は短い借用で行い、終了に入る前にハンドルを手放す。通知先は `ActorRef::downgrade` を使った弱参照を kernel 側で作り、port には通知の trait object を渡す。登録の応答前に停止した場合も、登録要求またはハンドルのキャンセルがソケットを解放する。
- 終了処理は論理状態と interest を無効化してから、登録表から資源と通知を取り出し、ロック外で破棄して通知する。選択済みの通知が投入前に取り消された場合は、世代検査で古い通知を退ける。停止、runtime shutdown、未実行タスクの `Drop` が重複しても、物理クローズと収容枠返却は各一回。`Weak::upgrade().is_none()` によるリーク検査と、通知・破棄から登録・停止に戻る再入検査を用意する。 [kernel/sync.rs:17–29](../../crates/actor/kernel/src/kernel/sync.rs) · [actor_ref_impl.rs:142–145](../../crates/actor/kernel/src/kernel/actor/actor_ref/actor_ref_impl.rs#L142)

## 純粋ドメインと Lean 4

各状態型には遷移を行う `impl` を持たせる。入力はコマンド種別、I/O 結果の分類、登録キーの一致、非負の長さや残り回数。出力は次状態と、kernel が実行する有限個の操作（送受信を試す、arm、通知、解放）。経過時間と実データ、port 呼び出しはアクター側に置く。接続型と非接続型が共有する `UdpSendState` は両モードを区別し、待機中の状態から二重の書き込みを起こせないようにする。`UdpReadState` は受信可能な二つの状態に共有する。

| 抽出対象と API 案 | Lean 4 で証明する性質 |
|---|---|
| `UdpListenerState::on_registered` / `on_close` | 同じ世代でオプション成功と登録が揃ったときのみ `Bound` を一度返す。`Unbound` を返せるのは終了要求を記録しクローズ完了を受けた後。閉状態からの遅延入力は無効 |
| `UdpSenderState::on_registered` / `on_close` | 初期化成功時のみ `SimpleSenderReady` を一度返す。すべての遷移で読み取り interest を要求しない |
| `UdpConnectionState::on_resolved` / `on_registered` / `on_close` | 現在の世代・要求の成功でのみ接続準備へ進む。`Connected` と開設失敗は排他的。クローズ完了以降の再開は不可 |
| `UdpSendState::on_send` / `on_writable` / `on_result` | スロットは最大一つ。使用中に拒否した要求は先行要求を変えない。空送信は I/O なし。非接続は最大二試行、接続は一試行。要求された ACK は成功時だけ一回。失敗時に元要求を選び、完了時にスロットを空にする |
| `UdpReadState::suspend` / `resume` / `on_readable` | suspend は read の arm を外すだけで、arm を外した後に新しい `Readable` を発行しない。同じ世代の `Readable` は suspend の後でも受信を許し、終わりに arm を戻す（原典の順序）。終了後の世代では読み取り無し。二重 suspend / resume は冪等 |
| `ReceiveBudget::try_next(&mut self) -> bool` | 初期値 `M` から、成功する判定は高々 `M` 回。各成功で残りがちょうど 1 減る。0 で減算・アンダーフローしない。`M` と `receive-throughput` の対応（原典の listener は初回に加えて `receive-throughput` 回、接続型は上限なし）と `0` の扱いはオーナー論点の結論に従い、この PR では決めない |
| `DatagramSize::send_len` / `received_len` | 送信長はバッファ容量と payload 長以下。ファミリーの上限を超す長さを判定し、等号は許す（この判定を I/O 前の拒否に使うかはオーナー論点。決まるまでは使わない）。受信結果の長さはバッファ容量と受信長以下 |

Quint Verify を通過した不変条件と action の事前・事後条件を `Spec.lean` に翻訳する。Charon / Aeneas で Rust の domain を抽出し、`tools/lean/Udp/Proofs.lean` に抽象化関数と定理を置く。証明は `sorry` 0、`#print axioms` の検査で `sorryAx` と独自公理 0。実装と同じ Wave で、ターゲットごとに `tools/lean/targets/<Name>.json` を 1 つ足して登録する（`rust_paths`・`lean_paths`・`axioms_file`・`extract`・`depends_on`。要るときだけ `src_dir` と `"default_target": false`）。ファイル名がターゲットと `lean_lib` の名前になり、`tools/lean/lakefile.lean` と `.github/workflows/lean-verify.yml` は編集しない。`scripts/check_lean_targets.py` が、`lakefile.lean` に `lean_lib` を書き足すことと、廃止した `tools/lean/targets.json` を置くことを落とす。ローカルは `tools/lean/scripts/build.sh` を経由する。実行時の callback、ソケット解放、スレッドの競合は Quint、実経路 MBT、adaptor のテストで扱う。 [Lean 4 ガイド](../guides/lean-aeneas.ja.md) · [lean-verify.yml:3–7, 160–167](../../.github/workflows/lean-verify.yml)

## クリーンルーム Quint と 1:1 MBT

Pekko の振る舞いは Rust の実装より先に、原典と Spec から `.qnt` を起こす。各 action に根拠の `file:line` を記す。上で特定した原典との差は決定を参照できるように記録する。Rust 固有の遷移には `Rust-only` と明記し、原典の遷移に混ぜて根拠を付けない。各 `.qnt` に正の再生を一つ結び、負の対照は同じ spec に紐付ける。 [Quint / MBT ガイド](../guides/testing-and-verification.ja.md#3-quint-と-mbt) · [MBT 定義](mbt-definition-and-gate.ja.md)

| `.qnt` と正の再生 | モデルのアクションと本番経路 | 毎ステップの観測と負の対照 |
|---|---|---|
| `crates/actor/domain/specs/interface/udp_limits_contract.qnt` → `crates/actor/bundle/tests/udp_limits_mbt_test.rs`（Wave 1） | `configure`、`startListener` / `startConnection`、`readDatagram` / `readNothing`、`carry` を本番の `UdpSettings`、`ReceiveBudget`、`DatagramBuffer` で再生する | 拒否された設定、selector ごとの枠数、バッチを続けるか、運ぶ長さを照合。変異は、`Int.MaxValue` のバッファを受け付ける、枠を分けない、データグラム全体を運ぶ、リスナーが早く止まる、接続型が回数で止まる、の五つ。アドレスファミリーの上限は判定しない。[エスカレーション論点](#オーナー判断が要る論点とエスカレーション論点)に残る |
| `crates/actor/bundle/specs/udp_unconnected.qnt` → `crates/actor/bundle/tests/udp_unconnected_mbt_test.rs`（runtime、Wave 2） | `bind / simpleSender / registered / suspend / resume / readable / send / writable / unbind / closeDone / handlerStopped` を `IO(Udp)` のマネージャ、公開コマンド、実際の子と mailbox、port の通知に対応させる | 応答先・元コマンド・呼び出し回数と順序・バッチ長・受信データ・解放を照合。例として `writable` で再試行後もスロットを残す変異と、`suspend` の後に処理した同じ世代の `readable` を捨てる変異（原典は受信して arm を戻す）、`unbind` の後の `readable` で packet を届ける変異 |
| `crates/actor/bundle/specs/udp_connected.qnt` → `crates/actor/bundle/tests/udp_connected_mbt_test.rs`（runtime、Wave 3、Wave 5 で拡張） | `connect / registered / send / writable / readable / peerUnreachable / suspend / resume / disconnect / closeDone / handlerStopped` を `IO(UdpConnected)` のマネージャから駆動。Wave 5 で `dnsHit / dnsMiss / dnsResolved / dnsFailed / dnsCancelled` を Resolver 経路へ接続 | 書き込み前の ACK 不在、通知と一回の I/O、peer フィルタ、同じ接続での受信再開、終了を照合。`send` で即書く変異、`peerUnreachable` で停止する変異、`dnsResolved` で古い要求を復活させる変異 |
| `crates/actor/adaptor-std/specs/std_udp_channel.qnt` → `crates/actor/adaptor-std/tests/std_udp_channel_mbt_test.rs`（io-adaptor、Wave 2、Wave 3 で拡張） | 実 `StdUdpTransport` と loopback peer を port API で駆動。`register / arm / readyTaken / disable / cancel / close / rebind` を #1756 の実 selector と UDP チャネルに対応させる | 通知の ID、interest の消費、受信元・データ、再 bind を照合。`readyTaken` で interest を残す変異、`close` で所有ソケットを保持する変異 |
| `crates/actor/adaptor-tokio/specs/tokio_udp_channel.qnt` → `crates/actor/adaptor-tokio/tests/tokio_udp_channel_mbt_test.rs`（io-adaptor、Wave 4） | 同じ port で実 `TokioUdpTransport` と loopback peer を駆動。`arm / readyTaken / cancel / runtimeStop / dropQueued / close / reenter` を実 reactor とタスクの終了へ対応させる | 通知の ID、ハンドルの解放と再 bind を照合。`dropQueued` で資源を残す変異、`reenter` で古い interest を復活させる変異 |

runtime の再生は本番の拡張、アクター、送受信、停止操作を使う。制御しにくい `WouldBlock`、起動失敗、遅延通知は port のテスト実装から注入し、境界全体には実ソケットの再生も通す。テスト専用実行分岐や状態の再実装は置かない。比較対象はプローブが得る応答と I/O の記録、停止通知、確保数・解放後の再 bind。各ステップで同期メッセージや制御可能な通知によって観測時点を揃える。未知アクションはエラー。複数 OS、バッチ上限付近、同時停止の実 I/O を別途試験する。

| Rust 固有の観点 | モデル中の中間状態と不変条件 | 実再生での反例 |
|---|---|---|
| in-flight / deferred callback | selector が ready を取得した後、mailbox 投入前に suspend または close。`readyTaken → suspend → deliver` では原典どおり 1 バッチ受信して arm を戻す。`readyTaken → cancel → deliver` では終了した世代からは受信・再 arm・ACK が起きない | 遅らせた通知を一度だけ流し、close の後に読取が復活する変異と、suspend の後の通知を捨てる変異を `deliver` で退ける |
| キュー投入後の未実行 `Drop` | 登録の要求または完了待ちを積んで I/O タスクの実行前に shutdown / abort。登録要求と開始済みソケットは解放所有者を一つ持つ。枠を一度返し、準備完了通知を返さない | 実 runtime を閉じ、同じアドレスの再 bind と `Weak::upgrade().is_none()` を観測。資源を残した変異を `dropQueued` で退ける |
| callback の再入 | 選択・登録・クローズ通知が同期的に port の停止操作へ戻る。状態確定とロック解放が先。一回の終了に二回の解放・応答を発生させない | 本番 port に再入する通知実装を渡し、ロック保持中の呼び出しを期限付きで捕まえる。古い世代への再 arm も `reenter` で退ける |

最初の Verify の規模は selector 2、枠 1、子 2、要求 ID 3、再試行上限 1、`receive-throughput` 2、待機中の通知は方向ごとに 1。長さは `0`、`1`、設定値の前後、ファミリー上限の前後に抽象化する。各 spec は短いトレースの決め打ちで全 action の到達を確認し、探索深さは 12 から始め、close と再 bind が一つのトレースに入るまで広げる。検査範囲と各負の対照の最初の不一致 action・差分を実装 PR に残す。実タイミング、OS のネットワーク配送とメモリオーダーは有界モデルの外にある。ロックの静的検査と安全な所有型に加え、純粋 Rust のキャンセル・`Drop` 経路は Miri で確認する。

各ペアは `ledger/mbt-targets/<ID>.json`、`mbt-replays/<再生 ID>.json`、`quint-verify/<spec>.json` に登録し、正の再生ごとに `negative_controls` を 1 件以上結ぶ。domain の再生は `target_crate: "fraktor-actor-domain"`、`manifest: "tools/kernel-source-tests/Cargo.toml"`、`target: "kernel_source_tests"` で登録する。既存の kernel ソースの `--lib` 試験から domain 実型を駆動するため、domain の依存は増えない。adaptor の再生は状態を持つ実装ファイルを `target_files` で列挙する。既存の `MBT replays are selected`、`check_mbt_gate.py`、Quint Verify で確かめる。

各ペアの再生は、`mbt-replays/` の登録の `mode` で用意の仕方が変わる。どちらにするかは各 Wave の実装 PR で決め、この PR では決めない。`mode: fixture` では、`scripts/quint_fixtures/<fixture 名>.py` を足して `FIXTURE`（`spec`・`out`・`runs`・`fields`、負の対照の `mutants`）を定義する。`python3 scripts/quint_run_fixtures.py <fixture 名>` で `*_traces.json` を生成してから、`python3 scripts/quint_run_fixtures.py --check <fixture 名>` で差分が無いことを確かめる。モジュールが無い名前は `unknown fixture(s)` で終わる（exit 2。`udp_unconnected` で確かめた）。登録には生成した `fixture` と `generator: scripts/quint_run_fixtures.py` を書く。`mode: quint-connect` では、登録の test から quint-connect の runner を呼び、fixture モジュールは作らず、`quint_run_fixtures.py` の対象にしない。どちらも `python3 scripts/check_mbt_gate.py --trace-rules`（トレースの読み込みと負の対照。#2306）を通す。レジストリ全体の `python3 scripts/check_mbt_gate.py` は、#2175 の移行までは既存の違反で落ちる（base の main で 1231 件、exit 1）。そのため、新しく足した登録の行に違反が出ないことを出力で見る。 [check_pr.sh:466–468](../../scripts/check_pr.sh) · [mbt-definition-and-gate.ja.md:62–99](mbt-definition-and-gate.ja.md) · [kernel-source-tests/Cargo.toml:22–40](../../tools/kernel-source-tests/Cargo.toml)

## Pekko v2.0.0 の Spec 棚卸し

移植する統合 Spec は 2 ノード、実数は 7 + 6 = 13 ケース。`ledger/nodes.yaml:6876–6927`（id `actor-tests/src/test/scala/org/apache/pekko/io/UdpConnectedIntegrationSpec.scala` と `…/UdpIntegrationSpec.scala`）は両方とも `unported`、`cases.total: null`。`UdpIntegrationSpec` の台帳の概数 6 に対し、原典には 7 ケースある。以下の試験は `fraktor-actor/tests/udp_integration_spec.rs` と `udp_connected_integration_spec.rs` に 1 ケースずつ置く。アドレス、ポート、元コマンドを含めて比較し、テスト名と原典の行範囲を対応させる。

| ケース | 原典と検査の目的 | Rust での代替・完了 Wave |
|---|---|---|
| U1 | [UdpIntegrationSpec.scala:54–61](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/io/UdpIntegrationSpec.scala#L54-L61)。bind 要求なしの送信 | SimpleSender と port 0 listener の loopback でデータと一時ポートを確認。2 |
| U2 | [UdpIntegrationSpec.scala:63–74](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/io/UdpIntegrationSpec.scala#L63-L74)。名前解決失敗後の送信 | リゾルバーに否定応答を返させ、同じ sender で次の数値アドレス送信が届く。5 |
| U3 | [UdpIntegrationSpec.scala:76–107](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/io/UdpIntegrationSpec.scala#L76-L107)。bind 済み同士の往復 | 片方向 20 回ずつと交互 20 回で payload と送信元を照合。2 |
| U4 | [UdpIntegrationSpec.scala:109–115, 145–153](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/io/UdpIntegrationSpec.scala#L109-L115)。bind 前の option | Java の `isBound` に代えて factory の観測で未 bind のソケットへ一度適用し、実 OS option が設定されたことを確かめる。2 |
| U5 | [UdpIntegrationSpec.scala:117–123, 155–163](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/io/UdpIntegrationSpec.scala#L117-L123)。bind 後の option | テスト名の `afterConnect` に対し実フックは `afterBind`。実ポートを観測できるフックを一度適用し、その後で `Bound` を受ける。2 |
| U6 | [UdpIntegrationSpec.scala:125–131, 165–173](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/io/UdpIntegrationSpec.scala#L125-L131)。creator の利用 | 選択した factory profile が既定より優先され、open を一度呼ぶ。Scala のサブクラスの代わりに実 socket を返す profile を登録する。2 |
| U7 | [UdpIntegrationSpec.scala:133–140, 175–178](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/io/UdpIntegrationSpec.scala#L133-L140)。sender の事前 option 失敗 | port の `Err` を注入し、元の `SimpleSender` に `CommandFailed`、登録なし、解放一回を確認。2 |
| C1 | [UdpConnectedIntegrationSpec.scala:61–68](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/io/UdpConnectedIntegrationSpec.scala#L61-L68)。未キャッシュの解決失敗 | 管理下のリゾルバーへ解決を依頼し、否定応答で元の `Connect` が失敗する。5 |
| C2 | [UdpConnectedIntegrationSpec.scala:70–77](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/io/UdpConnectedIntegrationSpec.scala#L70-L77)。キャッシュ済みの解決失敗 | テスト自身で否定キャッシュを用意し、追加 lookup 無しで同じエラーになる。5 |
| C3 | [UdpConnectedIntegrationSpec.scala:79–95](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/io/UdpConnectedIntegrationSpec.scala#L79-L95)。ローカル bind 指定なしの往復 | server が受け取った一時ポートへ返信し、接続型の `Received` を照合。3 |
| C4 | [UdpConnectedIntegrationSpec.scala:97–114](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/io/UdpConnectedIntegrationSpec.scala#L97-L114)。ローカル bind 指定ありの往復 | 指定ポートからの送信と同じポートでの受信を照合。3 |
| C5 | [UdpConnectedIntegrationSpec.scala:116–135](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/io/UdpConnectedIntegrationSpec.scala#L116-L135)。サーバーの再 bind | `Unbound` 直後に同じアドレスで再 bind し、クライアントを作り直さず受信。3 |
| C6 | [UdpConnectedIntegrationSpec.scala:137–174](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/io/UdpConnectedIntegrationSpec.scala#L137-L174)。サーバー不在中の送信と復帰 | `Unbound` と I/O 同期で `Thread.sleep` を置き換える。不在中の ACK 2 件と復帰後の ACK・実受信を照合。実 OS が書き込みで拒否した場合は OS 別の差として記録する。別試験で port に ICMP を注入し、受信に現れた場合は同じ子で続くこと（`UdpConnection.scala:141–143`）、送信に現れた場合は原典どおり子が止まり `CommandFailed` も ACK も返らないことを確かめる。3 |

関連する境界の試験も確認した。下表は新規の除外判定を伴わない。

| 関連 Spec | 原典の全ケースと本計画で使う証拠 |
|---|---|
| `InetSocketOptionSpec` 4 件 | TCP サーバーの bind 前（33 行）、TCP クライアントの connect 前（46 行）、UDP の bind 前（59 行）、Java の TCP/UDP factory 同値（72 行）。#1756 の共通 Spec に置き、Wave 2 で UDP の事前適用と `UdpSocketOption::Inet` による値の一致を検査する。未対応 OS の `pending` の意図は `UnsupportedOption` で確かめる。 [InetSocketOptionSpec.scala:31–81](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/io/InetSocketOptionSpec.scala#L31-L81) |
| `UdpDocSpec` 3 件 | 非接続型の送受信（120 行）、suspend 中の無通知と resume 後の受信（133 行）、接続型の送受信と停止（150 行）。各挙動を統合・MBT に含める。 [UdpDocSpec.scala:120–167](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/docs/src/test/scala/docs/io/UdpDocSpec.scala#L120-L167) |
| `ScalaUdpMulticastSpec` / `JavaUdpMulticastTest` 各 1 件 | multicast 対応インターフェースを選び、グループ宛のパケットが sink に届くこと。台帳では `do_not_port`（論点 20）だが、Wave 2 で `Bind` の要求から join した listener が multicast を受信することと、factory の選択とフックの順序を検査する。 [ScalaUdpMulticastSpec.scala:40–89](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/docs/src/test/scala/docs/io/ScalaUdpMulticastSpec.scala#L40-L89) · [JavaUdpMulticastTest.java:40–115](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/docs/src/test/java/jdocs/io/JavaUdpMulticastTest.java#L40-L115) |
| `UdpDocTest` 0 件 / `UdpConnectedDocTest` 1 件 | Java 例と空の `demonstrateConnect`。Java factory 呼び出しの意図は Rust の API を利用する統合テストのコンパイルと実行で確かめる。 [UdpDocTest.java](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/docs/src/test/java/jdocs/io/UdpDocTest.java) · [UdpConnectedDocTest.java:103–104](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/docs/src/test/java/jdocs/io/UdpConnectedDocTest.java#L103-L104) |

### オーナー判断が要る論点とエスカレーション論点

文書例の `do_not_port` は台帳上の既存決定（`ledger/nodes.yaml:17938–17964, 19390–19416, 20308–20391`。id は `docs/src/test/java/jdocs/io/JavaUdpMulticastTest.java`、`docs/src/test/scala/docs/io/ScalaUdpMulticastSpec.scala`、`docs/src/test/java/jdocs/io/UdpConnectedDocTest.java`、`docs/src/test/scala/docs/io/UdpDocSpec.scala`、`docs/src/test/java/jdocs/io/UdpDocTest.java`）。DNS クライアントの UDP 利用試験は #1758 の Spec として扱う。13 件の JVM 固有部分は表の代替で移植する。 [移植ガイド](../guides/porting-and-design.ja.md) · [台帳の数え方](../guides/testing-and-verification.ja.md#2-台帳の数え方)

**オーナー判断が要る論点**

- **利用者定義のソケットオプションの表し方と互換の範囲**（2026-12-30 に決定、#3745。コマンドは標準のオプションを運び、生のソケットへのフックはそのホストの transport に置く）：原典は利用者が `SocketOption` / `SocketOptionV2` を定義し、`Bind` ごとに JVM のソケットへ任意の処理を行える（multicast の join を含む）。Rust で値の一覧にするか、adaptor が解釈する任意の処理を渡すか、どこまでを互換の対象にするか（根拠：`Inet.scala:37–77`・`ScalaUdpMulticast.scala:34–48`・`UdpIntegrationSpec.scala:109–131,145–173`／推奨：multicast の join を含め、`Bind` ごとの事前・事後の処理を渡せる経路は既定で持つ。表し方だけを判断してもらう。docs の multicast の試験は台帳で `do_not_port`（論点 20、オーナー決定）だが、同じ経路の受信試験を Wave 2 に置く）。
- **OS 固有で再現できない原典ケースの除外・代替承認**：OS 差（WinSock の `WSAEMSGSIZE`・書き込み時 ICMP・`SO_REUSEPORT` 非対応 OS など）により実環境で再現できないケースが残った場合の扱い（根拠：`UdpIntegrationSpec.scala:54–178`・`UdpConnectedIntegrationSpec.scala:61–174`・`InetSocketOptionSpec.scala:59–81`／推奨案：13 件は原則すべて実ソケットと Port 契約試験で移植し、再現不能なケースのみ守る挙動・代替試験の `file:line`・未確認範囲を添えてケース単位の承認を求め、承認までは未完了として扱う）。

**エスカレーション論点（Pekko 互換を保てない点が残る箇所）**

- **`direct-buffer-size = 0` の扱い**：原典は上限だけを見て `0` も受け付ける（根拠：`Udp.scala:216,224–227`）。既定は原典どおりとし、起動時に拒むかは決めない。
- **`receive-throughput` の原典実コード差と `0` の扱い**：`reference.conf:1105–1108,1161–1164` の上限コメントに対し、実コードでは `UdpListener` が初回＋最大 `receive-throughput` 回（`0` 受理）、`UdpConnection` がカウンタで停止しない（根拠：`UdpListener.scala:103–116`・`UdpConnection.scala:132–140`）。
- **`SuspendReading` の後に処理した `Readable` で読み取りが再開する点**：原典は停止フラグを持たず、`SuspendReading` の前に selector が送った `ChannelReadable` を停止の後に処理しても受信し、`finally` で `OP_READ` を付け直す。そのため `ResumeReading` なしに読み取りが再開する（根拠：`UdpListener.scala:85–87,115–120`・`UdpConnection.scala:105–107,139–147`・`SelectionHandler.scala:172–177,282–291`）。既定は原典どおりとし、停止中の通知を捨てるかは決めない。
- **送信の例外で子が止まる点**：OS が送信を拒んだ例外（ファミリー上限の超過、接続型での ICMP エラーなど）で、原典は `CommandFailed` を返さず子を止める（根拠：`WithUdpSend.scala:79–81,86–115`・`UdpConnection.scala:150–167`・`SelectionHandler.scala:341–345`）。I/O の前の長さの判定や、`CommandFailed` を返して子を残す案はこの論点で扱い、既定は原典どおりとする。

## 実装 Wave と検証

設計裁定（オーナー承認、2026-12-11）により、本計画の着手は **`stream`・`remote`・`Serialization`（#1759）の後段** で #1756 に続いて進める（台帳は `unported` のまま維持）。各 Wave は対象の原典 Spec または公開 API の失敗ケースを先に RED で確かめる。実装側は `bash scripts/check_pr.sh`、関連する Spec / MBT、`cargo check -p fraktor-actor --no-default-features --target thumbv7em-none-eabihf` を通す。Rust の公開 API は `scripts/pub_api_diff.py` で base と比較する。実 I/O の試験はポート 0 またはテストが管理するアドレスで行い、起動・停止の順序には応答や通知を使う。

| Wave | 前提と変更先 | 完了の証拠 |
|---|---|---|
| 1. UDP port と純粋判定 | `stream`・`remote`・`Serialization`（#1759）の後段、#1756 の共通型と #1511。`port/src/io/udp*`、`kernel-domain/src/io/udp*` の長さ・バッチ判定、kernel の設定、`udp_limits_contract.qnt` の再生と Lean の対象登録 | 無効設定と境界値を RED から通す。`thumbv7em`、依存グラフ、長さとバッチの Quint、実判定の再生、Lean 公理検査 |
| 2. std の非接続型 | Wave 1。kernel の `udp/`、listener・sender と送受信の domain、std の `io/udp/`、bundle の合成、U1 / U3–U7。Quint、再生、対応する Lean の定理を追加 | 実 loopback で送信専用と listener の往復、ACK / 再試行、Suspend / Resume、Unbind 直後の再 bind。バースト時に別の mailbox ターンが進み、各受信ターンの syscall が上限以下（上限はオーナー論点の結論。決まるまでは原典の listener の初回に加えて `receive-throughput` 回）。suspend の前に発行した `Readable` を suspend の後に処理すると受信して arm を戻すこと（原典の順序）を試験 Port で確かめる。作成・登録・option 失敗で枠が戻る |
| 3. std の接続型 | Wave 2。kernel の `udp_connected/`、接続と接続型の送受信の domain、std の connect 経路、C3–C6。Quint、再生、対応する Lean の定理を追加 | 実 loopback で指定・自動 bind、他 peer の拒否、接続先復帰後の受信と ACK。`Disconnect` 後に同じアドレスを再利用。受信 ICMP、書き込みエラー、起動中停止、handler 終了を検査 |
| 4. Tokio port 実装 | Wave 3。`adaptor-tokio/src/io/udp*` と feature `net`、bundle の合成、adaptor の Quint と正負再生 | Wave 2 / 3 の数値アドレスの統合契約を両 adaptor で実行。実 reactor の停止と再入、通知の重複・リーク・busy loop の不在、Linux / macOS / Windows の対応 option を確認。登録直後の記録が無い状態で非接続型の `Send` を 2 件続けて送り、両方が ACK を受けて不要な `CommandFailed` が出ないこと。上限でバッチを終えた後、新しいデータグラムを送らずに残りが次の待機で届くこと。負の対照は上限で終えたときに記録を消す変異で、最初に食い違う段（上限の後の次の待機）が期限で落ち、残りが届かないことを照合する |
| 5. 名前解決の統合 | Wave 3 と #1758 のリゾルバー契約。kernel の名前付き UDP 経路、domain の解決遷移、Quint・再生・Lean の拡張、U2 / C1 / C2 | DNS 成功（接続型で connect に渡すアドレスはオーナー論点の結論に従う）、キャッシュで解決した非接続型の `Send` の 3 つの失敗の経路（再試行でも送れない、初回の例外、再試行の例外）の結果、未キャッシュの否定、否定キャッシュ、キャンセルと遅延応答を std の経路で確認 |
| 6. 互換性の確認と台帳 | Wave 4 と 5。両 adaptor で同じ統合試験を実行し、`ledger/nodes.yaml` にケースと結果を反映 | 2 ノード 13 件の原典対応と全件通過を確かめる。残る差や ignore が無いノードを `green` にする |

### Wave 2a の実装結果

Wave 2、3、5 をそれぞれ二つに分ける。Wave 2a は、非接続型と接続型の両方の拡張の actor を、名前解決を含めて入れる。Wave 2b は、TCP と UDP で使う `std` の `IoSelector` と、UDP のソケット factory を入れる。

- `UdpExtensionId` と `UdpConnectedExtensionId` は、設定と `UdpTransport` を受け取る。selector もこの transport が開く。`with_dns` は `DnsExtensionId` を加え、これがキャッシュと `/system/IO-DNS` のマネージャの生成手順を持つ。DNS を渡さない場合、名前は DNS が知らない名前と同じく失敗する。
- コマンドとイベントは `udp::protocol` と `udp_connected::protocol` に置く。`CommandFailed` は失敗したメッセージのオブジェクトを持つ。キャッシュにある名前への `Send` が失敗したとき、2 回とも空きが無ければ名前の代わりにアドレスが入り、初回の例外なら元のままになる。
- 送信の受け付けと試行は domain の `SendSlot` が決める。これが案の `UdpSendState` に代わり、`ReceiveBudget` が案の `UdpReadState` に代わる。ほかの状態は各 actor のフェーズで持ち、証明する純粋な判断は無い。
- 名前への `Connect` は、名前を引いた後に失敗する（`UdpConnection.scala:55–89` と同じ）。ソケットを作れない `Bind` は listener を止め、要求元には何も届かない（`UdpListener.scala:47–53`）。`SimpleSender` は `CommandFailed` を返す（`UdpSender.scala:43–68`）。
- 契約は、`crates/actor/kernel/specs/interface/udp_transfer_contract.qnt` と `crates/actor/bundle/tests/udp_transfer_mbt_test.rs`、`crates/actor/kernel/specs/interface/udp_connected_contract.qnt` と `crates/actor/bundle/tests/udp_connected_mbt_test.rs` の 2 組。負の対照はそれぞれ 7 つ。証明は `UdpSending`。
- `udp_integration_spec.rs` と `udp_connected_integration_spec.rs` は、13 ケースをメモリ上のネットワークで移植した。台帳の 2 ノードは、Wave 2b が OS のソケットで実行するまで `unported` のままにする。U4 から U6 は利用者が書いたフックの呼び出し回数を数えるケースなので、メモリ上のネットワークでの移植は transport への要求の内容を確かめる。

性能の受け入れは Wave 2 で非接続型、Wave 3 で接続型の実 loopback を計測する。固定サイズのバーストと低負荷の 1 往復を分けて、ターンごとの recv 回数、受信済みデータグラムあたりの wakeup、独立した actor への制御メッセージの待ち時間、チャネル停止後の残存タスク数を記録する。上限超過、interest 無しの反復通知、解放後のタスク残留は失敗。Wave 4 では同じトレースを Wave 3 の std と Tokio で比較する。ループバックの処理量やレイテンシーには実測前の合否値を置かない。

実装着手時の合意点は #1756 の共通型とオプション適用順、バッチ上限の原典差、停止後の `Readable` の扱い、送信の例外（接続型の書き込み側 ICMP を含む）、Tokio で記録が無いときの 1 回目の送信の手段。各実装 PR で対応する原典・RED・本番経路の再生を突き合わせる。
