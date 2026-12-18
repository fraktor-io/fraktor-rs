# Apache Pekko v2.0.0 `pekko-remote` 移植準備 棚卸し（#2348）

- 作成日: 2026-12-10
- 原典: Apache Pekko `v2.0.0`（commit `9fbd2283b1cf701c90a1223bf621942c191db61f`）
- 対象モジュール: `remote/`（`src/main`・`src/test`）・`remote-tests/`（`src/test`・`src/multi-jvm`）
- 関連台帳: `ledger/nodes.yaml`（現状 `remote*` 112 ノード［`unported` 110・v2.0.0 削除済み `do_not_port` 2］。本 PR では台帳を変更しない）
- 計画: [remote-port-plan.md](remote-port-plan.md)
- 方針（2026-12-10 23:33 JST 確定）: オーナー承認およびオーナー裁定により、Artery TCP/TLS 主軸（118 ファイル・461 ケース）を移植対象、Classic Remoting / Netty（27 ファイル・129 ケース）および Artery Aeron（5 ファイル・9 ケース）を後回し、JVM 固有 7 ファイル・30 ケースを条件付き除外（12/06 原則・代替試験付き）として確定した。本 PR では `ledger/nodes.yaml` を変更せず、段 0 の同期時に承認根拠（オーナー承認）と代替試験の紐付けを記録する。

---

## 1. モジュール・ソースセット別集計（原典 Pekko v2.0.0 / `9fbd2283b1`）

### 1.1 本体ソース（`remote/src/main`）と Protobuf 定義

- `remote/src/main`: **99 ファイル**（Scala **92**、Java **7**、合計 **69,190 行**）。`remote-tests` には `src/main` が無い。
- Java 7 ファイルの内訳:
  - Protobuf 生成クラス 4 ファイル（44,154 行）: `ArteryControlFormats.java`（8,853 行）・`ContainerFormats.java`（10,739 行）・`SystemMessageFormats.java`（4,844 行）・`WireFormats.java`（19,718 行）
  - 手書き Java 3 ファイル（380 行）: `artery/AbstractAssociation.java`（33 行）・`artery/aeron/AeronErrorLog.java`（83 行）・`artery/compress/CountMinSketch.java`（264 行）
- `.proto` 定義（`remote/src/main/protobuf/`、計 4 ファイル・494 行・48 `message`）:
  - `ArteryControlFormats.proto`（102 行、11 messages: `Quarantined`, `MessageWithAddress`, `HandshakeReq`, `CompressionTableAdvertisement`, `CompressionTableAdvertisementAck`, `SystemMessageEnvelope`, `SystemMessageDeliveryAck`, `Address`, `UniqueAddress`, `ArteryHeartbeatRsp`, `FlushAck`）
  - `ContainerFormats.proto`（98 行、13 messages: `SelectionEnvelope`, `Selection`, `Identify`, `ActorIdentity`, `ActorRef`, `Option`, `Payload`, `WatcherHeartbeatResponse`, `Throwable`, `ThrowableNotSerializable`, `ActorInitializationException`, `StackTraceElement`, `StatusReplyErrorMessage`）
  - `SystemMessageFormats.proto`（73 行、5 messages: `SystemMessage`, `WatchData`, `SuperviseData`, `FailedData`, `DeathWatchNotificationData`）
  - `WireFormats.proto`（221 行、19 messages: Classic Remoting 用 `AckAndEnvelopeContainer`, `RemoteEnvelope`, `PekkoProtocolMessage`, `PekkoControlMessage`, `PekkoHandshakeInfo` および共通 `DaemonMsgCreateData`, `PropsData`, `DeployData`, `RemoteScope`, `RemoteRouterConfig` 等）
- ほかにテスト用 `.proto` 3 ファイル（`remote/src/test/protobuf/ProtobufProtocol.proto`, `ProtobufProtocolV3.proto`, `remote-tests/src/test/protobuf/TestMessages.proto`）と設定正本 `remote/src/main/resources/reference.conf`（1,169 行）がある。

### 1.2 Spec / Test モジュール別集計

数え方: `ledger/tools/stream_inventory_specs.py`（`inspect_spec_text`）および `ledger/tools/ledger_scala_cases.py` と同一の抽出器を Pekko `v2.0.0`（`9fbd2283b1cf701c90a1223bf621942c191db61f`）の `remote/src/test`・`remote-tests/src/test`・`remote-tests/src/multi-jvm` 配下 175 ファイルへ適用し、`(Spec|Test|Tests|Suite)\.(scala|java)$` に一致する **157 ファイル** を Spec/Test ノードとして抽出した（残る **18 ファイル** は補助コード・fixture）。ループ展開や親クラス継承で動的に増えるケースは静的抽出に含まない。

| モジュール / ソースセット | `src/main` | Spec/Test 計 | Scala | Java | 静的ケース計 | Scala ケース | Java `@Test` | `ledger_scala_cases` ok / fail | 静的 0 件 | 補助コード |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `remote/src/test` | 99 | 117 | 116 | 1 | 535 | 535 | 0 | 68 / 48 | 7 | 9 |
| `remote-tests/src/test` | 0 | 5 | 5 | 0 | 36 | 36 | 0 | 3 / 2 | 1 | 3 |
| `remote-tests/src/multi-jvm` | 0 | 35 | 35 | 0 | 58 | 58 | 0 | 19 / 16 | 4 | 6 |
| **合計** | **99** | **157** | **156** | **1** | **629** | **629** | **0** | **90 / 66** | **12** | **18** |

### 1.3 静的抽出ケース 0 件ファイルの内訳（全 12 ファイル）

- 抽象基底クラス／trait（5 ファイル）: `remote/.../NetworkFailureSpec.scala`, `remote/.../artery/ArteryMultiNodeSpec.scala`, `remote-tests/src/multi-jvm/.../RemotingMultiNodeSpec.scala`, `remote-tests/src/multi-jvm/.../artery/aeron/AeronStreamMultiNodeSpec.scala`, `remote-tests/src/test/.../testkit/STMultiNodeSpec.scala`
- 親 Spec 継承でケースを定義（4 ファイル）: `remote/.../RemoteActorMailboxSpec.scala`, `remote/.../artery/RemoteActorSelectionSpec.scala`, `remote/.../artery/SerializationTransportInformationSpec.scala`, `remote/.../artery/TransientSerializationErrorSpec.scala`
- multi-jvm 抽象基底＋ループ展開（2 ファイル）: `remote-tests/src/multi-jvm/.../routing/RemoteRandomSpec.scala`, `remote-tests/src/multi-jvm/.../routing/RemoteScatterGatherSpec.scala`
- Java コンパイル検証専用（`@Test` なし、1 ファイル）: `remote/src/test/java/org/apache/pekko/remote/transport/ThrottlerTransportAdapterTest.java`

---

## 2. サブ領域別集計・原典パッケージ対応表

| サブ領域 | 原典パッケージ / 代表ファイル | 本体ファイル | 本体行数 | Spec/Test 計 | 内訳 (`remote/test` / `remote-tests/test` / `multi-jvm`) | 静的ケース計 | `ledger_scala_cases` ok / fail |
|---|---|---:|---:|---:|---|---:|---:|
| Artery (Core / Association / Lanes / Handshake / SystemMessage) | `org.apache.pekko.remote.artery` | 24 | 7,418 | 56 | 47 / 1 / 8 | 193 | 32 / 24 |
| Artery (TCP / TLS) | `org.apache.pekko.remote.artery.tcp`, `...tcp.ssl` | 11 | 1,687 | 10 | 10 / 0 / 0 | 45 | 6 / 4 |
| Artery (Compression) | `org.apache.pekko.remote.artery.compress` | 6 | 1,605 | 6 | 5 / 0 / 1 | 28 | 5 / 1 |
| Artery (Aeron) | `org.apache.pekko.remote.artery.aeron` | 5 | 1,273 | 5 | 1 / 0 / 4 | 9 | 2 / 3 |
| Artery (FlightRecorder / JFR) | `org.apache.pekko.remote.artery.jfr` | 3 | 699 | 2 | 2 / 0 / 0 | 3 | 1 / 1 |
| Classic Remoting (Netty / Transport / EndpointManager) | `org.apache.pekko.remote.transport`, `...transport.netty`, `Endpoint*`, `Remoting` | 13 | 5,623 | 27 | 22 / 1 / 4 | 129 | 17 / 9 |
| Common Infrastructure (Provider / ActorRef / Settings / Misc) | `org.apache.pekko.remote`, `...security.provider` | 12 | 2,885 | 25 | 13 / 3 / 9 | 97 | 15 / 10 |
| FailureDetector / RemoteWatcher | `PhiAccrualFailureDetector`, `DeadlineFailureDetector`, `FailureDetectorRegistry`, `RemoteWatcher` | 7 | 1,032 | 8 | 3 / 0 / 5 | 37 | 6 / 2 |
| RemoteDeployment / Routing | `org.apache.pekko.remote.routing`, `RemoteDeployer`, `RemoteDaemon` | 3 | 473 | 7 | 3 / 0 / 4 | 18 | 1 / 6 |
| WireFormats / Serialization / Protobuf | `org.apache.pekko.remote.serialization`, `*.proto`（4 ファイル） | 15 | 46,495 | 11 | 11 / 0 / 0 | 70 | 5 / 6 |
| **合計** | — | **99** | **69,190** | **157** | **117 / 5 / 35** | **629** | **90 / 66** |

---

## 3. 台帳単一正本（`ledger/nodes.yaml`）との突き合わせ

- `ledger/nodes.yaml` の現状（2026-12-10 時点）: `remote/*` および `remote-tests/*` ノードは計 **112 件**（`unported` **110 件**、v2.0.0 で原典から削除済みの `do_not_port` **2 件**: `TypedActorRemoteDeploySpec.scala`, `PrimitivesSerializationSpec.scala`）。
- 原典 v2.0.0 の 157 Spec との差分:
  - 既登録（110 件）: `remote/src/test` 105 件＋`remote-tests/src/test` 5 件。
  - **未登録（47 件）**:
    - `remote/src/test` **12 件**: `ConfigSSLEngineProviderSpec`, `InstrumentationPointsSpec`, `NonTlsWarningSpec`, `ReliableDeliverySupervisorSpec`, `ActorSelectionQueueDistributionSpec`, `ArteryTransportShutdownSpec`, `SystemUidSpec`, `ArteryConfigSSLEngineProviderSpec`, `DaemonMsgCreateSerializerAllowListSpec`, `ScalaPbSerializationSpec`, `ThrottlerHandleSpec`, `NettySSLSupportSpec`
    - `remote-tests/src/multi-jvm` **35 件**: multi-jvm 試験全件（`LookupRemoteActorSpec`, `NewRemoteActorSpec`, `RemoteNodeDeathWatchSpec`, `SurviveNetworkPartitionSpec`, `RemoteRestartedQuarantinedSpec` 等）
- **台帳単一正本への接続設計（`#1842` / `#1416` 踏襲）**:
  - 段 0 で `ledger/nodes.yaml` へ未登録 47 ノードを `unported` として追加同期し、157 ノード（＋v2.0.0 削除済み 2 件）を親正本とする。あわせて条件付き除外が承認された JVM 固有 7 ファイル・30 ケースについては、段 0 の同期時に承認根拠（オーナー承認：オーナー承認、2026-12-10 23:33 JST）と代替試験の紐付けを必ず台帳へ記録する。
  - `ledger/nodes.yaml` には Quint 列や要約列を足さず、各領域の `specs/requirements/<domain>/links.yaml` の `source_cases` が `ledger/nodes.yaml` のノード ID とケース名を親として参照する。

---

## 4. `remote/src/main`（99 ファイル）の依存関係棚卸し

| # | 依存する領域 / 機能群 | 原典ヒット（ファイル / 行） | 代表的な原典 `file:line`（Pekko v2.0.0） | fraktor-rs 側の現状 | 関連 Issue |
|---:|---|---:|---|---|---|
| 1 | **actor（classic 核）**: `ExtendedActorSystem`, `ActorRefProvider`, `InternalActorRef`, `Address`, `RootActorPath`, `Deploy`, `Props`, `DeathWatch` | 57 / 686 | `RemoteActorRefProvider.scala:255-285`<br>`RemoteActorRef.scala`<br>`AddressUidExtension.scala:19` | `fraktor-actor-kernel` に `ActorSystem`・`ActorRef`・`Props`・`DeathWatch` 実装済み。`ActorRefProvider` 差し替え点と `Address`（host/port/protocol）の拡張が要る | 既存 actor 核 |
| 2 | **actor-typed / `ClassicActorSystemProvider`**: `ExtensionId` 経由の typed/classic 共通取得 | 5 / 9 | `AddressUidExtension.scala:18`<br>`BoundAddressesExtension.scala:19`<br>`RemoteMetricsExtension.scala:24`<br>`ActorRefResolveCache.scala:22` | `ClassicActorSystemProvider` 未実装 | `#1881` |
| 3 | **stream（Artery パイプライン・TCP/TLS）**: `SystemMaterializer`, `GraphStage`, `Source`/`Sink`/`Flow`, `Tcp()`, `TLS()`, `ByteStringParser` | 18 / 137 | `artery/ArteryTransport.scala:60,816-890`<br>`artery/tcp/ArteryTcpTransport.scala:138,191`<br>`artery/tcp/TcpFraming.scala:78-85`<br>`artery/Association.scala:63` | `fraktor-stream-kernel` 構築中。段 10（`#1900`: `ByteStringParser`・`Tcp`・`TLS`・`fraktor-stream-port`/adaptor/バンドル）が未完了 | `#1842`, `#1900` |
| 4 | **serialization**: `SerializationExtension`, `SerializerWithStringManifest`, `ByteBufferSerializer`, `BaseSerializer`, `DisabledJavaSerializer` | 11 / 49 | `MessageSerializer.scala:41`<br>`artery/Codecs.scala:43`<br>`serialization/ArteryMessageSerializer.scala:29`<br>`serialization/DaemonMsgCreateSerializer.scala:33` | `org.apache.pekko.serialization` 未移植 | `#1759`（旧 `#1185`） |
| 5 | **io / `ByteString` / TCP / DNS**: `ByteString`, `IO(Tcp)`（stream 経由） | 21 / 730 | `ByteStringUtils.scala:18`<br>`artery/tcp/TcpFraming.scala:41`<br>`artery/tcp/ArteryTcpTransport.scala:138` | `ByteString` は移植済み。`IO(Tcp)`・`Udp`・`Dns` は未移植（Artery TCP は `pekko.stream.scaladsl.Tcp` 経由で `IO(Tcp)` を使う） | `#1756`, `#1757`, `#1758` |
| 6 | **dispatch / scheduler / event / CoordinatedShutdown**: `Scheduler`, `Dispatchers`, `EventStream`, `Logging`, `CoordinatedShutdown` | 34 / 139 | `PhiAccrualFailureDetector.scala:25`<br>`RemoteWatcher.scala:60-61`<br>`ArteryTransport.scala:286` | 核機能は実装済み。`internal-dispatcher` / `default-remote-dispatcher` 相当とタイマ dispatcher 統合は継続中 | `#256`, `#1226` |
| 7 | **Protobuf / WireFormats**: `org.apache.pekko.protobufv3`（4 `.proto`） | 16 / 6,922 | `remote/src/main/protobuf/*.proto`（4 ファイル）<br>`serialization/ArteryMessageSerializer.scala` | Rust 側未導入（外部依存最小化方針の下で判断点 2 として整理） | 本計画 §3.2 |
| 8 | **Netty（Classic Remoting のみ・optional classpath）**: `io.netty.*` | 5 / 22 | `RemoteActorRefProvider.scala:288-295`<br>`transport/netty/NettyTransport.scala:39` | Rust に Netty は無い（Pekko v2.0.0 でも Classic は deprecated・optional classpath） | 判断点 1 |
| 9 | **Aeron / Agrona（Artery Aeron のみ・optional classpath）**: `io.aeron.*`, `org.agrona.*` | 12 / 41 | `RemoteActorRefProvider.scala:297-302`<br>`artery/aeron/AeronErrorLog.java:19`<br>`artery/EnvelopeBufferPool.scala:18` | Rust に Aeron 必須依存は無い（Pekko v2.0.0 でも optional classpath） | 判断点 1 |
| 10 | **JDK SSL / JFR**: `javax.net.ssl.*`, `jdk.jfr.*`, `java.security.*` | 9 / 45 | `artery/tcp/SSLEngineProvider.scala:17`<br>`artery/jfr/Events.scala:18` | `TlsEnginePort`（`#1900` 案 A）および `tracing` で代替可能 | `#1900`, `#1219` |

---

## 5. JVM / Netty / Aeron / Java serialization 固有領域の扱い（オーナー 12/06 原則 3 列整理・2026-12-10 23:33 JST 確定）

オーナー承認（2026-12-10 23:33 JST）により、以下のとおり確定した。

- **後回し（`RemoteTransportPort` の sans-IO 境界で将来の別 adaptor 追加余地を維持）**: Classic Remoting / Netty（27 ファイル・129 ケース）、Artery Aeron（5 ファイル・9 ケース）
- **条件付き除外（12/06 原則・代替試験付き、計 7 ファイル・30 ケース）**: `AllowJavaSerializationOffSpec`（3）、`DaemonMsgCreateSerializerAllowJavaSerializationSpec`（8）、`ScalaPbSerializationSpec`（4）、`JFRRemotingFlightRecorderSpec`（2）、`RemotingFlightRecorderSpec`（1）、`DirectMemorySpec`（2）、`InstrumentationPointsSpec`（10）。段 0 の `ledger/nodes.yaml` 同期時に承認根拠（オーナー承認）と下表の代替試験の紐付けを必ず記録する。
- **移植対象へ含む（段 5）**: JDK `SSLEngine` / `SecureRandom` / `PemManagersProvider` 関連は `#1900` 案 A の `TlsEnginePort`（`rustls` 候補）＋OS CSPRNG 上の TLS 結合テストとして段 5 で移植する。

各領域について「守る目的・Rust で達成している（できる）根拠・代替試験／代替設計」を記す。

| 対象領域・Spec（ファイル数 / 静的ケース数） | 守る目的 | Rust で達成している（できる）根拠と `file:line` | 代替試験 / 代替設計 |
|---|---|---|---|
| **Classic Remoting（Netty transport / `EndpointManager` / `PekkoProtocol`）**（27 ファイル / 129 ケース。うち `remote/test` 22・`remote-tests/test` 1・`multi-jvm` 4） | 旧 Netty ベースの接続管理・ゲート・クォランティン・バックプレッシャ・SSL を守る | Pekko v2.0.0 自体で `reference.conf:303` に `Classic remoting is deprecated, use artery.` と明記され、`RemoteActorRefProvider.scala:288-295` で Netty は optional classpath 扱い。現行標準は Artery TCP/TLS（`reference.conf:784-790`） | Artery TCP/TLS 側で同等の配送・ゲート・クォランティン・TLS 意味論（Artery Core 56 ファイル＋TCP/TLS 10 ファイル）を完全移植する。Classic 固有プロトコルは後回し／除外候補としてオーナー判断に上げる（[計画 §3.1](remote-port-plan.md#31-判断点-1artery-tcptls-主軸-vs-aeron--classic-netty案-1a-確定)） |
| **Artery Aeron（UDP / 共有メモリ MediaDriver）**（5 ファイル / 9 ケース: `AeronSinkSpec` 1・`multi-jvm` 4） | 低遅延 UDP トランスポート・メディアドライバ障害検知・フレーム輸送を守る | `RemoteActorRefProvider.scala:297-302` で Aeron は optional classpath。`fraktor-remote-port` を sans-IO の `RemoteTransportPort` に切れば、上位の Artery 状態機械（Handshake・SystemMessageDelivery・Compression・Quarantine）はトランスポート非依存で共有できる | Artery TCP/TLS を第一実装とし、Aeron 固有 5 Spec は「別 adaptor 追加時に port 契約＋結合試験で実装」する後回し候補とする |
| **Java Serialization 禁止・AllowList 検証**（`AllowJavaSerializationOffSpec` 3、`DaemonMsgCreateSerializerAllowJavaSerializationSpec` 8 ＝ 2 ファイル / 11 ケース） | 危険な `java.io.Serializable` による任意コード実行を防ぎ、明示的シリアライザのみ許可することを守る | Rust には JVM リフレクションによる自動直列化（`ObjectInputStream`）が構造的に存在しない。`fraktor-remote-port` の `RemoteSerializerPort` は明示登録された ID＋manifest のみデシリアライズする | 未登録 `serializer_id`・未許可 manifest・ネスト深度超過（`NestedPayloadDepthSpec` 5 ケース）を拒否する Rust 単体・MBT テスト＋`DaemonMsgCreateSerializerAllowListSpec`（6 ケース）の型安全な許可リスト検査で代替する |
| **ScalaPB 固有連携**（`ScalaPbSerializationSpec` 1 ファイル / 4 ケース） | ScalaPB 生成メッセージが `ProtobufSerializer` で往復できることを守る | Rust に ScalaPB は無い。`ProtobufSerializerSpec`（13 ケース）と同一の Protobuf wire format 往復（`prost` 等の候補は判断点 2）で目的を達成する | Rust 側 Protobuf メッセージの wire 往復テストへ畳む |
| **JDK Flight Recorder（JFR）**（`JFRRemotingFlightRecorderSpec` 2、`RemotingFlightRecorderSpec` 1 ＝ 2 ファイル / 3 ケース） | 接続・ハンドシェイク・クォランティン・圧縮テーブル更新等の観測イベントが低オーバーヘッドで記録されることを守る | Rust に `jdk.jfr` は無い。`fraktor-rs` の観測基盤は `tracing`（`#1219`・`#1354`）＋`fraktor-remote-port` の `RemoteFlightRecorderPort` トレイトで同じイベント発火点を型安全に表現できる | `RemoteFlightRecorderPort` の記録フック（NoOp 既定＋テスト用レコーダ）で、ハンドシェイク・クォランティン・圧縮更新イベントの発火を検証する |
| **JVM 直接メモリ解放（`DirectMemorySpec`）**（`multi-jvm` 1 ファイル / 2 ケース） | `java.nio.ByteBuffer.allocateDirect` のプール回収・リーク防止を守る | Rust は所有権・`Drop` と明示的 `EnvelopeBufferPool`（`Vec<u8>` 再利用）により GC 依存の direct buffer リークが構造的に起きない | `EnvelopeBufferPool` の上限・返却・途中 `Drop` 時回収を単体テストおよび Quint 異常遷移 ②（未実行 `Drop`）＋MBT で検証する |
| **OpenTelemetry Java Agent 計装点（`InstrumentationPointsSpec`）**（1 ファイル / 10 ケース） | JVM バイトコード計装が参照する内部メソッドシグネチャ・フック点（`RemoteInstrument`）保持を守る | Rust に JVM バイトコード計装は無い。`RemoteInstrument` 相当のメタデータ付与（`MetadataCarryingSpec` 1、`RemoteInstrumentsSpec` 4、`RemoteInstrumentsSerializationSpec` 8）は Rust トレイトで直接実装できる | メタデータ伝搬・直列化 13 ケースはそのまま移植し、バイトコード計装点確認 10 ケースは `tracing` span / `RemoteInstrument` フック検証へ置換する |
| **JDK `SSLEngine` / `SecureRandom` / `PemManagersProvider` 固有テスト**（`ConfigSSLEngineProviderSpec` 1、`ArteryConfigSSLEngineProviderSpec` 1、`SecureRandomFactorySpec` 3、`PemManagersProviderSpec` 等） | TLS 設定読込・PEM 証明書読込・暗号スイート検証・安全な乱数源選択を守る | JDK `SSLEngine` / `java.security.SecureRandom` は Rust に無いが、TLS 境界は `#1900` 案 A の `TlsEnginePort`（`rustls` 候補）＋OS CSPRNG で同一目的を達成できる | PEM 証明書読込・失効/不正証明書拒否・TLS ハンドシェイク・mTLS を `fraktor-remote-adaptor-std` の TLS 結合テストで検証する |
| **Java コンパイル検証専用（`ThrottlerTransportAdapterTest.java`）**（1 ファイル / 0 `@Test`） | Java API からの型・オーバーロード整合を守る | Rust は単一言語 API であり二言語間乖離は構造的に生じない | Classic Transport 除外判断に連動（実装する場合は Rust 単一 API の型テスト） |

---

## 6. 再現手順と未確認点

### 6.1 機械集計の再現コマンド

作業ツリー外の一時ディレクトリへ Pekko `v2.0.0` を浅くクローンし、`ledger/tools/stream_inventory_specs.py` の `inspect_spec_text` 関数を直接呼び出して `remote/`（`src/main`・`src/test`）と `remote-tests/`（`src/test`・`src/multi-jvm`）を走査・集計する（既存の `stream_inventory_specs.py` CLI は `stream*` モジュール専用のため、`inspect_spec_text` のみを再利用する）。集計完了後に一時ディレクトリは削除する。

```sh
TMPDIR=$(mktemp -d /tmp/pekko-v2.0.0-XXXXXX)
git clone --depth 1 --branch v2.0.0 https://github.com/apache/pekko.git "$TMPDIR/pekko"
git -C "$TMPDIR/pekko" rev-parse HEAD
# => 9fbd2283b1cf701c90a1223bf621942c191db61f

uv run --with pyyaml python3 - "$TMPDIR/pekko" <<'PY'
import pathlib, re, sys, yaml
sys.path.insert(0, "ledger/tools")
from stream_inventory_specs import inspect_spec_text

pekko = pathlib.Path(sys.argv[1])
spec_re = re.compile(r"(Spec|Test|Tests|Suite)\.(scala|java)$")
main_n = 0
specs = []
for mod in ("remote", "remote-tests"):
    for p in sorted((pekko / mod).rglob("*")):
        if not p.is_file() or not p.name.endswith((".scala", ".java")):
            continue
        rel = p.relative_to(pekko).as_posix()
        if "/src/main/" in rel:
            main_n += 1
        elif ("/src/test/" in rel or "/src/multi-jvm/" in rel) and spec_re.search(rel):
            res = inspect_spec_text(rel, p.read_text(encoding="utf-8", errors="replace"))
            specs.append((rel, int(res["case_count"])))

ledger = yaml.safe_load(pathlib.Path("ledger/nodes.yaml").read_text(encoding="utf-8"))
nodes = ledger.get("nodes", []) if isinstance(ledger, dict) else ledger
lids = {n["id"] for n in nodes if isinstance(n, dict) and str(n.get("id", "")).startswith(("remote/", "remote-tests/"))}
sids = {rel for rel, _ in specs}
print(f"main={main_n}, specs={len(specs)}, cases={sum(c for _, c in specs)}")
print(f"ledger_remote={len(lids)}, in_spec_not_ledger={len(sids - lids)}, in_ledger_not_spec={len(lids - sids)}")
# => main=99, specs=157, cases=629
# => ledger_remote=112, in_spec_not_ledger=47, in_ledger_not_spec=2
PY

rm -rf "$TMPDIR"
```

### 6.2 未確認点

1. **動的生成・継承ケースの実行時総数**: `has_loop`・`interpolated_case`・親 Spec 継承（`RemoteActorSelectionSpec` 等 4 件）・multi-jvm 継承（`RemoteRandomSpec`, `RemoteScatterGatherSpec`）により実行時に展開されるケースは静的抽出 629 件に含まれない。`ledger_scala_cases.py` のパーサ拡張（`#1846`）および段 0 の台帳同期時に精査する。
2. **`multi-node-testkit` 自体の棚卸し**: `remote-tests/src/test` に含まれる `BarrierSpec`（31 ケース）・`ControllerSpec`（3 ケース）等は `multi-node-testkit` 連携テストを含む。Rust 側ハーネス方針（[計画 §3.3](remote-port-plan.md#33-判断点-3remote-testsmulti-jvmの-rust-側試験ハーネス方針案-3a-確定)）の確定後に移植対象を最終化する。

---

## 付録: 全 157 Spec/Test ファイル一覧（Pekko v2.0.0 / `9fbd2283b1`）

| # | モジュール / ソースセット | ファイル（Pekko 相対パス） | サブ領域 | 言語 | 行数 | 静的ケース | `ledger_scala_cases` | 備考（フラグ） |
|---:|---|---|---|---|---:|---:|---|---|
| 1 | `remote/test` | `remote/src/test/java/org/apache/pekko/remote/transport/ThrottlerTransportAdapterTest.java` | Classic Remoting (Netty / Transport / EndpointManager) | java | 35 | 0 | N/A (Java) | junit_java |
| 2 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/AccrualFailureDetectorSpec.scala` | FailureDetector / RemoteWatcher | scala | 245 | 15 | ok (15) | has_loop |
| 3 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/AckedDeliverySpec.scala` | Classic Remoting (Netty / Transport / EndpointManager) | scala | 367 | 13 | ok (13) | has_loop |
| 4 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/ConfigSSLEngineProviderSpec.scala` | Artery (TCP / TLS) | scala | 47 | 1 | ok (1) |  |
| 5 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/DaemonicSpec.scala` | RemoteDeployment / Routing | scala | 70 | 1 | fail (0) |  |
| 6 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/DeadlineFailureDetectorSpec.scala` | FailureDetector / RemoteWatcher | scala | 114 | 5 | ok (5) | has_loop |
| 7 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/EndpointRegistrySpec.scala` | Classic Remoting (Netty / Transport / EndpointManager) | scala | 167 | 9 | ok (9) |  |
| 8 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/FailureDetectorRegistrySpec.scala` | FailureDetector / RemoteWatcher | scala | 157 | 6 | ok (6) |  |
| 9 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/InstrumentationPointsSpec.scala` | Common Infrastructure (Provider / ActorRef / Settings / Misc) | scala | 101 | 10 | fail (0) |  |
| 10 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/LogSourceSpec.scala` | Common Infrastructure (Provider / ActorRef / Settings / Misc) | scala | 63 | 1 | ok (1) |  |
| 11 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/MessageLoggingSpec.scala` | Common Infrastructure (Provider / ActorRef / Settings / Misc) | scala | 110 | 2 | ok (2) |  |
| 12 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/NetworkFailureSpec.scala` | Common Infrastructure (Provider / ActorRef / Settings / Misc) | scala | 112 | 0 | fail (0) | abstract/trait |
| 13 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/NonTlsWarningSpec.scala` | Common Infrastructure (Provider / ActorRef / Settings / Misc) | scala | 136 | 5 | ok (5) | has_loop |
| 14 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/ReliableDeliverySupervisorSpec.scala` | Common Infrastructure (Provider / ActorRef / Settings / Misc) | scala | 267 | 5 | ok (5) |  |
| 15 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/RemoteActorMailboxSpec.scala` | Common Infrastructure (Provider / ActorRef / Settings / Misc) | scala | 23 | 0 | fail (0) |  |
| 16 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/RemoteConfigSpec.scala` | Common Infrastructure (Provider / ActorRef / Settings / Misc) | scala | 155 | 6 | fail (0) |  |
| 17 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/RemoteConsistentHashingRouterSpec.scala` | Common Infrastructure (Provider / ActorRef / Settings / Misc) | scala | 49 | 1 | ok (1) |  |
| 18 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/RemoteDeployerSpec.scala` | RemoteDeployment / Routing | scala | 73 | 2 | fail (0) |  |
| 19 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/RemoteFeaturesSpec.scala` | Common Infrastructure (Provider / ActorRef / Settings / Misc) | scala | 183 | 6 | ok (6) | has_loop |
| 20 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/RemoteRouterSpec.scala` | RemoteDeployment / Routing | scala | 283 | 11 | fail (0) | has_loop |
| 21 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/Ticket1978CommunicationSpec.scala` | Common Infrastructure (Provider / ActorRef / Settings / Misc) | scala | 231 | 5 | fail (0) | has_loop, abstract/trait |
| 22 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/Ticket1978ConfigSpec.scala` | Common Infrastructure (Provider / ActorRef / Settings / Misc) | scala | 51 | 2 | ok (2) |  |
| 23 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/TransientSerializationErrorSpec.scala` | Common Infrastructure (Provider / ActorRef / Settings / Misc) | scala | 139 | 1 | ok (1) | has_loop, abstract/trait |
| 24 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/ActorRefResolveCacheQuarantineSpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 69 | 1 | fail (0) |  |
| 25 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/ActorSelectionQueueDistributionSpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 288 | 15 | ok (15) | has_loop |
| 26 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/ArteryMultiNodeSpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 106 | 0 | fail (0) | has_loop, abstract/trait |
| 27 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/ArterySettingsSpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 81 | 7 | ok (7) |  |
| 28 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/ArteryTransportShutdownSpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 98 | 2 | ok (2) |  |
| 29 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/BindCanonicalAddressSpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 135 | 5 | fail (0) | interpolated_heading |
| 30 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/DuplicateFlushSpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 95 | 1 | ok (1) |  |
| 31 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/DuplicateHandshakeSpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 120 | 2 | ok (2) |  |
| 32 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/EnvelopeBufferSpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 250 | 5 | fail (0) |  |
| 33 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/FlushOnShutdownSpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 64 | 1 | ok (1) |  |
| 34 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/HandshakeDenySpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 58 | 1 | ok (1) |  |
| 35 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/HandshakeFailureSpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 67 | 1 | ok (1) |  |
| 36 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/HandshakeRetrySpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 62 | 1 | ok (1) |  |
| 37 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/HarmlessQuarantineSpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 159 | 2 | fail (0) |  |
| 38 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/ImmutableLongMapSpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 178 | 9 | fail (0) | has_loop |
| 39 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/InboundControlJunctionSpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 88 | 1 | ok (1) | abstract/trait |
| 40 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/InboundHandshakeSpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 118 | 3 | ok (3) |  |
| 41 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/LargeMessagesStreamSpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 159 | 4 | fail (0) |  |
| 42 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/LateConnectSpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 69 | 1 | ok (1) |  |
| 43 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/LruBoundedCacheSpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 274 | 8 | ok (8) | has_loop |
| 44 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/MetadataCarryingSpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 164 | 1 | fail (0) | has_loop |
| 45 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/OutboundControlJunctionSpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 75 | 1 | ok (1) |  |
| 46 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/OutboundHandshakeSpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 169 | 7 | ok (7) |  |
| 47 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/OutboundIdleShutdownSpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 305 | 8 | fail (0) |  |
| 48 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/RemoteActorRefProviderSpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 86 | 6 | ok (6) |  |
| 49 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/RemoteActorSelectionSpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 178 | 0 | fail (0) |  |
| 50 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/RemoteConnectionSpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 313 | 4 | fail (0) |  |
| 51 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/RemoteDeathWatchSpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 122 | 3 | ok (3) |  |
| 52 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/RemoteDeployerSpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 70 | 2 | fail (0) |  |
| 53 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/RemoteDeploymentSpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 185 | 4 | ok (4) | has_loop |
| 54 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/RemoteFailureSpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 91 | 1 | fail (0) | has_loop |
| 55 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/RemoteInstrumentsSerializationSpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 232 | 8 | fail (0) |  |
| 56 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/RemoteInstrumentsSpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 87 | 4 | ok (4) |  |
| 57 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/RemoteMessageSerializationSpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 137 | 4 | fail (0) |  |
| 58 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/RemoteRouterSpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 274 | 11 | fail (0) | has_loop |
| 59 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/RemoteSendConsistencySpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 229 | 4 | ok (4) | abstract/trait |
| 60 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/RemoteWatcherSpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 327 | 3 | fail (0) |  |
| 61 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/RemotingFlightRecorderSpec.scala` | Artery (FlightRecorder / JFR) | scala | 31 | 1 | ok (1) |  |
| 62 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/RestartCounterSpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 52 | 3 | ok (3) | has_loop |
| 63 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/RollingEventLogSimulationSpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 229 | 1 | ok (1) | has_loop |
| 64 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/SendQueueSpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 235 | 5 | ok (5) | has_loop |
| 65 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/SerializationErrorSpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 85 | 2 | ok (2) |  |
| 66 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/SerializationTransportInformationSpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 20 | 0 | fail (0) |  |
| 67 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/SystemMessageAckerSpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 138 | 5 | ok (5) |  |
| 68 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/SystemMessageDeliverySpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 403 | 10 | ok (10) | has_loop |
| 69 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/SystemUidSpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 66 | 5 | ok (5) |  |
| 70 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/TransientSerializationErrorSpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 19 | 0 | fail (0) |  |
| 71 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/UntrustedSpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 185 | 9 | ok (9) | has_loop |
| 72 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/aeron/AeronSinkSpec.scala` | Artery (Aeron) | scala | 97 | 1 | ok (1) |  |
| 73 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/compress/CompressionIntegrationSpec.scala` | Artery (Compression) | scala | 496 | 8 | fail (0) | has_loop |
| 74 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/compress/CompressionTableSpec.scala` | Artery (Compression) | scala | 48 | 3 | ok (3) |  |
| 75 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/compress/HandshakeShouldDropCompressionTableSpec.scala` | Artery (Compression) | scala | 156 | 1 | ok (1) | has_loop |
| 76 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/compress/HeavyHittersSpec.scala` | Artery (Compression) | scala | 218 | 13 | ok (13) |  |
| 77 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/compress/OutboundCompressionSpec.scala` | Artery (Compression) | scala | 43 | 2 | ok (2) |  |
| 78 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/jfr/JFRRemotingFlightRecorderSpec.scala` | Artery (FlightRecorder / JFR) | scala | 52 | 2 | fail (0) |  |
| 79 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/tcp/ArteryConfigSSLEngineProviderSpec.scala` | Artery (TCP / TLS) | scala | 43 | 1 | ok (1) |  |
| 80 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/tcp/SecureRandomFactorySpec.scala` | Artery (TCP / TLS) | scala | 89 | 3 | fail (0) | interpolated_case, interpolated_heading |
| 81 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/tcp/TcpFramingSpec.scala` | Artery (TCP / TLS) | scala | 192 | 16 | ok (16) | has_loop |
| 82 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/tcp/TlsTcpSpec.scala` | Artery (TCP / TLS) | scala | 274 | 6 | fail (0) | has_loop |
| 83 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/tcp/ssl/PeerSubjectVerifierSpec.scala` | Artery (TCP / TLS) | scala | 75 | 2 | ok (2) |  |
| 84 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/tcp/ssl/PemManagersProviderSpec.scala` | Artery (TCP / TLS) | scala | 117 | 5 | fail (0) |  |
| 85 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/tcp/ssl/RotatingKeysSSLEngineProviderSpec.scala` | Artery (TCP / TLS) | scala | 413 | 3 | fail (0) | has_loop, abstract/trait |
| 86 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/tcp/ssl/TlsResourcesSpec.scala` | Artery (TCP / TLS) | scala | 99 | 5 | ok (5) | has_loop |
| 87 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/artery/tcp/ssl/X509ReadersSpec.scala` | Artery (TCP / TLS) | scala | 43 | 3 | ok (3) |  |
| 88 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/classic/ActorsLeakSpec.scala` | Classic Remoting (Netty / Transport / EndpointManager) | scala | 249 | 2 | fail (0) | has_loop |
| 89 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/classic/RemoteDeathWatchSpec.scala` | Classic Remoting (Netty / Transport / EndpointManager) | scala | 149 | 4 | fail (0) |  |
| 90 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/classic/RemoteDeploymentAllowListSpec.scala` | Classic Remoting (Netty / Transport / EndpointManager) | scala | 194 | 2 | ok (2) |  |
| 91 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/classic/RemoteInitErrorSpec.scala` | Classic Remoting (Netty / Transport / EndpointManager) | scala | 76 | 1 | ok (1) |  |
| 92 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/classic/RemoteSettingsSpec.scala` | Classic Remoting (Netty / Transport / EndpointManager) | scala | 70 | 5 | fail (0) |  |
| 93 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/classic/RemoteWatcherSpec.scala` | Classic Remoting (Netty / Transport / EndpointManager) | scala | 342 | 3 | fail (0) | has_loop |
| 94 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/classic/RemotingSpec.scala` | Classic Remoting (Netty / Transport / EndpointManager) | scala | 1086 | 23 | fail (0) | has_loop |
| 95 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/classic/UntrustedSpec.scala` | Classic Remoting (Netty / Transport / EndpointManager) | scala | 214 | 9 | fail (0) | has_loop |
| 96 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/classic/transport/GenericTransportSpec.scala` | Classic Remoting (Netty / Transport / EndpointManager) | scala | 194 | 5 | fail (0) | abstract/trait |
| 97 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/classic/transport/PekkoProtocolSpec.scala` | Classic Remoting (Netty / Transport / EndpointManager) | scala | 461 | 10 | ok (10) |  |
| 98 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/classic/transport/PekkoProtocolStressTest.scala` | Classic Remoting (Netty / Transport / EndpointManager) | scala | 150 | 1 | ok (1) |  |
| 99 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/classic/transport/SwitchableLoggedBehaviorSpec.scala` | Classic Remoting (Netty / Transport / EndpointManager) | scala | 120 | 8 | ok (8) |  |
| 100 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/classic/transport/SystemMessageDeliveryStressTest.scala` | Classic Remoting (Netty / Transport / EndpointManager) | scala | 213 | 1 | fail (0) | has_loop, abstract/trait |
| 101 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/classic/transport/TestTransportSpec.scala` | Classic Remoting (Netty / Transport / EndpointManager) | scala | 160 | 5 | ok (5) |  |
| 102 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/classic/transport/ThrottleModeSpec.scala` | Classic Remoting (Netty / Transport / EndpointManager) | scala | 113 | 5 | ok (5) |  |
| 103 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/classic/transport/ThrottlerTransportAdapterSpec.scala` | Classic Remoting (Netty / Transport / EndpointManager) | scala | 182 | 2 | ok (2) |  |
| 104 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/serialization/AllowJavaSerializationOffSpec.scala` | WireFormats / Serialization / Protobuf | scala | 167 | 3 | fail (0) |  |
| 105 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/serialization/ArteryMessageSerializerSpec.scala` | WireFormats / Serialization / Protobuf | scala | 175 | 9 | fail (0) | has_loop, interpolated_case, pending_case |
| 106 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/serialization/DaemonMsgCreateSerializerAllowJavaSerializationSpec.scala` | WireFormats / Serialization / Protobuf | scala | 200 | 8 | ok (8) | has_loop |
| 107 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/serialization/DaemonMsgCreateSerializerAllowListSpec.scala` | WireFormats / Serialization / Protobuf | scala | 187 | 6 | ok (6) |  |
| 108 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/serialization/MessageContainerSerializerSpec.scala` | WireFormats / Serialization / Protobuf | scala | 64 | 3 | fail (0) |  |
| 109 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/serialization/MiscMessageSerializerSpec.scala` | WireFormats / Serialization / Protobuf | scala | 300 | 12 | fail (0) | has_loop, interpolated_case |
| 110 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/serialization/NestedPayloadDepthSpec.scala` | WireFormats / Serialization / Protobuf | scala | 107 | 5 | ok (5) |  |
| 111 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/serialization/ProtobufSerializerSpec.scala` | WireFormats / Serialization / Protobuf | scala | 221 | 13 | ok (13) |  |
| 112 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/serialization/ScalaPbSerializationSpec.scala` | WireFormats / Serialization / Protobuf | scala | 121 | 4 | fail (0) |  |
| 113 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/serialization/SerializationTransportInformationSpec.scala` | WireFormats / Serialization / Protobuf | scala | 151 | 1 | ok (1) |  |
| 114 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/serialization/SystemMessageSerializationSpec.scala` | WireFormats / Serialization / Protobuf | scala | 125 | 6 | fail (0) | has_loop, interpolated_case |
| 115 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/transport/NettyTransportSpec.scala` | Classic Remoting (Netty / Transport / EndpointManager) | scala | 226 | 7 | fail (0) | interpolated_case |
| 116 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/transport/ThrottlerHandleSpec.scala` | Classic Remoting (Netty / Transport / EndpointManager) | scala | 130 | 6 | ok (6) | has_loop |
| 117 | `remote/test` | `remote/src/test/scala/org/apache/pekko/remote/transport/netty/NettySSLSupportSpec.scala` | Classic Remoting (Netty / Transport / EndpointManager) | scala | 44 | 3 | ok (3) |  |
| 118 | `remote-tests/multi-jvm` | `remote-tests/src/multi-jvm/scala/org/apache/pekko/remote/AttemptSysMsgRedeliverySpec.scala` | Common Infrastructure (Provider / ActorRef / Settings / Misc) | scala | 118 | 1 | ok (1) |  |
| 119 | `remote-tests/multi-jvm` | `remote-tests/src/multi-jvm/scala/org/apache/pekko/remote/LookupRemoteActorSpec.scala` | Common Infrastructure (Provider / ActorRef / Settings / Misc) | scala | 82 | 1 | ok (1) |  |
| 120 | `remote-tests/multi-jvm` | `remote-tests/src/multi-jvm/scala/org/apache/pekko/remote/NewRemoteActorSpec.scala` | Common Infrastructure (Provider / ActorRef / Settings / Misc) | scala | 153 | 4 | fail (0) |  |
| 121 | `remote-tests/multi-jvm` | `remote-tests/src/multi-jvm/scala/org/apache/pekko/remote/PiercingShouldKeepQuarantineSpec.scala` | FailureDetector / RemoteWatcher | scala | 98 | 1 | ok (1) | has_loop |
| 122 | `remote-tests/multi-jvm` | `remote-tests/src/multi-jvm/scala/org/apache/pekko/remote/RemoteDeliverySpec.scala` | Common Infrastructure (Provider / ActorRef / Settings / Misc) | scala | 94 | 1 | ok (1) | has_loop |
| 123 | `remote-tests/multi-jvm` | `remote-tests/src/multi-jvm/scala/org/apache/pekko/remote/RemoteDeploymentDeathWatchSpec.scala` | FailureDetector / RemoteWatcher | scala | 136 | 1 | fail (0) |  |
| 124 | `remote-tests/multi-jvm` | `remote-tests/src/multi-jvm/scala/org/apache/pekko/remote/RemoteFeaturesSpec.scala` | Common Infrastructure (Provider / ActorRef / Settings / Misc) | scala | 387 | 8 | fail (0) | has_loop, interpolated_heading |
| 125 | `remote-tests/multi-jvm` | `remote-tests/src/multi-jvm/scala/org/apache/pekko/remote/RemoteNodeDeathWatchSpec.scala` | FailureDetector / RemoteWatcher | scala | 470 | 7 | fail (0) |  |
| 126 | `remote-tests/multi-jvm` | `remote-tests/src/multi-jvm/scala/org/apache/pekko/remote/RemoteNodeRestartDeathWatchSpec.scala` | FailureDetector / RemoteWatcher | scala | 137 | 1 | ok (1) |  |
| 127 | `remote-tests/multi-jvm` | `remote-tests/src/multi-jvm/scala/org/apache/pekko/remote/RemoteQuarantinePiercingSpec.scala` | FailureDetector / RemoteWatcher | scala | 139 | 1 | ok (1) |  |
| 128 | `remote-tests/multi-jvm` | `remote-tests/src/multi-jvm/scala/org/apache/pekko/remote/RemoteReDeploymentSpec.scala` | RemoteDeployment / Routing | scala | 233 | 1 | ok (1) |  |
| 129 | `remote-tests/multi-jvm` | `remote-tests/src/multi-jvm/scala/org/apache/pekko/remote/RemotingMultiNodeSpec.scala` | Common Infrastructure (Provider / ActorRef / Settings / Misc) | scala | 39 | 0 | fail (0) | abstract/trait |
| 130 | `remote-tests/multi-jvm` | `remote-tests/src/multi-jvm/scala/org/apache/pekko/remote/TransportFailSpec.scala` | Common Infrastructure (Provider / ActorRef / Settings / Misc) | scala | 180 | 1 | ok (1) |  |
| 131 | `remote-tests/multi-jvm` | `remote-tests/src/multi-jvm/scala/org/apache/pekko/remote/artery/DirectMemorySpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 103 | 2 | fail (0) |  |
| 132 | `remote-tests/multi-jvm` | `remote-tests/src/multi-jvm/scala/org/apache/pekko/remote/artery/FanInThrougputSpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 188 | 1 | fail (0) | has_loop, interpolated_case |
| 133 | `remote-tests/multi-jvm` | `remote-tests/src/multi-jvm/scala/org/apache/pekko/remote/artery/FanOutThrougputSpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 184 | 1 | fail (0) | has_loop, interpolated_case |
| 134 | `remote-tests/multi-jvm` | `remote-tests/src/multi-jvm/scala/org/apache/pekko/remote/artery/HandshakeRestartReceiverSpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 145 | 1 | ok (1) |  |
| 135 | `remote-tests/multi-jvm` | `remote-tests/src/multi-jvm/scala/org/apache/pekko/remote/artery/LatencySpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 369 | 2 | fail (0) | has_loop, interpolated_case |
| 136 | `remote-tests/multi-jvm` | `remote-tests/src/multi-jvm/scala/org/apache/pekko/remote/artery/MaxThroughputSpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 506 | 1 | fail (0) | has_loop, interpolated_case |
| 137 | `remote-tests/multi-jvm` | `remote-tests/src/multi-jvm/scala/org/apache/pekko/remote/artery/RemoteRestartedQuarantinedSpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 149 | 1 | ok (1) |  |
| 138 | `remote-tests/multi-jvm` | `remote-tests/src/multi-jvm/scala/org/apache/pekko/remote/artery/SurviveInboundStreamRestartWithCompressionInFlightSpec.scala` | Artery (Compression) | scala | 170 | 1 | ok (1) | has_loop |
| 139 | `remote-tests/multi-jvm` | `remote-tests/src/multi-jvm/scala/org/apache/pekko/remote/artery/SurviveNetworkPartitionSpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 125 | 2 | ok (2) |  |
| 140 | `remote-tests/multi-jvm` | `remote-tests/src/multi-jvm/scala/org/apache/pekko/remote/artery/aeron/AeronStreamConcistencySpec.scala` | Artery (Aeron) | scala | 200 | 3 | ok (3) | has_loop |
| 141 | `remote-tests/multi-jvm` | `remote-tests/src/multi-jvm/scala/org/apache/pekko/remote/artery/aeron/AeronStreamLatencySpec.scala` | Artery (Aeron) | scala | 339 | 3 | fail (0) | has_loop, interpolated_case |
| 142 | `remote-tests/multi-jvm` | `remote-tests/src/multi-jvm/scala/org/apache/pekko/remote/artery/aeron/AeronStreamMaxThroughputSpec.scala` | Artery (Aeron) | scala | 240 | 2 | fail (0) | has_loop, interpolated_case |
| 143 | `remote-tests/multi-jvm` | `remote-tests/src/multi-jvm/scala/org/apache/pekko/remote/artery/aeron/AeronStreamMultiNodeSpec.scala` | Artery (Aeron) | scala | 50 | 0 | fail (0) | abstract/trait |
| 144 | `remote-tests/multi-jvm` | `remote-tests/src/multi-jvm/scala/org/apache/pekko/remote/classic/RemoteGatePiercingSpec.scala` | Classic Remoting (Netty / Transport / EndpointManager) | scala | 116 | 1 | ok (1) |  |
| 145 | `remote-tests/multi-jvm` | `remote-tests/src/multi-jvm/scala/org/apache/pekko/remote/classic/RemoteNodeRestartGateSpec.scala` | Classic Remoting (Netty / Transport / EndpointManager) | scala | 142 | 1 | ok (1) |  |
| 146 | `remote-tests/multi-jvm` | `remote-tests/src/multi-jvm/scala/org/apache/pekko/remote/classic/RemoteNodeShutdownAndComesBackSpec.scala` | Classic Remoting (Netty / Transport / EndpointManager) | scala | 162 | 1 | ok (1) |  |
| 147 | `remote-tests/multi-jvm` | `remote-tests/src/multi-jvm/scala/org/apache/pekko/remote/classic/Ticket15109Spec.scala` | Classic Remoting (Netty / Transport / EndpointManager) | scala | 119 | 1 | ok (1) |  |
| 148 | `remote-tests/multi-jvm` | `remote-tests/src/multi-jvm/scala/org/apache/pekko/remote/routing/RemoteRandomSpec.scala` | RemoteDeployment / Routing | scala | 121 | 0 | fail (0) | has_loop |
| 149 | `remote-tests/multi-jvm` | `remote-tests/src/multi-jvm/scala/org/apache/pekko/remote/routing/RemoteRoundRobinSpec.scala` | RemoteDeployment / Routing | scala | 216 | 3 | fail (0) | has_loop |
| 150 | `remote-tests/multi-jvm` | `remote-tests/src/multi-jvm/scala/org/apache/pekko/remote/routing/RemoteScatterGatherSpec.scala` | RemoteDeployment / Routing | scala | 134 | 0 | fail (0) | has_loop |
| 151 | `remote-tests/multi-jvm` | `remote-tests/src/multi-jvm/scala/org/apache/pekko/remote/testconductor/TestConductorSpec.scala` | Common Infrastructure (Provider / ActorRef / Settings / Misc) | scala | 123 | 2 | ok (2) | has_loop |
| 152 | `remote-tests/multi-jvm` | `remote-tests/src/multi-jvm/scala/org/apache/pekko/remote/testkit/MultiNodeSpecSpec.scala` | Common Infrastructure (Provider / ActorRef / Settings / Misc) | scala | 46 | 1 | ok (1) |  |
| 153 | `remote-tests/test` | `remote-tests/src/test/scala/org/apache/pekko/remote/artery/ArteryFailedToBindSpec.scala` | Artery (Core / Association / Lanes / Handshake / SystemMessage) | scala | 71 | 1 | ok (1) |  |
| 154 | `remote-tests/test` | `remote-tests/src/test/scala/org/apache/pekko/remote/classic/RemotingFailedToBindSpec.scala` | Classic Remoting (Netty / Transport / EndpointManager) | scala | 57 | 1 | ok (1) |  |
| 155 | `remote-tests/test` | `remote-tests/src/test/scala/org/apache/pekko/remote/testconductor/BarrierSpec.scala` | Common Infrastructure (Provider / ActorRef / Settings / Misc) | scala | 597 | 31 | fail (0) | has_loop |
| 156 | `remote-tests/test` | `remote-tests/src/test/scala/org/apache/pekko/remote/testconductor/ControllerSpec.scala` | Common Infrastructure (Provider / ActorRef / Settings / Misc) | scala | 84 | 3 | ok (3) |  |
| 157 | `remote-tests/test` | `remote-tests/src/test/scala/org/apache/pekko/remote/testkit/STMultiNodeSpec.scala` | Common Infrastructure (Provider / ActorRef / Settings / Misc) | scala | 37 | 0 | fail (0) | abstract/trait |
