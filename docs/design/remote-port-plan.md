# `pekko-remote` の移植計画：crate 構成・中心設計・順方向検証鎖・判断材料・段階計画（#2348）

- **状態**: 確定計画（4 判断点確定済み：オーナー承認［オーナー承認、2026-12-10 23:33 JST］・オーナー裁定）。本 PR では製品コードを書かない。今着手可能なのは **段 0**（台帳同期＋依存表予約）および **段 1A**（順方向仕様鎖 SRS/EARS/Gherkin/クリーンルーム Quint・製品コードなし）までとし、製品コード実装（段 1B〜）は段 1A の検証鎖が揃った段階で数を添えてオーナー承認経由でオーナー承認を得てから着手する。
- **固定版**: 原典 Apache Pekko `v2.0.0`（commit `9fbd2283b1cf701c90a1223bf621942c191db61f`）、`fraktor-rs` `main` `8b298c793`。以下、原典の `file:line` は特記なき限り `remote/src/main/scala/org/apache/pekko/remote/` からの相対パスとする（他ディレクトリはフルパス表記）。
- **材料**:
  - 全量棚卸し: [remote-inventory-v2.0.0.md](remote-inventory-v2.0.0.md)
  - 先行計画（`pekko-stream`）: [stream-port-plan.md](stream-port-plan.md)・[stream-stage10-verification-design.md](stream-stage10-verification-design.md)
  - crate 境界と依存の向き: [issue-931-crate-split.md](issue-931-crate-split.md)・[issue-930-actor-dependency-directions.md](issue-930-actor-dependency-directions.md)
  - 関連 Issue: `#1759`（Serialization）、`#1756`〜`#1758`（IO TCP/UDP/DNS）、`#1881`（`ClassicActorSystemProvider`）、`#1842` / `#1900`（`stream` 段 10 TCP/TLS・バンドル）
- **Lean 対象外（厳格 4 類 ③）**: 本 PR は棚卸しと設計文書のみであり、製品コードも Lean 証明も含まない。§4.4 の純粋判定は段 1 以降で `fraktor-remote-kernel-domain` へ切り出し、実装と同一 PR で Lean 4 証明（`sorry 0`）する。

---

## 結論

1. **案 A（`no_std` 核＋`sans-IO port`＋`adaptor`＋バンドル）を第一案に固定する。** `fraktor-remote-kernel-domain`（`no_std`・依存ゼロ・Lean 4 対象）、`fraktor-remote-port`（`no_std`・依存ゼロ・sans-IO）、`fraktor-remote-kernel`（既定は `no_std`＋`alloc`、`std` feature は crate ルートで切り替える）、`fraktor-remote-adaptor-std`、`fraktor-remote-adaptor-tokio`、`fraktor-remote` バンドル、`fraktor-remote-testkit` の 7 crate 構成とする（§1）。依存方向は一方向、外部依存最小、`parking_lot` 禁止、`syn-check: allow` 0 件とする。
2. **判断点 1（案 1A 確定・オーナー承認：オーナー承認、2026-12-10 23:33 JST）**: Artery TCP/TLS を主軸の移植対象（118 ファイル・461 ケース）とし、Classic Remoting / Netty（27 ファイル・129 ケース）および Artery Aeron（5 ファイル・9 ケース）は後回し（`RemoteTransportPort` の sans-IO 境界で将来の別 adaptor 追加余地を維持）、JVM 固有 7 ファイル・30 ケースは条件付き除外（12/06 原則・代替試験付き、段 0 で承認根拠と代替試験を `ledger/nodes.yaml` へ記録）とする。原典 `remote/src/main/resources/reference.conf:303` で Classic は deprecated、`reference.conf:784-790` で Artery `transport = tcp` が既定であり、`RemoteActorRefProvider.scala:288-305` で Netty・Aeron はともに optional classpath である（§3.1）。
3. **判断点 2〜4（案 2A・案 3A・段 0→段 1〜3 構成確定・オーナー裁定）**: ワイヤフォーマットは外部依存ゼロ・`no_std` の軽量エンコーダ（`prost` 不使用・Lean 4 証明対象）で Artery 28B ヘッダ＋Protobuf wire format 完全互換（fraktor 間・Pekko JVM 双方互換）、multi-jvm は 2 層ハイブリッド（標準は同一プロセス複数 `ActorSystem`＋`SimulatedNetwork`＋`FRAKTOR_TEST_TIME_FACTOR`、`SIGKILL`・ポート再バインド系 3〜4 Spec のみ実子プロセス起動）、今着手可は段 0 と段 1A までとし段 1B〜の製品コード実装は段 1A 完了後にオーナー承認を得て着手する（§3.2〜§3.4）。
4. **順方向仕様鎖（SRS → EARS → Gherkin → クリーンルーム Quint → 1:1 MBT＋負の対照 → Lean 4 `sorry 0` → Pekko Spec 移植）を `ledger/nodes.yaml` 単一正本へ接続する。** Quint 仕様には Rust 固有異常遷移 3 観点（2026-12-10 承認）に加え、不正フレーム・フレーム上限超過・旧 UID 遅延パケット（クォランティン）境界を必須で組み込む（§4）。
5. **最初に通す 1 本目（最小垂直スライス）は、`TcpFramingSpec`（接続ヘッダの magic＋`streamId` 解析）と `OutboundHandshakeSpec`（初回 pull 時の `HandshakeReq` 送出）の 2 ケースを `domain`＋`port`＋`kernel` で通す。** これにより `#1759`（Serialization）や `#1900`（stream 段 10）の完了を待たずに段 0・段 1A を即着工できる（§5.1）。
6. **全量見積もり。** 原典 v2.0.0 の Spec/Test は **157 ファイル・629 静的ケース**（[棚卸し §1.2](remote-inventory-v2.0.0.md#12-spec--test-モジュール別集計)）。段 1〜段 8 の移植対象に **118 ファイル・461 ケース**、後回し（Aeron 5/9・Classic Netty 27/129）に **32 ファイル・138 ケース**、条件付き除外（JVM 固有 7/30）に **7 ファイル・30 ケース** を 100% 漏れなく割り当てた（§5.2）。

---

## 1. crate 構成（案 A：`no_std` 核＋`sans-IO port`）

### 1.1 crate 一覧と依存の向き

```text
fraktor-remote (バンドル) ──┬──> fraktor-remote-kernel ──┬──> fraktor-remote-kernel-domain
                            │                            ├──> fraktor-remote-port
                            │                            ├──> fraktor-actor-kernel ──> (actor port・domain)
                            │                            ├──> fraktor-actor-kernel-domain (actor の公開値型)
                            │                            ├──> fraktor-actor-port
                            │                            ├──> fraktor-config-kernel (メッセージで届く `Config` の HOCON 構文解析)
                            │                            ├──> fraktor-stream-kernel (段 5 以降、Artery TCP/TLS 配線時)
                            │                            └──> fraktor-stream-port (段 5 以降、TCP/TLS ステージの port 実装)
                            ├──> fraktor-remote-adaptor-std ───> fraktor-remote-port
                            ├──> fraktor-remote-adaptor-tokio ─> fraktor-remote-port   (feature "tokio")
                            └──> fraktor-actor (バンドル) / fraktor-stream (バンドル、段 5 以降)
fraktor-remote-testkit ────> fraktor-remote-kernel, fraktor-testkit
```

| crate | 本番依存（fraktor 内） | 環境 | 作成段 | 責務（置くもの / 置かないもの） |
|---|---|---|---|---|
| `fraktor-remote-kernel-domain` | なし（外部・dev・build 依存ゼロ） | `no_std` | 段 1 | 純粋判定と値オブジェクト（§1.2）。`publish = false`・Lean 4 証明対象。状態・I/O・時刻取得・ロックを置かない |
| `fraktor-remote-port` | なし（外部依存ゼロ） | `no_std` | 段 1 | sans-IO の境界トレイト群（`RemoteTransportPort`・`RemoteTcpConnectorPort`・`RemoteTcpIncomingPort`・`RemoteTcpConnectionPort`・`RemoteTimerPort`・`RemoteSerializerPort`・`RemoteTlsEnginePort`・`RemoteFlightRecorderPort`）。`std`・具体実装を置かない |
| `fraktor-remote-kernel` | `remote-kernel-domain`, `remote-port`, `actor-kernel`, `actor-kernel-domain`（`actor` の公開値型）、`actor-port`, `config-kernel`（メッセージで届く `Config` の構文解析、#3101）（段 5 以降 `stream-kernel`・`stream-port`） | 既定は `no_std`＋`alloc`、`std` feature で標準ライブラリを使う | 段 1 | Artery 状態機械（Framing・Envelope・Handshake・Association・Quarantine・SystemMessageDelivery・Compression・Inbound/Outbound lanes）、`RemoteActorRefProvider` 核、`RemoteActorRef`、`RemoteWatcher`、`PhiAccrualFailureDetector`。状態機械は両構成で共通。OS ソケット・スレッド待機は adaptor が担う |
| `fraktor-remote-adaptor-std` | `remote-port` | `std` | 段 5 | `std::net` TCP トランスポート、TLS エンジン実装（`#1900` 試行結果と統一）、OS 時刻・タイマ、`tracing` フライトレコーダ。`parking_lot` 禁止・状態機械を置かない |
| `fraktor-remote-adaptor-tokio` | `remote-port` | `std` / `tokio` | 段 5（判断次第） | `tokio::net` 非同期 TCP/TLS アダプタ。状態機械を置かない |
| `fraktor-remote`（バンドル） | `remote-kernel`, `remote-port`, `remote-adaptor-std`, `remote-adaptor-tokio`（feature）, `fraktor-actor` | 既定 `std` | 段 5 | adaptor の port を kernel に配線する利用者向け入口。再エクスポートは置かない（オーナー方針） |
| `fraktor-remote-testkit` | `remote-kernel`, `fraktor-testkit` | `std` | 段 1（最小）→ 段 8（拡張） | 偽トランスポート（遅延・ドロップ・分断・並べ替え注入）と multi-node 試験ハーネス |

- **依存検査（`scripts/check_crate_dependencies.py`）**: 段 1 の PR で全 7 crate の依存表と未作成 crate 予約を登録し、`ALLOWED` 違反・逆依存を機械的に落とす。
- **ファイル配置と `syn-check` 規約**: `fraktor-remote-kernel` は `src/kernel.rs`・`src/kernel/**`（1 型 1 ファイル・`kernel/sync.rs` のみ `Arc`/`Weak` 別名定義・`cfg-std-forbid` 対象・`lock-callback` 対象・`syn-check: allow` 0 件）を `fraktor-actor-kernel` / `fraktor-stream-kernel` と完全に揃える。

### 1.2 `fraktor-remote-kernel-domain` に入れる純粋判定（Lean 4 証明対象）

`fraktor-actor-kernel-domain`（`#1760`）と同じく `no_std`・依存ゼロ・Charon/Aeneas で全モジュールを Lean 4 へ翻訳し `sorry 0` で証明する。

| ドメインモジュール | 純粋判定・値オブジェクト | 原典 `file:line` | 主な証明定理候補 |
|---|---|---|---|
| `framing` | 接続ヘッダ（設定可能な 4 バイト `tcp-magic` 配列［送信は先頭値、受信は配列内の全値を許可、既定 `["PEKK", "AKKA"]`］＋1 バイト `streamId` ∈ `{1,2,3}`）検証、4 バイト LE フレーム長と `maximumFrameSize` / `maximumLargeFrameSize` 上限判定、不完全ヘッダ/負数・上限超過長拒否（長さ 0 は空フレームとして許可） | `artery/tcp/TcpFraming.scala:41-85,125-131`、`artery/ArteryTransport.scala:1035-1037` | 設定済み `acceptedMagic` に含まれない magic・不正 `streamId`・負数長（`< 0`）・上限超過長は必ず拒否（長さ 0 は空フレームとして受理）；設定済み `acceptedMagic` の任意の値（カスタム magic 含む）を受理；large stream（`streamId == 3`）のみ `maximumLargeFrameSize` を適用 |
| `envelope_header` | 28 バイト固定ヘッダ（version・flags・compression table versions・originUid・serializerId・sender/recipient/manifest tag）のエンコード/デコードと境界検証 | `artery/EnvelopeBufferPool.scala:102-116,421-468` | 有効ヘッダの encode→decode 往復同一性；28 バイト未満および不正バージョンは必ず拒否 |
| `association_state` | `AssociationState` の UID 世代更新（`newIncarnation`）、クォランティン登録・判定（`isQuarantined(uid)`）、`harmless` クォランティン区分、旧 UID 遅延パケット破棄判定 | `artery/ArteryTransport.scala:135-250`、`artery/InboundQuarantineCheck.scala:31-55` | 一度クォランティンされた UID は同一 incarnation 内で復帰しない；旧 UID は新 incarnation 確立後も必ず拒否される |
| `handshake` | `HandshakeReq` / `HandshakeRsp` の宛先アドレス一致・自己 UID 整合・リトライ上限・タイムアウト遷移判定 | `artery/Handshake.scala:43-63,232-270` | 宛先アドレス不一致の `HandshakeReq` は拒否；タイムアウト到達時は必ずクォランティン/失敗へ遷移 |
| `system_message` | `SystemMessageDelivery` の単調増加 `SeqNo` 採番・送信キュー上限超過によるクォランティン判定・累積 `Ack(seqNo)` によるプレフィックス解放・重複/欠番判定 | `artery/SystemMessageDelivery.scala:53-83,243-340` | `Ack(n)` は `seqNo <= n` のみを解放し順序逆転しない；重複受信は再配信せず `Ack` のみ返す；キュー上限超過は必ずクォランティン遷移 |
| `failure_detector` | `PhiAccrualFailureDetector` の標本ウィンドウ平均・標準偏差下限（`minStdDeviation`）・`phi` 値と閾値比較（整数/固定小数点または有理表現による境界判定）、`DeadlineFailureDetector` の期限判定 | `PhiAccrualFailureDetector.scala:136-210`、`DeadlineFailureDetector.scala:20-95` | 標本 0 件時は `phi == 0`（available）；`elapsed <= acceptableHeartbeatPause` の単調性；閾値超過で `isAvailable == false` |
| `remote_watcher` | `RemoteWatcher` の監視登録/解除・未到達集合（`unreachable`）管理・再到達解除・隔離（`Quarantine`）発火判定 | `RemoteWatcher.scala:60-61,152-240` | 監視対象 0 件のノードはハートビート対象外；未到達判定済みの監視対象には `AddressTerminated` をちょうど 1 回通知 |
| `compression_table` | 圧縮テーブルの循環バージョン更新（有効版数 `0..=127` の循環値で `127 → 0` の折り返しを許可、未設定 `-1`）・切替後の旧テーブル保持（`activeTable`＋最大 `keepOldTables`［既定 3］世代の `oldTables`）・広告中（`advertisementInProgress` / `nextTable`）版数フレーム先着時の切替昇格と復号・上限サイズ・未登録インデックス拒否・`CountMinSketch` バケット添字境界 | `artery/compress/CompressionTable.scala`、`artery/compress/InboundCompressions.scala:326-374,430-467`、`CountMinSketch.java` | `activeTable`・保持済み `oldTables`（最大 3 世代）・広告中 `advertisementInProgress`（先着時は `nextTable` を `activeTable` へ昇格して復号）に一致する版数は受理し、それら以外の未保持バージョン・範囲外インデックスは必ず `None`/エラー；版数は `0..=127` の循環値として `127 → 0` の正常折り返しを許可し、`127 → 0` 更新・広告中先着フレーム昇格復号・切替後の旧版フレーム復号を単体・MBT で検証する |

**`domain` に入れないもの（厳格 4 類による `Lean 対象外`）**:
- ① 内部可変性・ロック・並行: `Association` のレーン間同期・`SendQueue` の並行投入・`ActorRefResolveCache` の並行更新（Quint＋MBT で受け持つ）。
- ② I/O・FFI・外部環境: TCP ソケット・TLS 暗号処理・OS 時刻・`tracing` 出力（`port` 境界の裏側、adaptor 結合試験で受け持つ）。
- ④ 薄い委譲・型配線: バンドル `fraktor-remote` のファクトリ配線。

---

## 2. 中心設計（Artery 状態機械・ロック・`Arc` 規則）

### 2.1 Artery 3 レーン構造と sans-IO パイプライン

原典 `ArteryTransport.scala:816-890,1035-1037` は各リモートノードへの `Association` ごとに 3 本のストリーム（`ControlStreamId = 1`・`OrdinaryStreamId = 2`・`LargeStreamId = 3`）を持つ。

- **Control レーン（`streamId = 1`）**: `HandshakeReq`/`HandshakeRsp`・`SystemMessageEnvelope`/`Ack`・`Quarantined`・`CompressionTableAdvertisement`/`Ack`・`ArteryHeartbeat`/`Rsp`・`Flush`/`FlushAck` を運ぶ。一般メッセージの背圧でシステムメッセージやハートビートが詰まらないよう独立させる。
- **Ordinary レーン（`streamId = 2`）**: 通常の `tell` メッセージ。`maximum-frame-size = 256 KiB`（`reference.conf:886`）。
- **Large レーン（`streamId = 3`）**: 大きなペイロード専用レーン。
- **sans-IO 駆動**: `fraktor-remote-kernel` 内の `AssociationEngine` は「入力バイト列／送信要求／タイマ tick」を受け取り、「出力バイト列／ローカル `ActorRef` への配送指示／タイマ予約／クォランティンイベント」を返す純粋寄りの状態機械として実装する。`std::net` や `tokio::net`（あるいは `fraktor-stream` TCP/TLS）はこの `RemoteTransportPort` を駆動するだけにする。これにより、OS ソケットなしで全状態遷移を Quint MBT で決定的に再生できる。

### 2.2 ロック・`Arc`・循環参照防止

- 閉区間ロックは `fraktor-actor-port` の `LockFactory`/`RawLock` 上に `fraktor-remote-kernel` の `kernel/sync/lock_cell.rs`（`LockCell::with`）を置く（`stream-port-plan.md` §2.15 L1 方式と同一）。
- `RemoteTransportPort` への送信コールバック・`ActorRef::tell`・`Drop` は**必ずロック外**で実行し、`syn-check` の `lock-callback` 規則を 0 違反で保つ。
- `RemoteActorRef` は `Weak` 経由で `RemoteTransport` を参照し、終了時に `Weak::upgrade().is_none()` を回帰テストで検証して `Arc` 循環参照を防ぐ。

---

## 3. 確定した 4 判断点（オーナー承認・オーナー裁定＋一次根拠比較表）

以下 4 点は、オーナー承認（2026-12-10 23:33 JST）およびオーナー裁定によりすべて確定した。一次根拠（原典 `file:line`・ケース件数・互換影響・外部依存増減）と比較表を記録する。

| 判断点 | 確定案 | 承認・裁定の根拠 | 決定の要点 |
|---|---|---|---|
| **判断点 1** | **案 1A 確定** | オーナー承認：オーナー承認（2026-12-10 23:33 JST） | Artery TCP/TLS 主軸（118/461）を移植対象。Classic Netty（27/129）・Artery Aeron（5/9）は後回し（`RemoteTransportPort` で将来 adaptor 追加余地維持）。JVM 固有 7 ファイル・30 ケースは条件付き除外（12/06 原則・代替試験付き、段 0 で承認根拠 と代替試験を `ledger/nodes.yaml` に記録） |
| **判断点 2** | **案 2A 確定** | オーナー裁定 | 外部依存ゼロ・`no_std` の軽量エンコーダ（`prost` 不使用・Lean 4 証明対象）で Artery 28B ヘッダ＋Protobuf wire format 完全互換（fraktor 間＆Pekko JVM 双方互換） |
| **判断点 3** | **案 3A 確定** | オーナー裁定 | multi-jvm は 2 層ハイブリッド（標準は同一プロセス複数 `ActorSystem`＋`SimulatedNetwork`＋`FRAKTOR_TEST_TIME_FACTOR`、`SIGKILL`・ポート再バインド系 3〜4 Spec のみ実子プロセス起動） |
| **判断点 4** | **段 0 → 段 1〜3 構成承認** | オーナー裁定 | 今着手可は **段 0**（未登録 47 ノード `unported` 同期＋依存表予約）および **段 1A**（順方向仕様鎖・クリーンルーム Quint・製品コードなし）まで。製品コード実装（段 1B〜）は段 1A の検証鎖が揃った段階で数を添えてオーナー承認経由でオーナー承認を得て着手 |

### 3.1 判断点 1：Artery TCP/TLS 主軸 vs Aeron / Classic Netty（案 1A 確定）

- **一次根拠**:
  - `remote/src/main/resources/reference.conf:303`: `Classic remoting is deprecated, use artery.`
  - `remote/src/main/resources/reference.conf:784-790`: `pekko.remote.artery.enabled = on`、`transport = tcp`（`aeron-udp`, `tcp`, `tls-tcp` から選択、既定は `tcp`）。
  - `RemoteActorRefProvider.scala:260-305`: `checkNettyOnClassPath`（L288-295）および `checkAeronOnClassPath`（L297-302）により、Pekko v2.0.0 でも Netty と Aeron はともに optional classpath 依存。
- **条件付き除外（オーナー承認：オーナー承認、12/06 原則・代替試験付き）の対象 7 ファイル・30 ケース**:
  - `AllowJavaSerializationOffSpec`（3）、`DaemonMsgCreateSerializerAllowJavaSerializationSpec`（8）、`ScalaPbSerializationSpec`（4）、`JFRRemotingFlightRecorderSpec`（2）、`RemotingFlightRecorderSpec`（1）、`DirectMemorySpec`（2）、`InstrumentationPointsSpec`（10）。
  - 段 0 の `ledger/nodes.yaml` 同期時に、承認根拠（オーナー承認）と [棚卸し §5](remote-inventory-v2.0.0.md#5-jvm--netty--aeron--java-serialization-固有領域の扱いオーナー-1206-原則-3-列整理2026-12-10-2333-jst-確定) の代替試験の紐付けを必ず記録する。

| 選択肢 | 対象 Spec / ケース数 | Pekko v2.0.0 互換への影響 | 外部依存増減 | 採否・評価 |
|---|---|---|---|---|
| **案 1A（確定・オーナー承認`）: Artery TCP/TLS を主軸実装、Aeron（5/9）と Classic Netty（27/129）は後回し、JVM 固有（7/30）は条件付き除外** | 移植対象 118 ファイル / 461 ケース（後回し 32/138、条件付き除外 7/30） | **既定動作は 100% 互換**（Pekko v2.0.0 の既定トランスポートが Artery TCP）。Classic 設定明示時のみ未対応 | 外部依存増なし（Netty/Aeron バインディング不要） | **採用**。`RemoteTransportPort` の sans-IO 境界で将来の別 adaptor 追加余地を維持 |
| 案 1B（不採用）: Artery TCP/TLS＋Classic TCP も独自実装（Netty なし） | 実装対象 145 ファイル / 590 ケース | deprecated の Classic 互換も維持 | `WireFormats.proto` の Classic 部＋`EndpointManager` 状態機械の二重保守コスト大 | 不採用（Pekko v2.0.0 自体が非推奨であり保守対効果が低い） |
| 案 1C（不採用）: Aeron も同時実装（C/Rust Aeron クライアント導入） | 実装対象 123 ファイル / 470 ケース | `aeron-udp` も互換 | C++ MediaDriver / FFI 依存が増え、外部依存最小化・`no_std` 方針と衝突 | 不採用（必要時に別 crate `fraktor-remote-adaptor-aeron` として分離） |

### 3.2 判断点 2：ワイヤフォーマット（Artery フレーム・Protobuf `WireFormats`）の互換範囲（案 2A 確定）

- **一次根拠**:
  - TCP フレーミング: `artery/tcp/TcpFraming.scala:41-70`（4B magic `PEKK`/`AKKA`＋1B `streamId`＋4B LE `frameLength`）。
  - Artery エンベロープ固定ヘッダ: `artery/EnvelopeBufferPool.scala:102-116`（28 バイト固定ヘッダ＋メタデータ/リテラル部）。
  - Protobuf 4 定義: `remote/src/main/protobuf/{ArteryControlFormats,ContainerFormats,SystemMessageFormats,WireFormats}.proto`（計 494 行・48 messages）。関連 Spec: `WireFormats / Serialization / Protobuf` 11 ファイル・70 ケース（うち条件付き除外 3 ファイル・15 ケースを除く 8 ファイル・55 ケース）。

| 選択肢 | 対象 Spec / ケース数 | Pekko JVM との異種間相互接続 | 外部依存増減 | 採否・評価 |
|---|---|---|---|---|
| **案 2A（確定・オーナー裁定）: 外部依存ゼロ・`no_std` 軽量エンコーダで Artery 28B ヘッダ＋Protobuf wire format 完全互換（`prost` 不使用）** | 8 ファイル / 55 ケース＋Artery Core 全件 | **fraktor 同士・Pekko JVM 双方とワイヤ互換**（`PEKK` magic＋28B ヘッダ＋Protobuf wire tag 準拠） | **外部依存ゼロ（`no_std`）**。`prost` / `prost-build` / `protoc` 不要、Lean 4 証明対象に組み込める | **採用**。外部依存最小化・`no_std`・Lean 4 証明・異種間互換を同時達成 |
| 案 2B（不採用）: `prost` クレート導入で `.proto` 自動生成 | 同上 | 異種間互換あり | `prost`＋`prost-build`（＋ビルド時 `protoc`）の外部依存増加 | 不採用（外部依存最小化方針に反する） |
| 案 2C（不採用）: fraktor 独自ワイヤフォーマット（Pekko 非互換） | 独自テストのみ（原典 `EnvelopeBufferSpec`・`ProtobufSerializerSpec` 等の互換崩れ） | Pekko JVM とは接続不可 | 依存ゼロ | 不採用（Pekko v2.0.0 互換原則および原典 Spec 移植条件に反する） |

### 3.3 判断点 3：`remote-tests`（multi-jvm）の Rust 側試験ハーネス方針（案 3A 確定）

- **一次根拠**:
  - `remote-tests/src/multi-jvm`: **35 ファイル・58 静的ケース**（うち Aeron 4/8・Classic 4/4・`DirectMemorySpec` 1/2 を除く Artery/共通系は **26 ファイル・44 ケース**）。
  - `remote-tests/src/test`: **5 ファイル・36 静的ケース**（`BarrierSpec` 31、`ControllerSpec` 3、`ArteryFailedToBindSpec` 1、`RemotingFailedToBindSpec` 1、`STMultiNodeSpec` 0）。
  - 原典は `multi-node-testkit`（`TestConductor`＋`Barrier`）でノードごとに別 JVM を起動し、ブラックホール・スロットル・強制終了（`exit(node, 0)`）を注入する。

| 選択肢 | 対象 Spec / ケース数 | 再現できる障害・互換性 | 実行速度・CI 負荷 | 採否・評価 |
|---|---|---|---|---|
| **案 3A（確定・オーナー裁定）: 2 層ハイブリッド（標準は同一プロセス複数 `ActorSystem`＋`SimulatedNetwork`＋`FRAKTOR_TEST_TIME_FACTOR`、`SIGKILL`・ポート再バインド系 3〜4 Spec のみ実子プロセス起動）** | multi-jvm 26 ファイル / 44 ケース＋`remote-tests/test` 4 ファイル / 35 ケース | 分断・遅延・ドロップ・並べ替え・クォランティンは同一プロセスで決定的に再現（`FRAKTOR_TEST_TIME_FACTOR` 対応・フレーク最小）。OS プロセス強制終了（`SIGKILL`）・ポート再バインド系（3〜4 Spec）のみ実子プロセス起動で検証 | 同一プロセス部は数秒で完了・`no_std`/MBT と親和性高。子プロセス部は最小限に限定 | **採用**。CI 負荷と再現性の両立 |
| 案 3B（不採用）: 全 26 Spec を別 OS プロセス（`std::process::Command`）で起動 | 同上 | 原典 multi-jvm に最も近い | ポート競合・プロセス起動遅延・CI 実行時間増・フレーク増 | 不採用（CI 上限リスク大） |
| 案 3C（不採用）: 同一プロセスのみ（子プロセスなし） | 同上 | プロセス強制終了時の TCP RST / FIN 挙動が近似に留まる | 最速 | 不採用（強制終了系に穴が残る） |

### 3.4 判断点 4：`#1759`（Serialization）・`#1900`（stream 段 10）・`#1756`〜`#1758`（IO）・`#1881` との着手順・並行可能範囲（段 0 → 段 1〜3 構成承認）

- **一次根拠**:
  - [棚卸し §4](remote-inventory-v2.0.0.md#4-remotesrcmain99-ファイルの依存関係棚卸し) の機械走査結果:
    - `serialization`（`#1759`）: 11 ファイル / 49 行（`MessageSerializer.scala:41`、`artery/Codecs.scala:43`、`serialization/ArteryMessageSerializer.scala:29`）
    - `stream`（`#1900`）: 18 ファイル / 137 行（`artery/ArteryTransport.scala:60,816-890`、`artery/tcp/ArteryTcpTransport.scala:138,191`、`artery/tcp/TcpFraming.scala:78`）
    - `io`（`#1756`〜`#1758`）: `ByteString` は移植済み。`IO(Tcp)` は stream TCP 経由で使用
    - `ClassicActorSystemProvider`（`#1881`）: 5 ファイル / 9 行（`AddressUidExtension.scala:18` 等）

| フェーズ / 段 | `#1759` Serialization | `#1900` stream 段 10（TCP/TLS） | `#1881` Provider | 着手ゲート（オーナー裁定） |
|---|---|---|---|---|
| **段 0（台帳同期＋依存表予約）** | 不要 | 不要 | 不要 | **今すぐ着手可**（未登録 47 ノード `unported` 同期・条件付き除外 7 件へ承認根拠＋代替試験記録・依存表予約） |
| **段 1A（Framing・Envelope・Handshake 順方向仕様鎖・クリーンルーム Quint・製品コードなし）** | 不要 | 不要 | 不要 | **今すぐ着手可**（段 0 と並行・連続可） |
| **段 1B〜（製品コード実装：Framing・Envelope・Handshake 核）** | 不要（`RemoteSerializerPort` 抽象＋スタブ） | 不要（sans-IO `RemoteTransportPort`＋偽 port） | 不要 | **段 1A の検証鎖が揃った段階で数を添えてオーナー承認経由でオーナー承認を得てから着手** |
| **段 2（Association・Quarantine・SystemMessageDelivery）** | 不要（制御メッセージの最小 wire 表現のみ） | 不要（偽 port） | 不要 | 段 1B 承認・完了後（`#1759`・`#1900` と並行可） |
| **段 3（PhiAccrual / Deadline FailureDetector・RemoteWatcher）** | 不要 | 不要 | 不要 | 段 2 完了後（`#1759`・`#1900` と並行可） |
| **段 4（Serialization 連携・WireFormats・Protobuf・RemoteInstruments）** | **必須（`#1759` 完了後）** | 不要 | 任意 | `#1759` 完了後 |
| **段 5（Artery TCP/TLS 実配線・`adaptor-std`/`-tokio`・バンドル）** | 段 4 経由 | **接続点（`#1900` 段 10B の TCP/TLS 試行結果と `TlsEnginePort` 方針を統一）** | 任意 | `#1900` 試行結果確定後 |
| **段 6（Compression Table・HeavyHitters）** | 段 4 経由 | 不要 | 不要 | 段 4 完了後に段 5 と並行可 |
| **段 7（`RemoteActorRefProvider`・`RemoteDeployment`・`RemoteRouter`・`Untrusted`）** | 段 4 経由 | 段 5 経由 | **推奨（`#1881`）** | 段 5 完了後 |
| **段 8（`remote-tests` multi-node 統合・`fraktor-remote-testkit`）** | 段 4〜7 完了後 | 段 5 完了後 | 推奨 | 段 7 完了後 |

- **確定着手順**: 今すぐ **段 0** と **段 1A**（仕様鎖・Quint のみ、製品コードなし）に着手する。段 1A が揃った時点でケース数・定理数・Apalache 実測値を添えてオーナー承認経由でオーナー承認を得てから **段 1B → 段 2 → 段 3** の製品コード実装へ進む。段 5 の TCP/TLS 実装は `#1900` 段 10B の一次実測（`std::net` vs `tokio::net`、`rustls` 検証）の結果をそのまま共有し、二重試行を避ける。

### 段 2 と段 5 の受け入れ条件（#2348）

- 通常の世代交代後に旧 UID の HandshakeRsp が遅れて届いた場合、Pekko での登録結果とその後の通常配送は未確認。段 2 で登録表の遷移を照合し、段 5 で TCP/TLS の実接続にこの到着順が生じるかを確かめる。隔離を伴う場合は #2569 の受け入れ条件 1 で、隔離済み UID の HandshakeReq と遅延した旧 UID の HandshakeRsp の両方を原典で観測する。
- 段 2 では受信経路を association registry に接続し、接続に対応する相手と登録済み UID の所有者を配送前に照合する。別アドレスの相手がローカルと同じ数値 UID を提示する場合、同じ相手が同じ UID を再登録する場合、登録済み UID を別の remote association が提示する場合を別々に試す。衝突時は既存の association を保持し、衝突した側からの通常配送を止める。`Association.scala:1184-1204`、`ArteryTransport.scala:784-798`。隔離済み UID の扱いは #2569 で追う。
- 段 5 では TCP/TLS の両方で、未知レーンのヘッダだけで EOF、本体途中で EOF、完全フレームの到着を区別する。EOF を実ソケットから入力境界に伝え、同じ読み取りに残った完全なフレームが受信順にすべて配送されることも試す。段 2 の受信元と UID の照合を実ソケットから確かめる。`TcpFraming.scala:104-140`、`ArteryTcpTransport.scala:337-345`、`ByteStringParser.scala:82-105`。

---

## 4. 順方向仕様鎖（SRS → EARS → Gherkin → Quint → MBT → Lean 4 → Spec 移植）

### 4.1 台帳単一正本と順方向鎖の接続

- `ledger/nodes.yaml` を単一親正本とし、段 0 で未登録 47 ノード（`remote/src/test` 12 件＋`remote-tests/src/multi-jvm` 35 件）を追加同期する。
- 領域ごとに `specs/requirements/remote_<domain>/{srs.yaml,ears.yaml,scenarios.feature,links.yaml,pekko-snapshot.json}` を配置し、`links.yaml` の `source_cases` が `ledger/nodes.yaml` のノード ID とケース名を直接参照する（`ledger/nodes.yaml` に Quint 列は足さない）。
- 各 EARS には原典 Pekko v2.0.0 の `file:line` を必須で付記し、原典に無い振る舞いは要求にしない。

### 4.2 クリーンルーム Quint 仕様設計（Rust 固有異常遷移 3 観点＋リモート固有 3 境界）

置き場は `crates/remote/kernel/specs/`。各 `.qnt` は Apalache 検証 48 秒上限（CI 目安 60 秒の 80%）以内に収まるよう状態空間を設計し、**Rust 固有異常遷移 3 観点（2026-12-10 承認）** および **リモート固有 3 境界（不正フレーム・上限超過・旧 UID 遅延パケット）** を遷移・不変条件・負の対照（`bug*Test` / `mutantStep`）へ必ず組み込む。

| `.qnt` 仕様 | 担当段 | ① `pop` 後〜完了前（`in-flight` / `deferred`） | ② 未実行 `Drop`（切断・shutdown・cancel） | ③ コールバック再入 | リモート固有 3 境界（不正フレーム・上限超過・旧 UID 遅延パケット） |
|---|---|---|---|---|---|
| `remote_framing.qnt` | 段 1 | 分割チャンク受信途中（header 読了〜body 完了前）で次フレームを混ぜない | 接続切断・stage 破棄時に途中フレームとプールバッファを 1 回だけ解放 | フレーム放出コールバック内の再入読み出しを禁止 | 設定外の magic は magic 読了時、負数長とレーンの最大長超過は長さ欄の読了時に拒否する。未知の `streamId` はヘッダで保持し、最初の完全なフレームを振り分ける時点で拒否する。長さ 0 は空フレームとして受理する。 |
| `remote_handshake.qnt` | 段 1〜2 | `HandshakeReq` 送出済み・`HandshakeRsp` 待ち（`in-flight`）の間は通常メッセージを流さない | ハンドシェイク未完了のまま shutdown/timeout したら保留バッファを破棄し再送タイマを解放 | `HandshakeRsp` 受信コールバックから再入で重複 `HandshakeReq` を積まない | 宛先アドレス不一致・タイムアウト超過・再起動後の旧 UID からの遅延 `HandshakeRsp` を拒否 |
| `remote_quarantine.qnt` | 段 2 | クォランティン遷移中（`Quarantined` 通知送出中）に通常メッセージをすり抜けさせない | 隔離済み `Association` のアイドル停止・`Drop` 時に隔離 UID 記録を `remove-quarantined-association-after` まで保持 | 隔離通知イベントのリスナから同一アドレスへ再送信してもゲートを突破しない | **旧 UID の遅延パケット（制御・通常・大メッセージ）を `InboundQuarantineCheck` で必ず破棄**し、新 incarnation の UID と混同しない |
| `remote_system_message.qnt` | 段 2 | `SeqNo` 採番・送出済みで `Ack` 未到達（`in-flight`）のメッセージを再送キューに保持 | 切断・クォランティン時に未 `Ack` キューを破棄し `Drop` 漏れを起こさない | `Ack` 受信処理中に再送トリガが再入して順序を逆転させない | 送信キュー上限（`system-message-buffer-size`）超過で必ずクォランティンへ遷移；重複/範囲外 `SeqNo` を安全に無視 |
| `remote_failure_detector.qnt` | 段 3 | ハートビート送信済み・応答待ち（`in-flight`）の経過時間計算 | `RemoteWatcher` 停止・監視対象解除時に未送信ハートビートとタイマを解放 | 監視通知（`AddressTerminated`）処理中の再 `watch`/`unwatch` 再入を整合させる | 時刻巻き戻り・極端な遅延間隔・標本ウィンドウ上限（`maxSampleSize`）超過でのオーバーフロー/飽和を防止 |
| `remote_compression.qnt` | 段 6 | 圧縮テーブル広告送出済み・`Ack` 待ち（`in-flight`）の間も、広告側で `advertisementInProgress` 版数のフレームが `Ack` より先に届いたら `nextTable` を `activeTable` へ昇格して復号する（`InboundCompressions.scala:444-451`） | 切断・ハンドシェイク再実行時に進行中の圧縮テーブルと広告状態を破棄（`HandshakeShouldDropCompressionTableSpec`） | テーブル切替コールバック中の圧縮参照が新旧バージョンを混在させない | 未保持テーブルバージョン（`activeTable`・保持済み `oldTables` 最大 3 世代・広告中 `advertisementInProgress`［昇格後復号］は受理、`127 → 0` の循環折り返しは正常更新として許可）・範囲外圧縮インデックス・旧 UID からの遅延圧縮フレームを拒否 |

### 4.3 1:1 MBT と負の対照

- 各 `.qnt` につき `mbt-replays/remote-<x>.json`（`role: positive`）と `mbt-replays/remote-<x>-negative.json`（`role: negative`）を 1:1 で登録する。
- 試験は `crates/remote/kernel/tests/<x>_mbt_test.rs` に置き、偽の `RemoteTransportPort` / `RemoteTimerPort` 上で実状態機械を駆動してトレースを再生する（形骸化した手書き smoke MBT は禁止）。
- 壊した実装（例: クォランティン済み旧 UID を通す、`maximumFrameSize` 超過を通す、`Ack` 前にキューを消す）で負の対照が確実に失敗することを同一 PR で実証する。

### 4.4 Lean 4 証明（`sorry 0`）

- 対象は §1.2 の `fraktor-remote-kernel-domain` 全 8 モジュール。
- Charon / Aeneas で `tools/lean/` へ翻訳し、段ごとの実装 PR 内で定理を `sorry 0` で証明する。ローカル検証は `heavy-queue run --kind lean -- tools/lean/scripts/build.sh` で実行する。

---

## 5. 段階実装計画と最初の 1 本目（最小垂直スライス）

### 5.1 最初に通す 1 本目（最小垂直スライス）

段 1 で最初に通す原典 Spec ケースを次の 2 本とする（どちらも `no_std` 核＋偽 port だけで完結し、`#1759`・`#1900` に依存しない）：

1. **フレーミング最小 1 本**: `remote/src/test/scala/org/apache/pekko/remote/artery/tcp/TcpFramingSpec.scala:69-73`（`TcpFraming stage must grab streamId from connection header`）
   - 設定可能な 4 バイト `tcp-magic`（既定 `["PEKK", "AKKA"]`、送信先頭値・受信配列全許可）＋`streamId = 2`（1 バイト）＋4 バイト LE 長＋5 バイト payload を投入し、`streamId == 2` のフレームが切り出されること。設定済み `acceptedMagic` 外の magic・不正 `streamId`・上限超過長の拒否およびカスタム `tcp-magic` 受理は `remote_framing.qnt`＋MBT＋`domain::framing` Lean 4 定理で同時に保証する。
2. **ハンドシェイク最小 1 本**: `remote/src/test/scala/org/apache/pekko/remote/artery/OutboundHandshakeSpec.scala:64-72`（`OutboundHandshake stage must send HandshakeReq when first pulled`）
   - 偽の `RemoteTransportPort` 上で初回 pull 時に `HandshakeReq(addressA, addressB.address)` が 1 件送出されること。`HandshakeRsp` 前の通常メッセージ抑止と旧 UID 遅延応答の拒否は `remote_handshake.qnt`＋MBT＋`domain::handshake` Lean 4 定理で同時に保証する。

### 5.2 段階分割表（全 157 Spec・629 静的ケースの 100% 割当）

| 段 | 範囲・主な成果物 | Spec ファイル / 静的ケース | うち `ledger_scala_cases` 未確認 | 外部依存・先行段 |
|---|---|---:|---:|---|
| **段 0** | `ledger/nodes.yaml` へ未登録 47 ノードを `unported` で同期・条件付き除外 7 件へ承認根拠（オーナー承認）と代替試験の紐付けを記録、`scripts/check_crate_dependencies.py` へ `fraktor-remote-*` 予約登録 | — | — | なし（**今着手可**、`#1846` パーサ拡張は継続連携） |
| **段 1** | **最初の 1 本目（段 1A：順方向仕様鎖・クリーンルーム Quint・製品コードなし［今着手可］→ 段 1B：オーナー承認後に製品コード実装）**：`fraktor-remote-kernel-domain`・`fraktor-remote-port`・`fraktor-remote-kernel`・`fraktor-remote-testkit`（最小）作成。Framing・EnvelopeBuffer・Handshake 基本・ArterySettings・`ImmutableLongMap`・`LruBoundedCache`・`SendQueue`・`RestartCounter`・`SystemUid`（`remote_framing.qnt`・`remote_handshake.qnt`＋Lean 4＋MBT） | **10 / 68** | 2 / 14 | 段 0（段 1A は今着手可、段 1B は段 1A 完了後のオーナー承認後。`#1759`・`#1900` 不要） |
| **段 2** | Association 状態機械・Handshake 異常系（重複/拒否/失敗/リトライ）・Quarantine（`HarmlessQuarantine`・`InboundQuarantineCheck`・`Flush`・`IdleShutdown`）・`SystemMessageDelivery` / `Acker`・`LargeMessagesStream`（`remote_quarantine.qnt`・`remote_system_message.qnt`＋Lean 4＋MBT） | **18 / 48** | 5 / 20 | 段 1 |
| **段 3** | `PhiAccrualFailureDetector`・`DeadlineFailureDetector`・`FailureDetectorRegistry`・`RemoteWatcher`・`RemoteDeathWatch`・`ReliableDeliverySupervisor`（`remote_failure_detector.qnt`＋Lean 4＋MBT） | **6 / 37** | 1 / 3 | 段 2 |
| **段 4** | Serialization 連携・`MessageSerializer`・`ArteryMessageSerializer`・`MiscMessageSerializer`・`SystemMessageSerialization`・`MessageContainerSerializer`・`ProtobufSerializer`・`NestedPayloadDepth`・`DaemonMsgCreateSerializerAllowList`・`RemoteInstruments` / `MetadataCarrying` | **16 / 75** | 9 / 43 | 段 1、`#1759`（Serialization） |
| **段 5** | Artery TCP/TLS 実配線：`fraktor-remote-adaptor-std`・`fraktor-remote-adaptor-tokio`・バンドル `fraktor-remote` 作成。`TcpTransport`・`TlsTcp`・`NonTlsWarning`・`ArteryFailedToBind`・TLS 証明書/設定検証 | **13 / 42** | 5 / 22 | 段 2、`#1900` 段 10B（TCP/TLS 試行結果） |
| **段 6** | Artery Compression：`CompressionTable`・`HeavyHitters`・`CountMinSketch`・`OutboundCompression`・`HandshakeShouldDropCompressionTable`・`CompressionIntegration`（`remote_compression.qnt`＋Lean 4＋MBT） | **5 / 27** | 1 / 8 | 段 4（段 5 と並行可） |
| **段 7** | `RemoteActorRefProvider`・`RemoteActorRef`・`RemoteActorSelection`・`RemoteConnection`・`RemoteSendConsistency`・`RemoteDeployment`・`RemoteDeployer`・`RemoteRouter`・`Untrusted`・`RemoteConfig`・`RemoteFeatures` | **21 / 86** | 12 / 38 | 段 3〜6（`#1881` 推奨） |
| **段 8** | `remote-tests` multi-node 統合（`fraktor-remote-testkit` ハーネス＋`SurviveNetworkPartition`・`RemoteRestartedQuarantined`・`RemoteNodeDeathWatch`・`PiercingShouldKeepQuarantine`・`LookupRemoteActor`・`NewRemoteActor`・`RemoteRoundRobin` 等 29 Spec） | **29 / 78** | 14 / 59 | 段 7 |
| **後回し（Aeron）** | Artery Aeron（判断点 1 案 1A 確定・`RemoteTransportPort` で将来 adaptor 追加余地維持：`AeronSinkSpec` 1・multi-jvm 4） | **5 / 9** | 3 / 5 | 後回し |
| **後回し（Classic）** | Classic Remoting / Netty（判断点 1 案 1A 確定：`remote/test` 22・`remote-tests/test` 1・multi-jvm 4） | **27 / 129** | 9 / 59 | 後回し |
| **条件付き除外（JVM 固有）** | JVM / JFR / Java 直列化 / ScalaPB / DirectMemory / OTel 計装点（[棚卸し §5](remote-inventory-v2.0.0.md#5-jvm--netty--aeron--java-serialization-固有領域の扱いオーナー-1206-原則-3-列整理2026-12-10-2333-jst-確定)） | **7 / 30** | 5 / 21 | 条件付き除外確定（オーナー承認`、段 0 で承認根拠と代替試験を台帳へ記録） |
| **合計** | **全量一致（移植対象 118 / 461 ＋ 後回し 32 / 138 ＋ 条件付き除外 7 / 30）** | **157 / 629** | **66 / 292** | — |

### 5.3 各段の入口条件と完了条件

- **入口条件**: (a) 先行段および外部依存 Issue の完了、(b) 対象領域の SRS・EARS・Gherkin・クリーンルーム `.qnt`（Apalache 48s 以内・異常遷移 3 観点＋リモート 3 境界・`links.yaml` 穴 0）・`mbt-replays/*.json`（`selection_tracking_issue` 付き）が揃っていること。
- **完了条件**: (a) 対象原典 Spec が RED 先行で移植され全件 GREEN（またはオーナー承認済み除外）、(b) `selection_tracking_issue` 解除済み・実経路 MBT＋負の対照通過、(c) `fraktor-remote-kernel-domain` の対象定理が Lean 4 `sorry 0` で通過、(d) `check_crate_dependencies.py`・`syn-check`（`allow` 0）・`FRAKTOR_TEST_TIME_FACTOR=2.0` 全通過。
- **子 Issue 分割**: 確定した 4 判断点に基づき、まず **段 0** および **段 1A**（製品コードなし）を `#2348` の GitHub Sub-issue として起票し着手する。製品コード実装（段 1B〜段 8）は、段 1A の検証鎖が揃った段階で数を添えてオーナー承認経由でオーナー承認を得てから順次起票・着手する。
