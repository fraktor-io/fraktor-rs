# kernel モジュールの公開範囲（#1203）

[English](issue-1203-kernel-module-visibility.md) | 日本語

[#1203](https://github.com/fraktor-io/fraktor-rs/issues/1203) は、起票時点で他クレートの製品コードから使われていなかった `pub` の kernel モジュール 29 個を挙げ、それぞれに 1 つの決定を求めている。このページはその決定を記録する。起票後に使われ始めたモジュールがあるため、利用箇所は `c38fcf2ff4` で数え直した。

次のどれかに当てはまるモジュールは公開とし、それ以外は内部とする。

- 他クレートの製品コード、例、fuzz ワークスペース、CodSpeed ワークスペースのどれかが使う。
- 別のモジュールの公開シグネチャに、そのモジュールの型が現れる。
- Apache Pekko v2.0.0 の公開 API に対応する。そうした型を内部にすると公開 API の差異になり、オーナーの承認が要る。

## 決定

| モジュール | 決定 | 理由 |
| --- | --- | --- |
| `fraktor_actor_kernel::kernel::collections` | 公開 | `fraktor-remote-kernel` が製品コードで `frequency_sketch` と `wildcard_index` を使う。サブモジュールは下の表で決める。 |
| `fraktor_actor_kernel::kernel::io` | 公開 | 非同期 DNS 拡張が利用者とやり取りするレコードと設定の型（公開オブジェクト `DnsProtocol.scala:39`）。 |
| `fraktor_actor_kernel::kernel::execution_context` | 公開 | `fraktor-persistence-adaptor-std` がファイル処理の直列化に使う。 |
| `fraktor_stream_kernel::kernel::flow_control` | 公開 | キルスイッチなど、動作中のストリームを外から制御する演算子。remote kernel も使う。 |
| `fraktor_stream_kernel::kernel::substream` | 公開 | `SubSink` と `SubSource` が公開の型別名 `FlattenSubSource` と `EagerInnerSink` に現れる。 |
| `fraktor_stream_kernel::kernel::stream_ref` | 内部 | ストリーム参照のステージ状態とプロトコル。公開シグネチャにも他クレートにも現れず、Pekko も `@InternalApi` とする（`SourceRefImpl.scala:31-47`、`StreamRefsProtocol.scala:21-46`）。 |
| `fraktor_stream_kernel::kernel::hub` | 公開 | `BroadcastHub`、`MergeHub`、`PartitionHub` の演算子。remote kernel も使う。 |
| `fraktor_stream_kernel::kernel::buffer` | 内部 | 演算子が内部で使うリングバッファ。公開シグネチャに現れず、Pekko も `@InternalApi` とする（`Buffers.scala:23-25,54-56,153-155`）。 |
| `fraktor_stream_kernel::kernel::stage_actor` | 公開 | 利用者のステージが取得するステージアクター。`fraktor-stream-typed-kernel` と 2 つの例が使う。 |
| `fraktor_stream_kernel::kernel::fusing` | 公開 | 利用者向けの 2 つの例が、独自ステージとアイランドの組み立てに使う。 |
| `fraktor_stream_kernel::kernel::supervision` | 公開 | 利用者がストリームに渡す監督の判断。 |
| `fraktor_remote_kernel::kernel::quarantine` | 公開 | 2 つの例が隔離の扱いを示すのに使う。 |
| `fraktor_remote_kernel::kernel::handshake` | 公開 | `HandshakeSettings` は remote bundle の入力。5 つの例も使う。 |
| `fraktor_remote_kernel::kernel::reliable_delivery` | 対象なし | モジュールはもう存在しない（`92269ae30e` で削除）。 |
| `fraktor_remote_kernel::kernel::system_message` | 公開 | `ControlConnection`、`InboundMessage`、`RemoteAssociation` の公開シグネチャに型が現れる。 |
| `fraktor_remote_kernel::kernel::association` | 公開 | remote bundle が `AssociationRegistry` を作って返す。 |
| `fraktor_remote_kernel::kernel::envelope` | 公開 | fuzz と CodSpeed のワークスペース、5 つの例が使う。契約は `interface` のまま。 |
| `fraktor_remote_kernel::kernel::failure_detector` | 公開 | 利用者が障害検出器を選んで設定する。2 つの例がそうしている。 |
| `fraktor_remote_kernel::kernel::compression` | 公開 | 手で組み立てる接続の入力 `InboundSampling` を 5 つの例が使う。 |
| `fraktor_remote_kernel::kernel::connection` | 公開 | bundle を使わずに利用者がトランスポートへつなぐ接続。5 つの例がそうしている。 |
| `fraktor_remote_kernel::kernel::control` | 公開 | `UniqueAddress` と制御コーデック。bundle、fuzz、5 つの例が使う。契約は `interface` のまま。 |
| `fraktor_remote_kernel::kernel::framing` | 公開 | bundle と fuzz、CodSpeed がフレームデコーダーを使う。契約は `interface` のまま。 |
| `fraktor_remote_kernel::kernel::compress` | 内部 | `compression` の内側で使う count-min sketch と heavy hitters。公開シグネチャに現れず、Pekko も内部 API と記す（`TopHeavyHitters.scala:22`、`CountMinSketch.java:21`）。 |
| `fraktor_remote_kernel::kernel::control_junction` | 公開 | `RemoteAssociation` が公開メソッドで型を返す。 |
| `fraktor_remote_kernel::kernel::shutdown` | 公開 | 例が `ArteryTransportShutdown` でトランスポートを停止する。 |
| `fraktor_remote_kernel::kernel::flush` | 公開 | `FlushedAssociation` は公開トレイト `TransportAssociation` のスーパートレイト。 |
| `fraktor_remote_kernel::kernel::large_message` | 公開 | `RemoteAssociation::set_router` が `LargeMessageRouter` を受け取り、`send_routed` が `LargeMessageError` を返す。 |
| `fraktor_remote_kernel::kernel::queue_distribution` | 公開 | 例がアクターセレクションの振り分けに使う。 |
| `fraktor_remote_kernel::kernel::event_log` | 公開 | 診断の例が `RollingEventLog` を読む。 |

## `collections` のサブモジュール

Pekko のファイルは `actor/src/main/scala/org/apache/pekko/util/` にある。

| サブモジュール | 決定 | 理由 |
| --- | --- | --- |
| `frequency_sketch` | 公開 | `fraktor-remote-kernel` が使う（`compress/hit_counter.rs:22`）。 |
| `wildcard_index` | 公開 | `fraktor-remote-kernel` が使う（`large_message/large_message_router.rs:29`）。`WildcardIndexError` は `DeployError::Index` と `LargeMessageError::InvalidDestination` に現れる。 |
| `double_linked_list` | 内部（変更済み） | `@InternalApi private[pekko]`（`DoubleLinkedList.scala:22-27`）。 |
| `immutable_int_map` | 内部（変更済み） | `@InternalApi private[pekko]`（`ImmutableIntMap.scala:24-36`）。 |
| `recency_list` | 内部（未変更） | `@InternalApi`（`RecencyList.scala:40-46`）。 |
| `frequency_list` | 内部（未変更） | 内部 API（`FrequencyList.scala:54`）。 |
| `segmented_recency_list` | 内部（未変更） | 内部 API（`SegmentedRecencyList.scala:44`）。 |
| `index` | 公開 | Pekko の公開クラス（`Index.scala:27,205`）。 |
| `message_buffer` | 公開 | Pekko の公開クラス（`MessageBuffer.scala:24`）。 |
| `bounded_blocking_queue` | 公開 | Pekko の公開クラス（`BoundedBlockingQueue.scala:27`）。 |

`recency_list`、`frequency_list`、`segmented_recency_list` はまだ変更していない。これらの再生は凍結された `fixture` 登録である。再生をクレート内へ移すと `test` が変わるため、`xtask mbt-replay-policy` が同じ変更での `quint-connect` への移行を求める。`interface` の仕様も、その変更で `0.2.x` 形式の `boundary` に書き直す。

内部にしたモジュールは、kernel の製品コードからまだ呼ばれていない。Pekko のユーティリティの移植として残し、`#[expect(dead_code, reason = "...")]` を付けた。不要になった時点でビルドが失敗するので、外し忘れない。
