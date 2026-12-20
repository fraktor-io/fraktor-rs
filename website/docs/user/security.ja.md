# fraktor-rs を安全に使う

[English](security.md) | 日本語

このページでは、`fraktor-rs` のセキュリティ上の既定値、資源の上限、脆弱性の報告手順を説明します。各記述には、それを実装している型またはファイルの名前を書いています。

## リモート通信

リモート通信の既定は平文 TCP です。

- `TcpBindConfig::new`（`crates/fraktor-remote-adaptor-std/src/tcp/bind_config.rs`）は `TransportKind::ArteryTcp` を選び、`TokioBindConfig::new`（`crates/fraktor-remote-adaptor-tokio/src/bind_config.rs`）は `TokioTransportKind::ArteryTcp` を選びます。
- `StdTcpListener::bind`（`crates/fraktor-remote-adaptor-std/src/tcp/listener.rs`）または `TokioTcpListener::bind`（`crates/fraktor-remote-adaptor-tokio/src/tcp_listener.rs`）が、`requires_non_tls_warning()` が真のトランスポートをバインドすると、`RemoteFlightRecorderPort::transport_lifecycle`（`crates/fraktor-remote-port/src/flight_recorder_port.rs`）へ `non_tls_warning` のライフサイクルイベントを記録します。
- `TcpBindConfig::requires_non_tls_warning` と `TokioBindConfig::requires_non_tls_warning` は `TransportKind::is_tls`（`crates/fraktor-remote-adaptor-std/src/transport_kind.rs`）または `TokioTransportKind::is_tls`（`crates/fraktor-remote-adaptor-tokio/src/transport_kind.rs`）を呼びます。TLS として分類されるのは `ArteryTlsTcp` と `ClassicNettySsl` だけです。
- リモートアダプターはまだ TLS エンジンを配線していません。`ArteryTlsTcp` が変えるのは警告の分類だけで、`StdTcpListener` と `TokioTcpListener` は平文 TCP 接続を受け付けます。TLS が統合されるまで、リモート通信を信頼できないネットワークへ公開せず、リスナーはループバックか信頼できるネットワークに限定してください。

### `TlsEnginePort` で TLS エンジンを渡す方法

ストリーム層は TLS の境界を `TlsEnginePort`（`crates/fraktor-stream-port/src/tls/port.rs`、`fraktor_stream_port::tls::TlsEnginePort` として再公開）で定義しています。この trait は sans-IO です。

- `begin_handshake`・`wrap`・`unwrap` がハンドシェイクと変換を進めます。`wrap` と `unwrap` は `TlsEngineResult`（`crates/fraktor-stream-port/src/tls/result.rs`）を返し、`TlsEngineStatus`（`crates/fraktor-stream-port/src/tls/status.rs`）と `TlsHandshakeStatus`（`crates/fraktor-stream-port/src/tls/handshake_status.rs`）を使います。
- `handshake_status` はエンジンが次に必要とする処理を返します。
- `close_inbound`・`close_outbound`・`is_inbound_done`・`is_outbound_done` が終了処理を担当し、切り詰めを検出します。

エンジンを渡すには、`TlsEnginePort` を実装し、そのファクトリーを `TlsStage::new(closing, codec_factory)`（`crates/fraktor-stream-kernel/src/kernel/io/tls/tls_stage.rs`）へ渡します。ファクトリーは `Result<Box<dyn TlsEnginePort>, PortIoError>` を返し、マテリアライズごとに 1 回呼ばれます。ステージは利用者側の平文をトランスポート用のバイト列へ暗号化し、トランスポート側のバイト列を `TlsInbound`（`crates/fraktor-stream-kernel/src/kernel/io/tls/tls_inbound.rs`）へ復号します。平文は `SessionBytes(ByteString)`、トランスポートが `close_notify` なしで終わった場合は `SessionTruncated` です。終了時の振る舞いは `TlsClosing`（`crates/fraktor-stream-kernel/src/kernel/io/tls/tls_closing.rs`）の `EagerClose`・`IgnoreCancel`・`IgnoreComplete`・`IgnoreBoth` から選びます。

```rust
use fraktor_stream_kernel::kernel::io::tls::{TlsClosing, TlsStage};
use fraktor_stream_port::{tls::TlsEnginePort, PortIoError};

let stage = TlsStage::new(TlsClosing::EagerClose, || -> Result<Box<dyn TlsEnginePort>, PortIoError> {
  // MyEngine は fraktor_stream_port::tls::TlsEnginePort を実装します。
  Ok(Box::new(MyEngine::new()?))
});
```

製品クレートは `TlsEnginePort` の実装を同梱していません。利用者が、たとえば sans-IO の TLS ライブラリーの上にエンジンアダプターを用意します。`TlsStage` はストリームグラフで使えるもので、リモートの TCP アダプターにはまだ接続されていません。

## 信頼できない入力とファジング

信頼できないバイト列を読むパーサーとコーデックは、`fuzz/` の `cargo-fuzz` ターゲットでファジングしています。対象は[ファジングガイド](https://github.com/fraktor-io/fraktor-rs/blob/main/fuzz/README.ja.md)に書いています。

- `remote_envelope_decoder` は `fraktor_remote_kernel::kernel::envelope::EnvelopeDecoder` と `kernel::control::ControlCodec::decode` を検査します。
- `remote_control_protobuf` は `HandshakeReq`・`HandshakeRsp`・`UniqueAddress::decode`・`UniqueAddress::decode_address` を検査します。
- `remote_tcp_framing` は `fraktor_remote_kernel::kernel::framing::TcpFramingDecoder` を検査します。
- `actor_path_and_byte_string` は `ActorPath::from_string`（`crates/fraktor-actor-kernel/src/kernel/actor/actor_path.rs`）と `ByteString::{decode_string, decode_base64}` を検査します。
- `stream_json_framing` は `fraktor_stream_kernel::kernel::framing::JsonObjectParser`（`crates/fraktor-stream-kernel/src/kernel/framing/json_object_parser.rs`）を検査します。
- `stream_inflate` は `fraktor_stream_kernel::kernel::compression::InflateDecoderStep`（`crates/fraktor-stream-kernel/src/kernel/compression/inflate_decoder_step.rs`）を `fraktor_stream_adaptor_deflate::MinizInflater`（`crates/fraktor-stream-adaptor-deflate/src/miniz_inflater.rs`）で動かして検査します。

各ファズターゲットは、独自の入力サイズ上限を超える入力を捨てます。上限と、`JsonObjectParser` が `poll` のたびにオブジェクト長の上限を数え直すためチャンクをまたぐオブジェクトが上限より長くなりうることについては、ファジングガイドに書いています。

### 設定すべきサイズ上限

既定値に任せず、アプリケーションが受け付けるデータに合わせて上限を設定してください。

- **リモートフレームの上限。** `TcpBindConfig::with_frame_limits(max_frame_size, max_large_frame_size)`（`crates/fraktor-remote-adaptor-std/src/tcp/bind_config.rs`）と `TokioBindConfig::with_frame_limits`（`crates/fraktor-remote-adaptor-tokio/src/bind_config.rs`）の既定値は、通常フレーム 256 KiB、ラージレーン 2 MiB です。`StdTcpConnection`（`crates/fraktor-remote-adaptor-std/src/tcp/connection.rs`）と `TokioTcpConnection`（`crates/fraktor-remote-adaptor-tokio/src/tcp_connection.rs`）は上限を超えるフレームを `FrameTooLarge` で拒否します。アプリケーションが必要とする最大メッセージに合わせて上限を下げてください。
- **ストリームのフレーミング。** `Framing::delimiter(delimiter, maximum_frame_length, allow_truncation)` と `Framing::length_field(field_length, field_offset, maximum_frame_length, byte_order)`（`crates/fraktor-stream/src/dsl/framing.rs`）は `DelimiterFramingStage` と `LengthFieldFramingStage`（`crates/fraktor-stream-kernel/src/kernel/framing/`）を作り、`maximum_frame_length` より長いフレームで失敗します。`JsonFraming::object_scanner(maximum_object_length)`（`crates/fraktor-stream/src/dsl/json_framing.rs`）は `JsonObjectParser::new(maximum_object_length)`（`crates/fraktor-stream-kernel/src/kernel/framing/json_object_parser.rs`）を使います。`JsonObjectParser` は `poll` のたびに上限を数え直すため（ファジングガイド参照）、チャンクに分かれた信頼できない入力のメモリ上限をこの制限だけに頼らないでください。
- **伸張（decompression）。** `Compression::gzip_decompress(max_bytes_per_chunk)` と `Compression::inflate(max_bytes_per_chunk)` / `Compression::inflate_with_nowrap(max_bytes_per_chunk, nowrap)`（`crates/fraktor-stream/src/dsl/compression.rs`）は `max_bytes_per_chunk` を `InflateDecoderStep::gzip` と `InflateDecoderStep::deflate`（`crates/fraktor-stream-kernel/src/kernel/compression/inflate_decoder_step.rs`）へ渡します。既定値は定数 `Compression::MAX_BYTES_PER_CHUNK_DEFAULT`（64 KiB）です。zstd では `ZstdDecompressionSettings::with_max_bytes_per_chunk` と `with_window_log_max`（`crates/fraktor-stream-kernel/src/kernel/compression/zstd/zstd_decompression_settings.rs`）が `ZstdDecompressorStage`（`crates/fraktor-stream-kernel/src/kernel/compression/zstd/stages/zstd_decompressor_stage.rs`）を設定し、`Compression::zstd_decompress` または `Compression::zstd_decompress_with_settings`（`crates/fraktor-stream/src/dsl/compression.rs`）から使います。チャンクとウィンドウの上限を小さくすると、1 つの圧縮入力が消費できるメモリを抑えられます。

## 資源の上限と対象外

型付きアクターの既定のメールボックスは無制限です。既定のメールボックス ID `pekko.actor.typed.default-mailbox` は `DispatchSettings`（`crates/fraktor-actor-kernel/src/kernel/actor/dispatch_settings/dispatch_settings_value.rs`）で `MailboxKind::SingleConsumerOnlyUnboundedMailbox` に対応し、`DispatchSettings::resolve_capacities` は `CapacityLimit::Unlimited`（`crates/fraktor-actor-kernel/src/kernel/actor/dispatch_settings/capacity_limit.rs`）へフォールバックします。信頼できない送信元からメッセージが届く場合は、キューを有界にしてください。

- **型付きアクター。** `MailboxSelector::bounded(capacity)`（`crates/fraktor-actor-typed/src/props/mailbox_selector.rs`）は最大 `capacity` 件のメッセージを保持し、それを超えたメッセージを待たせずデッドレターへ送るメールボックスを選びます。`Props::with_mailbox`（`crates/fraktor-actor-typed/src/props/props_value.rs`）で取り付けます。これは `PushTimeout::ZERO` の `bounded-capacity:N` メールボックスとして解決され（`crates/fraktor-actor-kernel/src/kernel/actor/dispatch_settings/dispatch_settings_value.rs`）、`BoundedQueue`（`crates/fraktor-actor-kernel/src/kernel/dispatch/message_queue/bounded.rs`）が実体です。
- **設定するメールボックス。** `MailboxDefinition::bounded(mailbox_capacity, stash_capacity)`（`crates/fraktor-actor-kernel/src/kernel/actor/dispatch_settings/mailbox_definition.rs`）は `DispatchSettings::define_mailbox` と `define_dispatcher` にメールボックスと stash の容量を設定します。件数 0 は `CapacityLimit::from_count`（`crates/fraktor-actor-kernel/src/kernel/actor/dispatch_settings/capacity_limit.rs`）で `CapacityLimit::Unlimited` になります。名前を付けたメールボックスは `MailboxSelector::from_config` または `Props::with_mailbox_from_config` で選びます。
- **Stash。** `StashBuffer::new(capacity)`（`crates/fraktor-actor-typed/src/stash/stash_buffer.rs`）と `Behaviors::with_stash(capacity, factory)`（`crates/fraktor-actor-typed/src/behavior/behaviors.rs`）は、stash に溜められるメッセージ数を制限します。

[セキュリティポリシー](https://github.com/fraktor-io/fraktor-rs/blob/main/SECURITY.md)は対象外を定めています。利用者のアプリケーションでのライブラリーの誤用、利用者が書いた `unsafe` コード、依存クレートだけに存在する脆弱性、意図した資源の上限に達したことによる停止です。バグバウンティプログラムが無いことも書いています。

## 脆弱性の報告

脆弱性は、[セキュリティポリシー](https://github.com/fraktor-io/fraktor-rs/blob/main/SECURITY.md)に書かれているとおり、GitHub の Private Vulnerability Reporting（Security タブの "Report a vulnerability" ボタン、<https://github.com/fraktor-io/fraktor-rs/security/advisories/new>）だけで報告してください。公開の Issue・プルリクエスト・Discussions に書かないでください。影響を受けるクレート、バージョンまたはコミット、有効なフィーチャ、再現手順または最小のコード、影響を書きます。応答はベストエフォートで、7 日以内の確認を目指します。開示は調整された開示とし、原則として最大 90 日まで非公開にした後、GitHub Security Advisory を公開します（crates.io へ公開後は RustSec にも登録します）。
