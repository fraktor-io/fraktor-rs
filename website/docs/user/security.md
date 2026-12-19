# Using fraktor-rs securely

English | [日本語](security.ja.md)

This page describes the security defaults, resource limits, and reporting process in `fraktor-rs`. Each statement names the type or file that implements it.

## Remote transport

Plain TCP is the default remote transport.

- `TcpBindConfig::new` (`crates/fraktor-remote-adaptor-std/src/tcp/bind_config.rs`) selects `TransportKind::ArteryTcp`, and `TokioBindConfig::new` (`crates/fraktor-remote-adaptor-tokio/src/bind_config.rs`) selects `TokioTransportKind::ArteryTcp`.
- When `StdTcpListener::bind` (`crates/fraktor-remote-adaptor-std/src/tcp/listener.rs`) or `TokioTcpListener::bind` (`crates/fraktor-remote-adaptor-tokio/src/tcp_listener.rs`) binds a transport for which `requires_non_tls_warning()` is true, it records the lifecycle event `non_tls_warning` through `RemoteFlightRecorderPort::transport_lifecycle` (`crates/fraktor-remote-port/src/flight_recorder_port.rs`).
- `TcpBindConfig::requires_non_tls_warning` and `TokioBindConfig::requires_non_tls_warning` call `TransportKind::is_tls` (`crates/fraktor-remote-adaptor-std/src/transport_kind.rs`) or `TokioTransportKind::is_tls` (`crates/fraktor-remote-adaptor-tokio/src/transport_kind.rs`). Only `ArteryTlsTcp` and `ClassicNettySsl` are classified as TLS.
- The remote adaptors do not wire a TLS engine yet. `ArteryTlsTcp` only changes the warning classification; `StdTcpListener` and `TokioTcpListener` still accept plain TCP connections. Do not expose remoting to untrusted networks until TLS is integrated; bind listeners to loopback or a trusted network.

### Supplying a TLS engine through `TlsEnginePort`

The stream layer defines its TLS boundary with `TlsEnginePort` (`crates/fraktor-stream-port/src/tls/port.rs`, re-exported as `fraktor_stream_port::tls::TlsEnginePort`). The trait is sans-IO:

- `begin_handshake`, `wrap`, and `unwrap` drive the handshake and record conversions. `wrap` and `unwrap` return `TlsEngineResult` (`crates/fraktor-stream-port/src/tls/result.rs`), using `TlsEngineStatus` (`crates/fraktor-stream-port/src/tls/status.rs`) and `TlsHandshakeStatus` (`crates/fraktor-stream-port/src/tls/handshake_status.rs`).
- `handshake_status` reports what the engine needs next.
- `close_inbound`, `close_outbound`, `is_inbound_done`, and `is_outbound_done` manage shutdown and detect truncation.

To supply an engine, implement `TlsEnginePort` and pass a factory closure to `TlsStage::new(closing, codec_factory)` (`crates/fraktor-stream-kernel/src/kernel/io/tls/tls_stage.rs`). The factory returns `Result<Box<dyn TlsEnginePort>, PortIoError>` and is called once for every materialization. The stage encrypts plaintext from its user side into transport bytes and decrypts transport bytes into `TlsInbound` (`crates/fraktor-stream-kernel/src/kernel/io/tls/tls_inbound.rs`): `SessionBytes(ByteString)` for plaintext and `SessionTruncated` when the transport ends without `close_notify`. Choose its closing behavior with `TlsClosing` (`crates/fraktor-stream-kernel/src/kernel/io/tls/tls_closing.rs`): `EagerClose`, `IgnoreCancel`, `IgnoreComplete`, or `IgnoreBoth`.

```rust
use fraktor_stream_kernel::kernel::io::tls::{TlsClosing, TlsStage};
use fraktor_stream_port::{tls::TlsEnginePort, PortIoError};

let stage = TlsStage::new(TlsClosing::EagerClose, || -> Result<Box<dyn TlsEnginePort>, PortIoError> {
  // MyEngine implements fraktor_stream_port::tls::TlsEnginePort.
  Ok(Box::new(MyEngine::new()?))
});
```

No product crate ships a concrete `TlsEnginePort`; the application provides the engine adapter, for example over a sans-IO TLS library. `TlsStage` is available to stream graphs and is not connected to the remote TCP adaptors yet.

## Untrusted input and fuzzing

The parsers and codecs that read untrusted bytes are fuzzed by the `cargo-fuzz` targets in `fuzz/`, documented in the [fuzzing guide](https://github.com/fraktor-io/fraktor-rs/blob/main/fuzz/README.md):

- `remote_envelope_decoder` exercises `fraktor_remote_kernel::kernel::envelope::EnvelopeDecoder` and `kernel::control::ControlCodec::decode`.
- `remote_control_protobuf` exercises `HandshakeReq`, `HandshakeRsp`, `UniqueAddress::decode`, and `UniqueAddress::decode_address`.
- `remote_tcp_framing` exercises `fraktor_remote_kernel::kernel::framing::TcpFramingDecoder`.
- `actor_path_and_byte_string` exercises `ActorPath::from_string` (`crates/fraktor-actor-kernel/src/kernel/actor/actor_path.rs`) and `ByteString::{decode_string, decode_base64}`.
- `stream_json_framing` exercises `fraktor_stream_kernel::kernel::framing::JsonObjectParser` (`crates/fraktor-stream-kernel/src/kernel/framing/json_object_parser.rs`).
- `stream_inflate` exercises `fraktor_stream_kernel::kernel::compression::InflateDecoderStep` (`crates/fraktor-stream-kernel/src/kernel/compression/inflate_decoder_step.rs`) over `fraktor_stream_adaptor_deflate::MinizInflater` (`crates/fraktor-stream-adaptor-deflate/src/miniz_inflater.rs`).

Each fuzz target rejects inputs above its own size cap. The fuzzing guide explains the caps and notes that `JsonObjectParser` restarts its maximum object length on every `poll`, so an object that spans chunks can be longer than the maximum.

### Size limits to configure

Set limits for the data your application accepts instead of relying on defaults:

- **Remote frame limits.** `TcpBindConfig::with_frame_limits(max_frame_size, max_large_frame_size)` (`crates/fraktor-remote-adaptor-std/src/tcp/bind_config.rs`) and `TokioBindConfig::with_frame_limits` (`crates/fraktor-remote-adaptor-tokio/src/bind_config.rs`) default to 256 KiB for ordinary frames and 2 MiB for the large lane. `StdTcpConnection` (`crates/fraktor-remote-adaptor-std/src/tcp/connection.rs`) and `TokioTcpConnection` (`crates/fraktor-remote-adaptor-tokio/src/tcp_connection.rs`) reject frames above those limits with `FrameTooLarge`. Lower the limits to the largest messages your application needs.
- **Stream framing.** `Framing::delimiter(delimiter, maximum_frame_length, allow_truncation)` and `Framing::length_field(field_length, field_offset, maximum_frame_length, byte_order)` (`crates/fraktor-stream/src/dsl/framing.rs`) create `DelimiterFramingStage` and `LengthFieldFramingStage` (`crates/fraktor-stream-kernel/src/kernel/framing/`), which fail on frames longer than `maximum_frame_length`. `JsonFraming::object_scanner(maximum_object_length)` (`crates/fraktor-stream/src/dsl/json_framing.rs`) uses `JsonObjectParser::new(maximum_object_length)` (`crates/fraktor-stream-kernel/src/kernel/framing/json_object_parser.rs`). Because `JsonObjectParser` restarts its limit on each `poll` (see the fuzzing guide), do not rely on this limit alone to bound memory for chunked untrusted input.
- **Decompression.** `Compression::gzip_decompress(max_bytes_per_chunk)` and `Compression::inflate(max_bytes_per_chunk)` / `Compression::inflate_with_nowrap(max_bytes_per_chunk, nowrap)` (`crates/fraktor-stream/src/dsl/compression.rs`) pass `max_bytes_per_chunk` to `InflateDecoderStep::gzip` and `InflateDecoderStep::deflate` (`crates/fraktor-stream-kernel/src/kernel/compression/inflate_decoder_step.rs`); the default constant is `Compression::MAX_BYTES_PER_CHUNK_DEFAULT` (64 KiB). For zstd, `ZstdDecompressionSettings::with_max_bytes_per_chunk` and `with_window_log_max` (`crates/fraktor-stream-kernel/src/kernel/compression/zstd/zstd_decompression_settings.rs`) configure `ZstdDecompressorStage` (`crates/fraktor-stream-kernel/src/kernel/compression/zstd/stages/zstd_decompressor_stage.rs`) through `Compression::zstd_decompress` or `Compression::zstd_decompress_with_settings` (`crates/fraktor-stream/src/dsl/compression.rs`). Smaller chunks and a bounded window limit the memory one compressed input can claim.

## Resource limits and out of scope

The default typed mailbox is unbounded. The default mailbox id `pekko.actor.typed.default-mailbox` maps to `MailboxKind::SingleConsumerOnlyUnboundedMailbox` in `DispatchSettings` (`crates/fraktor-actor-kernel/src/kernel/actor/dispatch_settings/dispatch_settings_value.rs`), and `DispatchSettings::resolve_capacities` falls back to `CapacityLimit::Unlimited` (`crates/fraktor-actor-kernel/src/kernel/actor/dispatch_settings/capacity_limit.rs`). Bound queues when messages come from untrusted producers:

- **Typed actors.** `MailboxSelector::bounded(capacity)` (`crates/fraktor-actor-typed/src/props/mailbox_selector.rs`) selects a mailbox that holds at most `capacity` messages and sends messages beyond that to dead letters without waiting. Attach it with `Props::with_mailbox` (`crates/fraktor-actor-typed/src/props/props_value.rs`). It resolves as a `bounded-capacity:N` mailbox with `PushTimeout::ZERO` (`crates/fraktor-actor-kernel/src/kernel/actor/dispatch_settings/dispatch_settings_value.rs`), backed by `BoundedQueue` (`crates/fraktor-actor-kernel/src/kernel/dispatch/message_queue/bounded.rs`).
- **Configured mailboxes.** `MailboxDefinition::bounded(mailbox_capacity, stash_capacity)` (`crates/fraktor-actor-kernel/src/kernel/actor/dispatch_settings/mailbox_definition.rs`) sets mailbox and stash capacities for `DispatchSettings::define_mailbox` and `define_dispatcher`; a count of zero means `CapacityLimit::Unlimited` in `CapacityLimit::from_count` (`crates/fraktor-actor-kernel/src/kernel/actor/dispatch_settings/capacity_limit.rs`). Select a named mailbox with `MailboxSelector::from_config` or `Props::with_mailbox_from_config`.
- **Stash.** `StashBuffer::new(capacity)` (`crates/fraktor-actor-typed/src/stash/stash_buffer.rs`) and `Behaviors::with_stash(capacity, factory)` (`crates/fraktor-actor-typed/src/behavior/behaviors.rs`) bound the number of stashed messages.

The [security policy](https://github.com/fraktor-io/fraktor-rs/blob/main/SECURITY.md) defines what is out of scope: misuse of the library in a user's application, `unsafe` code written by users, vulnerabilities that exist only in a dependency, and halts caused by reaching intended resource limits. It also states that there is no bug bounty program.

## Reporting a vulnerability

Report vulnerabilities only through GitHub's Private Vulnerability Reporting at <https://github.com/fraktor-io/fraktor-rs/security/advisories/new> (the "Report a vulnerability" button on the Security tab), as described in the [security policy](https://github.com/fraktor-io/fraktor-rs/blob/main/SECURITY.md). Do not disclose them in public issues, pull requests, or Discussions. Include the affected crates, version or commit, enabled features, reproduction steps or minimal code, and the impact. Responses are best effort, with an aim to acknowledge within 7 days, and disclosure is coordinated for a guideline of up to 90 days before a GitHub Security Advisory is published (and RustSec once crates are published).
