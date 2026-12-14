// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Sans-IO ports between the stream kernel's IO stages and the adaptors that perform the IO
//! (#1900, `docs/design/stream-stage10-verification-design.md` §3).
//!
//! The kernel holds the stage state machines and calls these traits; `fraktor-stream-adaptor-std`
//! implements them with the operating system.

#![no_std]
#![deny(
  missing_docs,
  clippy::missing_safety_doc,
  clippy::missing_errors_doc,
  clippy::missing_panics_doc,
  clippy::doc_markdown,
  clippy::empty_docs,
  clippy::doc_lazy_continuation,
  clippy::suspicious_doc_comments,
  clippy::needless_doctest_main
)]

extern crate alloc;

mod blocking_byte_sink_port;
mod blocking_byte_source_port;
mod deflate_codec_factory_port;
mod deflate_flush;
mod deflater_port;
mod file_channel_opener_port;
mod file_channel_port;
mod file_write_options;
mod inflate_progress;
mod inflater_port;
mod io_error_kind;
mod port_io_error;
mod tcp_close_command;
mod tcp_connection_event;
mod tcp_connection_port;
mod tls_engine_port;
mod tls_engine_result;
mod tls_engine_status;
mod tls_handshake_status;
mod zstd_codec_factory_port;
mod zstd_compress_context_port;
mod zstd_compress_progress;
mod zstd_decompress_context_port;
mod zstd_decompress_progress;
mod zstd_dict_compress_port;
mod zstd_end_directive;

pub use blocking_byte_sink_port::BlockingByteSinkPort;
pub use blocking_byte_source_port::BlockingByteSourcePort;
pub use deflate_codec_factory_port::DeflateCodecFactoryPort;
pub use deflate_flush::DeflateFlush;
pub use deflater_port::DeflaterPort;
pub use file_channel_opener_port::FileChannelOpenerPort;
pub use file_channel_port::FileChannelPort;
pub use file_write_options::FileWriteOptions;
pub use inflate_progress::InflateProgress;
pub use inflater_port::InflaterPort;
pub use io_error_kind::IoErrorKind;
pub use port_io_error::PortIoError;
pub use tcp_close_command::TcpCloseCommand;
pub use tcp_connection_event::TcpConnectionEvent;
pub use tcp_connection_port::TcpConnectionPort;
pub use tls_engine_port::TlsEnginePort;
pub use tls_engine_result::TlsEngineResult;
pub use tls_engine_status::TlsEngineStatus;
pub use tls_handshake_status::TlsHandshakeStatus;
pub use zstd_codec_factory_port::ZstdCodecFactoryPort;
pub use zstd_compress_context_port::ZstdCompressContextPort;
pub use zstd_compress_progress::ZstdCompressProgress;
pub use zstd_decompress_context_port::ZstdDecompressContextPort;
pub use zstd_decompress_progress::ZstdDecompressProgress;
pub use zstd_dict_compress_port::ZstdDictCompressPort;
pub use zstd_end_directive::ZstdEndDirective;
