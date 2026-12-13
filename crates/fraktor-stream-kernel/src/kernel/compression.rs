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

//! Compression and decompression stages (`impl/io/compression`, `scaladsl/Compression.scala`,
//! `ZstdCompressionSettings.scala`, `ZstdDecompressionSettings.scala`, #1900).
//!
//! The stages drive native codecs through the ports of `fraktor-stream-port`; the codecs are in
//! `fraktor-stream-adaptor-deflate` and `fraktor-stream-adaptor-zstd`.

mod codec_call;
mod compressor;
mod compressor_stage;
mod data_format_error;
mod deflate_compressor;
mod dictionary_bytes;
mod gzip_compressor;
mod inflate_decoder_step;
mod inflate_phase;
mod zip_error;
mod zstd_compression_settings;
mod zstd_compressor;
mod zstd_decompression_settings;
mod zstd_decompressor_stage;
mod zstd_dictionary;
mod zstd_error;

use codec_call::codec_call;
pub use compressor::Compressor;
pub use compressor_stage::CompressorStage;
pub use data_format_error::DataFormatError;
pub use deflate_compressor::{DeflateCompressor, BEST_COMPRESSION, BEST_SPEED};
use dictionary_bytes::{dictionary_bytes, dictionary_shape};
pub use gzip_compressor::{GzipCompressor, GZIP_HEADER};
pub use inflate_decoder_step::InflateDecoderStep;
pub use inflate_phase::InflatePhase;
pub use zip_error::ZipError;
pub use zstd_compression_settings::ZstdCompressionSettings;
pub use zstd_compressor::ZstdCompressor;
pub use zstd_decompression_settings::ZstdDecompressionSettings;
pub use zstd_decompressor_stage::ZstdDecompressorStage;
pub use zstd_dictionary::ZstdDictionary;
pub use zstd_error::ZstdError;
