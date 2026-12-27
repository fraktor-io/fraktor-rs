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

//! `scaladsl.Compression` (`Compression.scala:28-221`): the gzip, deflate and zstd operators over
//! the `miniz_oxide` and libzstd codec adaptors.

use std::sync::Arc;

use fraktor_stream_adaptor_deflate::MinizDeflateCodecFactory;
use fraktor_stream_adaptor_zstd::ZstdCodecFactory;
use fraktor_stream_kernel::kernel::compression::zstd::stages::{ZstdCompressor, ZstdDecompressorStage};
use fraktor_stream_kernel::kernel::{
  compression::{
    zstd::{ZstdCompressionSettings, ZstdDecompressionSettings, ZstdDictionary},
    Compressor, CompressorStage, DeflateCompressor, GzipCompressor, InflateDecoderStep, BEST_COMPRESSION,
  },
  error::StreamError,
  io::{ByteStringParserStage, IllegalArgumentError},
  operators::FlowStage,
  traversal::NotUsed,
};
use fraktor_stream_kernel_domain::compression::ZstdParameterBounds;
use fraktor_stream_port::DeflateCodecFactoryPort;

/// Reusable compression and decompression operators, each a `Flow[ByteString, ByteString]`.
pub struct Compression;

impl Compression {
  /// The default chunk limit of the gzip and deflate decoders (`MaxBytesPerChunkDefault`).
  pub const MAX_BYTES_PER_CHUNK_DEFAULT: i32 = 64 * 1024;
  /// `ZstdMinCompressionLevel`.
  pub const ZSTD_MIN_COMPRESSION_LEVEL: i32 = ZstdParameterBounds::MIN_LEVEL;
  /// `ZstdMaxCompressionLevel`.
  pub const ZSTD_MAX_COMPRESSION_LEVEL: i32 = ZstdParameterBounds::MAX_LEVEL;
  /// `ZstdDefaultCompressionLevel`.
  pub const ZSTD_DEFAULT_COMPRESSION_LEVEL: i32 = ZstdParameterBounds::DEFAULT_LEVEL;
  /// `ZstdMinWindowLog`.
  pub const ZSTD_MIN_WINDOW_LOG: i32 = ZstdParameterBounds::MIN_WINDOW_LOG;
  /// `ZstdMaxWindowLog`.
  pub const ZSTD_MAX_WINDOW_LOG: i32 = ZstdParameterBounds::MAX_WINDOW_LOG;
  /// `ZstdDecompressMaxBlockSize`.
  pub const ZSTD_DECOMPRESS_MAX_BLOCK_SIZE: i32 = ZstdParameterBounds::MAX_BLOCK_SIZE;

  fn compressor_flow(
    new_compressor: impl Fn() -> Result<Box<dyn Compressor>, StreamError> + Send + Sync + 'static,
    auto_flush: bool,
  ) -> Arc<dyn FlowStage<Mat = NotUsed>> {
    Arc::new(CompressorStage::new(new_compressor, auto_flush))
  }

  /// Gzip at the best compression, flushing each element (`Compression.gzip`).
  #[must_use]
  pub fn gzip() -> Arc<dyn FlowStage<Mat = NotUsed>> {
    Self::gzip_with_level(BEST_COMPRESSION)
  }

  /// Gzip at `level`, flushing each element (`Compression.gzip(level)`).
  #[must_use]
  pub fn gzip_with_level(level: i32) -> Arc<dyn FlowStage<Mat = NotUsed>> {
    Self::gzip_with_level_and_auto_flush(level, true)
  }

  /// Gzip at `level`; `auto_flush` flushes each element (`Compression.gzip(level, autoFlush)`).
  #[must_use]
  pub fn gzip_with_level_and_auto_flush(level: i32, auto_flush: bool) -> Arc<dyn FlowStage<Mat = NotUsed>> {
    Self::compressor_flow(
      move || Ok(Box::new(GzipCompressor::new(&MinizDeflateCodecFactory, level)?) as Box<dyn Compressor>),
      auto_flush,
    )
  }

  /// Decodes concatenated gzip members in chunks of at most `max_bytes_per_chunk` bytes
  /// (`Compression.gzipDecompress`).
  ///
  /// Materializing the flow fails with [`IllegalArgumentError`] if the chunk limit is negative.
  #[must_use]
  pub fn gzip_decompress(max_bytes_per_chunk: i32) -> Arc<dyn FlowStage<Mat = NotUsed>> {
    Arc::new(ByteStringParserStage::try_new(move || {
      let limit = chunk_limit(max_bytes_per_chunk)?;
      Ok::<_, StreamError>(InflateDecoderStep::gzip(MinizDeflateCodecFactory.new_inflater(true), limit))
    }))
  }

  /// Deflate in the zlib format at the best compression (`Compression.deflate`).
  #[must_use]
  pub fn deflate() -> Arc<dyn FlowStage<Mat = NotUsed>> {
    Self::deflate_with(BEST_COMPRESSION, false)
  }

  /// Deflate at `level`, raw when `nowrap`, flushing each element (`Compression.deflate(level, nowrap)`).
  #[must_use]
  pub fn deflate_with(level: i32, nowrap: bool) -> Arc<dyn FlowStage<Mat = NotUsed>> {
    Self::deflate_with_auto_flush(level, nowrap, true)
  }

  /// Deflate at `level`, raw when `nowrap`; `auto_flush` flushes each element
  /// (`Compression.deflate(level, nowrap, autoFlush)`).
  #[must_use]
  pub fn deflate_with_auto_flush(level: i32, nowrap: bool, auto_flush: bool) -> Arc<dyn FlowStage<Mat = NotUsed>> {
    Self::compressor_flow(
      move || Ok(Box::new(DeflateCompressor::new(&MinizDeflateCodecFactory, level, nowrap)?) as Box<dyn Compressor>),
      auto_flush,
    )
  }

  /// Inflates zlib data in chunks of at most `max_bytes_per_chunk` bytes (`Compression.inflate`).
  ///
  /// Materializing the flow fails with [`IllegalArgumentError`] if the chunk limit is negative.
  #[must_use]
  pub fn inflate(max_bytes_per_chunk: i32) -> Arc<dyn FlowStage<Mat = NotUsed>> {
    Self::inflate_with_nowrap(max_bytes_per_chunk, false)
  }

  /// Inflates raw deflate data when `nowrap`, zlib data otherwise (`Compression.inflate(max, nowrap)`).
  ///
  /// Materializing the flow fails with [`IllegalArgumentError`] if the chunk limit is negative.
  #[must_use]
  pub fn inflate_with_nowrap(max_bytes_per_chunk: i32, nowrap: bool) -> Arc<dyn FlowStage<Mat = NotUsed>> {
    Arc::new(ByteStringParserStage::try_new(move || {
      let limit = chunk_limit(max_bytes_per_chunk)?;
      Ok::<_, StreamError>(InflateDecoderStep::deflate(MinizDeflateCodecFactory.new_inflater(nowrap), limit))
    }))
  }

  /// Zstd with the default settings (`Compression.zstd`).
  #[must_use]
  pub fn zstd() -> Arc<dyn FlowStage<Mat = NotUsed>> {
    Self::zstd_with_settings(&ZstdCompressionSettings::new())
  }

  /// Zstd at `level` with an optional dictionary (`Compression.zstd(level, dictionary)`).
  ///
  /// # Errors
  /// Returns [`IllegalArgumentError`] for a level outside the zstd range.
  pub fn zstd_with_level(
    level: i32,
    dictionary: Option<ZstdDictionary>,
  ) -> Result<Arc<dyn FlowStage<Mat = NotUsed>>, StreamError> {
    let settings = ZstdCompressionSettings::new().with_level(level)?;
    let settings = match dictionary {
      | Some(dictionary) => settings.with_dictionary(dictionary),
      | None => settings,
    };
    Ok(Self::zstd_with_settings(&settings))
  }

  /// Zstd with `settings` (`Compression.zstd(settings)`).
  #[must_use]
  pub fn zstd_with_settings(settings: &ZstdCompressionSettings) -> Arc<dyn FlowStage<Mat = NotUsed>> {
    let level = settings.level();
    let window_log = settings.window_log();
    let dictionary = settings.dictionary().cloned();
    Self::compressor_flow(
      move || {
        Ok(Box::new(ZstdCompressor::new(&ZstdCodecFactory, level, dictionary.as_ref(), window_log)?)
          as Box<dyn Compressor>)
      },
      settings.auto_flush(),
    )
  }

  /// Decodes zstd frames in chunks of at most `max_bytes_per_chunk` bytes
  /// (`Compression.zstdDecompress(maxBytesPerChunk)`).
  ///
  /// # Errors
  /// Returns [`IllegalArgumentError`] for a limit of 0 or less.
  pub fn zstd_decompress(max_bytes_per_chunk: i32) -> Result<Arc<dyn FlowStage<Mat = NotUsed>>, StreamError> {
    Self::zstd_decompress_with_settings(
      &ZstdDecompressionSettings::new().with_max_bytes_per_chunk(max_bytes_per_chunk)?,
    )
  }

  /// Decodes zstd frames with `settings` (`Compression.zstdDecompress(settings)`).
  ///
  /// # Errors
  /// Returns [`IllegalArgumentError`] for a dictionary slice outside the dictionary or an unpaired
  /// offset and length.
  pub fn zstd_decompress_with_settings(
    settings: &ZstdDecompressionSettings,
  ) -> Result<Arc<dyn FlowStage<Mat = NotUsed>>, StreamError> {
    Ok(Arc::new(ZstdDecompressorStage::new(Arc::new(ZstdCodecFactory), settings)?))
  }
}

// The original allocates its output buffer with this length when it creates the logic
// (`DeflateDecompressorBase.scala:40`), so a negative limit fails the materialization.
fn chunk_limit(max_bytes_per_chunk: i32) -> Result<usize, StreamError> {
  usize::try_from(max_bytes_per_chunk).map_err(|_| {
    StreamError::from_error(IllegalArgumentError::new(format!("negative max_bytes_per_chunk: {max_bytes_per_chunk}")))
  })
}
