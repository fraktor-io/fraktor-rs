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

//! `DeflateCompressor` (`DeflateCompressor.scala:26-94`).

use alloc::{boxed::Box, vec::Vec};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream_port::{DeflateCodecFactoryPort, DeflateFlush, DeflaterPort};

use crate::kernel::{
  compression::{codec_call, Compressor},
  error::StreamError,
  io::contiguous_bytes,
};

/// `Deflater.BEST_COMPRESSION`, the level of `Compression.deflate` and `Compression.gzip`.
pub const BEST_COMPRESSION: i32 = 9;
/// `Deflater.BEST_SPEED`.
pub const BEST_SPEED: i32 = 1;

/// Compresses with deflate, raw (`nowrap`) or in the zlib format.
pub struct DeflateCompressor {
  deflater: Box<dyn DeflaterPort>,
}

impl DeflateCompressor {
  /// A compressor at `level` (`new DeflateCompressor(level, nowrap)`).
  ///
  /// # Errors
  /// Returns the failure of creating the deflater, such as a level outside 0 to 9.
  pub fn new(factory: &dyn DeflateCodecFactoryPort, level: i32, nowrap: bool) -> Result<Self, StreamError> {
    let deflater = codec_call(|| factory.new_deflater(level, nowrap))?;
    Ok(Self { deflater })
  }

  fn deflate(&mut self, input: &[u8], flush: DeflateFlush) -> Result<ByteString, StreamError> {
    let mut output = Vec::new();
    codec_call(|| self.deflater.deflate(input, flush, &mut output))?;
    Ok(ByteString::from_array(&output, 0, output.len()))
  }

  fn compress_input(&mut self, input: &ByteString) -> Result<ByteString, StreamError> {
    self.deflate(&contiguous_bytes(input), DeflateFlush::None)
  }

  fn finish_stream(&mut self) -> Result<ByteString, StreamError> {
    let finished = self.deflate(&[], DeflateFlush::Finish);
    self.deflater.end();
    finished
  }
}

impl Compressor for DeflateCompressor {
  fn compress(&mut self, input: &ByteString) -> Result<ByteString, StreamError> {
    self.compress_input(input)
  }

  fn flush(&mut self) -> Result<ByteString, StreamError> {
    self.deflate(&[], DeflateFlush::Sync)
  }

  fn finish(&mut self) -> Result<ByteString, StreamError> {
    self.finish_stream()
  }

  fn compress_and_flush(&mut self, input: &ByteString) -> Result<ByteString, StreamError> {
    let compressed = self.compress_input(input)?;
    Ok(compressed.concat(&self.flush()?))
  }

  fn compress_and_finish(&mut self, input: &ByteString) -> Result<ByteString, StreamError> {
    let compressed = self.compress_input(input)?;
    Ok(compressed.concat(&self.finish_stream()?))
  }

  fn close(&mut self) {
    self.deflater.end();
  }
}
