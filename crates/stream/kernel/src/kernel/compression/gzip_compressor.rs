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

//! `GzipCompressor` (`GzipCompressor.scala:25-55`).

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream_kernel_domain::compression::Crc32;
use fraktor_stream_port::DeflateCodecFactoryPort;

use crate::kernel::{
  compression::{Compressor, DeflateCompressor},
  error::StreamError,
};

/// The fixed gzip member header the compressor writes (RFC 1952 §2.2): deflate, no flags, no
/// time, no extra flags, OS 0 (`GzipDecompressor.Header`).
pub const GZIP_HEADER: [u8; 10] = [0x1F, 0x8B, 8, 0, 0, 0, 0, 0, 0, 0];

/// Compresses into one gzip member: header, raw deflate data, CRC-32 and size trailer.
pub struct GzipCompressor {
  deflate: DeflateCompressor,
  checksum: Crc32,
  bytes_read: u64,
  header_sent: bool,
}

impl GzipCompressor {
  /// A compressor at `level` (`new GzipCompressor(compressionLevel)`).
  ///
  /// # Errors
  /// Returns the failure of creating the deflater.
  pub fn new(factory: &dyn DeflateCodecFactoryPort, level: i32) -> Result<Self, StreamError> {
    Ok(Self {
      deflate: DeflateCompressor::new(factory, level, true)?,
      checksum: Crc32::new(),
      bytes_read: 0,
      header_sent: false,
    })
  }

  fn update_crc(&mut self, input: &ByteString) {
    for slice in input.as_byte_slices() {
      self.checksum = self.checksum.update(slice);
    }
    self.bytes_read = self.bytes_read.wrapping_add(input.len() as u64);
  }

  fn header(&mut self) -> ByteString {
    if self.header_sent {
      ByteString::empty()
    } else {
      self.header_sent = true;
      ByteString::from_array(&GZIP_HEADER, 0, GZIP_HEADER.len())
    }
  }

  fn trailer(&self) -> ByteString {
    let mut trailer = [0_u8; 8];
    trailer[..4].copy_from_slice(&self.checksum.value().to_le_bytes());
    trailer[4..].copy_from_slice(&(self.bytes_read as u32).to_le_bytes());
    ByteString::from_array(&trailer, 0, trailer.len())
  }

  fn compress_input(&mut self, input: &ByteString) -> Result<ByteString, StreamError> {
    self.update_crc(input);
    let header = self.header();
    Ok(header.concat(&self.deflate.compress(input)?))
  }

  fn finish_member(&mut self) -> Result<ByteString, StreamError> {
    let header = self.header();
    let finished = self.deflate.finish()?;
    Ok(header.concat(&finished).concat(&self.trailer()))
  }
}

impl Compressor for GzipCompressor {
  fn compress(&mut self, input: &ByteString) -> Result<ByteString, StreamError> {
    self.compress_input(input)
  }

  fn flush(&mut self) -> Result<ByteString, StreamError> {
    let header = self.header();
    Ok(header.concat(&self.deflate.flush()?))
  }

  fn finish(&mut self) -> Result<ByteString, StreamError> {
    self.finish_member()
  }

  fn compress_and_flush(&mut self, input: &ByteString) -> Result<ByteString, StreamError> {
    let compressed = self.compress_input(input)?;
    Ok(compressed.concat(&self.flush()?))
  }

  fn compress_and_finish(&mut self, input: &ByteString) -> Result<ByteString, StreamError> {
    let compressed = self.compress_input(input)?;
    Ok(compressed.concat(&self.finish_member()?))
  }

  fn close(&mut self) {
    self.deflate.close();
  }
}
