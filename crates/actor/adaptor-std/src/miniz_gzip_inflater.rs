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

//! The gzip reader on the pure-Rust `miniz_oxide`.

use alloc::{boxed::Box, vec, vec::Vec};

use fraktor_actor_domain::serialization::decompression::{Crc32, GzipHeader, GzipTrailer};
use fraktor_actor_port::compression::{GzipInflater, InflateError};
use miniz_oxide::inflate::{
  core::{
    decompress,
    inflate_flags::{TINFL_FLAG_HAS_MORE_INPUT, TINFL_FLAG_USING_NON_WRAPPING_OUTPUT_BUF},
    DecompressorOxide,
  },
  TINFLStatus,
};

#[cfg(test)]
#[path = "miniz_gzip_inflater_test.rs"]
mod tests;

/// How far back deflate data may refer (RFC 1951 section 2).
const HISTORY: usize = 32 * 1024;
const BUFFER: usize = 2 * HISTORY;
/// `GZIPInputStream` hands this many bytes at a time to its decompressor. It decides how much of a payload comes
/// before damage in the deflate data.
const INPUT_CHUNK: usize = 512;

enum Position {
  Start,
  Member { checksum: Crc32, length: u64, ended: bool },
  End,
}

/// Reads a gzip stream that is wholly in memory.
///
/// It decompresses no further than a `read` asks for, and holds 64 KiB of the payload whatever its size.
pub struct MinizGzipInflater<'a> {
  /// The bytes that are not read yet.
  input: &'a [u8],
  /// How many of them belong to the chunk at hand.
  chunk: usize,
  position: Position,
  decompressor: Box<DecompressorOxide>,
  /// The end of the payload so far, which the next bytes may refer to.
  output: Vec<u8>,
  output_end: usize,
}

impl<'a> MinizGzipInflater<'a> {
  /// A reader at the start of the stream `compressed`.
  #[must_use]
  pub fn new(compressed: &'a [u8]) -> Self {
    Self {
      input: compressed,
      chunk: 0,
      position: Position::Start,
      decompressor: Box::default(),
      output: vec![0; BUFFER],
      output_end: 0,
    }
  }

  fn consume(&mut self, length: usize) {
    self.input = &self.input[length..];
    self.chunk = self.chunk.saturating_sub(length);
  }

  fn start_member(&mut self, header_length: usize) {
    self.consume(header_length);
    self.decompressor.init();
    self.output_end = 0;
    self.position = Position::Member { checksum: Crc32::EMPTY, length: 0, ended: false };
  }

  fn finish_member(&mut self, checksum: Crc32, length: u64) -> Result<(), InflateError> {
    match GzipTrailer::read(self.input, checksum, length) {
      | GzipTrailer::Valid => self.consume(GzipTrailer::LENGTH),
      | GzipTrailer::Truncated => return Err(InflateError::Truncated),
      | GzipTrailer::Mismatch => return Err(InflateError::CorruptTrailer),
    }
    match GzipHeader::read_following(self.input) {
      | Some(header_length) => self.start_member(header_length),
      | None => self.position = Position::End,
    }
    Ok(())
  }

  /// Decompresses up to `buffer.len()` bytes and tells whether the deflate data have ended.
  fn inflate(&mut self, buffer: &mut [u8]) -> Result<(usize, bool), InflateError> {
    loop {
      if self.chunk == 0 {
        self.chunk = self.input.len().min(INPUT_CHUNK);
      }
      if self.output_end == BUFFER {
        self.output.copy_within(BUFFER - HISTORY.., 0);
        self.output_end = HISTORY;
      }
      let start = self.output_end;
      let end = BUFFER.min(start + buffer.len());
      let flags = TINFL_FLAG_HAS_MORE_INPUT | TINFL_FLAG_USING_NON_WRAPPING_OUTPUT_BUF;
      let input = &self.input[..self.chunk];
      let (status, consumed, produced) =
        decompress(&mut self.decompressor, input, &mut self.output[..end], start, flags);
      self.consume(consumed);
      if !matches!(status, TINFLStatus::Done | TINFLStatus::NeedsMoreInput | TINFLStatus::HasMoreOutput) {
        return Err(InflateError::CorruptData);
      }
      self.output_end += produced;
      let ended = status == TINFLStatus::Done;
      if produced > 0 || ended {
        buffer[..produced].copy_from_slice(&self.output[start..self.output_end]);
        return Ok((produced, ended));
      }
      if self.input.is_empty() {
        return Err(InflateError::Truncated);
      }
    }
  }
}

impl GzipInflater for MinizGzipInflater<'_> {
  fn read(&mut self, buffer: &mut [u8]) -> Result<usize, InflateError> {
    loop {
      match self.position {
        | Position::Start => match GzipHeader::read(self.input) {
          | GzipHeader::Complete(length) => self.start_member(length),
          | GzipHeader::Truncated => return Err(InflateError::Truncated),
          | GzipHeader::NotGzip => return Err(InflateError::NotGzip),
          | GzipHeader::UnsupportedMethod => return Err(InflateError::UnsupportedMethod),
          | GzipHeader::ChecksumMismatch => return Err(InflateError::CorruptHeader),
        },
        | Position::Member { checksum, length, ended: true } => self.finish_member(checksum, length)?,
        | Position::Member { checksum, length, ended: false } => {
          let (produced, ended) = self.inflate(buffer)?;
          let checksum = checksum.update(&buffer[..produced]);
          self.position = Position::Member { checksum, length: length + produced as u64, ended };
          if produced > 0 {
            return Ok(produced);
          }
        },
        | Position::End => return Ok(0),
      }
    }
  }
}
