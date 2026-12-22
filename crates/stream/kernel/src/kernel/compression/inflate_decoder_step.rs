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

//! The parse step of `GzipDecompressor` and `DeflateDecompressor` (`DeflateDecompressorBase.scala:42-62`,
//! `GzipDecompressor.scala:29-95`, `DeflateDecompressor.scala:28-38`).

use alloc::{boxed::Box, vec, vec::Vec};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream_kernel_domain::compression::{Crc32, GzipFlags, GzipHeaderDecision, GzipTrailerDecision};
use fraktor_stream_port::InflaterPort;

use crate::kernel::{
  compression::{codec_call, InflatePhase, ZipError},
  error::StreamError,
  io::{ByteReader, NextParseStep, ParseError, ParseResult, ParseStep, Truncation},
};

#[cfg(test)]
#[path = "inflate_decoder_step_test.rs"]
mod tests;

/// Decodes gzip members or deflate data with an inflater, in chunks of at most
/// `max_bytes_per_chunk` bytes.
pub struct InflateDecoderStep {
  inflater: Box<dyn InflaterPort>,
  buffer: Vec<u8>,
  gzip: bool,
  phase: InflatePhase,
  checksum: Crc32,
  bytes_written: u64,
  output_pending: bool,
}

impl InflateDecoderStep {
  /// The gzip decoder, which starts with a member header (`GzipDecompressor`).
  #[must_use]
  pub fn gzip(inflater: Box<dyn InflaterPort>, max_bytes_per_chunk: usize) -> Self {
    Self::new(inflater, max_bytes_per_chunk, true, InflatePhase::ReadHeaders)
  }

  /// The deflate decoder, which inflates at once and completes on truncation
  /// (`DeflateDecompressor`).
  #[must_use]
  pub fn deflate(inflater: Box<dyn InflaterPort>, max_bytes_per_chunk: usize) -> Self {
    Self::new(inflater, max_bytes_per_chunk, false, InflatePhase::Inflating)
  }

  fn new(inflater: Box<dyn InflaterPort>, max_bytes_per_chunk: usize, gzip: bool, phase: InflatePhase) -> Self {
    Self {
      inflater,
      buffer: vec![0; max_bytes_per_chunk],
      gzip,
      phase,
      checksum: Crc32::new(),
      bytes_written: 0,
      output_pending: false,
    }
  }

  /// The current step.
  #[must_use]
  pub const fn phase(&self) -> InflatePhase {
    self.phase
  }

  fn fail(message: &str) -> ParseError {
    ParseError::Failed(StreamError::from_error(ZipError::new(message)))
  }

  fn read_headers(&mut self, reader: &mut ByteReader) -> Result<ParseResult<ByteString>, ParseError> {
    let id1 = reader.read_byte()?;
    if !GzipHeaderDecision::first_magic_matches(id1) {
      return Err(Self::fail("Not in GZIP format"));
    }
    let id2 = reader.read_byte()?;
    if !GzipHeaderDecision::second_magic_matches(id2) {
      return Err(Self::fail("Not in GZIP format"));
    }
    let method = reader.read_byte()?;
    match GzipHeaderDecision::decide(id1, id2, method) {
      | GzipHeaderDecision::NotGzip => return Err(Self::fail("Not in GZIP format")),
      | GzipHeaderDecision::UnsupportedMethod => return Err(Self::fail("Unsupported GZIP compression method")),
      | GzipHeaderDecision::Accept => {},
    }
    let flags = GzipFlags::new(reader.read_byte()?);
    reader.skip(6)?;
    if flags.has_extra() {
      let extra = reader.read_short_le()?;
      reader.skip(usize::from(extra))?;
    }
    if flags.has_name() {
      reader.skip_zero_terminated_string()?;
    }
    if flags.has_comment() {
      reader.skip_zero_terminated_string()?;
    }
    if flags.has_header_crc() {
      let header_crc = Crc32::new().update(&reader.from_start_to_here().to_vec()).value() & 0xFFFF;
      if header_crc != u32::from(reader.read_short_le()?) {
        return Err(Self::fail("Corrupt GZIP header"));
      }
    }
    self.inflater.reset();
    self.checksum = Crc32::new();
    self.bytes_written = 0;
    self.phase = InflatePhase::Inflating;
    Ok(ParseResult::with_accept_upstream_finish(None, NextParseStep::Same, false))
  }

  fn inflate(&mut self, reader: &mut ByteReader) -> Result<ParseResult<ByteString>, ParseError> {
    let input = reader.remaining_contiguous();
    let inflater = &mut self.inflater;
    let buffer = &mut self.buffer;
    let progress = codec_call(|| inflater.inflate(input, buffer))?;
    reader.skip(progress.consumed)?;
    self.output_pending = !progress.finished && progress.produced > 0 && progress.produced == self.buffer.len();
    let accept_upstream_finish = !self.gzip;
    if progress.finished && self.gzip {
      self.phase = InflatePhase::ReadTrailer;
    }
    if progress.produced > 0 {
      let produced = &self.buffer[..progress.produced];
      if self.gzip {
        self.checksum = self.checksum.update(produced);
        self.bytes_written = self.bytes_written.wrapping_add(progress.produced as u64);
      }
      let chunk = ByteString::from_array(produced, 0, produced.len());
      Ok(ParseResult::with_accept_upstream_finish(Some(chunk), NextParseStep::Same, accept_upstream_finish))
    } else if progress.finished {
      Ok(ParseResult::with_accept_upstream_finish(None, NextParseStep::Same, accept_upstream_finish))
    } else {
      Err(ParseError::NeedMoreData)
    }
  }

  fn read_trailer(&mut self, reader: &mut ByteReader) -> Result<ParseResult<ByteString>, ParseError> {
    let read_crc = reader.read_int_le()? as u32;
    if !GzipTrailerDecision::checksum_matches(read_crc, self.checksum.value()) {
      return Err(Self::fail("Corrupt data (CRC32 checksum error)"));
    }
    let read_size = reader.read_int_le()? as u32;
    match GzipTrailerDecision::decide(read_crc, self.checksum.value(), read_size, self.bytes_written) {
      | GzipTrailerDecision::CrcMismatch => Err(Self::fail("Corrupt data (CRC32 checksum error)")),
      | GzipTrailerDecision::SizeMismatch => Err(Self::fail("Corrupt GZIP trailer ISIZE")),
      | GzipTrailerDecision::Accept => {
        self.phase = InflatePhase::ReadHeaders;
        Ok(ParseResult::with_accept_upstream_finish(None, NextParseStep::Same, true))
      },
    }
  }
}

impl ParseStep<ByteString> for InflateDecoderStep {
  fn parse(&mut self, reader: &mut ByteReader) -> Result<ParseResult<ByteString>, ParseError> {
    match self.phase {
      | InflatePhase::ReadHeaders => self.read_headers(reader),
      | InflatePhase::Inflating => self.inflate(reader),
      | InflatePhase::ReadTrailer => self.read_trailer(reader),
    }
  }

  fn can_work_with_partial_data(&self) -> bool {
    self.phase == InflatePhase::Inflating
  }

  fn can_work_without_input(&self) -> bool {
    self.output_pending
  }

  fn on_truncation(&self) -> Truncation {
    if self.gzip {
      Truncation::Fail(StreamError::from_error(ZipError::new("Truncated GZIP stream")))
    } else {
      Truncation::Complete
    }
  }

  fn on_stop(&mut self) {
    self.inflater.end();
  }
}
