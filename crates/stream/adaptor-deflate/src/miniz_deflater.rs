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

//! `java.util.zip.Deflater` on `miniz_oxide`.

use alloc::{boxed::Box, format, vec, vec::Vec};

use fraktor_stream_port::{DeflateFlush, DeflaterPort, IoErrorKind, PortIoError};
use miniz_oxide::{
  deflate::{
    core::{create_comp_flags_from_zip_params, CompressorOxide},
    stream::deflate,
  },
  MZError, MZFlush, MZStatus,
};

const BUFFER_SIZE: usize = 65_536;
const DEFAULT_LEVEL: i32 = 6;
const WINDOW_BITS: i32 = 15;

/// A deflate compressor; raw deflate data when `nowrap`, the zlib format otherwise.
pub struct MinizDeflater {
  compressor: Option<Box<CompressorOxide>>,
  buffer: Vec<u8>,
}

impl MinizDeflater {
  /// A compressor at `level`, 0 to 9 or -1 for the default (`new Deflater(level, nowrap)`).
  ///
  /// # Errors
  /// Returns `InvalidArgument` for a level outside the range.
  pub fn new(level: i32, nowrap: bool) -> Result<Self, PortIoError> {
    if !(-1..=9).contains(&level) {
      return Err(PortIoError::new(IoErrorKind::InvalidArgument, format!("invalid compression level {level}")));
    }
    let level = if level == -1 { DEFAULT_LEVEL } else { level };
    let window_bits = if nowrap { -WINDOW_BITS } else { WINDOW_BITS };
    let flags = create_comp_flags_from_zip_params(level, window_bits, 0);
    Ok(Self { compressor: Some(Box::new(CompressorOxide::new(flags))), buffer: vec![0; BUFFER_SIZE] })
  }
}

impl DeflaterPort for MinizDeflater {
  fn deflate(&mut self, input: &[u8], flush: DeflateFlush, output: &mut Vec<u8>) -> Result<(), PortIoError> {
    let Some(compressor) = self.compressor.as_mut() else {
      return Err(PortIoError::new(IoErrorKind::IllegalState, "Deflater has been closed"));
    };
    let mode = match flush {
      | DeflateFlush::None => MZFlush::None,
      | DeflateFlush::Sync => MZFlush::Sync,
      | DeflateFlush::Finish => MZFlush::Finish,
    };
    let mut remaining = input;
    loop {
      let result = deflate(compressor, remaining, &mut self.buffer, mode);
      output.extend_from_slice(&self.buffer[..result.bytes_written]);
      remaining = &remaining[result.bytes_consumed..];
      match result.status {
        | Ok(MZStatus::StreamEnd) if remaining.is_empty() => return Ok(()),
        | Err(MZError::Buf) if remaining.is_empty() && mode != MZFlush::Finish => return Ok(()),
        | Ok(MZStatus::StreamEnd) | Err(MZError::Buf) => {
          return Err(PortIoError::new(IoErrorKind::IllegalState, "Deflater stopped before completing the request"));
        },
        | Ok(_) if remaining.is_empty() && mode != MZFlush::Finish && result.bytes_written < self.buffer.len() => {
          return Ok(());
        },
        | Ok(_) => {},
        | Err(error) => {
          return Err(PortIoError::new(IoErrorKind::DataFormat, format!("deflate failed: {error:?}")));
        },
      }
    }
  }

  fn end(&mut self) {
    self.compressor = None;
  }
}
