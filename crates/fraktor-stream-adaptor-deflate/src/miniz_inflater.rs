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

//! `java.util.zip.Inflater` on `miniz_oxide`.

use alloc::{boxed::Box, format};

use fraktor_stream_port::{InflateProgress, InflaterPort, IoErrorKind, PortIoError};
use miniz_oxide::{
  inflate::{
    core::{
      decompress,
      inflate_flags::{
        TINFL_FLAG_HAS_MORE_INPUT, TINFL_FLAG_PARSE_ZLIB_HEADER, TINFL_FLAG_USING_NON_WRAPPING_OUTPUT_BUF,
      },
    },
    stream::{inflate, InflateState},
    TINFLStatus,
  },
  DataFormat, MZError, MZFlush, MZStatus, StreamResult,
};

/// A deflate decompressor; raw deflate data when `nowrap`, the zlib format otherwise.
pub struct MinizInflater {
  state: Option<Box<InflateState>>,
  format: DataFormat,
  finished: bool,
  uses_output_dictionary: bool,
}

impl MinizInflater {
  /// A decompressor (`new Inflater(nowrap)`).
  #[must_use]
  pub fn new(nowrap: bool) -> Self {
    let format = if nowrap { DataFormat::Raw } else { DataFormat::Zlib };
    Self { state: Some(InflateState::new_boxed(format)), format, finished: false, uses_output_dictionary: false }
  }
}

impl InflaterPort for MinizInflater {
  fn inflate(&mut self, input: &[u8], output: &mut [u8]) -> Result<InflateProgress, PortIoError> {
    let Some(state) = self.state.as_mut() else {
      return Err(PortIoError::new(IoErrorKind::IllegalState, "Inflater has been closed"));
    };
    if self.finished || (self.uses_output_dictionary && output.is_empty()) {
      return Ok(InflateProgress { consumed: 0, produced: 0, finished: self.finished });
    }
    let result = if output.is_empty() {
      inflate_without_output(state, self.format, input)
    } else {
      self.uses_output_dictionary = true;
      inflate(state, input, output, MZFlush::None)
    };
    match result.status {
      | Ok(MZStatus::StreamEnd) => self.finished = true,
      | Ok(_) | Err(MZError::Buf) => {},
      | Err(error) => {
        return Err(PortIoError::new(IoErrorKind::DataFormat, format!("invalid deflate data: {error:?}")));
      },
    }
    Ok(InflateProgress { consumed: result.bytes_consumed, produced: result.bytes_written, finished: self.finished })
  }

  fn reset(&mut self) {
    if let Some(state) = self.state.as_mut() {
      state.reset(self.format);
    }
    self.finished = false;
    self.uses_output_dictionary = false;
  }

  fn end(&mut self) {
    self.state = None;
  }
}

fn inflate_without_output(state: &mut InflateState, format: DataFormat, input: &[u8]) -> StreamResult {
  // A zero-capacity `java.util.zip.Inflater` stops at the first byte it cannot write. The streaming
  // wrapper's output dictionary would decode ahead and could read the checksum first.
  let mut flags = TINFL_FLAG_HAS_MORE_INPUT | TINFL_FLAG_USING_NON_WRAPPING_OUTPUT_BUF;
  if format == DataFormat::Zlib {
    flags |= TINFL_FLAG_PARSE_ZLIB_HEADER;
  }
  let (status, bytes_consumed, bytes_written) = decompress(state.decompressor(), input, &mut [], 0, flags);
  let status = match status {
    | TINFLStatus::Done => Ok(MZStatus::StreamEnd),
    | TINFLStatus::NeedsMoreInput | TINFLStatus::HasMoreOutput => Ok(MZStatus::Ok),
    | _ => Err(MZError::Data),
  };
  StreamResult { bytes_consumed, bytes_written, status }
}
