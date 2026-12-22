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

//! `ZstdDecompressCtx` on libzstd.

use fraktor_stream_port::zstd::progress::ZstdDecompressProgress;
use fraktor_stream_port::zstd::ZstdDecompressContextPort;
use fraktor_stream_port::{IoErrorKind, PortIoError};
use zstd::zstd_safe::{DCtx, DParameter, InBuffer, OutBuffer};

use crate::{closed_context_error, zstd_error};

const NAME: &str = "ZstdDecompressCtx";

/// A zstd decompression context.
pub struct ZstdDecompressContext {
  context: Option<DCtx<'static>>,
}

impl ZstdDecompressContext {
  /// A new context (`new ZstdDecompressCtx`).
  #[must_use]
  pub fn new() -> Self {
    Self { context: Some(DCtx::create()) }
  }

  fn context(&mut self) -> Result<&mut DCtx<'static>, PortIoError> {
    self.context.as_mut().ok_or_else(|| closed_context_error(NAME))
  }
}

impl Default for ZstdDecompressContext {
  fn default() -> Self {
    Self::new()
  }
}

impl ZstdDecompressContextPort for ZstdDecompressContext {
  fn set_window_log_max(&mut self, window_log_max: i32) -> Result<(), PortIoError> {
    let context = self.context()?;
    let window_log_max = u32::try_from(window_log_max)
      .map_err(|_| PortIoError::new(IoErrorKind::InvalidArgument, "windowLogMax must not be negative"))?;
    context.set_parameter(DParameter::WindowLogMax(window_log_max)).map(|_| ()).map_err(zstd_error)
  }

  fn load_dictionary(&mut self, dictionary: &[u8]) -> Result<(), PortIoError> {
    self.context()?.load_dictionary(dictionary).map(|_| ()).map_err(zstd_error)
  }

  fn decompress_stream(&mut self, input: &[u8], output: &mut [u8]) -> Result<ZstdDecompressProgress, PortIoError> {
    let context = self.context()?;
    let mut in_buffer = InBuffer::around(input);
    let mut out_buffer = OutBuffer::around(output);
    let hint = context.decompress_stream(&mut out_buffer, &mut in_buffer).map_err(zstd_error)?;
    Ok(ZstdDecompressProgress { consumed: in_buffer.pos(), produced: out_buffer.pos(), frame_complete: hint == 0 })
  }

  fn close(&mut self) {
    self.context = None;
  }
}
