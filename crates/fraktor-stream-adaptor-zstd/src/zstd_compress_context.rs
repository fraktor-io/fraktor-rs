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

//! `ZstdCompressCtx` on libzstd.

use std::sync::Arc;

use fraktor_stream_port::zstd::progress::ZstdCompressProgress;
use fraktor_stream_port::zstd::{ZstdCompressContextPort, ZstdDictCompressPort, ZstdEndDirective};
use fraktor_stream_port::{IoErrorKind, PortIoError};
use zstd::zstd_safe::{zstd_sys::ZSTD_EndDirective, CCtx, CDict, CParameter, InBuffer, OutBuffer};

use crate::{closed_context_error, zstd_error, ZstdDictCompress};

const NAME: &str = "ZstdCompressCtx";

/// A zstd compression context; it keeps a referenced digested dictionary alive.
pub struct ZstdCompressContext {
  context: Option<CCtx<'static>>,
  dictionary: Option<Arc<CDict<'static>>>,
}

impl ZstdCompressContext {
  /// A new context (`new ZstdCompressCtx`).
  #[must_use]
  pub fn new() -> Self {
    Self { context: Some(CCtx::create()), dictionary: None }
  }

  fn context(&mut self) -> Result<&mut CCtx<'static>, PortIoError> {
    self.context.as_mut().ok_or_else(|| closed_context_error(NAME))
  }
}

impl Default for ZstdCompressContext {
  fn default() -> Self {
    Self::new()
  }
}

impl ZstdCompressContextPort for ZstdCompressContext {
  fn set_level(&mut self, level: i32) -> Result<(), PortIoError> {
    self.context()?.set_parameter(CParameter::CompressionLevel(level)).map(|_| ()).map_err(zstd_error)
  }

  fn set_window_log(&mut self, window_log: i32) -> Result<(), PortIoError> {
    let context = self.context()?;
    let window_log = u32::try_from(window_log)
      .map_err(|_| PortIoError::new(IoErrorKind::InvalidArgument, "windowLog must not be negative"))?;
    context.set_parameter(CParameter::WindowLog(window_log)).map(|_| ()).map_err(zstd_error)
  }

  fn load_dictionary(&mut self, dictionary: &[u8]) -> Result<(), PortIoError> {
    self.context()?.load_dictionary(dictionary).map(|_| ()).map_err(zstd_error)
  }

  fn load_dict_compress(&mut self, dictionary: &dyn ZstdDictCompressPort) -> Result<(), PortIoError> {
    let Some(native) = dictionary.as_any().downcast_ref::<ZstdDictCompress>() else {
      return Err(PortIoError::new(IoErrorKind::InvalidArgument, "the dictionary is not a libzstd dictionary"));
    };
    let shared = native.shared().ok_or_else(|| closed_context_error("ZstdDictCompress"))?;
    self.context()?.ref_cdict(&shared).map(|_| ()).map_err(zstd_error)?;
    self.dictionary = Some(shared);
    Ok(())
  }

  fn compress_stream(
    &mut self,
    input: &[u8],
    output: &mut [u8],
    directive: ZstdEndDirective,
  ) -> Result<ZstdCompressProgress, PortIoError> {
    let end = match directive {
      | ZstdEndDirective::Continue => ZSTD_EndDirective::ZSTD_e_continue,
      | ZstdEndDirective::Flush => ZSTD_EndDirective::ZSTD_e_flush,
      | ZstdEndDirective::End => ZSTD_EndDirective::ZSTD_e_end,
    };
    let context = self.context()?;
    let mut in_buffer = InBuffer::around(input);
    let mut out_buffer = OutBuffer::around(output);
    let remaining = context.compress_stream2(&mut out_buffer, &mut in_buffer, end).map_err(zstd_error)?;
    Ok(ZstdCompressProgress { consumed: in_buffer.pos(), produced: out_buffer.pos(), flushed: remaining == 0 })
  }

  fn close(&mut self) {
    self.context = None;
    self.dictionary = None;
  }
}
