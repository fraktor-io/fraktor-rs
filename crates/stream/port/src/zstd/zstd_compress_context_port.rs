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

//! A zstd compression context (`ZstdCompressCtx`).

use super::progress::ZstdCompressProgress;
use super::{ZstdDictCompressPort, ZstdEndDirective};
use crate::PortIoError;

/// One zstd compression context.
pub trait ZstdCompressContextPort: Send {
  /// Sets the compression level (`setLevel`).
  ///
  /// # Errors
  /// Returns `IllegalState` after [`Self::close`], or the libzstd failure.
  fn set_level(&mut self, level: i32) -> Result<(), PortIoError>;

  /// Limits the window to `2^window_log` bytes (`setWindowLog`).
  ///
  /// # Errors
  /// Returns `IllegalState` after [`Self::close`], or the libzstd failure.
  fn set_window_log(&mut self, window_log: i32) -> Result<(), PortIoError>;

  /// Loads a raw dictionary (`loadDict(byte[])`).
  ///
  /// # Errors
  /// Returns `IllegalState` after [`Self::close`], or the libzstd failure.
  fn load_dictionary(&mut self, dictionary: &[u8]) -> Result<(), PortIoError>;

  /// References a digested dictionary (`loadDict(ZstdDictCompress)`).
  ///
  /// # Errors
  /// Returns `IllegalState` when either is closed, or the libzstd failure.
  fn load_dict_compress(&mut self, dictionary: &dyn ZstdDictCompressPort) -> Result<(), PortIoError>;

  /// Compresses from `input` into `output` under `directive` (`compressByteBufferStream`).
  ///
  /// # Errors
  /// Returns `IllegalState` after [`Self::close`], or a `Zstd` failure.
  fn compress_stream(
    &mut self,
    input: &[u8],
    output: &mut [u8],
    directive: ZstdEndDirective,
  ) -> Result<ZstdCompressProgress, PortIoError>;

  /// Releases the context (`close`); later calls fail with `IllegalState`.
  fn close(&mut self);
}
