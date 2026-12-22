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

//! A zstd decompression context (`ZstdDecompressCtx`).

use super::progress::ZstdDecompressProgress;
use crate::PortIoError;

/// One zstd decompression context.
pub trait ZstdDecompressContextPort: Send {
  /// Rejects frames whose window is larger than `2^window_log_max` bytes (`setLongMax`).
  ///
  /// # Errors
  /// Returns `IllegalState` after [`Self::close`], or the libzstd failure.
  fn set_window_log_max(&mut self, window_log_max: i32) -> Result<(), PortIoError>;

  /// Loads a raw dictionary (`loadDict(byte[])`).
  ///
  /// # Errors
  /// Returns `IllegalState` after [`Self::close`], or the libzstd failure.
  fn load_dictionary(&mut self, dictionary: &[u8]) -> Result<(), PortIoError>;

  /// Decompresses from `input` into `output` (`decompressByteBufferStream`).
  ///
  /// # Errors
  /// Returns `IllegalState` after [`Self::close`], or a `Zstd` failure for corrupt input.
  fn decompress_stream(&mut self, input: &[u8], output: &mut [u8]) -> Result<ZstdDecompressProgress, PortIoError>;

  /// Releases the context (`close`).
  fn close(&mut self);
}
