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

//! A native deflate decompressor (`java.util.zip.Inflater`, `DeflateDecompressorBase.scala`).

use crate::{InflateProgress, PortIoError};

/// One inflate stream: raw (`nowrap`) or with the zlib header and checksum.
pub trait InflaterPort: Send {
  /// Inflates from `input` into `output`, at most `output.len()` bytes.
  ///
  /// An empty `input` lets the caller drain buffered output. The `output` buffer can be empty
  /// when the stream's chunk limit is zero.
  ///
  /// # Errors
  /// Returns a `DataFormat` failure for corrupt input, or `IllegalState` after [`Self::end`].
  fn inflate(&mut self, input: &[u8], output: &mut [u8]) -> Result<InflateProgress, PortIoError>;

  /// Starts a new stream (`reset`).
  fn reset(&mut self);

  /// Releases the native state (`end`); a second `end` does nothing.
  fn end(&mut self);
}
