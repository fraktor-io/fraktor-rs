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

//! A native deflate compressor (`java.util.zip.Deflater`, `DeflateCompressor.scala`).

use alloc::vec::Vec;

use crate::{DeflateFlush, PortIoError};

/// One deflate stream: raw (`nowrap`) or with the zlib header and checksum.
pub trait DeflaterPort: Send {
  /// Compresses all of `input` and appends what `flush` releases to `output`.
  ///
  /// # Errors
  /// Returns the codec failure, or `IllegalState` after [`Self::end`].
  fn deflate(&mut self, input: &[u8], flush: DeflateFlush, output: &mut Vec<u8>) -> Result<(), PortIoError>;

  /// Releases the native state (`end`); later calls fail and a second `end` does nothing.
  fn end(&mut self);
}
