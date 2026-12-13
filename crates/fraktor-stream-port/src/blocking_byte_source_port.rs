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

//! The operating-system side of `StreamConverters.fromInputStream` (`InputStreamSource.scala`).

use crate::PortIoError;

/// A blocking byte source, read on the stage's (blocking-io) thread.
pub trait BlockingByteSourcePort: Send {
  /// Reads up to `buffer.len()` bytes, blocking until at least one byte or the end; returns `0` at
  /// the end of the stream (`InputStream.read`, where `-1` is the end).
  ///
  /// # Errors
  /// Returns the read failure.
  fn read(&mut self, buffer: &mut [u8]) -> Result<usize, PortIoError>;

  /// Closes the stream (`InputStream.close`).
  ///
  /// # Errors
  /// Returns the close failure.
  fn close(&mut self) -> Result<(), PortIoError>;
}
