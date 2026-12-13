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

//! The operating-system side of `StreamConverters.fromOutputStream` (`OutputStreamGraphStage.scala`).

use crate::PortIoError;

/// A blocking byte sink, written on the stage's (blocking-io) thread.
pub trait BlockingByteSinkPort: Send {
  /// Writes all of `bytes` (`OutputStream.write`).
  ///
  /// # Errors
  /// Returns the write failure.
  fn write_all(&mut self, bytes: &[u8]) -> Result<(), PortIoError>;

  /// Flushes buffered bytes (`OutputStream.flush`).
  ///
  /// # Errors
  /// Returns the flush failure.
  fn flush(&mut self) -> Result<(), PortIoError>;

  /// Closes the stream (`OutputStream.close`).
  ///
  /// # Errors
  /// Returns the close failure.
  fn close(&mut self) -> Result<(), PortIoError>;
}
