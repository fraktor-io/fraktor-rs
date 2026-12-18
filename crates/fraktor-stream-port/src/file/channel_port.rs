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

//! An open file channel (`java.nio.channels.FileChannel` as `IOSources.scala` and
//! `FileOutputStage.scala` use it).

use crate::PortIoError;

/// Positional reads, sequential writes, and close of one open file.
pub trait FileChannelPort: Send {
  /// Reads `buffer.len()` bytes at `position` without moving the position of later writes
  /// (`FileChannel.read(buffer, position)`). Returns fewer bytes only when the file ends, and `0` at
  /// the end of the file: the file source treats a short read as the end of the file
  /// (`IOSources.scala:117-128`), so an implementation reads again until the buffer is full.
  ///
  /// # Errors
  /// Returns the read failure.
  fn read_at(&mut self, buffer: &mut [u8], position: u64) -> Result<usize, PortIoError>;

  /// Writes all of `bytes` at the current position (`FileChannel.write`).
  ///
  /// # Errors
  /// Returns the write failure.
  fn write_all(&mut self, bytes: &[u8]) -> Result<(), PortIoError>;

  /// Forces written bytes to the storage device (`FileChannel.force(true)`).
  ///
  /// # Errors
  /// Returns the flush failure.
  fn force(&mut self) -> Result<(), PortIoError>;

  /// Closes the channel. Closing twice is a no-op.
  ///
  /// # Errors
  /// Returns the close failure.
  fn close(&mut self) -> Result<(), PortIoError>;
}
