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

//! A connection to a peer.

use super::errors::IoError;

/// A connection to a peer. Its selector owns the socket, so a drop of the handle closes nothing.
///
/// No method blocks. One that can do nothing now fails with
/// [`WouldBlock`](super::errors::IoErrorKind::WouldBlock).
pub trait TcpStreamChannel: Send + Sync {
  /// Reads into `dst`, which is not empty, and returns the number of bytes. 0 is the end of the stream.
  ///
  /// # Errors
  ///
  /// Returns why nothing was read.
  fn try_read(&mut self, dst: &mut [u8]) -> Result<usize, IoError>;

  /// Writes the first bytes of `src` and returns their number.
  ///
  /// # Errors
  ///
  /// Returns why nothing was written.
  fn try_write(&mut self, src: &[u8]) -> Result<usize, IoError>;

  /// Ends the outgoing half of the connection.
  ///
  /// # Errors
  ///
  /// Returns why the half could not be ended.
  fn shutdown_write(&mut self) -> Result<(), IoError>;
}
