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

//! A connected TCP socket as the connection stage drives it (`TcpStages.scala`, `io_tcp.qnt`).

use alloc::vec::Vec;

use super::{TcpCloseCommand, TcpConnectionEvent};
use crate::PortIoError;

/// Sans-IO view of one TCP connection: at most one write in flight, acknowledged by
/// [`TcpConnectionEvent::WriteAck`], and explicit close commands.
pub trait TcpConnectionPort: Send {
  /// Takes ownership of the write buffer. The stage sends the next buffer only
  /// after [`TcpConnectionEvent::WriteAck`] (`singleWriteInFlight`).
  ///
  /// # Errors
  /// Returns the failure when the connection cannot accept the write.
  fn write(&mut self, bytes: Vec<u8>) -> Result<(), PortIoError>;

  /// Sends a close command (`closeOnlyAfterWritesDrained` is the stage's duty).
  fn close(&mut self, command: TcpCloseCommand);

  /// Asks for the next `Received` (`Tcp.ResumeReading`, pull mode).
  fn resume_reading(&mut self);

  /// Returns the next event, or `None` when none is ready.
  fn poll_event(&mut self) -> Option<TcpConnectionEvent>;
}
