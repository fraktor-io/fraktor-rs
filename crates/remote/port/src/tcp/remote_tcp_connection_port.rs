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

//! An established connection (`TcpConnection.scala`).

use alloc::vec::Vec;

use super::{ConnectionCloseCommand, ConnectionEvent};

/// A connection that reads only when it is asked to (`pullMode = true`), and never blocks its caller.
///
/// Each event is announced with [`events_ready`](super::RemoteTcpObserver::events_ready). `Closed`,
/// `ConfirmedClosed`, `Aborted` and `ErrorClosed` are the last event of a connection. A connection that is
/// dropped before that is reset, as one whose handler has died (`TcpConnection.scala:345-360`).
pub trait RemoteTcpConnectionPort: Send {
  /// Writes `bytes`, and reports [`WriteAck`](ConnectionEvent::WriteAck). The caller waits for it before the
  /// next write.
  fn write(&mut self, bytes: Vec<u8>);

  /// Reads once, and reports what came. An end of the peer is found by a read, too.
  fn resume_reading(&mut self);

  /// Closes the connection.
  fn close(&mut self, command: ConnectionCloseCommand);

  /// The oldest event that has not been taken.
  fn poll_event(&mut self) -> Option<ConnectionEvent>;
}
