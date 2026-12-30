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

//! A command to the manager, a listener or a connection.

use super::{Bind, Connect, Register, WriteCommand};

/// A command to the manager, a listener or a connection. Mirrors `Tcp.Command`.
///
/// [`CloseCommand`](super::CloseCommand) is a type of its own, because a close to a connection that has
/// ended is no dead letter.
#[derive(Clone, Debug)]
pub enum TcpCommand {
  /// Asks the manager to listen for connections.
  Bind(Bind),
  /// Asks the manager to connect to a peer.
  Connect(Connect),
  /// Gives a connection its handler.
  Register(Register),
  /// Asks a listener to stop. The connections that it accepted stay.
  Unbind,
  /// Asks a listener in pull mode to accept up to this many connections. The number takes the place of the one
  /// that is left, and one that is not positive stands for none.
  ResumeAccepting(i32),
  /// Asks a connection to hand on no more bytes, until somebody sends [`ResumeReading`](Self::ResumeReading).
  SuspendReading,
  /// Asks a connection to read again. In pull mode, each of these asks for one [`Received`](super::TcpEvent).
  ResumeReading,
  /// Asks a connection to send bytes.
  Write(WriteCommand),
  /// Asks a connection that refused a write to take writes again. The sender gets
  /// [`WritingResumed`](super::TcpEvent::WritingResumed) once nothing is left to write.
  ResumeWriting,
}
