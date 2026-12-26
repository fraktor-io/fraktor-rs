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

//! What happens on a connection (`Tcp.Event`).

use alloc::{string::String, vec::Vec};

/// An event of an established connection.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConnectionEvent {
  /// Bytes of the peer, once for each `resume_reading` (`Tcp.Received`).
  Received(Vec<u8>),
  /// The bytes of the last `write` are with the operating system (`TcpConnectionStage.WriteAck`).
  WriteAck,
  /// The peer has ended its output. This side may still write (`Tcp.PeerClosed`).
  PeerClosed,
  /// The connection is closed after [`Close`](super::ConnectionCloseCommand::Close) (`Tcp.Closed`).
  Closed,
  /// Both sides have ended their output after
  /// [`ConfirmedClose`](super::ConnectionCloseCommand::ConfirmedClose) (`Tcp.ConfirmedClosed`).
  ConfirmedClosed,
  /// The connection is reset after [`Abort`](super::ConnectionCloseCommand::Abort) (`Tcp.Aborted`).
  Aborted,
  /// The connection failed, for the reason of the operating system (`Tcp.ErrorClosed`).
  ErrorClosed(String),
}
