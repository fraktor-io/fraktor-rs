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

//! Events a TCP connection reports to its stage (`Tcp.Received`, `WriteAck`, `ConnectionClosed`
//! subclasses, `TcpStages.scala`, `io_tcp.qnt`).

use alloc::vec::Vec;

use crate::PortIoError;

/// One event from the connection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TcpConnectionEvent {
  /// Bytes arrived (`Tcp.Received`).
  Received(Vec<u8>),
  /// The single write in flight was accepted (`WriteAck`).
  WriteAck,
  /// The peer closed its write side (`Tcp.PeerClosed`).
  PeerClosed,
  /// A `ConfirmedClose` finished in both directions (`Tcp.ConfirmedClosed`).
  ConfirmedClosed,
  /// A `Close` finished (`Tcp.Closed`).
  Closed,
  /// An `Abort` finished (`Tcp.Aborted`).
  Aborted,
  /// The connection failed (`Tcp.ErrorClosed`).
  ErrorClosed(PortIoError),
}
