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

//! How a TCP connection stage closes the connection (`Tcp.Close`, `ConfirmedClose`, `Abort`,
//! `TcpStages.scala`, `io_tcp.qnt`).

/// The close command a TCP connection stage sends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TcpCloseCommand {
  /// Close both directions after pending writes (`Tcp.Close`).
  Close,
  /// Half-close: close the write side and keep reading (`Tcp.ConfirmedClose`).
  ConfirmedClose,
  /// Reset the connection, dropping pending writes (`Tcp.Abort`).
  Abort,
}
