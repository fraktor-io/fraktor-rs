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

//! How a stream ends its connection (`Tcp.CloseCommand`).

/// How to close a connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConnectionCloseCommand {
  /// Writes what was accepted and closes both directions (`Tcp.Close`).
  Close,
  /// Writes what was accepted, ends the output and waits for the end of the peer (`Tcp.ConfirmedClose`).
  ConfirmedClose,
  /// Drops what was not written and resets the connection (`Tcp.Abort`).
  Abort,
}
