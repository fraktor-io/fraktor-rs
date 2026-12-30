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

//! The commands that end a connection.

use crate::kernel::actor::dead_letter::DeadLetterSuppression;

/// The commands that end a connection. Mirrors `Tcp.CloseCommand`.
///
/// The handler and the sender get a [`ConnectionClosed`](super::ConnectionClosed) once the socket is
/// closed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CloseCommand {
  /// Finishes the write that the connection has, and closes the socket.
  Close,
  /// Resets the connection at once.
  Abort,
}

impl DeadLetterSuppression for CloseCommand {}
