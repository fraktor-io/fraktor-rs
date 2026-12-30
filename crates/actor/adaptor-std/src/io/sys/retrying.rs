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

//! Calls of the operating system that a signal may interrupt.

use std::io::{ErrorKind, Result as IoResult};

use fraktor_actor_port::io::errors::{IoError, IoPhase};
use socket2::Socket;

use super::{closed_error, io_error};

/// Calls the operating system for `socket`, again when a signal interrupts the call. A selector has closed the
/// socket that is `None`.
pub fn retried<T>(
  socket: Option<&Socket>,
  phase: IoPhase,
  mut call: impl FnMut(&Socket) -> IoResult<T>,
) -> Result<T, IoError> {
  let socket = socket.ok_or(closed_error(phase))?;
  loop {
    match call(socket) {
      | Err(error) if error.kind() == ErrorKind::Interrupted => {},
      | result => return result.map_err(|error| io_error(&error, phase)),
    }
  }
}
