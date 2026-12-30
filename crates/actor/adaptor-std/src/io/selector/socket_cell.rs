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

//! A socket that its selector closes while a channel may still use it.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use fraktor_actor_port::io::requests::CloseMode;
use socket2::Socket;

use crate::io::sys::close_with_reset;

/// A socket that its selector closes while a channel may still use it.
///
/// The lock is held for one call that does not block. So the number of a closed socket, which the operating
/// system gives to the next one, is never used by a channel that comes too late.
#[derive(Clone)]
pub struct SocketCell(Arc<Mutex<Option<Socket>>>);

impl SocketCell {
  /// Shares `socket`.
  pub fn new(socket: Socket) -> Self {
    Self(Arc::new(Mutex::new(Some(socket))))
  }

  /// Keeps the selector from closing the socket. The caller lets go after one call that does not block.
  pub fn lock(&self) -> MutexGuard<'_, Option<Socket>> {
    self.0.lock().unwrap_or_else(PoisonError::into_inner)
  }

  /// Closes the socket. No call runs any more when this returns.
  pub fn close(&self, mode: CloseMode) {
    let socket = self.lock().take();
    if let (Some(socket), CloseMode::Abort) = (&socket, mode) {
      // Pekko closes a socket that refuses the option all the same (`TcpConnection.scala:372-379`).
      drop(close_with_reset(socket));
    }
    drop(socket);
  }
}
