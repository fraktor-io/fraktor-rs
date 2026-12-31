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

//! A socket at its selector, with the requests that have not ended.

use std::net::SocketAddr;

use fraktor_actor_domain::io::{ConnectWait, SelectorRequests};
use fraktor_actor_port::io::ids::OperationId;
use fraktor_actor_port::io::options::SocketOptions;
use fraktor_actor_port::io::IoEvent;

use super::{Connecting, SocketCell};

#[cfg(all(test, unix))]
#[path = "registration_test.rs"]
mod tests;

/// A socket at its selector, with the requests that have not ended.
pub struct Registration {
  pub socket: SocketCell,
  /// What the selector posts once it has the socket.
  pub started: Option<IoEvent>,
  pub connecting: Option<Connecting>,
  pub accept: Option<OperationId>,
  /// How many connections the listener has accepted.
  pub accepted: u64,
  pub read: Option<OperationId>,
  pub write: Option<OperationId>,
}

impl Registration {
  /// A socket that is ready for use, as `started` tells.
  pub const fn started(socket: SocketCell, started: IoEvent) -> Self {
    Self { socket, started: Some(started), connecting: None, accept: None, accepted: 0, read: None, write: None }
  }

  /// A socket that the thread of the selector connects once it is registered.
  pub const fn connecting(socket: SocketCell, op: OperationId, remote: SocketAddr, options: SocketOptions) -> Self {
    let connecting = Some(Connecting { op: Some(op), remote, options });
    Self { socket, started: None, connecting, accept: None, accepted: 0, read: None, write: None }
  }

  /// The requests, by which the selector decides what it waits for and what a ready socket ends.
  pub const fn requests(&self) -> SelectorRequests {
    let connect = match &self.connecting {
      | None => ConnectWait::NoConnect,
      | Some(Connecting { op: None, .. }) => ConnectWait::Unasked,
      | Some(Connecting { op: Some(_), .. }) => ConnectWait::Asked,
    };
    SelectorRequests { connect, accept: self.accept.is_some(), read: self.read.is_some(), write: self.write.is_some() }
  }
}
