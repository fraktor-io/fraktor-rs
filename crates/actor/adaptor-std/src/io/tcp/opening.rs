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

//! Makes TCP sockets ready for use.

use std::io::Result as IoResult;
use std::net::SocketAddr;

use crate::io::sys::{apply_tcp_options, io_error, local_address};
use fraktor_actor_port::io::errors::{IoError, IoPhase};
use fraktor_actor_port::io::options::{OptionPhase, SocketOptions};
use fraktor_actor_port::io::requests::{ConnectRequest, ListenRequest};
use socket2::{Domain, Protocol, Socket, Type};

fn open(address: SocketAddr) -> IoResult<Socket> {
  let socket = Socket::new(Domain::for_address(address), Type::STREAM, Some(Protocol::TCP))?;
  socket.set_nonblocking(true)?;
  Ok(socket)
}

/// Opens a listening socket, and tells its address.
pub fn listen(request: &ListenRequest) -> Result<(Socket, SocketAddr), IoError> {
  let failed = |phase| move |error| io_error(&error, phase);
  let socket = open(request.local).map_err(failed(IoPhase::Open))?;
  // A server socket of the JVM starts with `SO_REUSEADDR` where a restarted server needs it. On Windows the
  // option would let another process take the port.
  #[cfg(unix)]
  socket.set_reuse_address(true).map_err(failed(IoPhase::Configure))?;
  apply_tcp_options(&socket, &request.options, OptionPhase::BeforeBind).map_err(failed(IoPhase::Configure))?;
  socket.bind(&request.local.into()).map_err(failed(IoPhase::Bind))?;
  socket.listen(request.backlog).map_err(failed(IoPhase::Bind))?;
  let local = local_address(&socket).map_err(failed(IoPhase::Bind))?;
  Ok((socket, local))
}

/// Opens a socket that can be connected. Its selector starts to connect it once it is registered, as the
/// connection actor of Pekko does (`TcpOutgoingConnection.scala:54-59,108-118`).
pub fn open_client(request: &ConnectRequest) -> Result<Socket, IoError> {
  let failed = |phase| move |error| io_error(&error, phase);
  let socket = open(request.remote).map_err(failed(IoPhase::Open))?;
  apply_tcp_options(&socket, &request.options, OptionPhase::BeforeBind).map_err(failed(IoPhase::Configure))?;
  if let Some(local) = request.local {
    socket.bind(&local.into()).map_err(failed(IoPhase::Bind))?;
  }
  Ok(socket)
}

/// Configures a connection that is established. A peer that has gone already may refuse `TCP_NODELAY`, which
/// is no failure (`TcpConnection.scala:226-235`).
pub fn complete_connect(socket: &Socket, options: &SocketOptions) -> IoResult<()> {
  drop(socket.set_tcp_nodelay(true));
  apply_tcp_options(socket, options, OptionPhase::AfterConnect)
}
