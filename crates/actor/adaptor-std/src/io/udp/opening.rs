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

//! Makes datagram sockets ready for use.

use std::io::Result as IoResult;
use std::net::{Ipv4Addr, SocketAddr};

use super::OpenDatagram;
use crate::io::sys::{apply_udp_options, io_error, is_missing_family, local_address};
use fraktor_actor_port::io::errors::{IoError, IoPhase};
use fraktor_actor_port::io::udp::{UdpOpenRequest, UdpSocketOption};
use socket2::{Domain, Protocol, Socket, Type};

#[cfg(all(test, unix))]
#[path = "opening_test.rs"]
mod tests;

/// Opens the socket of `request`.
pub fn open(request: &UdpOpenRequest) -> Result<OpenDatagram, IoError> {
  match request {
    | UdpOpenRequest::Bind { local, options } => {
      let socket = configured(Domain::for_address(*local), options)?;
      bind(&socket, *local)?;
      opened(socket, None, local.is_ipv6())
    },
    | UdpOpenRequest::SimpleSender { options } => {
      let (socket, is_ipv6) = of_any_family(raw).map_err(|error| io_error(&error, IoPhase::Open))?;
      configure(&socket, options)?;
      // Winsock tells no address of a socket that has not sent.
      let local = local_address(&socket).unwrap_or_else(|_| (Ipv4Addr::UNSPECIFIED, 0).into());
      Ok(OpenDatagram { socket, local, peer: None, is_ipv6 })
    },
    | UdpOpenRequest::Connect { remote, local, options } => {
      let socket = configured(Domain::for_address(*remote), options)?;
      if let Some(local) = local {
        bind(&socket, *local)?;
      }
      socket.connect(&(*remote).into()).map_err(|error| io_error(&error, IoPhase::Connect))?;
      opened(socket, Some(*remote), remote.is_ipv6())
    },
  }
}

fn bind(socket: &Socket, local: SocketAddr) -> Result<(), IoError> {
  socket.bind(&local.into()).map_err(|error| io_error(&error, IoPhase::Bind))
}

fn opened(socket: Socket, peer: Option<SocketAddr>, is_ipv6: bool) -> Result<OpenDatagram, IoError> {
  let local = local_address(&socket).map_err(|error| io_error(&error, IoPhase::Bind))?;
  Ok(OpenDatagram { socket, local, peer, is_ipv6 })
}

fn configured(domain: Domain, options: &[UdpSocketOption]) -> Result<Socket, IoError> {
  let socket = raw(domain).map_err(|error| io_error(&error, IoPhase::Open))?;
  configure(&socket, options)?;
  Ok(socket)
}

fn configure(socket: &Socket, options: &[UdpSocketOption]) -> Result<(), IoError> {
  apply_udp_options(socket, options).map_err(|error| io_error(&error, IoPhase::Configure))
}

fn raw(domain: Domain) -> IoResult<Socket> {
  let socket = Socket::new(domain, Type::DGRAM, Some(Protocol::UDP))?;
  socket.set_nonblocking(true)?;
  if domain == Domain::IPV6 {
    // One socket reaches the peers of both families, as a datagram channel of the JVM does.
    socket.set_only_v6(false)?;
  }
  Ok(socket)
}

/// Opens an IPv6 socket, or an IPv4 one on a host that has no IPv6, and tells whether it is IPv6. A host that
/// refuses for another reason has IPv6, whose peers an IPv4 socket would not reach.
fn of_any_family<T>(open: impl Fn(Domain) -> IoResult<T>) -> IoResult<(T, bool)> {
  match open(Domain::IPV6) {
    | Err(error) if is_missing_family(&error) => Ok((open(Domain::IPV4)?, false)),
    | opened => Ok((opened?, true)),
  }
}
