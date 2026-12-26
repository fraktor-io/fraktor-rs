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

//! Outbound connections over `std::net` (`TcpOutgoingConnection.scala`).

use std::{
  io::{Error, ErrorKind, Result as IoResult},
  net::{SocketAddr, TcpStream, ToSocketAddrs},
  sync::Arc,
  thread,
  time::Instant,
};

use fraktor_remote_port::tcp::{ConnectTarget, RemoteTcpConnectorPort, RemoteTcpObserver};
use socket2::{Domain, Protocol, SockAddr, Socket, Type};

use super::StdStreamConnection;

/// Opens each outbound connection on a thread of its own, which then reads from it.
#[derive(Clone, Copy, Debug, Default)]
pub struct StdTcpConnector;

fn dial(target: &ConnectTarget) -> IoResult<TcpStream> {
  let started = Instant::now();
  let mut failure = Error::new(ErrorKind::NotFound, format!("[{}] has no address", target.host));
  for address in (target.host.as_str(), target.port).to_socket_addrs()? {
    let left = target.connect_timeout.saturating_sub(started.elapsed());
    if left.is_zero() {
      return Err(Error::new(ErrorKind::TimedOut, format!("connect timeout of {:?} expired", target.connect_timeout)));
    }
    let socket = Socket::new(Domain::for_address(address), Type::STREAM, Some(Protocol::TCP))?;
    let connected =
      bind_local(&socket, target, address).and_then(|()| socket.connect_timeout(&SockAddr::from(address), left));
    match connected {
      | Ok(()) => return Ok(socket.into()),
      | Err(error) => failure = error,
    }
  }
  Err(failure)
}

fn bind_local(socket: &Socket, target: &ConnectTarget, peer: SocketAddr) -> IoResult<()> {
  let Some(host) = &target.local_host else { return Ok(()) };
  let local = (host.as_str(), 0).to_socket_addrs()?.find(|local| local.is_ipv4() == peer.is_ipv4());
  let local = local.ok_or_else(|| Error::new(ErrorKind::AddrNotAvailable, format!("[{host}] has no address")))?;
  socket.bind(&SockAddr::from(local))
}

impl RemoteTcpConnectorPort for StdTcpConnector {
  fn connect(&self, target: &ConnectTarget, observer: Box<dyn RemoteTcpObserver>) {
    let observer: Arc<dyn RemoteTcpObserver> = Arc::from(observer);
    let (target, dialing) = (target.clone(), Arc::clone(&observer));
    let started = thread::Builder::new().name("fraktor-remote-tcp-out".to_owned()).spawn(move || {
      match dial(&target).and_then(|stream| StdStreamConnection::open(stream, &dialing)) {
        | Ok((connection, reader)) => {
          dialing.connected(Box::new(connection));
          drop(dialing);
          reader.run();
        },
        | Err(error) => dialing.connect_failed(format!("[{}:{}] {error}", target.host, target.port)),
      }
    });
    if let Err(error) = started {
      observer.connect_failed(error.to_string());
    }
  }
}
