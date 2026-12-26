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
  net::{IpAddr, SocketAddr, TcpStream, ToSocketAddrs},
  sync::{
    mpsc::{channel, RecvTimeoutError},
    Arc,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_remote_port::tcp::{ConnectTarget, RemoteTcpConnectorPort, RemoteTcpObserver};
use socket2::{Domain, Protocol, SockAddr, Socket, Type};

use super::StdStreamConnection;

#[cfg(test)]
#[path = "std_tcp_connector_test.rs"]
mod tests;

/// Opens each outbound connection on a thread of its own, which then reads from it.
#[derive(Clone, Copy, Debug, Default)]
pub struct StdTcpConnector;

/// The end of an attempt to connect, lookups of names included (`TcpOutgoingConnection.scala:58,99-100`).
struct Deadline {
  started: Instant,
  timeout: Duration,
}

impl Deadline {
  fn after(timeout: Duration) -> Self {
    Self { started: Instant::now(), timeout }
  }

  fn expired(&self) -> Error {
    Error::new(ErrorKind::TimedOut, format!("connect timeout of {:?} expired", self.timeout))
  }

  fn left(&self) -> IoResult<Duration> {
    let left = self.timeout.saturating_sub(self.started.elapsed());
    if left.is_zero() {
      Err(self.expired())
    } else {
      Ok(left)
    }
  }

  /// Runs `lookup` on a thread of its own, because `std` cannot interrupt one. A lookup that comes too late ends
  /// unheard.
  fn wait_for(&self, lookup: impl FnOnce() -> IoResult<Vec<SocketAddr>> + Send + 'static) -> IoResult<Vec<SocketAddr>> {
    let left = self.left()?;
    let (answer, answered) = channel();
    thread::Builder::new().name("fraktor-remote-dns".to_owned()).spawn(move || drop(answer.send(lookup())))?;
    answered.recv_timeout(left).unwrap_or_else(|error| {
      Err(match error {
        | RecvTimeoutError::Timeout => self.expired(),
        | RecvTimeoutError::Disconnected => Error::other("the lookup has panicked"),
      })
    })
  }

  fn resolve(&self, host: &str, port: u16) -> IoResult<Vec<SocketAddr>> {
    if let Ok(address) = host.parse::<IpAddr>() {
      return Ok(vec![(address, port).into()]);
    }
    let host = host.to_owned();
    self.wait_for(move || Ok((host.as_str(), port).to_socket_addrs()?.collect()))
  }
}

fn dial(target: &ConnectTarget) -> IoResult<TcpStream> {
  let deadline = Deadline::after(target.connect_timeout);
  let mut failure = Error::new(ErrorKind::NotFound, format!("[{}] has no address", target.host));
  for address in deadline.resolve(&target.host, target.port)? {
    deadline.left()?;
    let socket = Socket::new(Domain::for_address(address), Type::STREAM, Some(Protocol::TCP))?;
    let connected = bind_local(&socket, target, address, &deadline)
      .and_then(|()| socket.connect_timeout(&SockAddr::from(address), deadline.left()?));
    match connected {
      | Ok(()) => return Ok(socket.into()),
      | Err(error) => failure = error,
    }
  }
  Err(failure)
}

fn bind_local(socket: &Socket, target: &ConnectTarget, peer: SocketAddr, deadline: &Deadline) -> IoResult<()> {
  let Some(host) = &target.local_host else { return Ok(()) };
  let local = deadline.resolve(host, 0)?.into_iter().find(|local| local.is_ipv4() == peer.is_ipv4());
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
