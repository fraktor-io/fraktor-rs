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

//! Outbound connections over `tokio::net` (`TcpOutgoingConnection.scala`).

use std::{
  io::{Error, ErrorKind, Result as IoResult},
  net::SocketAddr,
};

use fraktor_remote_port::tcp::{ConnectTarget, RemoteTcpConnectorPort, RemoteTcpObserver};
use tokio::{
  net::{lookup_host, TcpSocket, TcpStream},
  runtime::Handle,
  time::timeout,
};

use super::{ConnectionTask, OpenSocket, PendingObserver};

/// Opens outbound connections on the runtime of a [`Handle`].
#[derive(Clone, Debug)]
pub struct TokioTcpConnector {
  handle: Handle,
}

impl TokioTcpConnector {
  /// Creates a connector whose connections run on the runtime of `handle`.
  #[must_use]
  pub const fn new(handle: Handle) -> Self {
    Self { handle }
  }
}

async fn dial(target: &ConnectTarget) -> IoResult<TcpStream> {
  let mut failure = Error::new(ErrorKind::NotFound, format!("[{}] has no address", target.host));
  for address in lookup_host((target.host.as_str(), target.port)).await? {
    match dial_address(target, address).await {
      | Ok(stream) => return Ok(stream),
      | Err(error) => failure = error,
    }
  }
  Err(failure)
}

async fn dial_address(target: &ConnectTarget, peer: SocketAddr) -> IoResult<TcpStream> {
  let socket = if peer.is_ipv4() { TcpSocket::new_v4()? } else { TcpSocket::new_v6()? };
  if let Some(host) = &target.local_host {
    let local = lookup_host((host.as_str(), 0)).await?.find(|local| local.is_ipv4() == peer.is_ipv4());
    socket.bind(local.ok_or_else(|| Error::new(ErrorKind::AddrNotAvailable, format!("[{host}] has no address")))?)?;
  }
  socket.connect(peer).await
}

impl RemoteTcpConnectorPort for TokioTcpConnector {
  fn connect(&self, target: &ConnectTarget, observer: Box<dyn RemoteTcpObserver>) {
    let (target, observer) = (target.clone(), PendingObserver::new(observer));
    drop(self.handle.spawn(async move {
      let expired =
        || Error::new(ErrorKind::TimedOut, format!("connect timeout of {:?} expired", target.connect_timeout));
      let dialed = timeout(target.connect_timeout, dial(&target)).await.unwrap_or_else(|_| Err(expired()));
      match dialed {
        | Ok(stream) => ConnectionTask::run(OpenSocket::new(stream), observer).await,
        | Err(error) => observer.failed(format!("[{}:{}] {error}", target.host, target.port)),
      }
    }));
  }
}
