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

//! Real-socket `std::net::TcpListener` wrapper with Pekko bind/canonical address semantics.

use std::io::{Error as IoError, ErrorKind, Result as IoResult};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::{Arc, Weak};

use fraktor_remote_port::tls::RemoteTlsEnginePort;
use fraktor_remote_port::RemoteFlightRecorderPort;

use crate::tcp::{
  listener_wait::ListenerWait, stream::StdIncomingConnection, StdTcpConnection, TcpBindConfig, TcpTransportError,
};
use crate::tls::StdTlsHandshake;

/// Bound standard-library TCP listener for Artery connections.
#[derive(Debug)]
pub struct StdTcpListener {
  listener: TcpListener,
  wait: Arc<ListenerWait>,
  config: TcpBindConfig,
  canonical_host: String,
  canonical_port: u16,
  bind_host: String,
  bind_port: u16,
  local_addr: SocketAddr,
}

impl StdTcpListener {
  /// Binds a TCP socket using `config` and emits flight recorder lifecycle events.
  ///
  /// This takes every descriptor that the listener needs before its first connection. A bind that fails closes the
  /// socket, so the address is free (`TcpListener.scala:82-94`, `:154-163`).
  ///
  /// # Errors
  ///
  /// Returns [`TcpTransportError::FailedToBind`] when binding the requested address fails, also for want of descriptors.
  pub fn bind(config: &TcpBindConfig, recorder: &dyn RemoteFlightRecorderPort) -> Result<Self, TcpTransportError> {
    if config.requires_non_tls_warning() {
      recorder.transport_lifecycle("non_tls_warning", config.transport.as_str());
    }
    let bind_host = config.bind_host.as_deref().filter(|h| !h.is_empty()).unwrap_or(&config.canonical_host).to_owned();
    let req_port = config.bind_port.unwrap_or(config.canonical_port);
    let map_err = |err: IoError| {
      let msg = format!("Failed to bind TCP on {bind_host}:{req_port}: {err}");
      recorder.transport_lifecycle("transport_bind_failed", &msg);
      TcpTransportError::FailedToBind(msg)
    };
    let listener = TcpListener::bind((bind_host.as_str(), req_port)).map_err(map_err)?;
    let local_addr = listener.local_addr().map_err(map_err)?;
    let wait = Arc::new(ListenerWait::open().map_err(map_err)?);
    let bind_port = local_addr.port();
    let canonical_port = if config.canonical_port == 0 { bind_port } else { config.canonical_port };
    let canonical_host = config.canonical_host.clone();
    recorder
      .transport_lifecycle("transport_started", &format!("{canonical_host}:{canonical_port}@{bind_host}:{bind_port}"));
    Ok(Self {
      listener,
      wait,
      config: config.clone(),
      canonical_host,
      canonical_port,
      bind_host,
      bind_port,
      local_addr,
    })
  }

  /// Accepts one inbound TCP connection.
  ///
  /// # Errors
  ///
  /// Returns [`TcpTransportError::Io`] if accepting or configuring the socket fails, and
  /// [`TcpTransportError::PlaintextRefused`] when the configured transport encrypts.
  pub fn accept(&self) -> Result<StdTcpConnection, TcpTransportError> {
    if self.config.transport.is_tls() {
      return Err(TcpTransportError::PlaintextRefused);
    }
    StdTcpConnection::from_stream(self.accept_stream()?, &self.config)
  }

  /// Accepts one inbound TCP connection and leaves its TLS handshake to the caller
  /// (`ArteryTcpTransport.scala:253-263`).
  ///
  /// # Errors
  ///
  /// Returns [`TcpTransportError::Io`] if accepting the socket fails, and [`TcpTransportError::Tls`]
  /// when `engines` creates no record processor.
  pub fn accept_tls(&self, engines: &Arc<dyn RemoteTlsEnginePort>) -> Result<StdTlsHandshake, TcpTransportError> {
    StdTlsHandshake::server(self.accept_stream()?, &self.bind_host, self.bind_port, &self.config, engines)
  }

  /// Accepts one inbound TCP connection for a stream (`IncomingConnection.flow`, `TcpStages.scala:526-559`).
  /// With a transport that encrypts, that stream is the one that runs TLS.
  ///
  /// # Errors
  ///
  /// Returns [`TcpTransportError::Io`] if accepting the socket fails.
  pub fn accept_incoming(&self) -> Result<StdIncomingConnection, TcpTransportError> {
    Ok(StdIncomingConnection::new(self.accept_stream()?))
  }

  /// Lets [`poll_incoming`](Self::poll_incoming) come back without a connection (`TcpListener.scala:62`).
  pub(in crate::tcp) fn stop_blocking(&self) -> IoResult<()> {
    self.listener.set_nonblocking(true)
  }

  /// Accepts the connection that has waited longest, if there is one (`TcpListener.scala:135-145`). It comes after
  /// [`stop_blocking`](Self::stop_blocking).
  pub(in crate::tcp) fn poll_incoming(&self) -> Result<Option<StdIncomingConnection>, TcpTransportError> {
    let accepted = match self.listener.accept() {
      // Some systems hand the mode of the listener on to its connections, whose threads wait for their peer.
      | Ok((stream, _)) => stream.set_nonblocking(false).map(|()| Some(StdIncomingConnection::new(stream))),
      | Err(error) if error.kind() == ErrorKind::WouldBlock => Ok(None),
      | Err(error) => Err(error),
    };
    accepted.map_err(|error| TcpTransportError::Io(error.to_string()))
  }

  /// What ends [`wait_incoming`](Self::wait_incoming), for as long as the listener is there.
  pub(in crate::tcp) fn wait(&self) -> Weak<ListenerWait> {
    Arc::downgrade(&self.wait)
  }

  /// Blocks until a connection waits or [`wait`](Self::wait) is ended, as a selector does for a listener whose interest
  /// is `OP_ACCEPT` (`TcpListener.scala:105-107`). A signal ends the wait too.
  pub(in crate::tcp) fn wait_incoming(&self) -> Result<(), TcpTransportError> {
    self.wait.until_incoming(&self.listener).map_err(|error| TcpTransportError::Io(error.to_string()))
  }

  fn accept_stream(&self) -> Result<TcpStream, TcpTransportError> {
    let (stream, _) = self.listener.accept().map_err(|err| TcpTransportError::Io(err.to_string()))?;
    Ok(stream)
  }

  /// Stops the listener and records the shutdown event.
  pub fn close(self, recorder: &dyn RemoteFlightRecorderPort) {
    drop(self.listener);
    recorder.transport_lifecycle("transport_stopped", "closed");
  }

  /// Returns the resolved canonical hostname.
  #[must_use]
  pub fn canonical_host(&self) -> &str {
    &self.canonical_host
  }
  /// Returns the resolved canonical port.
  #[must_use]
  pub const fn canonical_port(&self) -> u16 {
    self.canonical_port
  }
  /// Returns the configured bind hostname.
  #[must_use]
  pub fn bind_host(&self) -> &str {
    &self.bind_host
  }
  /// Returns the actual bound OS port.
  #[must_use]
  pub const fn bind_port(&self) -> u16 {
    self.bind_port
  }
  /// Returns the OS-assigned local socket address.
  #[must_use]
  pub const fn local_addr(&self) -> SocketAddr {
    self.local_addr
  }
}
