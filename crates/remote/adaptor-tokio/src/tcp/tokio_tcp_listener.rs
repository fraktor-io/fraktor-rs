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

//! Real-socket `tokio::net::TcpListener` wrapper with Pekko bind/canonical address semantics.

use std::io::Error as IoError;
use std::net::SocketAddr;
use std::sync::Arc;

use fraktor_remote_port::tls::RemoteTlsEnginePort;
use fraktor_remote_port::RemoteFlightRecorderPort;
use tokio::net::{TcpListener, TcpStream};
use tokio::runtime::Handle;

use super::{stream::TokioIncomingConnection, TokioTcpConnection, TokioTlsHandshake};
use crate::{TokioBindConfig, TokioTransportError};

/// Bound Tokio asynchronous TCP listener for Artery connections.
#[derive(Debug)]
pub struct TokioTcpListener {
  listener: TcpListener,
  config: TokioBindConfig,
  canonical_host: String,
  canonical_port: u16,
  bind_host: String,
  bind_port: u16,
  local_addr: SocketAddr,
}

impl TokioTcpListener {
  /// Binds a Tokio TCP socket using `config` and emits flight recorder lifecycle events.
  ///
  /// # Errors
  /// Returns [`TokioTransportError::FailedToBind`] when binding the requested address fails.
  pub async fn bind(
    config: &TokioBindConfig,
    recorder: &dyn RemoteFlightRecorderPort,
  ) -> Result<Self, TokioTransportError> {
    if config.requires_non_tls_warning() {
      recorder.transport_lifecycle("non_tls_warning", config.transport.as_str());
    }
    let bind_host = config.bind_host.as_deref().filter(|h| !h.is_empty()).unwrap_or(&config.canonical_host).to_owned();
    let req_port = config.bind_port.unwrap_or(config.canonical_port);
    let map_err = |err: IoError| {
      let msg = format!("Failed to bind TCP on {bind_host}:{req_port}: {err}");
      recorder.transport_lifecycle("transport_bind_failed", &msg);
      TokioTransportError::FailedToBind(msg)
    };
    let listener = TcpListener::bind((bind_host.as_str(), req_port)).await.map_err(map_err)?;
    let local_addr = listener.local_addr().map_err(map_err)?;
    let bind_port = local_addr.port();
    let canonical_port = if config.canonical_port == 0 { bind_port } else { config.canonical_port };
    let canonical_host = config.canonical_host.clone();
    recorder
      .transport_lifecycle("transport_started", &format!("{canonical_host}:{canonical_port}@{bind_host}:{bind_port}"));
    Ok(Self { listener, config: config.clone(), canonical_host, canonical_port, bind_host, bind_port, local_addr })
  }

  /// Accepts one inbound TCP connection.
  ///
  /// # Errors
  /// Returns [`TokioTransportError::Io`] if accepting or configuring the socket fails, and
  /// [`TokioTransportError::PlaintextRefused`] when the configured transport encrypts.
  pub async fn accept(&self) -> Result<TokioTcpConnection, TokioTransportError> {
    if self.config.transport.is_tls() {
      return Err(TokioTransportError::PlaintextRefused);
    }
    TokioTcpConnection::from_stream(self.accept_stream().await?, &self.config)
  }

  /// Accepts one inbound TCP connection and leaves its TLS handshake to the caller
  /// (`ArteryTcpTransport.scala:253-263`).
  ///
  /// # Errors
  /// Returns [`TokioTransportError::Io`] if accepting the socket fails, and
  /// [`TokioTransportError::Tls`] when `engines` creates no record processor.
  pub async fn accept_tls(
    &self,
    engines: &Arc<dyn RemoteTlsEnginePort>,
  ) -> Result<TokioTlsHandshake, TokioTransportError> {
    let stream = self.accept_stream().await?;
    TokioTlsHandshake::server(stream, &self.bind_host, self.bind_port, &self.config, engines)
  }

  /// Accepts one inbound TCP connection for a stream (`IncomingConnection.flow`, `TcpStages.scala:526-559`).
  /// With a transport that encrypts, that stream is the one that runs TLS.
  ///
  /// # Errors
  /// Returns [`TokioTransportError::Io`] if accepting the socket fails.
  pub async fn accept_incoming(&self) -> Result<TokioIncomingConnection, TokioTransportError> {
    Ok(TokioIncomingConnection::new(self.accept_stream().await?, Handle::current()))
  }

  async fn accept_stream(&self) -> Result<TcpStream, TokioTransportError> {
    let (stream, _) = self.listener.accept().await.map_err(|err| TokioTransportError::Io(err.to_string()))?;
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
