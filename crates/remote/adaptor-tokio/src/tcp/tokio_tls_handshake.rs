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

//! A TLS handshake over a Tokio socket (`TLSActor.scala:525-538`).

use std::{fmt, sync::Arc};

use fraktor_remote_port::tls::{RemoteTlsEnginePort, TlsError, TlsRecordProcessor};
use tokio::{
  io::{AsyncReadExt, AsyncWriteExt},
  net::TcpStream,
};

use super::TokioTcpConnection;
use crate::{TokioBindConfig, TokioTransportError};

/// A connection whose handshake has not succeeded. It becomes a [`TokioTcpConnection`] only when both the
/// record processor and the engine provider accept the peer, so no byte of a refused peer is ever read as a frame.
///
/// A listener hands it out before the handshake, so that a slow peer does not hold up the next one.
#[must_use = "the connection is not usable before `complete`"]
pub struct TokioTlsHandshake {
  stream: TcpStream,
  config: TokioBindConfig,
  processor: Box<dyn TlsRecordProcessor>,
  engines: Arc<dyn RemoteTlsEnginePort>,
  hostname: String,
  is_client: bool,
}

impl TokioTlsHandshake {
  pub(super) fn client(
    stream: TcpStream,
    hostname: &str,
    port: u16,
    config: &TokioBindConfig,
    engines: &Arc<dyn RemoteTlsEnginePort>,
  ) -> Result<Self, TokioTransportError> {
    let processor = engines.create_client_processor(hostname, port).map_err(TokioTransportError::Tls)?;
    Ok(Self::with_processor(stream, hostname, config, engines, processor, true))
  }

  pub(super) fn server(
    stream: TcpStream,
    hostname: &str,
    port: u16,
    config: &TokioBindConfig,
    engines: &Arc<dyn RemoteTlsEnginePort>,
  ) -> Result<Self, TokioTransportError> {
    let processor = engines.create_server_processor(hostname, port).map_err(TokioTransportError::Tls)?;
    Ok(Self::with_processor(stream, hostname, config, engines, processor, false))
  }

  fn with_processor(
    stream: TcpStream,
    hostname: &str,
    config: &TokioBindConfig,
    engines: &Arc<dyn RemoteTlsEnginePort>,
    processor: Box<dyn TlsRecordProcessor>,
    is_client: bool,
  ) -> Self {
    let (config, hostname) = (config.clone(), hostname.to_owned());
    Self { stream, config, processor, engines: Arc::clone(engines), hostname, is_client }
  }

  /// Runs the handshake and asks the engine provider about the session. A refusal closes the
  /// socket, and so does a caller who gives up waiting and drops the future.
  ///
  /// With TLSv1.3, a client learns only at its next read that the server refused its certificate.
  ///
  /// # Errors
  ///
  /// Returns [`TokioTransportError::Tls`] when one side refuses the other, and [`TokioTransportError::Io`]
  /// when the socket fails.
  pub async fn complete(mut self) -> Result<TokioTcpConnection, TokioTransportError> {
    let early = self.run().await?;
    TokioTcpConnection::from_tls(self.stream, &self.config, self.processor, early)
  }

  /// Returns the plaintext that came along with the end of the handshake.
  async fn run(&mut self) -> Result<Vec<u8>, TokioTransportError> {
    let (mut early, mut buffer) = (Vec::new(), vec![0_u8; 4096]);
    loop {
      if let Some(session) = self.processor.session() {
        // The provider answers before the last flight goes out, so a client that refuses the session
        // never completes the handshake of the server.
        let verdict = if self.is_client {
          self.engines.verify_client_session(&self.hostname, &session)
        } else {
          self.engines.verify_server_session(&self.hostname, &session)
        };
        verdict.map_err(TokioTransportError::Tls)?;
        self.flush().await?;
        return Ok(early);
      }
      self.flush().await?;
      let count = self.stream.read(&mut buffer).await.map_err(|error| TokioTransportError::Io(error.to_string()))?;
      if count == 0 {
        return Err(TokioTransportError::Tls(TlsError::HandshakeInterrupted));
      }
      if let Err(error) = self.processor.receive(&buffer[..count], &mut early) {
        // The alert tells the peer why. The refusal counts, whether or not the alert arrives.
        drop(self.flush().await);
        return Err(TokioTransportError::Tls(error));
      }
    }
  }

  async fn flush(&mut self) -> Result<(), TokioTransportError> {
    let mut ciphertext = Vec::new();
    self.processor.take_ciphertext(&mut ciphertext).map_err(TokioTransportError::Tls)?;
    self.stream.write_all(&ciphertext).await.map_err(|error| TokioTransportError::Io(error.to_string()))
  }
}

impl fmt::Debug for TokioTlsHandshake {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter
      .debug_struct("TokioTlsHandshake")
      .field("stream", &self.stream)
      .field("hostname", &self.hostname)
      .field("is_client", &self.is_client)
      .finish_non_exhaustive()
  }
}
