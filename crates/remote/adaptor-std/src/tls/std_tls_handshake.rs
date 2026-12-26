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

//! A TLS handshake over a `std` socket (`TLSActor.scala:525-538`).

use std::{
  fmt,
  io::{ErrorKind, Read, Write},
  net::{Shutdown, TcpStream},
  sync::Arc,
  time::Duration,
};

use fraktor_remote_port::tls::{RemoteTlsEnginePort, TlsError, TlsRecordProcessor};

use crate::tcp::{StdTcpConnection, TcpBindConfig, TcpTransportError};

/// A connection whose handshake has not succeeded. It becomes a [`StdTcpConnection`] only when both the
/// record processor and the engine provider accept the peer, so no byte of a refused peer is ever read as a frame.
///
/// A listener hands it out before the handshake, so that a slow peer does not hold up the next one.
#[must_use = "the connection is not usable before `complete`"]
pub struct StdTlsHandshake {
  stream: TcpStream,
  config: TcpBindConfig,
  processor: Box<dyn TlsRecordProcessor>,
  engines: Arc<dyn RemoteTlsEnginePort>,
  hostname: String,
  is_client: bool,
}

impl StdTlsHandshake {
  pub(crate) fn client(
    stream: TcpStream,
    hostname: &str,
    port: u16,
    config: &TcpBindConfig,
    engines: &Arc<dyn RemoteTlsEnginePort>,
  ) -> Result<Self, TcpTransportError> {
    let processor = engines.create_client_processor(hostname, port).map_err(TcpTransportError::Tls)?;
    Ok(Self::with_processor(stream, hostname, config, engines, processor, true))
  }

  pub(crate) fn server(
    stream: TcpStream,
    hostname: &str,
    port: u16,
    config: &TcpBindConfig,
    engines: &Arc<dyn RemoteTlsEnginePort>,
  ) -> Result<Self, TcpTransportError> {
    let processor = engines.create_server_processor(hostname, port).map_err(TcpTransportError::Tls)?;
    Ok(Self::with_processor(stream, hostname, config, engines, processor, false))
  }

  fn with_processor(
    stream: TcpStream,
    hostname: &str,
    config: &TcpBindConfig,
    engines: &Arc<dyn RemoteTlsEnginePort>,
    processor: Box<dyn TlsRecordProcessor>,
    is_client: bool,
  ) -> Self {
    let (config, hostname) = (config.clone(), hostname.to_owned());
    Self { stream, config, processor, engines: Arc::clone(engines), hostname, is_client }
  }

  /// Sets how long one read of the handshake may wait. The connection keeps the timeout.
  ///
  /// # Errors
  ///
  /// Returns [`TcpTransportError::Io`] when the socket refuses the timeout.
  pub fn set_read_timeout(&self, timeout: Option<Duration>) -> Result<(), TcpTransportError> {
    self.stream.set_read_timeout(timeout).map_err(|error| TcpTransportError::Io(error.to_string()))
  }

  /// Runs the handshake and asks the engine provider about the session. A refusal closes the socket.
  ///
  /// With TLSv1.3, a client learns only at its next read that the server refused its certificate.
  ///
  /// # Errors
  ///
  /// Returns [`TcpTransportError::Tls`] when one side refuses the other, and [`TcpTransportError::Io`]
  /// when the socket fails.
  pub fn complete(mut self) -> Result<StdTcpConnection, TcpTransportError> {
    match self.run() {
      | Ok(early) => StdTcpConnection::from_tls(self.stream, &self.config, self.processor, early),
      | Err(error) => {
        // The peer may have closed the socket already.
        drop(self.stream.shutdown(Shutdown::Both));
        Err(error)
      },
    }
  }

  /// Returns the plaintext that came along with the end of the handshake.
  fn run(&mut self) -> Result<Vec<u8>, TcpTransportError> {
    let (mut early, mut buffer) = (Vec::new(), [0_u8; 4096]);
    loop {
      if let Some(session) = self.processor.session() {
        // The provider answers before the last flight goes out, so a client that refuses the session
        // never completes the handshake of the server.
        let verdict = if self.is_client {
          self.engines.verify_client_session(&self.hostname, &session)
        } else {
          self.engines.verify_server_session(&self.hostname, &session)
        };
        verdict.map_err(TcpTransportError::Tls)?;
        self.flush()?;
        return Ok(early);
      }
      self.flush()?;
      let count = read_some(&mut self.stream, &mut buffer)?;
      if count == 0 {
        return Err(TcpTransportError::Tls(TlsError::HandshakeInterrupted));
      }
      if let Err(error) = self.processor.receive(&buffer[..count], &mut early) {
        // The alert tells the peer why. The refusal counts, whether or not the alert arrives.
        drop(self.flush());
        return Err(TcpTransportError::Tls(error));
      }
    }
  }

  fn flush(&mut self) -> Result<(), TcpTransportError> {
    let mut ciphertext = Vec::new();
    self.processor.take_ciphertext(&mut ciphertext).map_err(TcpTransportError::Tls)?;
    self.stream.write_all(&ciphertext).map_err(|error| TcpTransportError::Io(error.to_string()))
  }
}

pub(crate) fn read_some(stream: &mut TcpStream, buffer: &mut [u8]) -> Result<usize, TcpTransportError> {
  loop {
    match stream.read(buffer) {
      | Err(error) if error.kind() == ErrorKind::Interrupted => {},
      | outcome => return outcome.map_err(|error| TcpTransportError::Io(error.to_string())),
    }
  }
}

impl fmt::Debug for StdTlsHandshake {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter
      .debug_struct("StdTlsHandshake")
      .field("stream", &self.stream)
      .field("hostname", &self.hostname)
      .field("is_client", &self.is_client)
      .finish_non_exhaustive()
  }
}
