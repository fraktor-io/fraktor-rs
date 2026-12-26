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

//! The engine provider over the configurations of `rustls` (`ConfigSSLEngineProvider.scala:139-181`).

use std::{fmt, sync::Arc};

use fraktor_remote_port::tls::{RemoteTlsEnginePort, TlsError, TlsRecordProcessor, TlsSession};
use rustls::{pki_types::ServerName, ClientConfig, ClientConnection, Connection, ServerConfig, ServerConnection};

use super::rustls_record_processor::RustlsRecordProcessor;

type Verifier = dyn Fn(&str, &TlsSession) -> Result<(), TlsError> + Send + Sync;

/// Creates `rustls` engines from the configurations of the program.
///
/// The configurations decide what Pekko reads from `config-ssl-engine`: the key and the certificate of
/// this node, which peers it trusts, the versions, and the cipher suites. For mutual authentication, which
/// is the default of Pekko, give the server a client certificate verifier and the client a certificate.
///
/// Every session is accepted unless a verifier is set, as with `ConfigSSLEngineProvider`.
#[derive(Clone)]
pub struct RustlsEngineProvider {
  server: Arc<ServerConfig>,
  client: Arc<ClientConfig>,
  client_verifier: Arc<Verifier>,
  server_verifier: Arc<Verifier>,
}

impl RustlsEngineProvider {
  /// The engines of inbound connections use `server`, and those of outbound connections use `client`.
  #[must_use]
  pub fn new(server: Arc<ServerConfig>, client: Arc<ClientConfig>) -> Self {
    Self { server, client, client_verifier: Arc::new(|_, _| Ok(())), server_verifier: Arc::new(|_, _| Ok(())) }
  }

  /// Sets what verifies the session of an outbound connection, by the hostname of the peer
  /// (`verifyClientSession`).
  #[must_use]
  pub fn with_client_verifier(
    mut self,
    verifier: impl Fn(&str, &TlsSession) -> Result<(), TlsError> + Send + Sync + 'static,
  ) -> Self {
    self.client_verifier = Arc::new(verifier);
    self
  }

  /// Sets what verifies the session of an inbound connection, by the hostname of the binding
  /// (`verifyServerSession`).
  #[must_use]
  pub fn with_server_verifier(
    mut self,
    verifier: impl Fn(&str, &TlsSession) -> Result<(), TlsError> + Send + Sync + 'static,
  ) -> Self {
    self.server_verifier = Arc::new(verifier);
    self
  }
}

impl RemoteTlsEnginePort for RustlsEngineProvider {
  fn create_server_processor(&self, _hostname: &str, _port: u16) -> Result<Box<dyn TlsRecordProcessor>, TlsError> {
    processor(ServerConnection::new(Arc::clone(&self.server)))
  }

  fn create_client_processor(&self, hostname: &str, _port: u16) -> Result<Box<dyn TlsRecordProcessor>, TlsError> {
    let name = ServerName::try_from(hostname.to_owned())
      .map_err(|error| TlsError::Failed(format!("hostname [{hostname}]: {error}")))?;
    processor(ClientConnection::new(Arc::clone(&self.client), name))
  }

  fn verify_client_session(&self, hostname: &str, session: &TlsSession) -> Result<(), TlsError> {
    (self.client_verifier)(hostname, session)
  }

  fn verify_server_session(&self, hostname: &str, session: &TlsSession) -> Result<(), TlsError> {
    (self.server_verifier)(hostname, session)
  }
}

fn processor(
  connection: Result<impl Into<Connection>, rustls::Error>,
) -> Result<Box<dyn TlsRecordProcessor>, TlsError> {
  let connection = connection.map_err(|error| TlsError::Failed(error.to_string()))?;
  Ok(Box::new(RustlsRecordProcessor::new(connection.into())))
}

impl fmt::Debug for RustlsEngineProvider {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter
      .debug_struct("RustlsEngineProvider")
      .field("server", &self.server)
      .field("client", &self.client)
      .finish_non_exhaustive()
  }
}
