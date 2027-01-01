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

#[cfg(test)]
#[path = "rustls_engine_provider_test.rs"]
mod tests;

use std::{fmt, sync::Arc};

use fraktor_remote_port::{
  tls::{RemoteTlsEnginePort, TlsError, TlsRecordProcessor, TlsSession},
  RemoteFlightRecorderPort,
};
use rustls::{
  crypto::CryptoProvider, pki_types::ServerName, server::WebPkiClientVerifier, ClientConfig, ClientConnection,
  Connection, ServerConfig, ServerConnection, SupportedProtocolVersion,
};

use super::{
  any_name_verifier::AnyNameVerifier,
  rustls_record_processor::{failed, RustlsRecordProcessor},
  PeerSubjectVerifier, SslCredentials, SslSettings,
};

type Verifier = dyn Fn(&str, &TlsSession) -> Result<(), TlsError> + Send + Sync;

/// Creates `rustls` engines from the configurations of the program.
///
/// The configurations decide what Pekko reads from `config-ssl-engine`: the key and the certificate of
/// this node, which peers it trusts, the versions, and the cipher suites. For mutual authentication, which
/// is the default of Pekko, give the server a client certificate verifier and the client a certificate.
/// [`Self::from_settings`] makes the configurations of the settings of Pekko.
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

  /// Makes the engines that `settings` describe, out of what `cryptography` offers
  /// (`ConfigSSLEngineProvider.scala:79-109,153-171`).
  ///
  /// Tells `recorder` once whether the clients verify hostnames. Pekko logs a warning when they do not.
  ///
  /// # Errors
  ///
  /// Returns [`TlsError::Failed`] when `cryptography` does not have what the settings name, or when the
  /// certificate, the key, or the trusted authorities cannot be used.
  pub fn from_settings(
    settings: &SslSettings,
    credentials: &SslCredentials,
    cryptography: &CryptoProvider,
    recorder: &dyn RemoteFlightRecorderPort,
  ) -> Result<Self, TlsError> {
    let version = settings.protocol_version()?;
    let cryptography = Arc::new(settings.cryptography(cryptography)?);
    let server = server_config(settings, credentials, &cryptography, version)?;
    let client = client_config(settings, credentials, &cryptography, version)?;
    let state = if settings.hostname_verification { "enabled" } else { "disabled" };
    recorder.transport_lifecycle("tls_hostname_verification", state);
    Ok(Self::new(Arc::new(server), Arc::new(client)))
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

  /// Takes only peers that share a subject name with this node, on inbound and on outbound connections
  /// (`RotatingKeysSSLEngineProvider.scala:171-176`).
  ///
  /// `server` judges the clients of inbound connections, and has to come from the certificate in the server
  /// configuration. `client` judges the servers of outbound connections, and has to come from the certificate in
  /// the client configuration. The order is that of [`Self::new`]. So each side judges by the certificate that it
  /// shows, as in Pekko, where the engines and the verifier are made of one certificate
  /// (`RotatingKeysSSLEngineProvider.scala:108-119`). Give the same verifier twice when both sides show the same
  /// certificate, as they do after [`Self::from_settings`].
  #[must_use]
  pub fn with_peer_subject_verifiers(self, server: PeerSubjectVerifier, client: PeerSubjectVerifier) -> Self {
    self
      .with_server_verifier(move |_, session| server.verify(session))
      .with_client_verifier(move |_, session| client.verify(session))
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

fn server_config(
  settings: &SslSettings,
  credentials: &SslCredentials,
  cryptography: &Arc<CryptoProvider>,
  version: &'static SupportedProtocolVersion,
) -> Result<ServerConfig, TlsError> {
  let config = ServerConfig::builder_with_provider(Arc::clone(cryptography));
  let config = config.with_protocol_versions(&[version]).map_err(failed)?;
  let config = if settings.require_mutual_authentication {
    let trusted = Arc::clone(&credentials.trusted);
    let clients = WebPkiClientVerifier::builder_with_provider(trusted, Arc::clone(cryptography));
    config.with_client_cert_verifier(clients.build().map_err(failed)?)
  } else {
    config.with_no_client_auth()
  };
  config.with_single_cert(credentials.certificate_chain.clone(), credentials.private_key.clone_key()).map_err(failed)
}

fn client_config(
  settings: &SslSettings,
  credentials: &SslCredentials,
  cryptography: &Arc<CryptoProvider>,
  version: &'static SupportedProtocolVersion,
) -> Result<ClientConfig, TlsError> {
  let config = ClientConfig::builder_with_provider(Arc::clone(cryptography));
  let config = config.with_protocol_versions(&[version]).map_err(failed)?;
  let trusted = Arc::clone(&credentials.trusted);
  let config = if settings.hostname_verification {
    config.with_root_certificates(trusted)
  } else {
    let verifier = AnyNameVerifier::new(trusted, cryptography.signature_verification_algorithms);
    config.dangerous().with_custom_certificate_verifier(Arc::new(verifier))
  };
  let (chain, key) = (credentials.certificate_chain.clone(), credentials.private_key.clone_key());
  config.with_client_auth_cert(chain, key).map_err(failed)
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
