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

//! Tokio asynchronous remote transport wiring for `fraktor-remote`.

use std::{net::SocketAddr, sync::Arc};

use fraktor_remote_adaptor_tokio::{
  tcp::{stream::TokioTcpConnector, TokioTcpConnection, TokioTcpListener},
  TokioBindConfig, TokioBindConfigError, TokioRemoteClock, TokioTransportError, TokioTransportKind,
};
use fraktor_remote_kernel::kernel::{
  artery::{
    artery_settings::{ArterySettings, ArteryTransport, InvalidArterySetting},
    tcp::ConnectionFlows,
  },
  association::AssociationRegistry,
  control::UniqueAddress,
  framing::TcpFramingDecoder,
  handshake::HandshakeSettings,
};
use fraktor_remote_port::{
  tls::{RemoteTlsEnginePort, TlsError},
  RemoteFlightRecorderPort,
};

/// Entry point wiring `fraktor-remote-adaptor-tokio` with `fraktor-remote-kernel` settings.
#[derive(Debug, Clone, Copy, Default)]
pub struct TokioRemoteBundle;

impl TokioRemoteBundle {
  /// Builds a [`TokioBindConfig`] populated with the transport, the validated `tcp-magic` values and
  /// `accept-protocol-names` from `settings`.
  ///
  /// # Errors
  /// Returns [`TokioBindConfigError`] when the bind configuration refuses a value of `settings`.
  pub fn bind_config(
    canonical_host: impl Into<String>,
    canonical_port: u16,
    settings: &ArterySettings,
  ) -> Result<TokioBindConfig, TokioBindConfigError> {
    let magics = settings.advanced().tcp_magic_values().iter().map(|m| m.bytes()).collect();
    let protocols = settings.accept_protocol_names().iter().map(|p| p.as_str().to_owned()).collect();
    let transport = match settings.values().transport {
      | ArteryTransport::AeronUdp => TokioTransportKind::ArteryAeronUdp,
      | ArteryTransport::Tcp => TokioTransportKind::ArteryTcp,
      | ArteryTransport::TlsTcp => TokioTransportKind::ArteryTlsTcp,
    };
    TokioBindConfig::new(canonical_host, canonical_port)
      .with_transport(transport)
      .with_accepted_magic(magics)?
      .with_accepted_protocols(protocols)
  }

  /// Builds an [`AssociationRegistry`] configured with the accepted inbound protocol names
  /// carried by `config`.
  ///
  /// # Errors
  /// Returns [`InvalidArterySetting`] when `config.accepted_protocols()` contains an unsupported
  /// protocol name.
  pub fn association_registry<M>(
    local: UniqueAddress,
    settings: HandshakeSettings,
    config: &TokioBindConfig,
  ) -> Result<AssociationRegistry<M>, InvalidArterySetting> {
    let protocol_names: Vec<&str> = config.accepted_protocols().iter().map(String::as_str).collect();
    let artery = ArterySettings::default().with_accept_protocol_name_strings(&protocol_names)?;
    Ok(AssociationRegistry::new(local, settings).with_artery_settings(&artery))
  }
  /// Binds a Tokio asynchronous Artery TCP listener using `config` and `recorder`.
  ///
  /// # Errors
  /// Returns [`TokioTransportError`] when binding the TCP listener fails.
  pub async fn bind(
    config: &TokioBindConfig,
    recorder: &dyn RemoteFlightRecorderPort,
  ) -> Result<TokioTcpListener, TokioTransportError> {
    TokioTcpListener::bind(config, recorder).await
  }
  /// Connects a Tokio asynchronous Artery TCP client socket to `addr`.
  /// # Errors
  /// Returns [`TokioTransportError`] on connection or socket configuration failure.
  pub async fn connect(addr: SocketAddr, config: &TokioBindConfig) -> Result<TokioTcpConnection, TokioTransportError> {
    TokioTcpConnection::connect(addr, config).await
  }
  /// Builds the stream of each connection of the transport of `settings`, which `connector` opens
  /// (`ArteryTcpTransport.scala:131-153`, `251-265`).
  ///
  /// # Errors
  /// Returns [`TlsError`] when the transport is `tls-tcp` and there are no `engines`.
  pub fn connection_flows(
    settings: &ArterySettings,
    engines: Option<Arc<dyn RemoteTlsEnginePort>>,
    connector: TokioTcpConnector,
  ) -> Result<ConnectionFlows, TlsError> {
    ConnectionFlows::new(Arc::new(connector), engines, settings.clone())
  }
  /// Builds a kernel [`TcpFramingDecoder`] matching the magic prefixes and frame limits of `config`.
  #[must_use]
  pub fn frame_decoder(config: &TokioBindConfig) -> TcpFramingDecoder {
    TcpFramingDecoder::from_raw_parts(config.accepted_magic(), config.max_frame_size(), config.max_large_frame_size())
  }

  /// Creates a Tokio monotonic remote clock.
  #[must_use]
  pub fn clock() -> TokioRemoteClock {
    TokioRemoteClock::new()
  }
}
