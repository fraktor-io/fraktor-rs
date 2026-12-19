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

use std::net::SocketAddr;

use fraktor_remote_adaptor_tokio::{
  tcp::{TokioTcpConnection, TokioTcpListener},
  TokioBindConfig, TokioRemoteClock, TokioRemoteTimer, TokioTransportError,
};
use fraktor_remote_kernel::kernel::artery::artery_settings::ArterySettings;
use fraktor_remote_port::RemoteFlightRecorderPort;

/// Entry point wiring `fraktor-remote-adaptor-tokio` with `fraktor-remote-kernel` settings.
#[derive(Debug, Clone, Copy, Default)]
pub struct TokioRemoteBundle;

impl TokioRemoteBundle {
  /// Builds a [`TokioBindConfig`] populated with the validated `tcp-magic` values from `settings`.
  #[must_use]
  pub fn bind_config(
    canonical_host: impl Into<String>,
    canonical_port: u16,
    settings: &ArterySettings,
  ) -> TokioBindConfig {
    let magics = settings.advanced().tcp_magic_values().iter().map(|m| m.bytes()).collect();
    TokioBindConfig::new(canonical_host, canonical_port).with_accepted_magic(magics)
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
  /// Creates a Tokio monotonic remote clock.
  #[must_use]
  pub fn clock() -> TokioRemoteClock {
    TokioRemoteClock::new()
  }
  /// Creates a Tokio remote timer table.
  #[must_use]
  pub fn timer() -> TokioRemoteTimer {
    TokioRemoteTimer::new()
  }
}
