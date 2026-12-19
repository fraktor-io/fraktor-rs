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

//! Standard-library remote transport wiring for `fraktor-remote`.

use std::net::SocketAddr;

use fraktor_remote_adaptor_std::{
  tcp::{StdTcpConnection, StdTcpListener, TcpBindConfig, TcpTransportError},
  StdRemoteClock, StdRemoteTimer,
};
use fraktor_remote_kernel::kernel::artery::artery_settings::ArterySettings;
use fraktor_remote_port::RemoteFlightRecorderPort;

/// Entry point wiring `fraktor-remote-adaptor-std` with `fraktor-remote-kernel` settings.
#[derive(Debug, Clone, Copy, Default)]
pub struct StdRemoteBundle;

impl StdRemoteBundle {
  /// Builds a [`TcpBindConfig`] populated with the validated `tcp-magic` values from `settings`.
  #[must_use]
  pub fn bind_config(
    canonical_host: impl Into<String>,
    canonical_port: u16,
    settings: &ArterySettings,
  ) -> TcpBindConfig {
    let magics = settings.advanced().tcp_magic_values().iter().map(|m| m.bytes()).collect();
    TcpBindConfig::new(canonical_host, canonical_port).with_accepted_magic(magics)
  }
  /// Binds a standard-library Artery TCP listener using `config` and `recorder`.
  ///
  /// # Errors
  /// Returns [`TcpTransportError`] when binding the TCP listener fails.
  pub fn bind(
    config: &TcpBindConfig,
    recorder: &dyn RemoteFlightRecorderPort,
  ) -> Result<StdTcpListener, TcpTransportError> {
    StdTcpListener::bind(config, recorder)
  }
  /// Connects a standard-library Artery TCP client socket to `addr`.
  /// # Errors
  /// Returns [`TcpTransportError`] on connection or socket configuration failure.
  pub fn connect(addr: SocketAddr, config: &TcpBindConfig) -> Result<StdTcpConnection, TcpTransportError> {
    StdTcpConnection::connect(addr, config)
  }
  /// Creates a standard-library monotonic remote clock.
  #[must_use]
  pub fn clock() -> StdRemoteClock {
    StdRemoteClock::new()
  }
  /// Creates a standard-library remote timer table.
  #[must_use]
  pub fn timer() -> StdRemoteTimer {
    StdRemoteTimer::new()
  }
}
