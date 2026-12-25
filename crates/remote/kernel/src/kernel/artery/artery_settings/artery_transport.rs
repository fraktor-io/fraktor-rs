// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The transports of `pekko.remote.artery.transport` (`ArterySettings.scala:353-367`).

use super::InvalidArterySetting;

/// `pekko.remote.artery.transport`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ArteryTransport {
  /// `aeron-udp`.
  AeronUdp,
  /// `tcp`.
  #[default]
  Tcp,
  /// `tls-tcp`.
  TlsTcp,
}

impl ArteryTransport {
  const ALL: [Self; 3] = [Self::AeronUdp, Self::Tcp, Self::TlsTcp];

  /// The transport that the configuration calls `name`, in upper or lower case (`ArterySettings.scala:93-101`).
  ///
  /// # Errors
  ///
  /// Returns an error when no transport has that name.
  pub fn from_setting(name: &str) -> Result<Self, InvalidArterySetting> {
    let found = Self::ALL.into_iter().find(|transport| transport.config_name().eq_ignore_ascii_case(name));
    found.ok_or_else(|| InvalidArterySetting::unknown_transport(name))
  }

  /// The name of the transport in the configuration.
  #[must_use]
  pub const fn config_name(self) -> &'static str {
    match self {
      | Self::AeronUdp => "aeron-udp",
      | Self::Tcp => "tcp",
      | Self::TlsTcp => "tls-tcp",
    }
  }
}
