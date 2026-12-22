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

//! Remote transport mode classification for non-TLS warning checks (`NonTlsWarningSpec`).

/// Identifies the configured remote transport mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TransportKind {
  /// Plaintext Artery TCP (`pekko.remote.artery.transport = tcp`).
  ArteryTcp,
  /// TLS-encrypted Artery TCP (`pekko.remote.artery.transport = tls-tcp`).
  ArteryTlsTcp,
  /// Plaintext Artery Aeron UDP (`pekko.remote.artery.transport = aeron-udp`).
  ArteryAeronUdp,
  /// Plaintext classic Netty TCP (`pekko.remote.classic.netty.tcp`).
  ClassicNettyTcp,
  /// TLS-encrypted classic Netty SSL (`pekko.remote.classic.netty.ssl`).
  ClassicNettySsl,
}

impl TransportKind {
  /// Returns `true` when this transport encrypts traffic with TLS.
  #[must_use]
  pub const fn is_tls(self) -> bool {
    matches!(self, Self::ArteryTlsTcp | Self::ClassicNettySsl)
  }

  /// Returns the Pekko configuration identifier for this transport.
  #[must_use]
  pub const fn as_str(self) -> &'static str {
    match self {
      | Self::ArteryTcp => "tcp",
      | Self::ArteryTlsTcp => "tls-tcp",
      | Self::ArteryAeronUdp => "aeron-udp",
      | Self::ClassicNettyTcp => "classic.netty.tcp",
      | Self::ClassicNettySsl => "classic.netty.ssl",
    }
  }
}
