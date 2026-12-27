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

//! Canonical and bind address configuration for the Tokio Artery TCP transport.

use crate::{TokioBindConfigError, TokioTransportKind};

/// Configuration for binding and framing a Tokio Artery TCP transport.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TokioBindConfig {
  pub(crate) transport: TokioTransportKind,
  pub(crate) canonical_host: String,
  pub(crate) canonical_port: u16,
  pub(crate) bind_host: Option<String>,
  pub(crate) bind_port: Option<u16>,
  pub(crate) accepted_magic: Vec<[u8; 4]>,
  pub(crate) accepted_protocols: Vec<String>,
  pub(crate) max_frame_size: usize,
  pub(crate) max_large_frame_size: usize,
}

impl TokioBindConfig {
  /// Creates a plain Artery TCP configuration with Pekko defaults (256 KiB / 2 MiB limits)
  /// and the default `"fraktor"` accepted protocol.
  #[must_use]
  pub fn new(canonical_host: impl Into<String>, canonical_port: u16) -> Self {
    Self {
      transport: TokioTransportKind::ArteryTcp,
      canonical_host: canonical_host.into(),
      canonical_port,
      bind_host: None,
      bind_port: None,
      accepted_magic: vec![*b"PEKK", *b"AKKA"],
      accepted_protocols: vec![String::from("fraktor")],
      max_frame_size: 256 * 1024,
      max_large_frame_size: 2 * 1024 * 1024,
    }
  }
  /// Sets the transport kind for non-TLS warning classification.
  #[must_use]
  pub const fn with_transport(mut self, transport: TokioTransportKind) -> Self {
    self.transport = transport;
    self
  }
  /// Overrides the local interface hostname to bind.
  #[must_use]
  pub fn with_bind_host(mut self, host: impl Into<String>) -> Self {
    self.bind_host = Some(host.into());
    self
  }
  /// Overrides the local port to bind (`0` selects an ephemeral OS port).
  #[must_use]
  pub const fn with_bind_port(mut self, port: u16) -> Self {
    self.bind_port = Some(port);
    self
  }
  /// Overrides the accepted 4-byte `tcp-magic` prefixes (first entry is used outbound).
  ///
  /// # Errors
  /// Returns [`TokioBindConfigError::EmptyAcceptedMagic`] when `magic` is empty (`ArterySettings.scala:123-124`).
  pub fn with_accepted_magic(mut self, magic: Vec<[u8; 4]>) -> Result<Self, TokioBindConfigError> {
    if magic.is_empty() {
      return Err(TokioBindConfigError::EmptyAcceptedMagic);
    }
    self.accepted_magic = magic;
    Ok(self)
  }

  /// Overrides the accepted inbound URI protocol names (`accept-protocol-names`), preserving
  /// configuration order while dropping duplicate entries.
  ///
  /// # Errors
  /// Returns [`TokioBindConfigError::EmptyAcceptedProtocols`] when `protocols` is empty
  /// (`RemoteSettings.scala:219-222`), and [`TokioBindConfigError::BlankAcceptedProtocol`] when it
  /// contains an empty protocol name.
  pub fn with_accepted_protocols(mut self, protocols: Vec<String>) -> Result<Self, TokioBindConfigError> {
    if protocols.is_empty() {
      return Err(TokioBindConfigError::EmptyAcceptedProtocols);
    }
    let mut deduped = Vec::with_capacity(protocols.len());
    for protocol in protocols {
      if protocol.is_empty() {
        return Err(TokioBindConfigError::BlankAcceptedProtocol);
      }
      if !deduped.contains(&protocol) {
        deduped.push(protocol);
      }
    }
    self.accepted_protocols = deduped;
    Ok(self)
  }

  /// Returns the configured accepted 4-byte `tcp-magic` prefixes in configuration order.
  #[must_use]
  pub fn accepted_magic(&self) -> &[[u8; 4]] {
    &self.accepted_magic
  }

  /// Returns the configured ordinary-stream maximum frame size in bytes.
  #[must_use]
  pub const fn max_frame_size(&self) -> usize {
    self.max_frame_size
  }

  /// Returns the configured large-stream maximum frame size in bytes.
  #[must_use]
  pub const fn max_large_frame_size(&self) -> usize {
    self.max_large_frame_size
  }

  /// Returns the configured accepted inbound URI protocol names in configuration order.
  #[must_use]
  pub fn accepted_protocols(&self) -> &[String] {
    &self.accepted_protocols
  }
  /// Overrides the ordinary and large lane maximum frame sizes in bytes.
  #[must_use]
  pub const fn with_frame_limits(mut self, max_frame_size: usize, max_large_frame_size: usize) -> Self {
    self.max_frame_size = max_frame_size;
    self.max_large_frame_size = max_large_frame_size;
    self
  }
  /// Returns the configured transport kind.
  #[must_use]
  pub const fn transport(&self) -> TokioTransportKind {
    self.transport
  }
  /// Returns `true` when this configuration must emit a non-TLS warning on bind.
  #[must_use]
  pub const fn requires_non_tls_warning(&self) -> bool {
    !self.transport.is_tls()
  }
}
