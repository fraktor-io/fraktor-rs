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

//! Validated Artery transport settings and their `advanced` section (`ArterySettings.scala`).

mod advanced_settings;

use core::fmt;

use fraktor_actor_kernel::kernel::actor::setup::ActorProtocol;

pub use advanced_settings::AdvancedSettings;

/// Validated settings for the Artery transport (`ArterySettings`).
///
/// Defaults to [`ActorProtocol::Fraktor`] (`"fraktor"`) for both the local protocol
/// and `accept-protocol-names`. Call [`with_protocol`](Self::with_protocol) or
/// [`with_accept_protocol_names`](Self::with_accept_protocol_names) to interoperate
/// with `pekko://` peers.
#[derive(Clone, PartialEq, Eq)]
pub struct ArterySettings {
  advanced: AdvancedSettings,
  protocol: ActorProtocol,
  accept_protocol_names: [ActorProtocol; 2],
  accept_protocol_len: usize,
}

impl ArterySettings {
  /// Constructs `ArterySettings` from validated advanced settings, defaulting the protocol
  /// and accepted protocol names to [`ActorProtocol::Fraktor`].
  #[must_use]
  pub const fn new(advanced: AdvancedSettings) -> Self {
    Self {
      advanced,
      protocol: ActorProtocol::Fraktor,
      accept_protocol_names: [ActorProtocol::Fraktor, ActorProtocol::Fraktor],
      accept_protocol_len: 1,
    }
  }

  /// Constructs `ArterySettings` with the given `pekko.remote.artery.advanced.tcp-magic` values
  /// and the default [`ActorProtocol::Fraktor`] protocol settings.
  ///
  /// # Panics
  ///
  /// Panics on the invalid values rejected by [`AdvancedSettings::from_tcp_magic_strings`].
  #[must_use]
  pub fn from_tcp_magic_strings(values: &[&str]) -> Self {
    Self::new(AdvancedSettings::from_tcp_magic_strings(values))
  }

  /// Overrides the local actor system protocol scheme (`fraktor://` by default).
  ///
  /// If `accept-protocol-names` has not been customized away from the single default
  /// protocol, it is updated to accept `protocol` as well.
  #[must_use]
  pub fn with_protocol(mut self, protocol: ActorProtocol) -> Self {
    if self.accept_protocol_len == 1 && self.accept_protocol_names[0] == self.protocol {
      self.accept_protocol_names = [protocol, ActorProtocol::Fraktor];
    }
    self.protocol = protocol;
    self
  }

  /// Overrides the accepted inbound protocol names (`accept-protocol-names`), preserving
  /// configuration order while dropping duplicate entries.
  ///
  /// # Panics
  ///
  /// Panics when `protocols` is empty.
  #[must_use]
  pub fn with_accept_protocol_names(mut self, protocols: &[ActorProtocol]) -> Self {
    assert!(!protocols.is_empty(), "accept-protocol-names must not be empty");
    let mut stored = [ActorProtocol::Fraktor; 2];
    let mut len = 0;
    for &candidate in protocols {
      if !stored[..len].contains(&candidate) {
        stored[len] = candidate;
        len += 1;
      }
    }
    self.accept_protocol_names = stored;
    self.accept_protocol_len = len;
    self
  }

  /// Overrides the accepted inbound protocol names (`accept-protocol-names`) from string
  /// protocol names (`"fraktor"` or `"pekko"`), preserving configuration order while dropping
  /// duplicate entries.
  ///
  /// # Panics
  ///
  /// Panics when `protocols` is empty or contains an unsupported protocol name.
  #[must_use]
  pub fn with_accept_protocol_name_strings(mut self, protocols: &[&str]) -> Self {
    assert!(!protocols.is_empty(), "accept-protocol-names must not be empty");
    let mut stored = [ActorProtocol::Fraktor; 2];
    let mut len = 0;
    for &raw in protocols {
      let candidate = match raw {
        | "fraktor" => ActorProtocol::Fraktor,
        | "pekko" => ActorProtocol::Pekko,
        | other => panic!("unsupported actor protocol name [{other}]"),
      };
      if !stored[..len].contains(&candidate) {
        stored[len] = candidate;
        len += 1;
      }
    }
    self.accept_protocol_names = stored;
    self.accept_protocol_len = len;
    self
  }

  /// Validated `pekko.remote.artery.advanced` settings.
  #[must_use]
  pub const fn advanced(&self) -> &AdvancedSettings {
    &self.advanced
  }

  /// Configured outbound/local actor system URI protocol scheme.
  #[must_use]
  pub const fn protocol(&self) -> ActorProtocol {
    self.protocol
  }

  /// Accepted inbound URI protocol schemes in configuration order with duplicates removed.
  #[must_use]
  pub fn accept_protocol_names(&self) -> &[ActorProtocol] {
    &self.accept_protocol_names[..self.accept_protocol_len]
  }

  /// Returns whether `protocol` is listed in `accept-protocol-names`.
  #[must_use]
  pub fn accepts_protocol(&self, protocol: &str) -> bool {
    self.accept_protocol_names().iter().any(|accepted| accepted.as_str() == protocol)
  }
}

impl Default for ArterySettings {
  fn default() -> Self {
    Self::new(AdvancedSettings::default())
  }
}

impl fmt::Debug for ArterySettings {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter
      .debug_struct("ArterySettings")
      .field("advanced", &self.advanced)
      .field("protocol", &self.protocol)
      .field("accept_protocol_names", &self.accept_protocol_names())
      .finish()
  }
}
