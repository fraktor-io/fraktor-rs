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
mod advanced_values;
mod advertisement_values;
mod aeron_values;
mod artery_transport;
mod artery_values;
mod compression_values;
mod heavy_hitter_sketch;
mod hostname_setting;
mod invalid_artery_setting;
mod tcp_values;

use core::fmt;

use fraktor_actor_kernel::kernel::actor::setup::ActorProtocol;
use fraktor_remote_kernel_domain::envelope_header::FixedHeader;

pub use advanced_settings::AdvancedSettings;
use advanced_settings::{above_zero, first_refusal};
pub use advanced_values::AdvancedValues;
pub use advertisement_values::AdvertisementValues;
pub use aeron_values::AeronValues;
pub use artery_transport::ArteryTransport;
pub use artery_values::ArteryValues;
pub use compression_values::CompressionValues;
pub use heavy_hitter_sketch::HeavyHitterSketch;
pub use hostname_setting::HostnameSetting;
pub use invalid_artery_setting::InvalidArterySetting;
pub use tcp_values::TcpValues;

/// The text of the refusal of an empty `accept-protocol-names`.
const EMPTY_ACCEPT_PROTOCOL_NAMES: &str = "accept-protocol-names must not be empty";

/// Validated settings for the Artery transport (`ArterySettings`).
///
/// Defaults to [`ActorProtocol::Fraktor`] (`"fraktor"`) for both the local protocol
/// and `accept-protocol-names`. Call [`with_protocol`](Self::with_protocol) or
/// [`with_accept_protocol_names`](Self::with_accept_protocol_names) to interoperate
/// with `pekko://` peers.
#[derive(Clone, PartialEq, Eq)]
pub struct ArterySettings {
  values: ArteryValues,
  advanced: AdvancedSettings,
  protocol: ActorProtocol,
  accept_protocol_names: [ActorProtocol; 2],
  accept_protocol_len: usize,
}

impl ArterySettings {
  /// The version of the envelope header that outbound messages have (`ArterySettings.scala:103-108`).
  /// During a rolling upgrade it may stay below the highest version that the decoder accepts.
  pub const VERSION: u8 = FixedHeader::HIGHEST_VERSION;

  /// Constructs `ArterySettings` from validated advanced settings, defaulting the protocol
  /// and accepted protocol names to [`ActorProtocol::Fraktor`]. The other settings have the
  /// defaults of `reference.conf`.
  #[must_use]
  pub fn new(advanced: AdvancedSettings) -> Self {
    Self::with_checked(ArteryValues::default(), advanced)
  }

  /// Checks `values` together with the validated `advanced` settings (`ArterySettings.scala:47-115`).
  ///
  /// # Errors
  ///
  /// Returns an error when `bind-timeout` is zero, or when the `aeron-udp` transport is selected and
  /// refuses the `aeron` section (`ArterySettings.scala:70-71,247-281`). The other transports
  /// start without a look at that section.
  pub fn from_values(values: ArteryValues, advanced: AdvancedSettings) -> Result<Self, InvalidArterySetting> {
    first_refusal(&[above_zero(values.bind_timeout, "bind-timeout can not be negative")])?;
    if values.transport == ArteryTransport::AeronUdp {
      advanced.check_aeron()?;
    }
    Ok(Self::with_checked(values, advanced))
  }

  const fn with_checked(values: ArteryValues, advanced: AdvancedSettings) -> Self {
    Self {
      values,
      advanced,
      protocol: ActorProtocol::Fraktor,
      accept_protocol_names: [ActorProtocol::Fraktor, ActorProtocol::Fraktor],
      accept_protocol_len: 1,
    }
  }

  /// Constructs `ArterySettings` with the given `pekko.remote.artery.advanced.tcp-magic` values
  /// and the default [`ActorProtocol::Fraktor`] protocol settings.
  ///
  /// # Errors
  ///
  /// Returns the refusal of [`AdvancedSettings::from_tcp_magic_strings`].
  pub fn from_tcp_magic_strings(values: &[&str]) -> Result<Self, InvalidArterySetting> {
    AdvancedSettings::from_tcp_magic_strings(values).map(Self::new)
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
  /// # Errors
  ///
  /// Returns an error when `protocols` is empty (`RemoteSettings.scala:219-222`).
  pub fn with_accept_protocol_names(mut self, protocols: &[ActorProtocol]) -> Result<Self, InvalidArterySetting> {
    if protocols.is_empty() {
      return Err(InvalidArterySetting::new(EMPTY_ACCEPT_PROTOCOL_NAMES));
    }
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
    Ok(self)
  }

  /// Overrides the accepted inbound protocol names (`accept-protocol-names`) from string
  /// protocol names (`"fraktor"` or `"pekko"`), preserving configuration order while dropping
  /// duplicate entries.
  ///
  /// # Errors
  ///
  /// Returns an error when `protocols` is empty or contains an unsupported protocol name
  /// (`RemoteSettings.scala:219-227`).
  pub fn with_accept_protocol_name_strings(mut self, protocols: &[&str]) -> Result<Self, InvalidArterySetting> {
    if protocols.is_empty() {
      return Err(InvalidArterySetting::new(EMPTY_ACCEPT_PROTOCOL_NAMES));
    }
    let mut stored = [ActorProtocol::Fraktor; 2];
    let mut len = 0;
    for &raw in protocols {
      let candidate = match raw {
        | "fraktor" => ActorProtocol::Fraktor,
        | "pekko" => ActorProtocol::Pekko,
        | other => return Err(InvalidArterySetting::unsupported_protocol(other)),
      };
      if !stored[..len].contains(&candidate) {
        stored[len] = candidate;
        len += 1;
      }
    }
    self.accept_protocol_names = stored;
    self.accept_protocol_len = len;
    Ok(self)
  }

  /// Turns the compression of actor references and manifests off (`ArterySettings.scala:41-45`).
  #[must_use]
  pub fn with_disabled_compression(mut self) -> Self {
    self.advanced = self.advanced.with_disabled_compression();
    self
  }

  /// The checked settings outside of `advanced`.
  #[must_use]
  pub const fn values(&self) -> &ArteryValues {
    &self.values
  }

  /// `bind.port`, or the canonical port (`ArterySettings.scala:61-64`).
  #[must_use]
  pub fn bind_port(&self) -> u16 {
    self.values.bind_port.unwrap_or(self.values.canonical_port)
  }

  /// `bind.hostname`, or the canonical hostname (`ArterySettings.scala:65-68`).
  #[must_use]
  pub fn bind_hostname(&self) -> &HostnameSetting {
    self.values.bind_hostname.as_ref().unwrap_or(&self.values.canonical_hostname)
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
      .field("values", &self.values)
      .field("advanced", &self.advanced)
      .field("protocol", &self.protocol)
      .field("accept_protocol_names", &self.accept_protocol_names())
      .finish()
  }
}
