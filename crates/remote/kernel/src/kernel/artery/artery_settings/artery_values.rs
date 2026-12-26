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

//! `pekko.remote.artery` before its checks (`ArterySettings.scala:47-115`).

use alloc::{
  collections::BTreeSet,
  string::{String, ToString},
  vec::Vec,
};
use core::time::Duration;

use super::{ArteryTransport, HostnameSetting};

/// The values of the `artery` section outside of `advanced`, with the defaults of `reference.conf`.
///
/// [`ArterySettings::from_values`](super::ArterySettings::from_values) checks them. A port is a `u16`,
/// so the range from 0 to 65535 needs no check.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArteryValues {
  /// `enabled`.
  pub enabled: bool,
  /// `transport`.
  pub transport: ArteryTransport,
  /// `canonical.port`. Zero lets the system choose a port.
  pub canonical_port: u16,
  /// `canonical.hostname`.
  pub canonical_hostname: HostnameSetting,
  /// `bind.port`. `None` is the canonical port.
  pub bind_port: Option<u16>,
  /// `bind.hostname`. `None` is the canonical hostname.
  pub bind_hostname: Option<HostnameSetting>,
  /// `bind.bind-timeout`.
  pub bind_timeout: Duration,
  /// `large-message-destinations`.
  pub large_message_destinations: Vec<String>,
  /// `ssl.ssl-engine-provider`, the name of the provider of the TLS engines. The program that starts the
  /// transport chooses the provider of that name, as no type can be created from its name.
  pub ssl_engine_provider: String,
  /// `untrusted-mode`.
  pub untrusted_mode: bool,
  /// `trusted-selection-paths`.
  pub trusted_selection_paths: BTreeSet<String>,
  /// `log-received-messages`.
  pub log_received_messages: bool,
  /// `log-sent-messages`.
  pub log_sent_messages: bool,
  /// `log-frame-size-exceeding` in bytes. `None` is `off`.
  pub log_frame_size_exceeding: Option<usize>,
  /// `propagate-harmless-quarantine-events`.
  pub propagate_harmless_quarantine_events: bool,
}

impl Default for ArteryValues {
  fn default() -> Self {
    Self {
      enabled: true,
      transport: ArteryTransport::Tcp,
      canonical_port: 17_355,
      canonical_hostname: HostnameSetting::HostAddress,
      bind_port: None,
      bind_hostname: None,
      bind_timeout: Duration::from_secs(3),
      large_message_destinations: Vec::new(),
      ssl_engine_provider: "org.apache.pekko.remote.artery.tcp.ConfigSSLEngineProvider".to_string(),
      untrusted_mode: false,
      trusted_selection_paths: BTreeSet::new(),
      log_received_messages: false,
      log_sent_messages: false,
      log_frame_size_exceeding: None,
      propagate_harmless_quarantine_events: false,
    }
  }
}
