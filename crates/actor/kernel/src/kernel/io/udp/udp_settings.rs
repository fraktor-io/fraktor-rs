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

//! The settings of UDP.

use alloc::string::String;

use fraktor_actor_domain::io::udp::UdpLimits;

use super::{UdpSettingsConfig, UdpSettingsError};

#[cfg(test)]
#[path = "udp_settings_test.rs"]
mod tests;

/// The settings of a UDP extension, whose numbers are in their ranges.
///
/// Mirrors `Udp.UdpSettings`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UdpSettings {
  limits: UdpLimits,
  trace_logging: bool,
  worker_dispatcher: String,
  management_dispatcher: String,
}

impl UdpSettings {
  /// The numbers, and what follows from them.
  #[must_use]
  pub const fn limits(&self) -> UdpLimits {
    self.limits
  }

  /// `trace-logging`.
  #[must_use]
  pub const fn trace_logging(&self) -> bool {
    self.trace_logging
  }

  /// `worker-dispatcher`, on which the listeners, the senders and the connections run.
  #[must_use]
  pub fn worker_dispatcher(&self) -> &str {
    &self.worker_dispatcher
  }

  /// `management-dispatcher`, on which the manager and the selection handlers run.
  #[must_use]
  pub fn management_dispatcher(&self) -> &str {
    &self.management_dispatcher
  }
}

impl TryFrom<UdpSettingsConfig> for UdpSettings {
  type Error = UdpSettingsError;

  /// Checks the numbers. A dispatcher that does not exist is found when an actor is started on it.
  fn try_from(config: UdpSettingsConfig) -> Result<Self, UdpSettingsError> {
    Ok(Self {
      limits: UdpLimits::new(config.limits).map_err(UdpSettingsError::new)?,
      trace_logging: config.trace_logging,
      worker_dispatcher: config.worker_dispatcher,
      management_dispatcher: config.management_dispatcher,
    })
  }
}
