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

//! A setting of UDP that is out of its range.

use core::error;
use core::fmt;

use fraktor_actor_domain::io::udp::UdpSetting;

/// A setting of UDP that is out of its range. The first one, when there are more.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UdpSettingsError(UdpSetting);

impl UdpSettingsError {
  pub(super) const fn new(setting: UdpSetting) -> Self {
    Self(setting)
  }

  /// The key below `pekko.io.udp` or `pekko.io.udp-connected`.
  #[must_use]
  pub const fn key(self) -> &'static str {
    match self.0 {
      | UdpSetting::MaxChannels => "max-channels",
      | UdpSetting::SelectorAssociationRetries => "selector-association-retries",
      | UdpSetting::NrOfSelectors => "nr-of-selectors",
      | UdpSetting::DirectBufferSize => "direct-buffer-size",
      | UdpSetting::DirectBufferPoolLimit => "direct-buffer-pool-limit",
    }
  }
}

impl fmt::Display for UdpSettingsError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    let range = match self.0 {
      | UdpSetting::MaxChannels => "> 0 or 'unlimited'",
      | UdpSetting::NrOfSelectors => "> 0",
      | UdpSetting::SelectorAssociationRetries | UdpSetting::DirectBufferPoolLimit => ">= 0",
      | UdpSetting::DirectBufferSize => "< 2 GiB",
    };
    write!(formatter, "{} must be {range}", self.key())
  }
}

impl error::Error for UdpSettingsError {}
