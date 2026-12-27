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

//! The error for a setting that Artery refuses (`requiring` in `ArterySettings.scala`).

use alloc::{
  format,
  string::{String, ToString},
};
use core::{error::Error, fmt};

use fraktor_remote_kernel_domain::compression_table::HeavyHitterCapacity;

/// Why Artery refuses its settings. The text is the one of Pekko.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidArterySetting {
  reason: String,
}

impl InvalidArterySetting {
  pub(super) fn new(reason: &str) -> Self {
    Self { reason: reason.to_string() }
  }

  pub(super) fn short_tcp_magic(value: &str) -> Self {
    let length = value.len();
    Self {
      reason: format!("tcp-magic value [{value}] must produce at least 4 UTF-8 bytes, but produced [{length}] bytes"),
    }
  }

  /// Pekko allows `"pekko"` and `"akka"` only (`RemoteSettings.scala:223-227`).
  pub(super) fn unsupported_protocol(name: &str) -> Self {
    Self { reason: format!("unsupported actor protocol name [{name}]") }
  }

  pub(super) fn unknown_transport(name: &str) -> Self {
    let name = name.to_lowercase();
    Self { reason: format!("Unknown transport [{name}], possible values: \"aeron-udp\", \"tcp\", or \"tls-tcp\"") }
  }

  pub(super) fn compression_max(max: usize) -> Self {
    if max.is_power_of_two() {
      let largest = HeavyHitterCapacity::MAX_SUPPORTED;
      return Self { reason: format!("compression max [{max}] must be at most [{largest}]") };
    }
    Self::new("Maximum numbers of heavy hitters should be in form of 2^k for any natural k")
  }

  pub(super) fn unknown_frequency_sketch(name: &str) -> Self {
    Self { reason: format!("Unknown frequency-sketch-implementation: {}", name.to_lowercase()) }
  }
}

impl fmt::Display for InvalidArterySetting {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(&self.reason)
  }
}

impl Error for InvalidArterySetting {}
