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

//! One table of `pekko.remote.artery.advanced.compression` (`ArterySettings.scala:315-336`).

use core::time::Duration;

use fraktor_remote_kernel_domain::compression_table::HeavyHitterCapacity;

use super::InvalidArterySetting;

/// `compression.actor-refs` or `compression.manifests`, with the defaults of `reference.conf`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AdvertisementValues {
  /// `max`. `None` is `off`.
  pub max: Option<usize>,
  /// `advertisement-interval`.
  pub advertisement_interval: Duration,
}

impl AdvertisementValues {
  /// Whether the table is in use: a `max` of zero turns it off as well.
  #[must_use]
  pub const fn enabled(&self) -> bool {
    matches!(self.max, Some(1..))
  }

  /// The checked size of the table, `0` when it is off (`TopHeavyHitters.scala:37-40`).
  pub(crate) fn capacity(&self) -> Result<HeavyHitterCapacity, InvalidArterySetting> {
    let max = self.max.unwrap_or(0);
    let capacity = u32::try_from(max).ok().and_then(HeavyHitterCapacity::new);
    capacity.ok_or_else(|| InvalidArterySetting::compression_max(max))
  }
}

impl Default for AdvertisementValues {
  fn default() -> Self {
    Self { max: Some(256), advertisement_interval: Duration::from_secs(60) }
  }
}
