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

//! `pekko.remote.artery.advanced.compression` (`ArterySettings.scala:304-341`).

use super::{AdvertisementValues, HeavyHitterSketch};

/// The settings of the compression tables, with the defaults of `reference.conf`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct CompressionValues {
  /// `frequency-sketch-implementation`.
  pub frequency_sketch: HeavyHitterSketch,
  /// `actor-refs`.
  pub actor_refs: AdvertisementValues,
  /// `manifests`.
  pub manifests: AdvertisementValues,
}

impl CompressionValues {
  /// Whether one of the two tables is in use.
  #[must_use]
  pub const fn enabled(&self) -> bool {
    self.actor_refs.enabled() || self.manifests.enabled()
  }
}
