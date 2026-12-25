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

//! The sketches that find the heavy hitters of the compression (`ArterySettings.scala:309-313`).

use super::InvalidArterySetting;

/// `pekko.remote.artery.advanced.compression.frequency-sketch-implementation`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum HeavyHitterSketch {
  /// `count-min-sketch`.
  CountMin,
  /// `fast-frequency-sketch`.
  #[default]
  Fast,
}

impl HeavyHitterSketch {
  const ALL: [Self; 2] = [Self::CountMin, Self::Fast];

  /// The sketch that the configuration calls `name`, in upper or lower case.
  ///
  /// # Errors
  ///
  /// Returns an error when no sketch has that name.
  pub fn from_setting(name: &str) -> Result<Self, InvalidArterySetting> {
    let found = Self::ALL.into_iter().find(|sketch| sketch.config_name().eq_ignore_ascii_case(name));
    found.ok_or_else(|| InvalidArterySetting::unknown_frequency_sketch(name))
  }

  /// The name of the sketch in the configuration.
  #[must_use]
  pub const fn config_name(self) -> &'static str {
    match self {
      | Self::CountMin => "count-min-sketch",
      | Self::Fast => "fast-frequency-sketch",
    }
  }
}
