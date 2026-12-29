// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2021-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The failure of a call on a frequency list.

use core::{error::Error, fmt};

/// Why a [`FrequencyList`](super::FrequencyList) refused a call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FrequencyListError {
  /// The list was created without a clock, so it keeps no overall recency.
  /// Pekko throws `UnsupportedOperationException`
  /// (`FrequencyList.scala:172,177,182,188`).
  OverallRecencyNotEnabled,
}

impl fmt::Display for FrequencyListError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::OverallRecencyNotEnabled => f.write_str("overall recency is not enabled for this frequency list"),
    }
  }
}

impl Error for FrequencyListError {}
