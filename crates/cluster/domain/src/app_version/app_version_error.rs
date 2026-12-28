// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use core::{error::Error, fmt};

/// A text is not a version (`Version.scala:56-154`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum AppVersionError {
  /// The text is empty.
  Empty,
  /// The text has no part between its dots, or more than three.
  UnsupportedParts,
  /// A part that has to be a number is not one, or does not fit into 32 bits.
  InvalidNumber,
}

impl fmt::Display for AppVersionError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(match self {
      | Self::Empty => "Empty version not supported.",
      | Self::UnsupportedParts => "Only 3 digits separated with '.' are supported.",
      | Self::InvalidNumber => "A part of the version is not a 32-bit number.",
    })
  }
}

impl Error for AppVersionError {}
