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

/// A version of a node, which may be any 64-bit number as in Pekko (`VersionVector.scala:38-47`).
///
/// The versions that a [`VersionCounter`](super::VersionCounter) hands out start at 1.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Version(i64);

impl Version {
  /// What Pekko reads for a node without a version (`VersionVector.scala:88`).
  pub(crate) const ZERO: Self = Self(0);

  /// Wraps a number, such as one from a message.
  #[must_use]
  pub const fn new(value: i64) -> Self {
    Self(value)
  }

  /// The number.
  #[must_use]
  pub const fn get(self) -> i64 {
    self.0
  }
}
