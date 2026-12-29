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

use std::fmt;

/// The name of a node in a multi-node test (`DataTypes.scala`).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RoleName(String);

impl RoleName {
  /// Creates the role `name`.
  #[must_use]
  pub fn new(name: impl Into<String>) -> Self {
    Self(name.into())
  }

  /// Returns the name.
  #[must_use]
  pub fn name(&self) -> &str {
    &self.0
  }
}

impl fmt::Display for RoleName {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "RoleName({})", self.0)
  }
}
