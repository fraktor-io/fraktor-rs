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

use alloc::sync::Arc;
use core::fmt;

/// The name of a data center.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct DataCenter(Arc<str>);

impl DataCenter {
  /// The data center of a node that names none (`ClusterSettings.scala:43`).
  pub const DEFAULT_NAME: &'static str = "default";

  /// Creates the data center with this name.
  pub fn new(name: impl Into<Arc<str>>) -> Self {
    Self(name.into())
  }

  /// The name.
  pub fn as_str(&self) -> &str {
    &self.0
  }
}

impl Default for DataCenter {
  fn default() -> Self {
    Self::new(Self::DEFAULT_NAME)
  }
}

impl fmt::Display for DataCenter {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(&self.0)
  }
}
