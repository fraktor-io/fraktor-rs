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

//! A setting of TCP that is out of its range.

use core::error;
use core::fmt;

/// A size that is not below 2 GiB.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TcpSettingsError {
  key: &'static str,
}

impl TcpSettingsError {
  pub(super) const fn new(key: &'static str) -> Self {
    Self { key }
  }

  /// The key below `pekko.io.tcp`.
  #[must_use]
  pub const fn key(&self) -> &'static str {
    self.key
  }
}

impl fmt::Display for TcpSettingsError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "{} must be < 2 GiB", self.key)
  }
}

impl error::Error for TcpSettingsError {}
