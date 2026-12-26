// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2020-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The refusal of a flush before the shutdown.

use core::{error::Error, fmt};

/// Why no [`FlushOnShutdown`](super::FlushOnShutdown) actor can be described.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FlushOnShutdownError {
  /// There is no association to flush (`FlushOnShutdown.scala:32`).
  NoAssociations,
}

impl fmt::Display for FlushOnShutdownError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::NoAssociations => f.write_str("a flush before the shutdown needs at least one association"),
    }
  }
}

impl Error for FlushOnShutdownError {}
