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

//! The failure of the recovery permitter (`RecoveryPermitter.scala:81`).

use alloc::string::String;
use core::{error::Error, fmt};

/// Why [`RecoveryPermitter`](super::RecoveryPermitter) fails.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RecoveryPermitterError {
  /// An actor returned a permit while none was in use (`RecoveryPermitter.scala:81`).
  NegativePermits {
    /// The actor that returned the permit.
    returned_by: String,
  },
}

impl fmt::Display for RecoveryPermitterError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::NegativePermits { returned_by } => {
        write!(f, "permits must not be negative (returned by: {returned_by})")
      },
    }
  }
}

impl Error for RecoveryPermitterError {}
