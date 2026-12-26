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

//! The failure of a retry flow itself.

use core::{error::Error, fmt};

/// Why a retry flow fails without a failure of its inner flow.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetryFlowError {
  /// The inner flow emitted an element although none was in progress
  /// (`RetryFlowCoordinator.scala:117-121`).
  UnexpectedElement,
}

impl fmt::Display for RetryFlowError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::UnexpectedElement => {
        f.write_str("inner flow emitted unexpected element; the flow must be one-in one-out")
      },
    }
  }
}

impl Error for RetryFlowError {}
