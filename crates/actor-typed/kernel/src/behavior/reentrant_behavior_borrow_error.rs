// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Failure to borrow the state of a running handler.

use core::{error::Error, fmt};

/// A nested or concurrent invocation tried to borrow the same behavior state.
///
/// To unstash onto the current behavior, return a deferred
/// [`Behaviors::try_setup`](super::Behaviors::try_setup) that unstashes after the handler returns.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ReentrantBehaviorBorrowError;

impl ReentrantBehaviorBorrowError {
  /// Creates the failure for an already borrowed behavior.
  #[must_use]
  pub const fn new() -> Self {
    Self
  }
}

impl fmt::Display for ReentrantBehaviorBorrowError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("the state of this behavior is already mutably borrowed")
  }
}

impl Error for ReentrantBehaviorBorrowError {}
