// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The error a stash raises when a message does not fit its capacity.
//!
//! Mirrors `org.apache.pekko.actor.StashOverflowException`, the
//! failure the original raises from a bounded stash.

use alloc::format;
use alloc::string::String;
use core::error;
use core::fmt;

use crate::kernel::actor::supervision::NoStackTrace;

/// The failure of one `stash()` call whose stash is already at capacity.
///
/// Mirrors `org.apache.pekko.actor.StashOverflowException`. Pekko throws
/// it from `Stash.stash` when the stash size reaches the configured
/// `stash-capacity`; the port returns it from
/// [`ActorContext::stash`](crate::kernel::actor::ActorContext::stash)
/// inside [`StashError::Overflow`](crate::kernel::actor::error::StashError::Overflow).
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct StashOverflowError {
  message: String,
}

impl StashOverflowError {
  /// Creates the exception for a stash whose capacity is `capacity`.
  pub fn new(capacity: usize) -> Self {
    Self { message: format!("stash capacity ({capacity}) exceeded") }
  }

  /// Returns the description of the failure.
  pub fn message(&self) -> &str {
    &self.message
  }
}

impl fmt::Display for StashOverflowError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(&self.message)
  }
}

impl error::Error for StashOverflowError {}

/// Mirrors `StashOverflowException(..) extends PekkoException(..) with NoStackTrace` (`Stash.scala:282-284`).
impl NoStackTrace for StashOverflowError {}
