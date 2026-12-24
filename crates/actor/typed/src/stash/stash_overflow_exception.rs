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

//! The error of a stash that is full.

use alloc::{format, string::String};
use core::fmt;

/// The failure of one `stash` whose buffer is already at its capacity.
///
/// Mirrors `org.apache.pekko.actor.typed.javadsl.StashOverflowException`
/// (the Scala DSL's is the same class). Pekko throws it from
/// `StashBuffer.stash`; [`StashBuffer::try_stash`](crate::stash::StashBuffer::try_stash)
/// returns it, and [`StashBuffer::stash`](crate::stash::StashBuffer::stash)
/// panics with its message.
use core::error;
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StashOverflowException {
  message: String,
}

impl StashOverflowException {
  /// Creates the failure of adding a message of type `M` to a buffer whose
  /// capacity is `capacity`.
  pub fn new<M>(capacity: usize) -> Self {
    Self {
      message: format!(
        "Couldn't add [{}] because stash with capacity [{capacity}] is full",
        core::any::type_name::<M>()
      ),
    }
  }

  /// Creates the failure of a buffer that says itself what did not fit.
  pub(crate) fn with_message(message: &str) -> Self {
    Self { message: String::from(message) }
  }

  /// Returns the description of the failure.
  pub fn message(&self) -> &str {
    &self.message
  }
}

impl fmt::Display for StashOverflowException {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(&self.message)
  }
}

impl error::Error for StashOverflowException {}
