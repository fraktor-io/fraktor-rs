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

//! The reasons why a message cannot be put aside.
//!
//! Mirrors the failures of `StashSupport.stash` (`Stash.scala:181-189`).

use core::error;
use core::fmt;

use crate::kernel::actor::error::StashOverflowError;

/// The failure of one [`ActorContext::stash`](crate::kernel::actor::ActorContext::stash) call.
///
/// A failed call leaves the stash as it was.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum StashError {
  /// The stash is at the capacity that the definitions of the actor set.
  ///
  /// Mirrors `StashOverflowException` (`Stash.scala:185-188`).
  Overflow(StashOverflowError),
  /// The actor handles no message, for example in `pre_start`.
  ///
  /// Pekko has no check of its own here: `ActorCell.currentMessage` is `null`
  /// outside the handling of a message, and `Stash.scala:182` reads it as it is.
  NoCurrentMessage,
  /// The message being handled is already the newest entry of the stash.
  ///
  /// Mirrors the `IllegalStateException` of `Stash.scala:183-184`.
  AlreadyStashed,
}

impl fmt::Display for StashError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::Overflow(overflow) => fmt::Display::fmt(overflow, formatter),
      | Self::NoCurrentMessage => formatter.write_str("Can't stash outside of message handling"),
      | Self::AlreadyStashed => formatter.write_str("Can't stash the same message more than once"),
    }
  }
}

impl error::Error for StashError {}

impl From<StashOverflowError> for StashError {
  fn from(overflow: StashOverflowError) -> Self {
    Self::Overflow(overflow)
  }
}
