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

//! A [`Cancellable`] that is already in the cancelled state.

use super::Cancellable;

/// A [`Cancellable`] that is already cancelled.
///
/// Mirrors `org.apache.pekko.actor.Cancellable.alreadyCancelled`: `cancel()`
/// always returns `false` and `is_cancelled()` always returns `true`.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct AlreadyCancelled;

impl AlreadyCancelled {
  /// Creates an already-cancelled handle.
  pub const fn new() -> Self {
    Self
  }
}

impl Cancellable for AlreadyCancelled {
  fn cancel(&self) -> bool {
    false
  }

  fn is_cancelled(&self) -> bool {
    true
  }
}
