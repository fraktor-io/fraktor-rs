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

//! A [`Cancellable`] that can never be cancelled.

use super::Cancellable;

/// A [`Cancellable`] returned for tasks that execute immediately and cannot be
/// cancelled.
///
/// Mirrors `LightArrayRevolverScheduler.NotCancellable`: both `cancel()` and
/// `is_cancelled()` always return `false`.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct NotCancellable;

impl NotCancellable {
  /// Creates a non-cancellable handle.
  pub(crate) const fn new() -> Self {
    Self
  }
}

impl Cancellable for NotCancellable {
  fn cancel(&self) -> bool {
    false
  }

  fn is_cancelled(&self) -> bool {
    false
  }
}
