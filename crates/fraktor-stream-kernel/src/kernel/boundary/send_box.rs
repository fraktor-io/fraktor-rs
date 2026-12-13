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

//! Single-owner `Send + Sync` transport cell for `!Sync` stream elements (`stream-port-plan.md` §2.16).

use crate::kernel::sync::LockCell;

/// Wraps a `T: Send + 'static` (without requiring `Sync`) so it can cross async island
/// boundaries that require `Send + Sync` messages, with zero additional `unsafe` code.
pub struct SendBox<T: Send> {
  cell: LockCell<Option<T>>,
}

impl<T: Send> SendBox<T> {
  /// Wraps `value` into a `Send + Sync` single-owner box.
  #[must_use]
  pub fn new(value: T) -> Self {
    Self { cell: LockCell::new(Some(value)) }
  }

  /// Takes ownership of the contained value, returning `None` if already consumed.
  #[must_use]
  pub fn take(&self) -> Option<T> {
    self.cell.with(Option::take)
  }

  /// Returns `true` if the value has not yet been taken.
  #[must_use]
  pub fn is_present(&self) -> bool {
    self.cell.with(|slot| slot.is_some())
  }
}
