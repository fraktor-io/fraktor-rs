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

//! A value in a locked slot, which its first reader moves into a [`CloneCell`].

use super::{Arc, CloneCell};

/// A value that stays in its slot until somebody wants a clone of it.
///
/// The owner calls [`share`](Self::share) under the lock of the slot and reads the cell behind it, so
/// the `Clone` of the user never runs under that lock. A value that is only taken needs no cell.
pub(crate) struct CloneSlot<T> {
  unread: Option<T>,
  shared: Option<Arc<CloneCell<T>>>,
}

impl<T> CloneSlot<T> {
  /// Puts `value` into a slot.
  pub(crate) const fn new(value: T) -> Self {
    Self { unread: Some(value), shared: None }
  }

  /// Returns the cell to read the value from. It runs no code of the user.
  pub(crate) fn share(&mut self) -> Arc<CloneCell<T>> {
    self.shared.get_or_insert_with(|| Arc::new(CloneCell::new(self.unread.take()))).clone()
  }

  /// Takes the value out, for a caller that has moved the slot out of its lock. A reader that has the
  /// value gives it back first.
  pub(crate) fn take(self) -> Option<T> {
    self.unread.or_else(|| self.shared.and_then(|cell| cell.take()))
  }
}
