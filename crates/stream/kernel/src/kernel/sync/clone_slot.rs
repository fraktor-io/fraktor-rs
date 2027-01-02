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

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;

use super::{Arc, CloneCell};

#[cfg(test)]
#[path = "clone_slot_test.rs"]
mod tests;

/// A value that stays in its slot until somebody wants a clone of it.
///
/// The owner calls [`share`](Self::share) under the lock of the slot and reads the cell behind it, so
/// the `Clone` of the user never runs under that lock. Whoever has got the cell keeps the value, also
/// when the slot is taken before it reads. A value that is only taken needs no cell.
///
/// A value that goes with its slot or its cell keeps the panic of its `Drop` inside, as its owner may
/// unwind already (#4240). A value that is taken out belongs to the caller.
pub(crate) struct CloneSlot<T> {
  unread: DropOneByOne<Option<T>>,
  shared: Option<Arc<CloneCell<T>>>,
}

impl<T> CloneSlot<T> {
  /// Puts `value` into a slot.
  pub(crate) const fn new(value: T) -> Self {
    Self { unread: DropOneByOne(Some(value)), shared: None }
  }

  /// Returns the cell to read the value from. It runs no code of the user.
  pub(crate) fn share(&mut self) -> Arc<CloneCell<T>>
  where
    T: Clone,
  {
    if let Some(value) = self.unread.take() {
      self.shared = Some(Arc::new(CloneCell::new(value)));
    }
    self.shared.clone().expect("a slot has its value or the cell of it")
  }

  /// Takes the value out, for a caller that has moved the slot out of its lock. A reader that has got
  /// the cell keeps the value, and the caller gets a clone.
  pub(crate) fn take(self) -> T {
    let Self { unread, shared } = self;
    unread.into_inner().or_else(|| shared.map(CloneCell::take)).expect("a slot has its value or the cell of it")
  }

  /// Takes the value out unless a reader still has its cell. It runs no code of the user.
  pub(crate) fn into_sole(self) -> Option<T> {
    self.unread.into_inner().or_else(|| self.shared.and_then(CloneCell::into_sole))
  }
}
