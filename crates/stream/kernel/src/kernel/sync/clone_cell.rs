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

//! A value whose readers clone it one after the other, outside every lock.

use core::ptr::NonNull;

use fraktor_actor_kernel::kernel::{sync::LendCell, UserValue};
use fraktor_actor_port::{execution_host, ExecutionHost, UniqueContextId};

use super::{Arc, LockCell};

#[cfg(test)]
#[path = "clone_cell_test.rs"]
mod tests;

const STAYS: &str = "the value stays in its cell while somebody has the cell";

/// The number of the [`UniqueContextId`] of the context that has the value, and where its nested
/// calls find it.
struct Reader<T> {
  context: usize,
  value: NonNull<T>,
}

impl<T> Clone for Reader<T> {
  fn clone(&self) -> Self {
    *self
  }
}

impl<T> Copy for Reader<T> {}

// SAFETY: only the context that `context` names follows `value`, and that context has the value.
unsafe impl<T: Send> Send for Reader<T> {}

/// Forgets the reader when its clone has returned or unwound.
struct Reading<'a, T>(&'a CloneCell<T>);

impl<T> Drop for Reading<'_, T> {
  fn drop(&mut self) {
    self.0.reader.with(|reader| *reader = None);
  }
}

/// A value that everybody who has the cell can clone (#3842).
///
/// Whoever has an [`Arc`] of the cell finds the value in it, as only the last one can
/// [`take`](Self::take) it out. `T` need not be `Sync`, so one context at a time has the value and
/// another one waits for it, as [`LendCell`] has it. The `Clone` of the user runs meanwhile and may
/// come back to the same cell: a nested call of the context that has the value gets a clone of its
/// own and never waits. A `Clone` that waits for another context that reads or takes the same value
/// waits for ever, and so does a nested call on a host that does not vouch for its contexts
/// (`ExecutionHost::unique_context_id` is `None`), as nobody can tell it from the read of another one.
///
/// The last one who has the cell drops the value with it, and may hold a clone or unwind just then. So
/// the value keeps the panic of its `Drop` inside (#4240).
pub(crate) struct CloneCell<T> {
  value: LendCell<UserValue<T>>,
  clone: fn(&T) -> T,
  reader: LockCell<Option<Reader<T>>>,
}

impl<T> CloneCell<T> {
  /// Puts `value` into a cell.
  pub(super) fn new(value: T) -> Self
  where
    T: Clone,
  {
    Self { value: LendCell::new(UserValue::new(value)), clone: T::clone, reader: LockCell::new(None) }
  }

  /// Returns a clone of the value.
  pub(crate) fn read(&self) -> T {
    self.read_on(execution_host())
  }

  /// As [`read`](Self::read), for a caller that runs on `host`.
  fn read_on(&self, host: &dyn ExecutionHost) -> T {
    let context = host.unique_context_id();
    if let Some(copy) = self.clone_again(context.as_ref()) {
      return copy;
    }
    let value = self.value.lend().expect(STAYS);
    // Goes before `value` does, so that no reader is recorded without the value.
    let _reading = context.map(|context| {
      self.reader.with(|reader| *reader = Some(Reader { context: context.number(), value: NonNull::from(&**value) }));
      Reading(self)
    });
    (self.clone)(&value)
  }

  /// Takes the value out if nobody else has `cell`. Otherwise this returns a clone, and the value
  /// drops with the last one who has the cell. So a take never waits for a reader that has not begun,
  /// which may be further out on its own call stack.
  pub(super) fn take(cell: Arc<Self>) -> T {
    match Arc::try_unwrap(cell) {
      | Ok(cell) => cell.value.take().expect(STAYS).into_inner(),
      | Err(cell) => cell.read(),
    }
  }

  /// Takes the value out if nobody else has `cell`, and never clones it.
  pub(super) fn into_sole(cell: Arc<Self>) -> Option<T> {
    Arc::into_inner(cell).and_then(|cell| cell.value.take()).map(UserValue::into_inner)
  }

  /// Clones the value once more if `context` has it further out on its call stack.
  fn clone_again(&self, context: Option<&UniqueContextId>) -> Option<T> {
    let context = context?.number();
    let reader = self.reader.with(|reader| *reader).filter(|reader| reader.context == context)?;
    // SAFETY: `read_on` recorded `reader` with the proof of its own context while it has the value, and
    // forgets it before it gives the value back, so that context still lives. The caller has a proof
    // with the same number, and `UniqueContextId::new` promises that no two living contexts have one.
    // So `read_on` is further out on this call stack: the value stays in place until this call
    // returns, and only this context refers to it.
    Some((self.clone)(unsafe { reader.value.as_ref() }))
  }
}
