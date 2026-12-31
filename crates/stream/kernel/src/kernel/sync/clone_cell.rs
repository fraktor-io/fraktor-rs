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

use fraktor_actor_kernel::kernel::sync::LendCell;
use fraktor_actor_port::execution_context_id;

use super::LockCell;

/// The context that has the value, and what its nested calls need of it.
struct Reader<T> {
  context: usize,
  value: NonNull<T>,
  clone: fn(&T) -> T,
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

/// A value that its readers clone, until one of them takes it out (#3842).
///
/// `T` need not be `Sync`, so one context at a time has the value and another one waits for it, as
/// [`LendCell`] has it. The `Clone` of the user runs meanwhile and may come back to the same cell:
/// a nested call of the context that has the value gets a clone of its own and never waits. A
/// `Clone` that waits for another context that reads the same cell waits for ever, and so does a
/// nested call on a host that does not name its contexts.
pub(crate) struct CloneCell<T> {
  value: LendCell<T>,
  reader: LockCell<Option<Reader<T>>>,
}

impl<T> CloneCell<T> {
  /// Puts `value` into a cell.
  pub(super) fn new(value: Option<T>) -> Self {
    Self { value: value.map_or_else(LendCell::empty, LendCell::new), reader: LockCell::new(None) }
  }

  /// Returns a clone of the value, or `None` when it was taken.
  pub(crate) fn read(&self) -> Option<T>
  where
    T: Clone,
  {
    let context = execution_context_id();
    if let Some(copy) = self.clone_again(context) {
      return Some(copy);
    }
    let value = self.value.lend()?;
    // Goes before `value` does, so that no reader is recorded without the value.
    let _reading = context.map(|context| {
      self.reader.with(|reader| *reader = Some(Reader { context, value: NonNull::from(&*value), clone: T::clone }));
      Reading(self)
    });
    Some(T::clone(&value))
  }

  /// Takes the value out. Inside the clone that `read` makes this returns a clone, as the value
  /// cannot move then. It drops together with the cell.
  pub(super) fn take(&self) -> Option<T> {
    self.clone_again(execution_context_id()).or_else(|| self.value.take())
  }

  /// Clones the value once more if `context` has it further out on its call stack.
  fn clone_again(&self, context: Option<usize>) -> Option<T> {
    let reader = self.reader.with(|reader| *reader).filter(|reader| Some(reader.context) == context)?;
    // SAFETY: `read` recorded `context` while it has the value, and forgets it before it gives the
    // value back. `ExecutionHost::context_id` promises that two contexts that live at once never have
    // the same name, so that `read` is further out on this call stack: the value stays in place until
    // this call returns, and only this context refers to it.
    Some((reader.clone)(unsafe { reader.value.as_ref() }))
  }
}
