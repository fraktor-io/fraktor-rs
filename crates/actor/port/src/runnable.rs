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

//! The task a dispatcher hands to its executor.

use alloc::boxed::Box;
use core::mem::ManuallyDrop;

use crate::runnable_v_table::RunnableVTable;

#[cfg(test)]
#[path = "runnable_test.rs"]
mod tests;

/// A task that runs once, or is dropped without running.
///
/// Stands for the `java.lang.Runnable` that Pekko hands to an `ExecutorService`
/// (`Dispatcher.scala:103-118` and `:146-171`). One `Runnable` of Pekko can run
/// any number of times, and a mailbox is one that does (`Mailbox.scala:62-78`).
/// A value of this type is one run: [`run`](Self::run) takes it, and it cannot
/// be copied.
///
/// It is an address and the functions that know what is there. What already
/// lives behind a pointer becomes a task without another allocation.
///
/// Any thread may run or drop the task, also the one that hands it over.
#[derive(Debug)]
#[must_use = "a task that is dropped never runs"]
pub struct Runnable {
  data: *const (),
  vtable: &'static RunnableVTable,
  affinity_key: Option<usize>,
}

// SAFETY: `new` takes a closure that is `Send`, and `from_raw` demands that any
// thread may run or drop the task.
unsafe impl Send for Runnable {}

/// Runs the closure in the box at `data`.
///
/// # Safety
///
/// `data` is the box of an `F`, and it belongs to nobody else.
unsafe fn run_boxed<F: FnOnce()>(data: *const ()) {
  // SAFETY: the caller hands the box over.
  let task = unsafe { Box::from_raw(data.cast_mut().cast::<F>()) };
  task();
}

/// Drops the closure in the box at `data` without running it.
///
/// # Safety
///
/// As for [`run_boxed`].
unsafe fn drop_boxed<F>(data: *const ()) {
  // SAFETY: the caller hands the box over.
  drop(unsafe { Box::from_raw(data.cast_mut().cast::<F>()) });
}

impl Runnable {
  /// Makes a task of a closure, which moves into one allocation.
  pub fn new<F: FnOnce() + Send + 'static>(task: F) -> Self {
    let data = Box::into_raw(Box::new(task)).cast_const().cast::<()>();
    // SAFETY: `data` is the box of an `F`, which goes to one of the two
    // functions. The closure is `Send` and borrows nothing, so any thread may
    // run or drop it at any time.
    unsafe { Self::from_raw(data, &RunnableVTable { run: run_boxed::<F>, drop: drop_boxed::<F> }) }
  }

  /// Makes a task of a closure whose type is no longer known.
  ///
  /// The box is two words wide, so it moves into an allocation of its own.
  /// Prefer [`new`](Self::new) where the closure is made.
  pub fn from_boxed(task: Box<dyn FnOnce() + Send>) -> Self {
    Self::new(task)
  }

  /// Makes a task of an address and the functions that know what is there.
  ///
  /// # Safety
  ///
  /// One call of either function with `data` must be sound, from any thread and
  /// at any time. The task makes one such call, or [`into_raw`](Self::into_raw)
  /// gives the address back.
  pub unsafe fn from_raw(data: *const (), vtable: &'static RunnableVTable) -> Self {
    Self { data, vtable, affinity_key: None }
  }

  /// Attaches a stable affinity key (such as the mailbox identity) so an
  /// affinity-routing executor keeps repeated runs of the same mailbox pinned
  /// to the same worker queue (`AffinityPool.scala:443`).
  pub const fn with_affinity_key(mut self, key: usize) -> Self {
    self.affinity_key = Some(key);
    self
  }

  /// Returns the stable affinity key attached to this task, if any.
  #[must_use]
  pub const fn affinity_key(&self) -> Option<usize> {
    self.affinity_key
  }

  /// Runs the task on the calling thread. If the task panics, so does this call,
  /// and the task is used up all the same.
  pub fn run(self) {
    let (data, vtable) = self.into_raw();
    // SAFETY: whoever made the task allows one call, and `into_raw` has taken
    // the address away from `Drop`.
    unsafe { (vtable.run)(data) }
  }

  /// Returns the address the task was made of.
  ///
  /// It does not tell tasks apart. All runs of one mailbox may have the same
  /// address, and once a task has run, another one may live where it was. To
  /// know what is behind the address, compare the [functions](Self::vtable) too.
  pub fn data(&self) -> *const () {
    self.data
  }

  /// Returns the functions of the task.
  ///
  /// Their address says what is behind [`data`](Self::data) if the table is one
  /// `static`. The tables of [`new`](Self::new) are constants, and a constant may
  /// have more than one address.
  pub fn vtable(&self) -> &'static RunnableVTable {
    self.vtable
  }

  /// Takes the task apart without running or dropping it. The caller owns what
  /// the address stands for, and [`from_raw`](Self::from_raw) makes it a task
  /// again.
  pub fn into_raw(self) -> (*const (), &'static RunnableVTable) {
    let task = ManuallyDrop::new(self);
    (task.data, task.vtable)
  }
}

impl Drop for Runnable {
  fn drop(&mut self) {
    // SAFETY: whoever made the task allows one call. `run` and `into_raw` leave
    // no value to drop.
    unsafe { (self.vtable.drop)(self.data) }
  }
}
