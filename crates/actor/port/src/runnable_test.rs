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

//! Tests for how often a task runs and is released. Miri runs them too.

extern crate std;

use alloc::boxed::Box;
use alloc::sync::Arc;
use core::ptr;
use std::panic::{catch_unwind, resume_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;

use super::Runnable;
use crate::runnable_v_table::RunnableVTable;

/// How often the functions of a table were called. They free nothing, so a
/// wrong call shows as a number.
#[derive(Default)]
struct Calls {
  runs: AtomicUsize,
  drops: AtomicUsize,
}

impl Calls {
  fn seen(&self) -> (usize, usize) {
    (self.runs.load(Ordering::Relaxed), self.drops.load(Ordering::Relaxed))
  }
}

unsafe fn count_run(data: *const ()) {
  // SAFETY: every test keeps its `Calls` until the task is gone.
  unsafe { &*data.cast::<Calls>() }.runs.fetch_add(1, Ordering::Relaxed);
}

unsafe fn count_run_and_unwind(data: *const ()) {
  // SAFETY: as for `count_run`.
  unsafe { count_run(data) };
  resume_unwind(Box::new("the task unwinds"));
}

unsafe fn count_drop(data: *const ()) {
  // SAFETY: as for `count_run`.
  unsafe { &*data.cast::<Calls>() }.drops.fetch_add(1, Ordering::Relaxed);
}

static COUNTING: RunnableVTable = RunnableVTable { run: count_run, drop: count_drop };
static UNWINDING: RunnableVTable = RunnableVTable { run: count_run_and_unwind, drop: count_drop };

/// The calls of `run` and of `drop` that `use_up` makes with a task of `vtable`.
fn calls_of(vtable: &'static RunnableVTable, use_up: impl FnOnce(Runnable)) -> (usize, usize) {
  let calls = Calls::default();
  // SAFETY: `calls` outlives the task, which `use_up` uses up, and both
  // functions only count.
  use_up(unsafe { Runnable::from_raw(ptr::from_ref(&calls).cast(), vtable) });
  calls.seen()
}

#[test]
fn a_run_calls_run_once_and_never_drop() {
  assert_eq!(calls_of(&COUNTING, Runnable::run), (1, 0));
}

#[test]
fn a_run_that_unwinds_is_not_followed_by_a_drop() {
  let calls = calls_of(&UNWINDING, |task| {
    catch_unwind(AssertUnwindSafe(|| task.run())).expect_err("the task unwinds out of `run`");
  });
  assert_eq!(calls, (1, 0));
}

#[test]
fn a_drop_calls_drop_once_and_never_run() {
  assert_eq!(calls_of(&COUNTING, drop), (0, 1));
}

#[test]
fn a_task_taken_apart_calls_neither_until_it_is_put_together() {
  let parts = |task: Runnable| {
    let (data, vtable) = task.into_raw();
    // SAFETY: the parts are those of one task, which has called neither function.
    unsafe { Runnable::from_raw(data, vtable) }
  };
  assert_eq!(calls_of(&COUNTING, |task| assert!(!task.into_raw().0.is_null())), (0, 0));
  assert_eq!(calls_of(&COUNTING, |task| parts(task).run()), (1, 0));
  assert_eq!(calls_of(&COUNTING, |task| drop(parts(task))), (0, 1));
}

/// Counts its drop, as what a closure has captured.
struct Captured(Arc<Calls>);

impl Drop for Captured {
  fn drop(&mut self) {
    self.0.drops.fetch_add(1, Ordering::Relaxed);
  }
}

/// A closure that counts its run and holds a [`Captured`].
fn closure(calls: &Arc<Calls>, unwinds: bool) -> impl FnOnce() + Send + 'static {
  let captured = Captured(Arc::clone(calls));
  move || {
    captured.0.runs.fetch_add(1, Ordering::Relaxed);
    if unwinds {
      resume_unwind(Box::new("the closure unwinds"));
    }
  }
}

/// The runs of a closure and the drops of what it captured, for a task of each
/// of the two constructors that take a closure.
fn closure_calls(unwinds: bool, use_up: fn(Runnable)) -> [(usize, usize); 2] {
  let (typed, boxed) = (Arc::new(Calls::default()), Arc::new(Calls::default()));
  use_up(Runnable::new(closure(&typed, unwinds)));
  use_up(Runnable::from_boxed(Box::new(closure(&boxed, unwinds))));
  [typed.seen(), boxed.seen()]
}

#[test]
fn a_closure_runs_once_and_frees_what_it_captured_once() {
  assert_eq!(closure_calls(false, Runnable::run), [(1, 1); 2]);
}

#[test]
fn a_closure_that_unwinds_frees_what_it_captured_once() {
  let calls = closure_calls(true, |task| {
    catch_unwind(AssertUnwindSafe(|| task.run())).expect_err("the closure unwinds out of `run`");
  });
  assert_eq!(calls, [(1, 1); 2]);
}

#[test]
fn a_dropped_closure_never_runs_and_frees_what_it_captured_once() {
  assert_eq!(closure_calls(false, drop), [(0, 1); 2]);
}

#[test]
fn another_thread_runs_or_drops_a_task() {
  let on_another_thread = |use_up: fn(Runnable)| {
    let calls = Arc::new(Calls::default());
    let task = Runnable::new(closure(&calls, false));
    thread::spawn(move || use_up(task)).join().expect("the thread ends");
    calls.seen()
  };
  assert_eq!(on_another_thread(Runnable::run), (1, 1));
  assert_eq!(on_another_thread(drop), (0, 1));
}

/// Something counted that is handed out as a task: the address is that of the
/// `Arc`, and the task holds one count of it.
struct Cell(AtomicUsize);

unsafe fn run_cell(data: *const ()) {
  // SAFETY: `Cell::task` gave the count to this task.
  unsafe { Arc::from_raw(data.cast::<Cell>()) }.0.fetch_add(1, Ordering::Relaxed);
}

unsafe fn drop_cell(data: *const ()) {
  // SAFETY: as for `run_cell`.
  drop(unsafe { Arc::from_raw(data.cast::<Cell>()) });
}

static CELL: RunnableVTable = RunnableVTable { run: run_cell, drop: drop_cell };

impl Cell {
  fn task(self: &Arc<Self>) -> Runnable {
    let data = Arc::into_raw(Arc::clone(self)).cast();
    // SAFETY: the task owns one count, and either function gives it back once.
    unsafe { Runnable::from_raw(data, &CELL) }
  }

  /// Turns a task that came back into the count it holds, or says that it is not
  /// a task of this cell.
  fn take_back(self: &Arc<Self>, task: Runnable) -> Result<Arc<Self>, Runnable> {
    if ptr::eq(task.data().cast(), Arc::as_ptr(self)) && ptr::eq(task.vtable(), &CELL) {
      // SAFETY: only `task` makes a task with this address and these functions.
      Ok(unsafe { Arc::from_raw(task.into_raw().0.cast::<Self>()) })
    } else {
      Err(task)
    }
  }
}

#[test]
fn a_task_made_of_a_counted_pointer_gives_the_count_back() {
  let cell = Arc::new(Cell(AtomicUsize::new(0)));

  cell.task().run();
  drop(cell.task());
  let back = cell.take_back(cell.task()).expect("the task of this cell");

  assert_eq!(cell.0.load(Ordering::Relaxed), 1, "one of the three tasks ran");
  assert_eq!(Arc::strong_count(&cell), 2, "the one that came back holds its count");
  drop(back);
  assert_eq!(Arc::strong_count(&cell), 1);
}

#[test]
fn another_task_at_the_same_address_is_told_apart_by_its_functions() {
  let cell = Arc::new(Cell(AtomicUsize::new(0)));
  // SAFETY: both functions of `NOTHING` ignore the address.
  let other = unsafe { Runnable::from_raw(Arc::as_ptr(&cell).cast(), &NOTHING) };

  let other = cell.take_back(other).err().expect("not a task of this cell");

  assert!(ptr::eq(other.data().cast(), Arc::as_ptr(&cell)), "the address alone does not tell");
  drop(other);
  assert_eq!(Arc::strong_count(&cell), 1);
}

unsafe fn ignore(_data: *const ()) {}

static NOTHING: RunnableVTable = RunnableVTable { run: ignore, drop: ignore };
