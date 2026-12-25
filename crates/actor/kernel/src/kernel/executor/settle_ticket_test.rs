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

//! What one call leaves of the end of the system is settled, whatever becomes
//! of the ticket that another call has offered to the pool (#2889).

use super::pooled_ticket_test::{executor_set_up, pooled_executor, Handling, HeldPool};
use super::*;
use crate::kernel::actor::scheduler::InlineTaskExecutor;
use crate::kernel::actor::setup::{ActorSystemSetup, BootstrapSetup};
use crate::kernel::tests::StdLockFactory;

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::thread;

fn held_executor(name: &str, pool: &HeldPool) -> Arc<Executor> {
  let executor = pooled_executor(name, &Arc::new(ChannelBoundary::new()), pool, Arc::new(StdLockFactory));
  while pool.run_next() {}
  executor
}

/// Calls into `executor` on a thread of its own, in a call that leaves one
/// termination callback behind, as the close of the system does.
fn leave_end_on_another_thread(executor: &Arc<Executor>, ran: &Arc<AtomicUsize>) {
  let (executor, ran) = (Arc::clone(executor), Arc::clone(ran));
  thread::spawn(move || leave_end(&executor, &ran)).join().expect("the call returns");
}

fn leave_end(executor: &Arc<Executor>, ran: &Arc<AtomicUsize>) {
  let ran = Arc::clone(ran);
  Executor::lend(executor, |executor| {
    executor.settle_attention.raise_end();
    let callback = Box::new(move || {
      ran.fetch_add(1, Ordering::SeqCst);
    });
    executor.inner.with(|s| s.drained_system_callbacks.push(callback));
  });
}

#[test]
fn a_refused_offer_does_not_take_the_end_of_another_call_along() {
  let pool = HeldPool::default();
  let executor = held_executor("RefusedOffer", &pool);
  let ran = Arc::new(AtomicUsize::new(0));
  let (caller, callback, refusing) = (Arc::clone(&executor), Arc::clone(&ran), pool.clone());
  pool.next.lock().unwrap().push_back(Handling::RefuseAfter(Box::new(move || {
    leave_end_on_another_thread(&caller, &callback);
    // The pool offers a refused ticket once more.
    refusing.next.lock().unwrap().push_back(Handling::Refuse);
  })));

  // As `ActorSystem::terminate` does once the coordinated shutdown has started.
  assert!(!executor.try_hand_end_to_pool(), "the pool refuses the ticket");
  while pool.run_next() {}

  assert_eq!(ran.load(Ordering::SeqCst), 1, "the callback of the other call runs");
}

#[test]
fn a_ticket_that_the_pool_loses_during_the_offer_serves_nobody() {
  let pool = HeldPool::default();
  let executor = held_executor("LostOffer", &pool);
  let ran = Arc::new(AtomicUsize::new(0));
  pool.next.lock().unwrap().push_back(Handling::Call(Box::new(|| {})));

  leave_end(&executor, &ran);

  assert_eq!(pool.held(), 0, "the pool has dropped the ticket");
  assert_eq!(ran.load(Ordering::SeqCst), 1, "the call that offered the ticket runs the callback");
}

#[test]
fn a_ticket_that_comes_back_to_its_thread_leaves_the_end_to_the_next_drive() {
  let context: Arc<dyn TaskExecutor> = Arc::from(Box::new(InlineTaskExecutor::new()) as Box<dyn TaskExecutor>);
  let setup = ActorSystemSetup::empty().with_setup(BootstrapSetup::new().with_default_execution_context(context));
  let boundary = Arc::new(ChannelBoundary::new());
  let executor = executor_set_up(None, "InlineOffer", &boundary, setup, Arc::new(StdLockFactory));
  let ran = Arc::new(AtomicUsize::new(0));
  let (caller, callback) = (Arc::clone(&executor), Arc::clone(&ran));

  // The default dispatcher takes the ticket behind this task, on this thread.
  executor.execution_context().execute(Box::new(move || leave_end(&caller, &callback)));

  assert_eq!(ran.load(Ordering::SeqCst), 0, "the thread that hands work over runs no callback");
  assert!(executor.has_internal_tasks(), "a caller that looks for work finds the end");
  Executor::drain(&executor, |executor| executor.run_until_idle());
  assert_eq!(ran.load(Ordering::SeqCst), 1, "its drive runs the callback");
  assert!(!executor.has_internal_tasks(), "the drive leaves nothing");
}

#[test]
fn a_dropped_ticket_leaves_the_end_to_the_next_drive() {
  let pool = HeldPool::default();
  let executor = held_executor("DroppedTicket", &pool);
  let ran = Arc::new(AtomicUsize::new(0));
  leave_end(&executor, &ran);
  assert_eq!(pool.held(), 1, "the call leaves its end to a ticket");

  assert!(pool.take_ticket(), "the pool drops the ticket");

  assert!(executor.has_internal_tasks(), "a caller that looks for work finds the end");
  Executor::drain(&executor, |executor| executor.run_until_idle());
  assert_eq!(pool.held(), 1, "its drive hands over another ticket");
  while pool.run_next() {}
  assert_eq!(ran.load(Ordering::SeqCst), 1);
}

#[test]
fn a_task_that_panics_does_not_take_the_end_along() {
  let pool = HeldPool::default();
  let executor = held_executor("PanickingTask", &pool);
  let ran = Arc::new(AtomicUsize::new(0));
  executor.internal_task_executor.execute(Box::new(|| panic!("the task fails")));
  leave_end(&executor, &ran);
  let held = pool.held();

  let payload = catch_unwind(AssertUnwindSafe(|| pool.run_next())).expect_err("the panic reaches the pool");

  assert_eq!(payload.downcast_ref::<&str>(), Some(&"the task fails"));
  assert_eq!(held, 1, "the ticket of the task serves the call as well");
  assert_eq!(ran.load(Ordering::SeqCst), 1, "the ticket settles although its task failed");
}
