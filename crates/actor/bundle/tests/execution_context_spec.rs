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

//! Ports the `SerializedSuspendableExecutionContext` cases of Pekko v2.0.0
//! `ExecutionContextSpec` (`ExecutionContextSpec.scala:259-338`).

use core::{num::NonZeroUsize, time::Duration};
use std::{
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
  },
  thread,
  time::Instant,
};

use fraktor_actor_adaptor_std::thread_pool::ThreadPoolExecutor;
use fraktor_actor_kernel::kernel::{
  actor::scheduler::TaskExecutor, execution_context::SerializedSuspendableExecutionContext,
};
use fraktor_actor_port::{DispatcherExecutor, Runnable};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

/// Plays `ExecutionContext.global`, counting the tasks given to it as the
/// spec's `underlying` context does.
struct PoolContext {
  pool: ThreadPoolExecutor,
  submissions: AtomicUsize,
}

impl TaskExecutor for PoolContext {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) {
    self.submissions.fetch_add(1, Ordering::SeqCst);
    assert!(self.pool.execute(Runnable::from_boxed(task)).is_ok(), "the pool refused a task");
  }
}

fn context(threads: usize) -> Arc<PoolContext> {
  let threads = NonZeroUsize::new(threads).expect("at least one thread");
  Arc::new(PoolContext {
    pool: ThreadPoolExecutor::new("execution-context-spec", threads),
    submissions: AtomicUsize::new(0),
  })
}

fn serialized(throughput: usize, context: &Arc<PoolContext>) -> SerializedSuspendableExecutionContext {
  let throughput = NonZeroUsize::new(throughput).expect("a positive throughput");
  SerializedSuspendableExecutionContext::new(throughput, context.clone())
}

fn perform(
  sec: &SerializedSuspendableExecutionContext,
  counter: &Arc<AtomicUsize>,
  f: impl FnOnce(usize) -> usize + Send + 'static,
) {
  let counter = counter.clone();
  sec.execute(Box::new(move || counter.store(f(counter.load(Ordering::SeqCst)), Ordering::SeqCst)));
}

fn await_cond(mut condition: impl FnMut() -> bool) {
  let deadline = Instant::now() + TestTimeFactor::from_env().dilated(Duration::from_secs(3));
  while !condition() {
    assert!(Instant::now() < deadline, "the condition did not hold in time");
    thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(1)));
  }
}

#[test]
fn be_suspendable_and_resumable() {
  let sec = serialized(1, &context(4));
  let counter = Arc::new(AtomicUsize::new(0));
  perform(&sec, &counter, |x| x + 1);
  let inner = sec.clone();
  perform(&sec, &counter, move |x| {
    inner.suspend();
    x * 2
  });
  await_cond(|| counter.load(Ordering::SeqCst) == 2);
  perform(&sec, &counter, |x| x + 4);
  perform(&sec, &counter, |x| x * 2);
  assert_eq!(sec.size(), 2);
  thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(500)));
  assert_eq!(sec.size(), 2);
  assert_eq!(counter.load(Ordering::SeqCst), 2);
  sec.resume();
  await_cond(|| counter.load(Ordering::SeqCst) == 12);
  perform(&sec, &counter, |x| x * 2);
  await_cond(|| counter.load(Ordering::SeqCst) == 24);
  assert!(sec.is_empty());
}

#[test]
fn execute_throughput_number_of_tasks_per_sweep() {
  let underlying = context(4);
  let throughput = 25;
  let sec = serialized(throughput, &underlying);
  sec.suspend();
  let counter = Arc::new(AtomicUsize::new(0));
  let total = 1000;
  for _ in 0..total {
    perform(&sec, &counter, |x| x + 1);
  }
  assert_eq!(sec.size(), total);
  sec.resume();
  await_cond(|| counter.load(Ordering::SeqCst) == total);
  assert_eq!(underlying.submissions.load(Ordering::SeqCst), total / throughput);
  assert!(sec.is_empty());
}

#[test]
fn execute_tasks_in_serial() {
  let sec = serialized(1, &context(4));
  let total = 10_000;
  let counter = Arc::new(AtomicUsize::new(0));
  for i in 1..=total {
    perform(&sec, &counter, move |c| if c == i - 1 { c + 1 } else { c });
  }
  await_cond(|| counter.load(Ordering::SeqCst) == total);
  assert!(sec.is_empty());
}

#[test]
fn relinquish_thread_when_suspended() {
  let underlying = context(4);
  let sec = serialized(25, &underlying);
  sec.suspend();
  let counter = Arc::new(AtomicUsize::new(0));
  perform(&sec, &counter, |x| x + 1);
  for _ in 1..=10 {
    perform(&sec, &counter, |x| x);
  }
  let inner = sec.clone();
  perform(&sec, &counter, move |x| {
    inner.suspend();
    x * 2
  });
  perform(&sec, &counter, |x| x + 8);
  assert_eq!(sec.size(), 13);
  sec.resume();
  // A resume that lands before the sweep sees the suspension lets that sweep
  // go on, in Pekko too; waiting for the sweep to end keeps the case exact.
  await_cond(|| counter.load(Ordering::SeqCst) == 2 && sec.to_string() == "Off & Suspended");
  sec.resume();
  await_cond(|| counter.load(Ordering::SeqCst) == 10);
  assert!(sec.is_empty());
  assert_eq!(underlying.submissions.load(Ordering::SeqCst), 2);
}

#[test]
fn a_context_over_another_one_runs_on_its_underlying_context() {
  let underlying = context(4);
  let outer = serialized(1, &underlying);
  let throughput = NonZeroUsize::new(25).expect("a positive throughput");
  let sec = SerializedSuspendableExecutionContext::new(throughput, outer.context());
  outer.suspend();
  sec.suspend();
  let counter = Arc::new(AtomicUsize::new(0));
  for _ in 0..50 {
    perform(&sec, &counter, |x| x + 1);
  }
  assert_eq!(sec.size(), 50);
  sec.resume();
  await_cond(|| counter.load(Ordering::SeqCst) == 50);
  assert!(outer.is_empty());
  assert!(sec.is_empty());
  assert_eq!(underlying.submissions.load(Ordering::SeqCst), 2);
}
