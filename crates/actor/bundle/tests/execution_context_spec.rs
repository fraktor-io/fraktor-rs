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

//! Ports the case of a callback on `ExecutionContext.parasitic` (`:190-202`) and
//! the `SerializedSuspendableExecutionContext` cases (`:259-338`) of Pekko v2.0.0
//! `ExecutionContextSpec.scala`.

use core::{num::NonZeroUsize, time::Duration};
use std::{
  sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc, Arc,
  },
  thread::{self, ThreadId},
  time::Instant,
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::{ThreadPoolConfig, ThreadPoolExecutor, ThreadPoolExecutorFactory};
use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, actor_system::ActorSystem, scheduler::TaskExecutor, setup::ActorSystemSetup},
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID},
  execution_context::SerializedSuspendableExecutionContext,
  message::Message,
  timing::timeout::Timeout,
};
use fraktor_actor_port::{DispatcherExecutor, ExecutionFailure, Runnable};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

/// Plays `ExecutionContext.global`, counting the tasks given to it as the
/// spec's `underlying` context does.
struct PoolContext {
  pool: ThreadPoolExecutor,
  submissions: AtomicUsize,
}

impl TaskExecutor for PoolContext {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    self.submissions.fetch_add(1, Ordering::SeqCst);
    assert!(self.pool.execute(Runnable::from_boxed(task)).is_ok(), "the pool refused a task");
    Ok(())
  }
}

fn context(threads: usize) -> Arc<PoolContext> {
  Arc::new(PoolContext {
    pool: ThreadPoolExecutor::new("execution-context-spec", ThreadPoolConfig::new(threads)),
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
  sec
    .execute(Box::new(move || counter.store(f(counter.load(Ordering::SeqCst)), Ordering::SeqCst)))
    .expect("the executor takes the task");
}

fn await_cond(mut condition: impl FnMut() -> bool) {
  let deadline = Instant::now() + TestTimeFactor::from_env().dilated(Duration::from_secs(3));
  while !condition() {
    assert!(Instant::now() < deadline, "the condition did not hold in time");
    thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(1)));
  }
}

// The promise is an ask: a message to its reply address completes it, and
// `AskFuture::on_complete` registers a callback on `ExecutionContext.parasitic`.
#[test]
fn run_parasitic_future_callbacks_on_the_dispatcher_thread_completing_the_promise() {
  let limit = TestTimeFactor::from_env().dilated(Duration::from_secs(3));
  let pool = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(4).expect("a positive number of threads")));
  let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, pool, Throughput::new(5));
  let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
  let mut system = ActorSystem::with_setup("ExecutionContextSpec", Arc::new(ChannelBoundary::new()), setup);
  let silent = system.function_ref("silent", |_: Option<&ActorRef>, _: Message| {});
  let calling_thread = thread::current().id();
  let mut promise = None;
  let future = silent.ask_with_reply_to(|reply_to| promise = Some(reply_to), Timeout::new(limit));
  let promise = promise.expect("the ask made its message");
  let (threads, callback) = mpsc::channel();
  // Registered before the completion, so it cannot run on the registering thread.
  future.on_complete(move |completed| threads.send((completed, thread::current().id())).expect("the test waits"));

  system
    .execution_context()
    .execute(Box::new(move || promise.tell(thread::current().id(), promise.no_sender())))
    .expect("the executor takes the task");

  let (completed, callback_thread) = callback.recv_timeout(limit).expect("the callback runs");
  let completed = completed.expect("the promise succeeds");
  let completing_thread = completed.downcast_ref::<ThreadId>().expect("the thread that completed the promise");
  assert_ne!(*completing_thread, calling_thread);
  assert_eq!(callback_thread, *completing_thread);
  system.terminate().await_result(limit);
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
  sec.resume().expect("the executor takes the task");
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
  sec.resume().expect("the executor takes the task");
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
  sec.resume().expect("the executor takes the task");
  // A resume that lands before the sweep sees the suspension lets that sweep
  // go on, in Pekko too; waiting for the sweep to end keeps the case exact.
  await_cond(|| counter.load(Ordering::SeqCst) == 2 && sec.to_string() == "Off & Suspended");
  sec.resume().expect("the executor takes the task");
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
  sec.resume().expect("the executor takes the task");
  await_cond(|| counter.load(Ordering::SeqCst) == 50);
  assert!(outer.is_empty());
  assert!(sec.is_empty());
  assert_eq!(underlying.submissions.load(Ordering::SeqCst), 2);
}
