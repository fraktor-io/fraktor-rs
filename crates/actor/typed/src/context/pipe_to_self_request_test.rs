// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

extern crate std;

use alloc::{
  boxed::Box,
  format,
  string::{String, ToString},
  vec::Vec,
};
use core::{
  fmt::Debug,
  future::{poll_fn, ready, Future},
  pin::Pin,
  task::{Context, Poll, Waker},
};
use std::panic::{catch_unwind, resume_unwind, AssertUnwindSafe};

use fraktor_actor_kernel::kernel::actor::scheduler::{InlineTaskExecutor, TaskExecutor};
use fraktor_actor_kernel::kernel::sync::Arc;
use fraktor_actor_port::{
  define_execution_host, ExecutionFailure, ExecutionHost, PanicPayload, RejectedExecution, Runnable,
};
use spin::Mutex;

use super::PipeToSelfRequest;
use crate::context::{PipedAdaptation, PipedFailure};

/// The host this unit test binary links: a pipe catches the panic of its
/// future through it, and the crate depends on no adaptor that defines one.
struct TestHost;

impl ExecutionHost for TestHost {
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    catch_unwind(AssertUnwindSafe(body))
  }

  fn resume(&self, payload: PanicPayload) -> ! {
    resume_unwind(payload)
  }

  fn context_id(&self) -> Option<usize> {
    None
  }

  fn random_u64(&self) -> u64 {
    0x5eed
  }
}

#[cfg(test)]
define_execution_host!(TestHost);

fn inline_executor() -> Arc<dyn TaskExecutor> {
  Arc::from(Box::new(InlineTaskExecutor::new()) as Box<dyn TaskExecutor>)
}

/// What a function got from a future that panicked or was refused: the text of
/// the error.
fn panic_text<V: Debug>(result: Result<V, PipedFailure<()>>) -> String {
  match result {
    | Err(PipedFailure::Panicked(panic)) => panic.to_string(),
    | other => panic!("the function got {other:?}, not a panic"),
  }
}

fn piped_panic<V: Debug + Send + 'static>(future: impl Future<Output = Result<V, ()>> + Send + 'static) -> String {
  let adapted: Arc<Mutex<Vec<PipedAdaptation<String>>>> = Arc::default();
  let delivering = Arc::clone(&adapted);
  let request = PipeToSelfRequest::new(future, panic_text);
  request.pipe_on(inline_executor(), move |adapt| delivering.lock().push(adapt));
  let adapt = adapted.lock().pop().expect("the adaptation was delivered");
  adapt()
}

#[test]
fn a_ready_future_delivers_its_adaptation_without_running_the_mapper_during_pipe_on() {
  let adapted: Arc<Mutex<Vec<PipedAdaptation<u32>>>> = Arc::default();
  let ran = Arc::new(Mutex::new(false));
  let ran_flag = Arc::clone(&ran);
  let delivering = Arc::clone(&adapted);
  let request = PipeToSelfRequest::new(ready(Ok::<u32, ()>(7)), move |result| {
    *ran_flag.lock() = true;
    result.unwrap_or_default()
  });

  request.pipe_on(inline_executor(), move |adapt| delivering.lock().push(adapt));
  assert!(!*ran.lock(), "the mapper must not run before the actor runs the adaptation");
  let adapt = adapted.lock().pop().expect("the adaptation was delivered");
  assert_eq!(adapt(), 7);
  assert!(*ran.lock());
}

#[test]
fn map_target_transforms_the_adapted_message_type() {
  let adapted: Arc<Mutex<Vec<PipedAdaptation<String>>>> = Arc::default();
  let delivering = Arc::clone(&adapted);
  let request =
    PipeToSelfRequest::new(ready(Ok::<u32, ()>(42)), |res| res.unwrap_or_default()).map_target(|n| format!("val:{n}"));
  request.pipe_on(inline_executor(), move |adapt| delivering.lock().push(adapt));
  let adapt = adapted.lock().pop().expect("the adaptation was delivered");
  assert_eq!(adapt(), "val:42");
}

#[test]
fn a_future_that_panics_at_its_first_poll_gives_its_function_the_panic() {
  let future = poll_fn(|_| -> Poll<Result<u32, ()>> { panic!("the future panics") });
  assert_eq!(piped_panic(future), "the future panics");
}

/// Panics with a text when it is dropped and, if `panics`, when it is
/// polled.
struct PanicsWhenDropped {
  panics: bool,
}

impl Future for PanicsWhenDropped {
  type Output = Result<u32, ()>;

  fn poll(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<Self::Output> {
    assert!(!self.panics, "the poll panics");
    Poll::Ready(Ok(7))
  }
}

impl Drop for PanicsWhenDropped {
  fn drop(&mut self) {
    panic!("the drop panics");
  }
}

#[test]
fn a_future_whose_drop_panics_gives_its_function_the_first_panic() {
  assert_eq!(piped_panic(PanicsWhenDropped { panics: false }), "the drop panics");
  assert_eq!(piped_panic(PanicsWhenDropped { panics: true }), "the poll panics");
}

/// A value that panics when it is dropped.
#[derive(Debug)]
struct ValuePanicsWhenDropped;

impl Drop for ValuePanicsWhenDropped {
  fn drop(&mut self) {
    panic!("the drop of the value panics");
  }
}

#[test]
fn the_drop_of_a_lost_value_that_panics_does_not_replace_the_panic_of_its_future() {
  let held = PanicsWhenDropped { panics: false };
  let future = poll_fn(move |_| {
    let _held = &held;
    Poll::Ready(Ok(ValuePanicsWhenDropped))
  });
  assert_eq!(piped_panic(future), "the drop panics");
}

/// Executor that refuses every task.
struct RefusingExecutor;

impl TaskExecutor for RefusingExecutor {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    Err(RejectedExecution::new(Runnable::from_boxed(task)).into())
  }
}

/// Registers its waker and stays pending.
struct PendingOnce {
  waker: Arc<Mutex<Option<Waker>>>,
}

impl Future for PendingOnce {
  type Output = Result<u32, ()>;

  fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
    let previous = self.waker.lock().replace(context.waker().clone());
    drop(previous);
    Poll::Pending
  }
}

#[test]
fn a_refusing_dispatcher_delivers_the_refusal_to_map_result_without_panicking_wake() {
  let waker = Arc::new(Mutex::new(None));
  let adapted: Arc<Mutex<Vec<PipedAdaptation<String>>>> = Arc::default();
  let delivering = Arc::clone(&adapted);
  let dispatcher: Arc<dyn TaskExecutor> = Arc::from(Box::new(RefusingExecutor) as Box<dyn TaskExecutor>);
  let request = PipeToSelfRequest::new(PendingOnce { waker: Arc::clone(&waker) }, panic_text);

  request.pipe_on(dispatcher, move |adapt| delivering.lock().push(adapt));
  assert!(adapted.lock().is_empty());

  let kept = waker.lock().take().expect("first poll registered waker");
  kept.wake();

  let adapt = adapted.lock().pop().expect("refusal delivered adaptation");
  assert_eq!(adapt(), "the executor refused the task");
}
