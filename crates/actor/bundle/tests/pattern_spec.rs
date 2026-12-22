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

//! Port of Pekko v2.0.0 `actor-tests/src/test/scala/org/apache/pekko/pattern/PatternSpec.scala`.
//!
//! Each test names the original case. `try_await_result` stands for
//! `Await.result` and `Await.ready`. `pattern.after` and
//! `pattern.timeout` take the wait from the caller, as `retry_with` does
//! (docs/goals/issue-303-pattern-specs.md), so their cases run on a manual
//! clock like `retry_spec.rs` and advance it by the original's durations.
//!
//! The original's `TargetActor` blocks in `receive` with
//! `Await.ready(testLatch, duration)`. One thread drives this system, so the
//! wait of "complete Future with AskTimeoutException when actor not terminated
//! within timeout" runs the blocked `receive` itself. The latch is a plain
//! standard-library latch that a helper thread opens once the stop has timed
//! out, which is the order the original's `latch.open()` after the
//! `intercept` gives.

use core::cell::Cell;
use core::future::{pending, poll_fn, ready, Future};
use core::pin::{pin, Pin};
use core::task::{Context, Poll, Waker};
use core::time::Duration;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

use std::sync::{Arc, Condvar, Mutex};
use std::thread;

use fraktor_actor_kernel::kernel::actor::scheduler::ScheduleError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::pattern::{after, graceful_stop, timeout, AskError};
use fraktor_testkit::fraktorspec::FraktorSpec;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
const SPEC_SYSTEM_NAME: &str = "PatternSpec";

// Original: `TestLatch`, awaited without driving the system.
#[derive(Clone, Default)]
struct BlockingLatch(Arc<(Mutex<bool>, Condvar)>);

impl BlockingLatch {
  fn open(&self) {
    let (opened, signal) = &*self.0;
    *opened.lock().unwrap() = true;
    signal.notify_all();
  }

  fn ready(&self, max: Duration) {
    let (opened, signal) = &*self.0;
    let guard = opened.lock().unwrap();
    let (guard, _) = signal.wait_timeout_while(guard, max, |opened| !*opened).unwrap();
    assert!(*guard, "Timeout of {max:?} while the target waited for its latch");
  }
}

// Original: `(testLatch: TestLatch, duration: FiniteDuration)`
#[derive(Clone)]
struct Block(BlockingLatch, Duration);

// Original: `class TargetActor`
struct TargetActor;

impl Actor for TargetActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(Block(latch, duration)) = message.downcast_ref::<Block>() {
      latch.ready(*duration);
    };
    Ok(())
  }
}

fn remaining_or_default(spec: &FraktorSpec) -> Duration {
  let settings = spec.test_kit_settings();
  settings.dilated(settings.single_expect_default_timeout())
}

// --- "pattern.gracefulStop must" ---

// "provide Future for stopping an actor"
#[test]
fn graceful_stop_provides_a_future_for_stopping_an_actor() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let target = spec.system_mut().actor_of(Props::new(|| TargetActor));
  let result = graceful_stop(&target, TestTimeFactor::from_env().dilated(Duration::from_secs(5)));
  assert_eq!(result.try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(6))).ok(), Some(true));
  spec.terminate();
}

// "complete Future when actor already terminated"
#[test]
fn graceful_stop_completes_when_actor_already_terminated() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let target = spec.system_mut().actor_of(Props::new(|| TargetActor));
  let first = graceful_stop(&target, TestTimeFactor::from_env().dilated(Duration::from_secs(5)))
    .try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(6)));
  assert!(matches!(first, Ok(true)), "the first stop stops the target, so the second meets a terminated one");
  // `Await.ready` only: with a 1 ms timeout the stop may also time out before
  // the terminated target's answer to the watch is read, as in the original.
  let second = graceful_stop(&target, TestTimeFactor::from_env().dilated(Duration::from_millis(1)))
    .try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)));
  assert!(!matches!(second, Err(AskError::WaitTimedOut)), "the stop of a terminated actor completes");
  spec.terminate();
}

// `gracefulStop` builds a `PromiseActorRef` without looking at the target
// (`GracefulStopSupport.scala` L59-69), so on a terminated system its
// `scheduleOnce` throws `IllegalStateException("cannot enqueue after timer
// shutdown")` before the watch or the stop message is sent
// (`AskSupport.scala` L728, `LightArrayRevolverScheduler.scala` L225-238).
// The port fails the stop at once with `ScheduleError::SchedulerShutDown`, the
// form its scheduler returns that exception in (#1646).
#[test]
fn graceful_stop_after_system_termination_fails_at_once_as_the_scheduler_has_shut_down() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let target = spec.system_mut().actor_of(Props::new(|| TargetActor));
  spec.terminate();
  let result = graceful_stop(&target, TestTimeFactor::from_env().dilated(Duration::from_secs(5)));
  assert!(result.is_completed(), "the stop fails before it returns");
  match result.try_await_result(Duration::ZERO) {
    | Err(AskError::Failed(cause)) => assert_eq!(
      cause.downcast_ref::<ScheduleError>(),
      Some(&ScheduleError::SchedulerShutDown("cannot enqueue after timer shutdown".into())),
    ),
    | other => panic!("expected the refusal of a stopped scheduler, got {other:?}"),
  }
}

// "complete Future with AskTimeoutException when actor not terminated within timeout"
#[test]
fn graceful_stop_fails_with_ask_timeout_when_actor_not_terminated_within_timeout() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let target = spec.system_mut().actor_of(Props::new(|| TargetActor));
  let latch = BlockingLatch::default();
  let remaining = remaining_or_default(&spec);
  target.tell(Block(latch.clone(), remaining), spec.system().dead_letters());
  let result = Arc::new(graceful_stop(&target, TestTimeFactor::from_env().dilated(Duration::from_millis(500))));
  let opener = {
    let (result, latch) = (Arc::clone(&result), latch.clone());
    thread::spawn(move || {
      while !result.is_completed() {
        thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(10)));
      }
      latch.open();
    })
  };
  assert!(matches!(result.try_await_result(remaining), Err(AskError::AskTimedOut(_))));
  latch.open();
  opener.join().unwrap();
  spec.terminate();
}

// --- "pattern.after" / "pattern.timeout" ---

#[derive(Default)]
struct Clock(Cell<Duration>);

impl Clock {
  fn after(&self, delay: Duration) -> impl Future<Output = ()> + '_ {
    let deadline = self.0.get() + delay;
    poll_fn(move |_| if self.0.get() >= deadline { Poll::Ready(()) } else { Poll::Pending })
  }

  fn advance(&self, duration: Duration) {
    self.0.set(self.0.get() + duration);
  }
}

fn poll<F: Future>(future: Pin<&mut F>) -> Poll<F::Output> {
  future.poll(&mut Context::from_waker(Waker::noop()))
}

// Original: `Await.result(r, remainingOrDefault)`, with the clock advanced by
// the original's duration once the first poll waits.
fn drive<F: Future>(clock: &Clock, future: F, duration: Duration) -> F::Output {
  let mut future = pin!(future);
  if let Poll::Ready(output) = poll(future.as_mut()) {
    return output;
  }
  clock.advance(duration);
  match poll(future) {
    | Poll::Ready(output) => output,
    | Poll::Pending => panic!("expected the result once {duration:?} has passed"),
  }
}

// Original: `Future.firstCompletedOf(Seq(Promise[Int]().future, f))`
async fn first_completed_of_never_and<F: Future>(future: F) -> F::Output {
  let mut never = pin!(pending::<F::Output>());
  let mut future = pin!(future);
  poll_fn(move |context| match never.as_mut().poll(context) {
    | Poll::Ready(output) => Poll::Ready(output),
    | Poll::Pending => future.as_mut().poll(context),
  })
  .await
}

#[derive(Debug, PartialEq, Eq)]
struct IllegalState(&'static str);

// "pattern.after must" / "be completed successfully eventually"
#[test]
fn after_is_completed_successfully_eventually() {
  let clock = Clock::default();
  let f = after(Duration::from_secs(1), |delay| clock.after(delay), || ready(Ok::<i32, IllegalState>(5)));
  let r = first_completed_of_never_and(f);
  assert_eq!(drive(&clock, r, Duration::from_secs(1)), Ok(5));
}

// "pattern.after must" / "be completed abnormally eventually"
#[test]
fn after_is_completed_abnormally_eventually() {
  let clock = Clock::default();
  let f = after(Duration::from_secs(1), |delay| clock.after(delay), || ready(Err::<i32, _>(IllegalState("Mexico"))));
  let r = first_completed_of_never_and(f);
  assert_eq!(drive(&clock, r, Duration::from_secs(1)), Err(IllegalState("Mexico")));
}

// "pattern.timeout must" / "be completed successfully eventually"
#[test]
fn timeout_is_completed_successfully_eventually() {
  let clock = Clock::default();
  let delay = Duration::from_millis(100);
  let f = timeout(delay, |delay| clock.after(delay), || ready(Ok::<i32, IllegalState>(5)));
  assert_eq!(drive(&clock, f, delay).ok(), Some(Ok(5)));
}

// "pattern.timeout must" / "be completed abnormally eventually"
#[test]
fn timeout_is_completed_abnormally_eventually() {
  let clock = Clock::default();
  let delay = Duration::from_millis(100);
  let f = timeout(delay, |delay| clock.after(delay), || ready(Err::<i32, _>(IllegalState("ABC"))));
  assert_eq!(drive(&clock, f, delay).ok(), Some(Err(IllegalState("ABC"))));
}

// "pattern.timeout must" / "be completed with a TimeoutException if not completed within the specified time"
#[test]
fn timeout_fails_with_timeout_exception_if_not_completed_within_the_specified_time() {
  let clock = Clock::default();
  let delay = Duration::from_millis(100);
  let f = timeout(delay, |delay| clock.after(delay), pending::<i32>);
  assert!(drive(&clock, f, delay).is_err(), "Future.never ends with a TimeoutException");
}
