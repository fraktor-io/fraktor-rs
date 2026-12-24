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

//! Port of Pekko v2.0.0
//! `actor-tests/src/test/java/org/apache/pekko/pattern/PatternsTest.java`.
//!
//! The original has 35 cases. 23 are ported here. The 11 Java
//! `CompletionStage` overloads that repeat a ported case and
//! `testCompletedWithTimeout`, whose text is the Java API's, are approved
//! exclusions recorded in `ledger/nodes.yaml`.
//!
//! - The Java API's `CompletionStage`, `long timeoutMillis`, `Duration` and
//!   `Timeout` overloads of `Patterns.askWithReplyTo` are one Rust API,
//!   [`ActorRef::ask_with_reply_to`] with a [`Timeout`], so each
//!   `askWithReplyTo` case runs it with the original's three seconds.
//! - `get(3, SECONDS)` and `Await.result(..., 3 seconds)` are
//!   `try_await_result`, and the ask and stop timeouts are dilated by the time
//!   factor.
//! - `Patterns.after`, `Patterns.timeout` and the delayed `Patterns.retry` take
//!   the wait from the caller in Rust, as `pattern_spec.rs` and `retry_spec.rs`
//!   do, so those cases run on a manual clock and advance it by the original's
//!   durations instead of `system.scheduler()`.
//! - `CompletionStages.firstCompletedOf(List.of(stage))` of one stage is that
//!   stage; of two stages it is [`first_completed_of`].
//! - `pipe(future, ec).to(recipient)` sends with no sender, which is
//!   [`ActorRef::no_sender`] of the recipient.
//! - The original's exceptions are unit error types; the short-circuit case
//!   reuses one failure of each kind, as the original reuses its two failed
//!   futures.

use core::cell::Cell;
use core::error::Error;
use core::fmt;
use core::future::{pending, poll_fn, ready, Future};
use core::pin::{pin, Pin};
use core::task::{Context, Poll, Waker};
use core::time::Duration;
use std::sync::Arc;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, ActorIdentity, Identify, Props};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::pattern::{
  after, calculate_delay, graceful_stop, pipe_to, pipe_to_selection, retry, retry_with, timeout, AskFuture,
};
use fraktor_actor_kernel::kernel::routing::TimeoutException;
use fraktor_actor_kernel::kernel::timing::timeout::Timeout;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_kit::TestProbe;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

const THREE_SECONDS: Duration = Duration::from_secs(3);
const EXPECTED: &str = "hello";

// Original: `ExplicitAskTestActor.Message(text, replyTo)`
struct ExplicitMessage {
  text: &'static str,
  reply_to: ActorRef,
}

// Original: `ExplicitAskTestActor`, which answers `message.replyTo.tell(message.text, getSelf())`.
struct ExplicitAskTestActor;

impl Actor for ExplicitAskTestActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(request) = message.downcast_ref::<ExplicitMessage>() {
      request.reply_to.tell(request.text, context.self_ref());
    };
    Ok(())
  }
}

fn explicit_message(reply_to: ActorRef) -> ExplicitMessage {
  ExplicitMessage { text: EXPECTED, reply_to }
}

fn echo(spec: &mut FraktorSpec) -> ActorRef {
  spec.system_mut().actor_of(Props::new(|| ExplicitAskTestActor))
}

fn ask_echo(spec: &mut FraktorSpec) -> AskFuture {
  let timeout = spec.test_kit_settings().dilated(THREE_SECONDS);
  echo(spec).ask_with_reply_to(explicit_message, Timeout::new(timeout))
}

fn ask_echo_selection(spec: &mut FraktorSpec) -> AskFuture {
  let echo = echo(spec);
  let selection = spec.system().actor_selection(&echo.path());
  let timeout = spec.test_kit_settings().dilated(THREE_SECONDS);
  selection.ask_with_reply_to(explicit_message, Timeout::new(timeout))
}

fn assert_answers_expected(future: &AskFuture) {
  let timeout = TestTimeFactor::from_env().dilated(THREE_SECONDS);
  let actual = future.try_await_result(timeout).expect("the echo answers the reply address");
  assert_eq!(actual.downcast_ref::<&str>(), Some(&EXPECTED));
}

// L129 `testCSAskWithReplyToTimeout`
#[test]
fn test_cs_ask_with_reply_to_timeout() {
  let mut spec = FraktorSpec::new("JavaAPI");
  assert_answers_expected(&ask_echo(&mut spec));
  spec.terminate();
}

// L145 `testCSAskWithReplyToTimeoutMillis`
#[test]
fn test_cs_ask_with_reply_to_timeout_millis() {
  let mut spec = FraktorSpec::new("JavaAPI");
  assert_answers_expected(&ask_echo(&mut spec));
  spec.terminate();
}

// L161 `testCSAskSelectionWithReplyToTimeoutMillis`
#[test]
fn test_cs_ask_selection_with_reply_to_timeout_millis() {
  let mut spec = FraktorSpec::new("JavaAPI");
  assert_answers_expected(&ask_echo_selection(&mut spec));
  spec.terminate();
}

// L178 `testAskWithReplyToTimeoutMillis`
#[test]
fn test_ask_with_reply_to_timeout_millis() {
  let mut spec = FraktorSpec::new("JavaAPI");
  assert_answers_expected(&ask_echo(&mut spec));
  spec.terminate();
}

// L191 `testAskSelectionWithReplyToTimeoutMillis`
#[test]
fn test_ask_selection_with_reply_to_timeout_millis() {
  let mut spec = FraktorSpec::new("JavaAPI");
  assert_answers_expected(&ask_echo_selection(&mut spec));
  spec.terminate();
}

// L205 `testAskWithReplyToTimeout`
#[test]
fn test_ask_with_reply_to_timeout() {
  let mut spec = FraktorSpec::new("JavaAPI");
  assert_answers_expected(&ask_echo(&mut spec));
  spec.terminate();
}

// --- the cases other than `askWithReplyTo` ---

// Original: `JavaAPITestActor`, which answers `ANSWER` and reads its children.
struct JavaApiTestActor;

const ANSWER: &str = "got it!";

impl Actor for JavaApiTestActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    context.sender().tell(ANSWER, context.self_ref());
    let _children = context.children();
    Ok(())
  }
}

// Original: `StopActor`, which answers a `String` with "Pong".
struct StopActor;

impl Actor for StopActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>().is_some() {
      context.sender().tell("Pong", context.self_ref());
    } else {
      context.unhandled(message);
    }
    Ok(())
  }
}

type Failure = Arc<dyn Error + Send + Sync>;

// Original: `RuntimeException(message)`.
#[derive(Debug)]
struct RuntimeException(String);

impl fmt::Display for RuntimeException {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(&self.0)
  }
}

impl Error for RuntimeException {}

// Original: `IllegalStateException(message)`.
#[derive(Debug)]
struct IllegalStateException(&'static str);

impl fmt::Display for IllegalStateException {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(self.0)
  }
}

impl Error for IllegalStateException {}

// Original: `IllegalArgumentException()`.
#[derive(Debug)]
struct IllegalArgumentException;

impl fmt::Display for IllegalArgumentException {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("IllegalArgumentException")
  }
}

impl Error for IllegalArgumentException {}

fn failure(error: impl Error + Send + Sync + 'static) -> Failure {
  Arc::new(error)
}

fn assert_illegal_state(error: &Failure, message: &str) {
  let cause = error.downcast_ref::<IllegalStateException>().expect("the cause is an IllegalStateException");
  assert_eq!(cause.0, message);
}

/// A manual clock: a wait completes once the clock has reached its deadline.
#[derive(Default)]
struct ManualClock(Cell<Duration>);

impl ManualClock {
  fn after(&self, delay: Duration) -> impl Future<Output = ()> + '_ {
    let deadline = self.0.get() + delay;
    poll_fn(move |_| if self.0.get() >= deadline { Poll::Ready(()) } else { Poll::Pending })
  }

  fn advance(&self, delta: Duration) {
    self.0.set(self.0.get() + delta);
  }
}

fn poll_once<F: Future>(future: Pin<&mut F>) -> Poll<F::Output> {
  future.poll(&mut Context::from_waker(Waker::noop()))
}

/// A future that completes on its first poll, as the original's completed
/// stages do.
fn finish<F: Future>(future: F) -> F::Output {
  match poll_once(pin!(future)) {
    | Poll::Ready(output) => output,
    | Poll::Pending => panic!("the future completes on its first poll"),
  }
}

/// Polls `future`, advancing `clock` by `step` between polls, until it
/// completes within the original's three seconds of clock time.
fn drive<F: Future>(clock: &ManualClock, future: F, step: Duration) -> F::Output {
  let mut future = pin!(future);
  while clock.0.get() <= THREE_SECONDS {
    if let Poll::Ready(output) = poll_once(future.as_mut()) {
      return output;
    }
    clock.advance(step);
  }
  panic!("the future does not complete within {THREE_SECONDS:?} of clock time");
}

/// `CompletionStages.firstCompletedOf(List.of(first, second))`.
async fn first_completed_of<T>(first: impl Future<Output = T>, second: impl Future<Output = T>) -> T {
  let mut first = pin!(first);
  let mut second = pin!(second);
  poll_fn(move |context| match first.as_mut().poll(context) {
    | Poll::Ready(output) => Poll::Ready(output),
    | Poll::Pending => second.as_mut().poll(context),
  })
  .await
}

fn three_seconds() -> Duration {
  TestTimeFactor::from_env().dilated(THREE_SECONDS)
}

const TWO_HUNDRED_MILLIS: Duration = Duration::from_millis(200);

// L82 `useAsk`
#[test]
fn use_ask() {
  let mut spec = FraktorSpec::new("JavaAPI");
  let test_actor = spec.system_mut().actor_of_named(Props::new(|| JavaApiTestActor), "test").expect("the name is free");
  let answer = test_actor.ask_with_timeout("hey!", Timeout::new(three_seconds())).try_await_result(three_seconds());
  let answer = answer.expect("Ask should return expected answer");
  assert_eq!(answer.downcast_ref::<&str>(), Some(&ANSWER), "Ask should return expected answer");
  spec.terminate();
}

// L93 `useAskWithActorSelection`
#[test]
fn use_ask_with_actor_selection() {
  let mut spec = FraktorSpec::new("JavaAPI");
  let test_actor =
    spec.system_mut().actor_of_named(Props::new(|| JavaApiTestActor), "test2").expect("the name is free");
  let selection = spec.system().actor_selection_from_string("/user/test2");
  let id =
    selection.ask_with_timeout(Identify::new("yo!"), Timeout::new(three_seconds())).try_await_result(three_seconds());
  let id = id.expect("the selection answers Identify");
  let id = id.downcast_ref::<ActorIdentity>().expect("the answer is an ActorIdentity");
  assert_eq!(id.actor_ref(), Some(&test_actor), "Ask (Identify) should return the proper ActorIdentity");
  spec.terminate();
}

// L220 `usePipe`
#[test]
fn use_pipe() {
  let mut spec = FraktorSpec::new("JavaAPI");
  let mut probe = TestProbe::new(spec.system_mut());
  let recipient = probe.ref_handle();
  pipe_to(ready(Ok::<_, Failure>("ho!")), &recipient, recipient.no_sender(), spec.system().execution_context());
  probe.expect_msg(&"ho!");
  spec.terminate();
}

// L227 `usePipeWithActorSelection`
#[test]
fn use_pipe_with_actor_selection() {
  let mut spec = FraktorSpec::new("JavaAPI");
  let mut probe = TestProbe::new(spec.system_mut());
  let selection = spec.system().actor_selection(&probe.ref_handle().path());
  let (sender, dispatcher) = (probe.ref_handle().no_sender(), spec.system().execution_context());
  pipe_to_selection(ready(Ok::<_, Failure>("hi!")), &selection, sender, dispatcher);
  probe.expect_msg(&"hi!");
  spec.terminate();
}

// L254 `testRetryCompletionStageNoDelay`
#[test]
fn test_retry_completion_stage_no_delay() {
  let expected = "hello";
  let actual = finish(retry(|| Ok::<_, Failure>(ready(Ok(expected))), 3));
  assert_eq!(actual.ok(), Some(expected));
}

// L265 `testRetryCompletionStageNoDelayUsesAttemptsAfterInitialAttempt`
#[test]
fn test_retry_completion_stage_no_delay_uses_attempts_after_initial_attempt() {
  let counter = Cell::new(0);
  let retried = finish(retry(
    || {
      counter.set(counter.get() + 1);
      Ok::<_, Failure>(ready(Err::<&str, _>(failure(RuntimeException(counter.get().to_string())))))
    },
    3,
  ));
  let exception = retried.expect_err("every attempt fails");
  assert_eq!(exception.to_string(), "4");
  assert_eq!(counter.get(), 4);
}

// L287 `testRetryCompletionStageRandomDelay`
#[test]
fn test_retry_completion_stage_random_delay() {
  let expected = "hello";
  let counter = Cell::new(0);
  let clock = ManualClock::default();
  let retried = retry_with(
    || {
      counter.set(counter.get() + 1);
      if counter.get() <= 3 {
        Ok::<_, Failure>(ready(Err(failure(RuntimeException("failed by purpose.".to_string())))))
      } else {
        Ok(ready(Ok(expected)))
      }
    },
    3,
    Result::is_err,
    |attempted| {
      let attempted = u32::try_from(attempted.get()).expect("three attempts fit in u32");
      clock.after(calculate_delay(attempted, Duration::from_millis(100), TWO_HUNDRED_MILLIS, 0.2))
    },
  );
  let actual = drive(&clock, retried, Duration::from_millis(10));
  assert_eq!(actual.ok(), Some(expected));
}

// L313 `testRetry`
#[test]
fn test_retry() {
  let expected = "hello";
  let clock = ManualClock::default();
  let retried =
    retry_with(|| Ok::<_, Failure>(ready(Ok(expected))), 3, Result::is_err, |_| clock.after(TWO_HUNDRED_MILLIS));
  let actual = drive(&clock, retried, TWO_HUNDRED_MILLIS);
  assert_eq!(actual.ok(), Some(expected));
}

// L342 `testShortCircuitRetry`
#[test]
fn test_short_circuit_retry() {
  let failure_counter = Cell::new(0);
  let ise = failure(IllegalStateException(""));
  let iae = failure(IllegalArgumentException);
  let retried_attempts = finish(retry_with(
    || {
      let count = failure_counter.get();
      failure_counter.set(count + 1);
      if count % 3 < 2 {
        Ok::<_, Failure>(ready(Err::<(), _>(Arc::clone(&ise))))
      } else {
        Ok(ready(Err(Arc::clone(&iae))))
      }
    },
    10,
    |result| !result.as_ref().is_err_and(|ex| ex.is::<IllegalArgumentException>()),
    |_| ready(()),
  ));
  let error = retried_attempts.expect_err("future should have failed!");
  assert!(error.is::<IllegalArgumentException>());
  assert_eq!(failure_counter.get(), 3);
}

// L374 `testAfterFailedCallable`
#[test]
fn test_after_failed_callable() {
  let clock = ManualClock::default();
  let failed_callable = || ready(Err::<&str, _>(failure(IllegalStateException("Illegal!"))));
  let delayed_future = after(TWO_HUNDRED_MILLIS, |delay| clock.after(delay), failed_callable);
  let result = drive(&clock, delayed_future, TWO_HUNDRED_MILLIS);
  assert_illegal_state(&result.expect_err("the callable fails"), "Illegal!");
}

// L396 `testAfterFailedFuture`
#[test]
fn test_after_failed_future() {
  let clock = ManualClock::default();
  let delayed_future = after(
    TWO_HUNDRED_MILLIS,
    |delay| clock.after(delay),
    || ready(Err::<&str, _>(failure(IllegalStateException("Illegal!")))),
  );
  let result = drive(&clock, delayed_future, TWO_HUNDRED_MILLIS);
  assert_illegal_state(&result.expect_err("the future fails"), "Illegal!");
}

// L421 `testAfterSuccessfulCallable`
#[test]
fn test_after_successful_callable() {
  let expected = "Hello";
  let clock = ManualClock::default();
  let delayed_future = after(TWO_HUNDRED_MILLIS, |delay| clock.after(delay), || ready(Ok::<_, Failure>(expected)));
  let actual = drive(&clock, delayed_future, TWO_HUNDRED_MILLIS);
  assert_eq!(actual.ok(), Some(expected));
}

// L440 `testAfterSuccessfulFuture`
#[test]
fn test_after_successful_future() {
  let expected = "Hello";
  let clock = ManualClock::default();
  let delayed_future = after(TWO_HUNDRED_MILLIS, |delay| clock.after(delay), || ready(Ok::<_, Failure>(expected)));
  let actual = drive(&clock, delayed_future, TWO_HUNDRED_MILLIS);
  assert_eq!(actual.ok(), Some(expected));
}

// L459 `testAfterFiniteDuration`
#[test]
fn test_after_finite_duration() {
  let expected = "Hello";
  let clock = ManualClock::default();
  let delayed_future = after(TWO_HUNDRED_MILLIS, |delay| clock.after(delay), || ready("world"));
  let immediate_future = ready(expected);
  let actual = drive(&clock, first_completed_of(delayed_future, immediate_future), TWO_HUNDRED_MILLIS);
  assert_eq!(actual, expected);
}

// L571 `testCompletedStageWithTimeout`
#[test]
fn test_completed_stage_with_timeout() {
  let expected = "Hello";
  let clock = ManualClock::default();
  let delayed_stage = timeout(TWO_HUNDRED_MILLIS, |delay| clock.after(delay), || ready(expected));
  let actual = drive(&clock, delayed_stage, TWO_HUNDRED_MILLIS);
  assert_eq!(actual.ok(), Some(expected));
}

// L585 `testFailedCompletedStageWithTimeout`
#[test]
fn test_failed_completed_stage_with_timeout() {
  let clock = ManualClock::default();
  let delayed_stage = timeout(
    TWO_HUNDRED_MILLIS,
    |delay| clock.after(delay),
    || ready(Err::<&str, _>(failure(IllegalStateException("Illegal!")))),
  );
  let completed = drive(&clock, delayed_stage, TWO_HUNDRED_MILLIS).expect("the stage completes before the timeout");
  assert_illegal_state(&completed.expect_err("the stage fails"), "Illegal!");
}

// L606 `testCompletedWithTimeout` is an approved exclusion (marshal's item 3157
// e59640): its `Timeout of PT0.2S expired` (`PatternsTest.java:613`) is the
// Java API's `java.time.Duration#toString()`. Both of Pekko's APIs build the
// text `s"Timeout of $duration expired"` (`FutureTimeoutSupport.scala:109`
// and `:129-145`); the Rust API is one function and prints the Scala API's
// `FiniteDuration` form (`timeout.rs:71`). This test replaces the case and
// pins that text.
#[test]
fn completed_with_timeout_reports_the_scala_api_text() {
  let clock = ManualClock::default();
  let delayed_stage = timeout(TWO_HUNDRED_MILLIS, |delay| clock.after(delay), pending::<&str>);
  let error: TimeoutException =
    drive(&clock, delayed_stage, TWO_HUNDRED_MILLIS).expect_err("the stage never completes");
  assert_eq!(error.to_string(), "Timeout of 200 milliseconds expired");
}

// L618 `testGracefulStop`
#[test]
fn test_graceful_stop() {
  let mut spec = FraktorSpec::new("JavaAPI");
  let target = spec.system_mut().actor_of(Props::new(|| StopActor));
  let result = graceful_stop(&target, TestTimeFactor::from_env().dilated(TWO_HUNDRED_MILLIS));
  let actual = result.try_await_result(three_seconds());
  assert_eq!(actual.ok(), Some(true));
  spec.terminate();
}
