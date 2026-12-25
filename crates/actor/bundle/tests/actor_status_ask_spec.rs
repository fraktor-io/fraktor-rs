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

use core::error::Error;
use core::fmt;
use core::time::Duration;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::{attach_wait_driver, ChannelBoundary};
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props, Status};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::pattern::{AskError, StatusAskError, StatusReply};
use fraktor_actor_kernel::kernel::routing::AskTimeoutException;
use fraktor_actor_kernel::kernel::timing::timeout::Timeout;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_kit::TestProbe;

use core::mem;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use std::thread;
use std::time::Instant;
const ASK_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Debug, PartialEq, Eq)]
struct TestFailure(&'static str);

impl fmt::Display for TestFailure {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(self.0)
  }
}

impl Error for TestFailure {}

#[derive(Clone, Default)]
struct Sink {
  received: Arc<Mutex<Vec<Message>>>,
}

impl Sink {
  fn record(&self, message: Message) {
    self.received.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).push(message);
  }

  fn take(&self) -> Vec<Message> {
    mem::take(&mut self.received.lock().unwrap_or_else(|poisoned| poisoned.into_inner()))
  }

  /// Takes what arrived once something has, or nothing after the dilated
  /// `max`, without touching any ask: a wait on the ask would expire it on the
  /// waiting thread and hide whether its own deadline sends anything.
  fn take_within(&self, max: Duration) -> Vec<Message> {
    let until = Instant::now() + TestTimeFactor::from_env().dilated(max);
    loop {
      let received = self.take();
      if !received.is_empty() || Instant::now() >= until {
        return received;
      }
      thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(5)));
    }
  }
}

/// The cause of the one `Status::failure` in `received`, which must be the
/// ask's own expiry.
fn ask_timeout_of(received: &[Message]) -> AskTimeoutException {
  assert_eq!(received.len(), 1, "exactly one message is piped: {received:?}");
  let status = received[0].downcast_ref::<Status>().expect("the expiry is piped as a Status");
  assert!(status.is_failure(), "the expiry is piped as Status::failure");
  status
    .cause()
    .and_then(|cause| cause.downcast_ref::<AskTimeoutException>().cloned())
    .expect("the piped failure carries the AskTimeoutException")
}

#[derive(Clone, Default)]
struct AskSender {
  sender: Arc<Mutex<Option<ActorRef>>>,
}

impl AskSender {
  fn set(&self, sender: Option<&ActorRef>) {
    *self.sender.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = sender.cloned();
  }

  fn take(&self) -> ActorRef {
    self
      .sender
      .lock()
      .unwrap_or_else(|poisoned| poisoned.into_inner())
      .clone()
      .expect("the responder should have captured the ask sender")
  }
}

struct DelayedFailureActor;

impl Actor for DelayedFailureActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(150)));
    context.sender().tell(Status::failure(TestFailure("delayed-boom")), context.self_ref());
    Ok(())
  }
}

fn system() -> ActorSystem {
  ActorSystem::new("ActorStatusAskSpec", Arc::new(ChannelBoundary::new()))
}

#[test]
fn status_success_carries_value_and_is_success() {
  let status = Status::success("pong");

  assert!(status.is_success());
  assert!(!status.is_failure());
  assert_eq!(status.value().and_then(|message| message.downcast_ref::<&str>()), Some(&"pong"));
  assert!(status.cause().is_none());

  let from_message = Status::success_message(Message::new(42_u32));
  assert!(from_message.is_success());
  assert_eq!(from_message.value().and_then(|message| message.downcast_ref::<u32>()), Some(&42_u32));
}

#[test]
fn status_failure_carries_typed_cause_and_is_failure() {
  let status = Status::failure(TestFailure("boom"));

  assert!(status.is_failure());
  assert!(!status.is_success());
  assert!(status.value().is_none());
  let cause = status.cause().expect("failure status must carry a cause");
  assert_eq!(cause.downcast_ref::<TestFailure>(), Some(&TestFailure("boom")));
}

#[test]
fn actor_receives_status_failure_without_unwrapping() {
  let mut spec = FraktorSpec::new("ActorReceivesStatusFailure");
  let mut probe = TestProbe::new(spec.system_mut());

  probe.ref_handle().tell(Status::failure(TestFailure("boom")), spec.system().dead_letters());

  let received = probe.expect_msg_type::<Status>();
  assert!(received.is_failure());
  assert_eq!(received.cause().and_then(|cause| cause.downcast_ref::<TestFailure>()), Some(&TestFailure("boom")));
  spec.terminate();
}

#[test]
fn ask_unwraps_status_success() {
  let mut spec = FraktorSpec::new("AskUnwrapsStatusSuccess");
  let mut probe = TestProbe::new(spec.system_mut());

  let first = probe.ref_handle().ask("ping-1");
  probe.expect_msg(&"ping-1");
  probe.last_message().sender().tell(Status::success("pong"), spec.system().dead_letters());
  let unwrapped = first
    .try_await_result(TestTimeFactor::from_env().dilated(ASK_TIMEOUT))
    .expect("Status::success must complete the ask");
  assert_eq!(unwrapped.downcast_ref::<&str>(), Some(&"pong"));

  let second = probe.ref_handle().ask("ping-2");
  probe.expect_msg(&"ping-2");
  probe.last_message().sender().tell(Status::success("pong-2"), spec.system().dead_letters());
  let awaited = second.await_result(TestTimeFactor::from_env().dilated(ASK_TIMEOUT));
  assert_eq!(awaited.downcast_ref::<&str>(), Some(&"pong-2"));

  spec.terminate();
}

#[test]
fn ask_unwraps_status_success_only_one_level() {
  let mut spec = FraktorSpec::new("AskUnwrapsStatusSuccessOnce");
  let mut probe = TestProbe::new(spec.system_mut());

  let ask = probe.ref_handle().ask("nested");
  probe.expect_msg(&"nested");
  probe
    .last_message()
    .sender()
    .tell(Status::success(Status::failure(TestFailure("nested-boom"))), spec.system().dead_letters());

  let unwrapped = ask
    .try_await_result(TestTimeFactor::from_env().dilated(ASK_TIMEOUT))
    .expect("outer Status::success must unwrap only one level");
  let inner = unwrapped.downcast_ref::<Status>().expect("inner Status::failure must remain wrapped");
  assert!(inner.is_failure());
  assert_eq!(inner.cause().and_then(|cause| cause.downcast_ref::<TestFailure>()), Some(&TestFailure("nested-boom")));

  spec.terminate();
}

#[test]
fn ask_fails_with_original_cause_on_status_failure() {
  let mut spec = FraktorSpec::new("AskFailsOnStatusFailure");
  let mut probe = TestProbe::new(spec.system_mut());

  let first = probe.ref_handle().ask("fail-1");
  probe.expect_msg(&"fail-1");
  probe.last_message().sender().tell(Status::failure(TestFailure("boom")), spec.system().dead_letters());
  let error = first
    .try_await_result(TestTimeFactor::from_env().dilated(ASK_TIMEOUT))
    .expect_err("Status::failure must fail the ask");
  let AskError::Failed(cause) = error else {
    panic!("expected AskError::Failed, got {error:?}");
  };
  assert_eq!(cause.downcast_ref::<TestFailure>(), Some(&TestFailure("boom")));

  let second = probe.ref_handle().ask("fail-2");
  probe.expect_msg(&"fail-2");
  probe.last_message().sender().tell(Status::failure(TestFailure("boom")), spec.system().dead_letters());
  let outcome = catch_unwind(AssertUnwindSafe(|| second.await_result(TestTimeFactor::from_env().dilated(ASK_TIMEOUT))));
  assert!(outcome.is_err(), "await_result must panic when the ask fails with Status::failure");

  spec.terminate();
}

#[test]
fn ask_first_status_failure_wins_over_later_reply_and_timeout() {
  let mut system = system();
  let ask_sender = AskSender::default();
  let captured = ask_sender.clone();
  let responder =
    system.function_ref("responder", move |sender: Option<&ActorRef>, _message: Message| captured.set(sender));

  let ask =
    responder.ask_with_timeout("question", Timeout::new(TestTimeFactor::from_env().dilated(Duration::from_millis(60))));
  let sender = ask_sender.take();
  sender.tell(Status::failure(TestFailure("first-failure")), sender.clone());
  sender.tell("late-reply", sender.clone());

  thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(90)));

  let error = ask.try_await_result(Duration::ZERO).expect_err("first Status::failure must stay final");
  let AskError::Failed(cause) = error else {
    panic!("expected AskError::Failed, got {error:?}");
  };
  assert_eq!(cause.downcast_ref::<TestFailure>(), Some(&TestFailure("first-failure")));
}

#[test]
fn ask_timeout_wins_over_late_status_failure() {
  let mut system = system();
  attach_wait_driver(&system);
  let ask_sender = AskSender::default();
  let captured = ask_sender.clone();
  let responder =
    system.function_ref("responder", move |sender: Option<&ActorRef>, _message: Message| captured.set(sender));

  let ask =
    responder.ask_with_timeout("question", Timeout::new(TestTimeFactor::from_env().dilated(Duration::from_millis(40))));
  let sender = ask_sender.take();

  let first = ask.try_await_result(TestTimeFactor::from_env().dilated(Duration::from_millis(150)));
  assert!(matches!(first, Err(AskError::AskTimedOut(_))), "expected AskTimedOut, got {first:?}");

  sender.tell(Status::failure(TestFailure("late-failure")), sender.clone());

  let second = ask.try_await_result(Duration::ZERO);
  assert!(
    matches!(second, Err(AskError::AskTimedOut(_))),
    "late Status::failure must not overwrite timeout: {second:?}"
  );
}

#[test]
fn ask_status_failure_after_wait_limit_within_ask_deadline() {
  let mut system = system();
  attach_wait_driver(&system);
  let actor = system.actor_of(Props::new(|| DelayedFailureActor));
  let ask =
    actor.ask_with_timeout("question", Timeout::new(TestTimeFactor::from_env().dilated(Duration::from_secs(2))));

  let first = ask.try_await_result(TestTimeFactor::from_env().dilated(Duration::from_millis(100)));
  assert!(matches!(first, Err(AskError::WaitTimedOut)), "expected WaitTimedOut, got {first:?}");
  assert!(ask.is_completed(), "the actor should have replied during the first wait");

  let second = ask.try_await_result(Duration::ZERO).expect_err("the delayed Status::failure must be available");
  let AskError::Failed(cause) = second else {
    panic!("expected AskError::Failed, got {second:?}");
  };
  assert_eq!(cause.downcast_ref::<TestFailure>(), Some(&TestFailure("delayed-boom")));
}

#[test]
fn pipe_to_unwraps_status_success_and_forwards_status_failure() {
  let mut system = system();

  let ask_sender = AskSender::default();
  let captured = ask_sender.clone();
  let responder =
    system.function_ref("responder", move |sender: Option<&ActorRef>, _message: Message| captured.set(sender));

  let sink = Sink::default();
  let recorder = sink.clone();
  let recipient =
    system.function_ref("recipient", move |_sender: Option<&ActorRef>, message: Message| recorder.record(message));

  let before_success = responder.ask("q-success-before");
  before_success.pipe_to(recipient.clone());
  let sender = ask_sender.take();
  sender.tell(Status::success("piped-before"), sender.clone());
  let received = sink.take_within(Duration::from_secs(1));
  assert_eq!(received.len(), 1);
  assert_eq!(received[0].downcast_ref::<&str>(), Some(&"piped-before"));

  let after_success = responder.ask("q-success-after");
  let sender = ask_sender.take();
  sender.tell(Status::success("piped-after"), sender.clone());
  assert!(after_success.is_completed());
  after_success.pipe_to(recipient.clone());
  let received = sink.take_within(Duration::from_secs(1));
  assert_eq!(received.len(), 1);
  assert_eq!(received[0].downcast_ref::<&str>(), Some(&"piped-after"));

  let before_failure = responder.ask("q-failure-before");
  before_failure.pipe_to(recipient.clone());
  let sender = ask_sender.take();
  sender.tell(Status::failure(TestFailure("piped-boom-before")), sender.clone());
  let received = sink.take_within(Duration::from_secs(1));
  assert_eq!(received.len(), 1);
  let status = received[0].downcast_ref::<Status>().expect("pipe_to must forward Status::failure as Status");
  assert!(status.is_failure());
  assert_eq!(
    status.cause().and_then(|cause| cause.downcast_ref::<TestFailure>()),
    Some(&TestFailure("piped-boom-before"))
  );

  let after_failure = responder.ask("q-failure-after");
  let sender = ask_sender.take();
  sender.tell(Status::failure(TestFailure("piped-boom-after")), sender.clone());
  assert!(after_failure.is_completed());
  after_failure.pipe_to(recipient);
  let received = sink.take_within(Duration::from_secs(1));
  assert_eq!(received.len(), 1);
  let status = received[0].downcast_ref::<Status>().expect("pipe_to must forward Status::failure as Status");
  assert!(status.is_failure());
  assert_eq!(
    status.cause().and_then(|cause| cause.downcast_ref::<TestFailure>()),
    Some(&TestFailure("piped-boom-after"))
  );
}

#[test]
fn ask_with_status_propagates_status_failure() {
  let mut spec = FraktorSpec::new("AskWithStatusPropagatesStatusFailure");
  let mut probe = TestProbe::new(spec.system_mut());

  let ask =
    probe.ref_handle().ask_with_status("request", Timeout::new(TestTimeFactor::from_env().dilated(ASK_TIMEOUT)));
  probe.expect_msg(&"request");
  probe.last_message().sender().tell(Status::failure(TestFailure("status-boom")), spec.system().dead_letters());

  let error = ask
    .try_await_result(TestTimeFactor::from_env().dilated(ASK_TIMEOUT))
    .expect_err("ask_with_status must propagate Status::failure");
  assert_eq!(error.to_string(), "status-boom");
  let source = error.source().expect("StatusAskError::Ask(AskError::Failed) must expose the original cause");
  assert_eq!(source.downcast_ref::<TestFailure>(), Some(&TestFailure("status-boom")));
  let StatusAskError::Ask(AskError::Failed(cause)) = error else {
    panic!("expected StatusAskError::Ask(AskError::Failed(_)), got {error:?}");
  };
  assert_eq!(cause.downcast_ref::<TestFailure>(), Some(&TestFailure("status-boom")));

  spec.terminate();
}

// AskSupport.scala L112-113, L348-357: `askWithStatus` from a sender asks as
// `ask` from it does, so its expiry names the sender, and a success reply to
// the temporary address still completes it.
#[test]
fn ask_with_status_from_a_sender_names_it_when_it_expires() {
  let mut spec = FraktorSpec::new("AskWithStatusFromASender");
  let sender = spec.system_mut().actor_of(Props::empty());
  let silent = spec.system_mut().actor_of(Props::empty());
  let mut probe = TestProbe::new(spec.system_mut());

  let expired = silent.ask_with_status_and_sender(
    "noreply",
    Timeout::new(TestTimeFactor::from_env().dilated(Duration::from_millis(200))),
    &sender,
  );
  let answered = probe.ref_handle().ask_with_status_and_sender(
    "request",
    Timeout::new(TestTimeFactor::from_env().dilated(ASK_TIMEOUT)),
    &sender,
  );
  probe.expect_msg(&"request");
  probe.last_message().sender().tell(StatusReply::success("pong"), spec.system().dead_letters());

  match expired.try_await_result(TestTimeFactor::from_env().dilated(ASK_TIMEOUT)) {
    | Err(StatusAskError::Ask(AskError::AskTimedOut(cause))) => {
      assert!(cause.message().contains(&format!(" was sent by [{sender}]")), "{cause}");
    },
    | other => panic!("expected the ask to expire, got {other:?}"),
  }
  let reply = answered.try_await_result(TestTimeFactor::from_env().dilated(ASK_TIMEOUT)).expect("the success reply");
  assert_eq!(reply.downcast_ref::<&str>(), Some(&"pong"));
  spec.terminate();
}

// PipeToSupport.scala:32-35: `Failure(f) => recipient ! Status.Failure(f)`, and
// an ask that expires fails with AskTimeoutException (AskSupport.scala:727-741),
// so a recipient piped to before the deadline gets Status::failure at it, with
// nobody waiting on the ask (#1455).
#[test]
fn pipe_to_sends_status_failure_when_the_ask_expires() {
  let mut system = system();
  let silent = system.function_ref("silent", |_sender: Option<&ActorRef>, _message: Message| {});
  let sink = Sink::default();
  let recorder = sink.clone();
  let recipient =
    system.function_ref("recipient", move |_sender: Option<&ActorRef>, message: Message| recorder.record(message));

  let ask =
    silent.ask_with_timeout("question", Timeout::new(TestTimeFactor::from_env().dilated(Duration::from_millis(100))));
  ask.pipe_to(recipient);

  let cause = ask_timeout_of(&sink.take_within(Duration::from_secs(2)));
  assert!(cause.to_string().starts_with("Ask timed out on ["), "unexpected cause: {cause}");
  assert!(sink.take_within(Duration::from_millis(200)).is_empty(), "the expiry is piped once");
  assert!(matches!(ask.try_await_result(Duration::ZERO), Err(AskError::AskTimedOut(_))));
}

// The same with the future dropped at once, as `ask(..).pipeTo(..)` leaves it in
// Pekko, where the scheduler keeps the PromiseActorRef until the deadline
// (#1455).
#[test]
fn pipe_to_sends_status_failure_when_a_dropped_ask_expires() {
  let mut system = system();
  let silent = system.function_ref("silent", |_sender: Option<&ActorRef>, _message: Message| {});
  let sink = Sink::default();
  let recorder = sink.clone();
  let recipient =
    system.function_ref("recipient", move |_sender: Option<&ActorRef>, message: Message| recorder.record(message));

  silent
    .ask_with_timeout("question", Timeout::new(TestTimeFactor::from_env().dilated(Duration::from_millis(100))))
    .pipe_to(recipient);

  ask_timeout_of(&sink.take_within(Duration::from_secs(2)));
  assert!(sink.take_within(Duration::from_millis(200)).is_empty(), "the expiry is piped once");
}

// A recipient piped to after the ask expired gets the same failure at once, as
// `andThen` on a failed future runs at once (#1455).
#[test]
fn pipe_to_after_the_ask_expired_sends_status_failure() {
  let mut system = system();
  attach_wait_driver(&system);
  let silent = system.function_ref("silent", |_sender: Option<&ActorRef>, _message: Message| {});
  let sink = Sink::default();
  let recorder = sink.clone();
  let recipient =
    system.function_ref("recipient", move |_sender: Option<&ActorRef>, message: Message| recorder.record(message));

  let ask =
    silent.ask_with_timeout("question", Timeout::new(TestTimeFactor::from_env().dilated(Duration::from_millis(40))));
  let AskError::AskTimedOut(expected) =
    ask.try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(2))).expect_err("the ask expires")
  else {
    panic!("expected AskTimedOut");
  };
  ask.pipe_to(recipient);

  assert_eq!(ask_timeout_of(&sink.take_within(Duration::from_secs(1))), expected);
}

// An ask to a recipient that had already been terminated fails at once with
// AskTimeoutException (AskSupport.scala `internalAsk`), so pipeTo sends it as
// Status::failure (#1455).
#[test]
fn pipe_to_an_ask_of_a_terminated_recipient_sends_status_failure() {
  let mut system = system();
  let sink = Sink::default();
  let recorder = sink.clone();
  let recipient =
    system.function_ref("recipient", move |_sender: Option<&ActorRef>, message: Message| recorder.record(message));

  let ask =
    system.dead_letters().ask_with_timeout("question", Timeout::new(TestTimeFactor::from_env().dilated(ASK_TIMEOUT)));
  ask.pipe_to(recipient);

  let cause = ask_timeout_of(&sink.take_within(Duration::from_secs(1)));
  assert!(cause.to_string().contains("had already been terminated"), "unexpected cause: {cause}");
}

// A reply before the deadline is the only message piped: the deadline that
// passes after it sends nothing more (#1455).
#[test]
fn pipe_to_sends_only_the_reply_when_the_deadline_passes_after_it() {
  let mut system = system();
  let ask_sender = AskSender::default();
  let captured = ask_sender.clone();
  let responder =
    system.function_ref("responder", move |sender: Option<&ActorRef>, _message: Message| captured.set(sender));
  let sink = Sink::default();
  let recorder = sink.clone();
  let recipient =
    system.function_ref("recipient", move |_sender: Option<&ActorRef>, message: Message| recorder.record(message));

  let ask =
    responder.ask_with_timeout("question", Timeout::new(TestTimeFactor::from_env().dilated(Duration::from_secs(1))));
  ask.pipe_to(recipient);
  let sender = ask_sender.take();
  sender.tell("reply", sender.clone());

  let received = sink.take_within(Duration::from_secs(1));
  assert_eq!(received.len(), 1);
  assert_eq!(received[0].downcast_ref::<&str>(), Some(&"reply"));
  assert!(sink.take_within(Duration::from_millis(1500)).is_empty(), "the deadline after the reply pipes nothing");
}

// The steps of #1455 as written: a probe piped to an ask that gets no reply
// receives Status::failure with the ask's AskTimeoutException within 2 seconds.
#[test]
fn pipe_to_a_probe_gets_status_failure_when_the_ask_expires() {
  let mut spec = FraktorSpec::new("PipeToAskTimeout");
  let mut probe = TestProbe::new(spec.system_mut());
  let silent = spec.system_mut().function_ref("silent", |_sender: Option<&ActorRef>, _message: Message| {});

  silent
    .ask_with_timeout("question", Timeout::new(TestTimeFactor::from_env().dilated(Duration::from_millis(200))))
    .pipe_to(probe.ref_handle());

  let message = probe.fish_for_message(Duration::from_secs(2), |_| true);
  ask_timeout_of(&[message]);
  probe.expect_no_message(TestTimeFactor::from_env().dilated(Duration::from_millis(300)));
  spec.terminate();
}
