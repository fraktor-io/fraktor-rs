// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Ported from Pekko v2.0.0 (`9fbd2283b1cf701c90a1223bf621942c191db61f`),
//! `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/AskSpec.scala`.
//!
//! Covers 11 of 12 upstream cases; Scala's symbolic `?` alias
//! (`AskSpec.scala:103-107`, `AskPattern.Askable.?`) has no Rust equivalent
//! because `?` is a reserved language operator.

use std::{
  error::Error,
  panic::{catch_unwind, AssertUnwindSafe},
  sync::Arc,
  thread,
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    scheduler::ScheduleError, supervision::ActorError, Actor, ActorContext as ClassicActorContext,
    Props as ClassicProps, Status,
  },
  message::Message,
  pattern::{AskError, ErrorMessage, NonPositiveAskTimeoutError, StatusAskError, StatusReply},
};
use fraktor_actor_typed_kernel::{
  actor_ref::{ActorRef, ActorRefResolver},
  adapter::{classic::ClassicActorRefOps, typed::TypedActorRefOps, ClassicSchedulerOps},
  behavior::{Behavior, Behaviors},
  context::ActorContext,
  pattern::{AskPattern, TypedAskFuture},
  scheduler::Scheduler,
};
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit_typed::{
  actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit, test_probe::TestProbe, TestError, TestKitSettings,
};

const DEFAULT_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Clone, Debug)]
enum Msg {
  Foo { s: String, reply_to: ActorRef<String> },
  Bar { duration: Duration, reply_to: ActorRef<String> },
  Stop { reply_to: ActorRef<()> },
}

enum Proxy {
  ProxyMsg,
  ProxyReply(String),
}

struct Ping {
  respond_to: ActorRef<String>,
}

#[derive(Clone, Debug)]
enum ProbeEvent {
  Question(ActorRef<i64>),
  Text(String),
}

#[derive(Debug)]
struct StatusRequest {
  reply_to: ActorRef<StatusReply<String>>,
}

fn behavior() -> Behavior<Msg> {
  Behaviors::receive(|ctx: &mut dyn ActorContext<Msg>, msg: Msg| match msg {
    | Msg::Foo { reply_to, .. } => {
      reply_to.tell("foo".to_owned());
      Behaviors::same()
    },
    | Msg::Bar { duration, reply_to } => {
      ctx.schedule_once(duration, &reply_to, "bar".to_owned());
      Behaviors::same()
    },
    | Msg::Stop { reply_to } => {
      reply_to.tell(());
      Behaviors::stopped()
    },
  })
}

fn dilated(duration: Duration) -> Duration {
  TestKitSettings::new().dilated(duration)
}

fn assert_timed_out(err: AskError, needle: &str, prefix: bool) {
  match err {
    | AskError::AskTimedOut(cause) => {
      let text = cause.to_string();
      let ok = if prefix { text.starts_with(needle) } else { text.contains(needle) };
      assert!(ok, "expected '{needle}' in '{text}'");
    },
    | other => panic!("expected AskTimedOut, got {other:?}"),
  }
}

fn ask_foo(target: &ActorRef<Msg>, timeout: Duration, scheduler: &dyn Scheduler, s: &str) -> TypedAskFuture<String> {
  let payload = s.to_owned();
  AskPattern::ask(target, timeout, scheduler, move |reply_to| Msg::Foo { s: payload, reply_to })
}

// "Ask pattern" must "fail the future if the actor is already terminated and publish the ask to its dead letters"
// (AskSpec.scala:74-95).
#[test]
fn fail_the_future_if_the_actor_is_already_terminated_and_publish_the_ask_to_its_dead_letters() {
  let kit = ActorTestKit::new("AskSpec-terminated");
  let scheduler = kit.system().scheduler();
  let wait = dilated(DEFAULT_TIMEOUT);
  let dead_letter_probe = kit.create_dead_letter_probe();
  let actor_ref = kit.spawn(behavior());

  AskPattern::ask(&actor_ref, wait, scheduler.as_ref(), |reply_to| Msg::Stop { reply_to }).await_result(wait);
  let probe: TestProbe<()> = kit.create_test_probe();
  probe.expect_terminated(&actor_ref);

  for timeout in [wait, Duration::ZERO] {
    let answer = ask_foo(&actor_ref, timeout, scheduler.as_ref(), "bar");
    assert_timed_out(answer.try_await_result(wait).expect_err("must fail"), "had already been terminated.", false);

    let dead_letter = dead_letter_probe.receive_message();
    assert_eq!(dead_letter.with_message::<Msg, _>(|m| matches!(m, Msg::Foo { s, .. } if s == "bar")), Some(true));
    let classic_ref = actor_ref.to_classic().expect("classic ref");
    assert_ne!(classic_ref, kit.system().classic().dead_letters());
    assert_eq!(dead_letter.recipient(), &classic_ref);
  }
}

// "Ask pattern" must "succeed when the actor is alive" (AskSpec.scala:97-101).
#[test]
fn succeed_when_the_actor_is_alive() {
  let kit = ActorTestKit::new("AskSpec-alive");
  let wait = dilated(DEFAULT_TIMEOUT);
  let actor_ref = kit.spawn(behavior());
  let answer = ask_foo(&actor_ref, wait, kit.system().scheduler().as_ref(), "bar");
  assert_eq!(answer.try_await_result(wait).unwrap(), "foo");
  assert_eq!(answer.await_result(wait), "foo");
}

// "Ask pattern" must "fail the future if the actor doesn't reply in time" (AskSpec.scala:109-120).
#[test]
fn fail_the_future_if_the_actor_does_not_reply_in_time() {
  let kit = ActorTestKit::new("AskSpec-timeout");
  let unhandled_probe = kit.create_unhandled_message_probe();
  let actor = kit.spawn(Behaviors::empty::<Msg>());
  let answer = ask_foo(&actor, dilated(Duration::from_millis(10)), kit.system().scheduler().as_ref(), "bar");
  unhandled_probe.receive_message();
  assert_timed_out(
    answer.try_await_result(dilated(DEFAULT_TIMEOUT)).expect_err("must time out"),
    "Ask timed out on",
    true,
  );
}

// "Ask pattern" must "fail the future if the actor doesn't exist" (AskSpec.scala:122-143).
#[test]
fn fail_the_future_if_the_actor_does_not_exist() {
  let kit = ActorTestKit::new("AskSpec-missing");
  let wait = dilated(DEFAULT_TIMEOUT);
  let no_such_actor: ActorRef<Msg> =
    ActorRefResolver::get(kit.system()).resolve_actor_ref(&format!("{}/user/foo/bar", kit.system().path().root()));
  let dead_letter_probe = kit.create_dead_letter_probe();
  let answer = ask_foo(&no_such_actor, wait, kit.system().scheduler().as_ref(), "bar");
  assert_timed_out(answer.try_await_result(wait).expect_err("must fail"), "had already been terminated", false);
  let dead_letter = dead_letter_probe.receive_message();
  assert_eq!(dead_letter.with_message::<Msg, _>(|m| matches!(m, Msg::Foo { s, .. } if s == "bar")), Some(true));
}

// "Ask pattern" must "publish dead-letter if the context.ask has completed on timeout" (AskSpec.scala:145-176).
#[test]
fn publish_dead_letter_if_context_ask_has_completed_on_timeout() {
  let kit = ActorTestKit::new("AskSpec-context-timeout-dl");
  let ask_timeout = dilated(Duration::from_millis(1));
  let reply_delay = dilated(Duration::from_millis(50));
  let actor = kit.spawn(behavior());
  let target = actor.clone();
  let mock_actor = kit.spawn(Behaviors::receive(move |context: &mut dyn ActorContext<Proxy>, msg: Proxy| match msg {
    | Proxy::ProxyMsg => {
      context.ask(
        &target,
        ask_timeout,
        move |reply_to| Msg::Bar { duration: reply_delay, reply_to },
        |res: Result<String, Arc<dyn Error + Send + Sync>>| match res {
          | Ok(result) => Proxy::ProxyReply(result),
          | Err(ex) => panic!("{ex}"),
        },
      );
      Behaviors::same()
    },
    | Proxy::ProxyReply(s) => panic!("unexpected reply: {s}"),
  }));
  let dead_letter_probe = kit.create_dead_letter_probe();
  mock_actor.tell(Proxy::ProxyMsg);
  let dead_letter = dead_letter_probe.receive_message();
  assert_eq!(dead_letter.with_message::<String, _>(|s| s == "bar"), Some(true));
  assert_ne!(dead_letter.recipient(), &kit.system().classic().dead_letters());
  assert_ne!(dead_letter.recipient(), &actor.to_classic().expect("actor classic ref"));
  assert_ne!(dead_letter.recipient(), &mock_actor.to_classic().expect("mock classic ref"));
}

// "Ask pattern" must "publish dead-letter if the AskPattern.ask has completed on timeout" (AskSpec.scala:177-202).
#[test]
fn publish_dead_letter_if_ask_pattern_ask_has_completed_on_timeout() {
  let kit = ActorTestKit::new("AskSpec-standalone-timeout-dl");
  let scheduler = kit.system().scheduler();
  let wait = dilated(DEFAULT_TIMEOUT);
  let dead_letter_probe = kit.create_dead_letter_probe();
  let mock_probe = kit.create_test_probe::<Msg>();
  let mock_busy_ref = mock_probe.actor_ref().clone();
  let ask_result = ask_foo(&mock_busy_ref, dilated(Duration::from_millis(1)), scheduler.as_ref(), "foo");
  let (payload, reply_to) = match mock_probe.receive_message() {
    | Msg::Foo { s, reply_to } => (s, reply_to),
    | other => panic!("expected Foo, got {other:?}"),
  };
  mock_probe.expect_terminated(&reply_to);
  assert_timed_out(ask_result.try_await_result(wait).expect_err("must time out"), "Ask timed out on", true);
  reply_to.tell(payload);
  let dead_letter = dead_letter_probe.receive_message();
  assert_eq!(dead_letter.with_message::<String, _>(|s| s == "foo"), Some(true));
  assert_ne!(dead_letter.recipient(), &kit.system().classic().dead_letters());
}

enum LegacyActor {
  Success,
  Failure,
}

impl Actor for LegacyActor {
  fn receive(&mut self, context: &mut ClassicActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(ping) = message.downcast_ref::<Ping>() {
      let reply_classic = ping.respond_to.to_classic().expect("reply ref classic handle");
      match self {
        | Self::Success => reply_classic.tell("pong".to_owned(), context.self_ref()),
        | Self::Failure => reply_classic.tell(Status::failure(TestError::new("not good!")), context.self_ref()),
      }
    }
    Ok(())
  }
}

#[test]
fn a_classic_reply_remains_readable_after_the_first_wait() {
  let mut spec = FraktorSpec::new("AskSpec-classic-success");
  let actor = spec.system_mut().actor_of(ClassicProps::new(|| LegacyActor::Success));
  let target: ActorRef<Ping> = actor.to_typed();
  let scheduler = spec.system().scheduler().to_typed();
  let wait = dilated(DEFAULT_TIMEOUT);
  let answer = AskPattern::ask(&target, wait, scheduler.as_ref(), |respond_to| Ping { respond_to });
  assert_eq!(answer.try_await_result(wait).unwrap(), "pong");
  assert_eq!(answer.await_result(wait), "pong");
}

// "Ask pattern" must "transform a replied org.apache.pekko.actor.Status.Failure to a failed future"
// (AskSpec.scala:204-229).
#[test]
fn transform_a_replied_status_failure_to_a_failed_future() {
  let mut spec = FraktorSpec::new("AskSpec-classic-1");
  let legacy_actor = spec.system_mut().actor_of(ClassicProps::new(|| LegacyActor::Failure));
  let typed_legacy: ActorRef<Ping> = legacy_actor.to_typed();
  let scheduler = spec.system().scheduler().to_typed();
  let wait = dilated(DEFAULT_TIMEOUT);

  let answer = AskPattern::ask(&typed_legacy, wait, scheduler.as_ref(), |respond_to| Ping { respond_to });
  match answer.try_await_result(wait).expect_err("Status::Failure must fail future") {
    | AskError::Failed(error) => {
      assert_eq!(error.downcast_ref::<TestError>().expect("TestError").to_string(), "not good!");
    },
    | other => panic!("expected AskError::Failed, got {other:?}"),
  }
}

// "Ask pattern" must "fail asking actor if responder function throws" (AskSpec.scala:231-274).
#[test]
fn fail_asking_actor_if_responder_function_throws() {
  let kit = ActorTestKit::new("AskSpec-responder-throws");
  let probe = kit.create_test_probe::<ProbeEvent>();
  let probe_ref = probe.actor_ref().clone();
  let timeout = dilated(DEFAULT_TIMEOUT);

  let actor_ref =
    kit.spawn(Behaviors::receive(move |context: &mut dyn ActorContext<String>, msg: String| match msg.as_str() {
      | "start-ask" => {
        context.ask(&probe_ref, timeout, ProbeEvent::Question, |res: Result<i64, Arc<dyn Error + Send + Sync>>| {
          match res {
            | Ok(42) => panic!("Unsupported number"),
            | _ => "test".to_owned(),
          }
        });
        Behaviors::same()
      },
      | "test" => {
        probe_ref.tell(ProbeEvent::Text("got-test".to_owned()));
        Behaviors::same()
      },
      | "get-state" => {
        probe_ref.tell(ProbeEvent::Text("running".to_owned()));
        Behaviors::same()
      },
      | _ => Behaviors::unhandled(),
    }));

  actor_ref.tell("test".to_owned());
  assert!(matches!(probe.receive_message(), ProbeEvent::Text(ref t) if t == "got-test"));
  actor_ref.tell("start-ask".to_owned());
  let ProbeEvent::Question(reply1) = probe.receive_message() else { panic!("expected first Question") };
  reply1.tell(0);
  assert!(matches!(probe.receive_message(), ProbeEvent::Text(ref t) if t == "got-test"));
  actor_ref.tell("start-ask".to_owned());
  let ProbeEvent::Question(reply2) = probe.receive_message() else { panic!("expected second Question") };
  LoggingTestKit::error("Unsupported number").expect(kit.system(), || reply2.tell(42));
  probe.expect_terminated(&actor_ref);
}

fn ask_status_reply(name: &str, reply: StatusReply<String>) -> Result<String, StatusAskError> {
  let kit = ActorTestKit::new(name);
  let scheduler = kit.system().scheduler();
  let wait = dilated(DEFAULT_TIMEOUT);
  let probe = kit.create_test_probe::<StatusRequest>();
  let result =
    AskPattern::ask_with_status(probe.actor_ref(), wait, scheduler.as_ref(), |reply_to| StatusRequest { reply_to });
  probe.receive_message().reply_to.tell(reply);
  result.try_await_result(wait)
}

// "askWithStatus pattern" must "unwrap nested response a successful response" (AskSpec.scala:280-285).
#[test]
fn ask_with_status_unwraps_a_successful_response() {
  assert_eq!(ask_status_reply("AskSpec-status-success", StatusReply::success("goodie".to_owned())).unwrap(), "goodie");
}

// "askWithStatus pattern" must "fail future for a fail response with text" (AskSpec.scala:286-293).
#[test]
fn ask_with_status_fails_future_for_a_fail_response_with_text() {
  match ask_status_reply("AskSpec-status-text-error", StatusReply::error_message("boom")).expect_err("must fail") {
    | StatusAskError::Reply(error) => {
      assert_eq!(error.downcast_ref::<ErrorMessage>().expect("ErrorMessage").message(), "boom");
    },
    | other => panic!("expected StatusAskError::Reply, got {other:?}"),
  }
}

// "askWithStatus pattern" must "fail future for a fail response with custom exception" (AskSpec.scala:294-301).
#[test]
fn ask_with_status_fails_future_for_a_fail_response_with_custom_exception() {
  match ask_status_reply("AskSpec-status-custom-error", StatusReply::error(TestError::new("boom")))
    .expect_err("must fail")
  {
    | StatusAskError::Reply(error) => {
      assert_eq!(error.downcast_ref::<TestError>().expect("TestError").to_string(), "boom");
    },
    | other => panic!("expected StatusAskError::Reply, got {other:?}"),
  }
}

// Not an AskSpec case: `AskPattern.askClassic` fails a zero-timeout ask at once with
// "Timeout length must be positive, question not sent to [target]", yet still sends the
// request to the target with the dead-letters reply-to (AskPattern.scala:152-158, 170-183).
#[test]
fn zero_timeout_fails_at_once_but_still_sends_the_request_with_a_dead_letters_reply_to() {
  let kit = ActorTestKit::new("AskSpec-zero-timeout");
  let scheduler = kit.system().scheduler();
  let target: TestProbe<Msg> = kit.create_test_probe();

  let answer = ask_foo(target.actor_ref(), Duration::ZERO, scheduler.as_ref(), "zero");
  assert!(answer.is_completed());
  match answer.try_await_result(Duration::ZERO).expect_err("must fail") {
    | AskError::Failed(cause) => {
      let cause = cause.downcast_ref::<NonPositiveAskTimeoutError>().expect("NonPositiveAskTimeoutError");
      let target_classic = target.actor_ref().to_classic().expect("classic ref");
      assert_eq!(
        cause.to_string(),
        format!("Timeout length must be positive, question not sent to [{target_classic}]")
      );
    },
    | other => panic!("expected AskError::Failed, got {other:?}"),
  }

  match target.receive_message() {
    | Msg::Foo { s, reply_to } => {
      assert_eq!(s, "zero");
      assert_eq!(reply_to.to_classic().expect("classic ref"), kit.system().classic().dead_letters());
    },
    | other => panic!("expected Foo, got {other:?}"),
  }
}

// Not an AskSpec case: AskSpec watches the reply address of the ask that times out (AskSpec.scala:177-202), which is
// already a look at the ask. Here nobody looks at it before its reply comes late (#2408).
#[test]
fn an_ask_nobody_looks_at_times_out_before_its_late_reply() {
  let kit = ActorTestKit::new("AskSpec-unseen-timeout");
  let scheduler = kit.system().scheduler();
  let timeout = dilated(Duration::from_millis(100));
  let dead_letter_probe = kit.create_dead_letter_probe();
  let target = kit.create_test_probe::<Msg>();
  let answer = ask_foo(target.actor_ref(), timeout, scheduler.as_ref(), "late");
  let (payload, reply_to) = match target.receive_message() {
    | Msg::Foo { s, reply_to } => (s, reply_to),
    | other => panic!("expected Foo, got {other:?}"),
  };

  thread::sleep(timeout * 5);
  reply_to.tell(payload);

  let dead_letter = dead_letter_probe.receive_message();
  assert_eq!(dead_letter.with_message::<String, _>(|s| s == "late"), Some(true));
  assert_timed_out(answer.try_await_result(Duration::ZERO).expect_err("must time out"), "Ask timed out on", true);
}

// #2475: when the asked system's scheduler has already shut down,
// `AskPattern::ask` fails at call time instead of returning a future that
// never times out.
#[test]
fn ask_pattern_fails_at_call_when_asked_system_scheduler_is_closed() {
  let mut kit = ActorTestKit::new("AskSpec-closed-scheduler");
  let scheduler = kit.system().scheduler();
  let target: TestProbe<Msg> = kit.create_test_probe();
  let target_ref = target.actor_ref().clone();
  kit.system().classic().scheduler().close().expect("no tick is in progress");

  let panicked = catch_unwind(AssertUnwindSafe(|| {
    drop(ask_foo(&target_ref, Duration::from_secs(5), scheduler.as_ref(), "closed"));
  }));
  assert!(panicked.is_err(), "AskPattern::ask must fail at call when the scheduler is shut down");
  kit.shutdown_test_kit();
}

// #2902: when a recipient replies with `Status::failure(ScheduleError::...)`
// before `AskPattern::ask` returns, the ask must return that failure through
// `TypedAskFuture` instead of panicking as if timeout reservation had failed.
#[test]
fn ask_pattern_returns_recipient_replied_schedule_error_without_panicking() {
  let mut kit = ActorTestKit::new("AskSpec-recipient-schedule-error");
  let scheduler = kit.system().scheduler();
  let target = kit.spawn(Behaviors::receive_message(|_msg: String| Behaviors::same()));

  let future = AskPattern::ask(&target, Duration::from_secs(5), scheduler.as_ref(), |reply_to: ActorRef<String>| {
    let classic_reply_to = reply_to.to_classic().expect("reply_to must be classic-backed");
    classic_reply_to.tell(
      Message::new(Status::failure(ScheduleError::SchedulerShutDown("recipient error".into()))),
      classic_reply_to.no_sender(),
    );
    String::from("ping")
  });

  let err = future
    .try_await_result(dilated(DEFAULT_TIMEOUT))
    .expect_err("recipient-replied ScheduleError must be returned as AskError::Failed");
  match err {
    | AskError::Failed(cause) => {
      assert!(
        cause.downcast_ref::<ScheduleError>().is_some(),
        "expected ScheduleError cause from recipient, got: {cause}"
      );
      assert!(cause.to_string().contains("recipient error"), "unexpected cause: {cause}");
    },
    | other => panic!("expected AskError::Failed(ScheduleError), got {other:?}"),
  }
  kit.shutdown_test_kit();
}

// #2902 (sibling path): when a recipient replies with `Status::failure(ScheduleError::...)`
// before `ActorContext::ask` returns, the asking actor receives the failure via its
// response mapper instead of panicking as if timeout reservation had failed.
#[test]
fn context_ask_returns_recipient_replied_schedule_error_without_panicking() {
  let mut kit = ActorTestKit::new("AskSpec-context-recipient-schedule-error");
  let result_probe: TestProbe<String> = kit.create_test_probe();
  let target = kit.spawn(Behaviors::receive_message(|_msg: String| Behaviors::same()));
  let probe_ref = result_probe.actor_ref().clone();

  let _asker = kit.spawn(Behaviors::setup(move |ctx: &mut dyn ActorContext<String>| {
    ctx.ask(
      &target,
      dilated(DEFAULT_TIMEOUT),
      |reply_to: ActorRef<String>| {
        let classic_reply_to = reply_to.to_classic().expect("reply_to must be classic-backed");
        classic_reply_to.tell(
          Message::new(Status::failure(ScheduleError::SchedulerShutDown("recipient ctx error".into()))),
          classic_reply_to.no_sender(),
        );
        String::from("ping")
      },
      |outcome: Result<String, Arc<dyn Error + Send + Sync>>| match outcome {
        | Ok(value) => format!("unexpected ok: {value}"),
        | Err(cause) => {
          if cause.downcast_ref::<ScheduleError>().is_some() {
            format!("schedule-err:{cause}")
          } else {
            format!("other-err:{cause}")
          }
        },
      },
    );
    let probe_ref = probe_ref.clone();
    Behaviors::receive_message(move |msg: String| {
      probe_ref.tell(msg);
      Behaviors::same()
    })
  }));

  let observed = result_probe.receive_message();
  assert!(
    observed.starts_with("schedule-err:") && observed.contains("recipient ctx error"),
    "expected recipient ScheduleError via ctx.ask, got: {observed}"
  );
  kit.shutdown_test_kit();
}
