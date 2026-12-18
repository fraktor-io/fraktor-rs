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

//! Port of Pekko v2.0.0 `actor-tests/.../pattern/AskSpec.scala`.
//!
//! Each test names the original's line. `ActorRef::ask_with_timeout` stands
//! for `?` with an implicit `Timeout`, `ActorRef::ask_with_sender` for `?`
//! with an implicit sender too, and `try_await_result` for `Await.result`.

use core::any::type_name;
use core::time::Duration;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::{
  dead_letter::DeadLetter, Actor, ActorContext, ActorIdentity, Identify, Props,
};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::pattern::AskError;
use fraktor_actor_kernel::kernel::timing::timeout::Timeout;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_actors::echo_actor_props;
use fraktor_testkit::test_kit::TestProbe;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
fn five_seconds() -> Timeout {
  Timeout::new(TestTimeFactor::from_env().dilated(Duration::from_secs(5)))
}

fn half_second() -> Timeout {
  Timeout::new(TestTimeFactor::from_env().dilated(Duration::from_millis(500)))
}

/// Tells `probe` who asked and what, as the original's `p.ref ! sender() -> msg`.
struct ReportSender {
  probe: ActorRef,
}

impl Actor for ReportSender {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let text = message.downcast_ref::<&str>().map(|text| (*text).to_string()).unwrap_or_default();
    self.probe.tell((context.sender(), text), context.self_ref());
    Ok(())
  }
}

fn report_sender_props(probe: ActorRef) -> Props {
  Props::new(move || ReportSender { probe: probe.clone() })
}

/// Whether the ask itself expired.
fn is_ask_timed_out(outcome: &Result<Message, AskError>) -> bool {
  matches!(outcome, Err(AskError::AskTimedOut(_)))
}

fn ask_timed_out_message(outcome: Result<Message, AskError>) -> String {
  assert!(is_ask_timed_out(&outcome), "expected AskTimedOut, got {outcome:?}");
  outcome.expect_err("checked above").to_string()
}

// AskSpec.scala L34
#[test]
fn send_request_to_actor_and_wrap_the_answer_in_future() {
  let mut spec = FraktorSpec::new("AskSpecSend");
  let echo = spec.system_mut().actor_of(echo_actor_props());

  let future = echo.ask_with_timeout("ping", five_seconds());

  let reply = future.try_await_result(five_seconds().duration()).expect("echo replies");
  assert_eq!(reply.downcast_ref::<&str>(), Some(&"ping"));
  spec.terminate();
}

// AskSpec.scala L41
#[test]
fn return_broken_promises_on_dead_letters() {
  let mut spec = FraktorSpec::new("AskSpecDeadLetters");

  let future = spec
    .system()
    .dead_letters()
    .ask_with_timeout(42_i32, Timeout::new(TestTimeFactor::from_env().dilated(Duration::from_secs(1))));

  assert!(future.is_completed(), "an ask to deadLetters completes at once");
  assert!(is_ask_timed_out(&future.try_await_result(Duration::ZERO)));
  spec.terminate();
}

// AskSpec.scala L50
#[test]
fn return_broken_promises_on_empty_local_actor_refs() {
  let mut spec = FraktorSpec::new("AskSpecEmptyLocal");
  let unknown = spec.system().dead_letters().path().parent().with_child("user").with_child("unknown");
  let empty = spec.system().resolve_actor_ref(&unknown);

  let future = empty.ask_with_timeout(2.5_f64, five_seconds());

  assert!(future.is_completed(), "an ask to an empty reference completes at once");
  assert!(is_ask_timed_out(&future.try_await_result(Duration::ZERO)));
  spec.terminate();
}

// AskSpec.scala L72
#[test]
fn return_broken_promises_on_0_timeout() {
  let mut spec = FraktorSpec::new("AskSpecZeroTimeout");
  let mut probe = TestProbe::new(spec.system_mut());
  let target = probe.ref_handle();

  let future = target.ask_with_timeout("foo", Timeout::new(Duration::ZERO));

  let expected = format!(
    "Timeout length must be positive, question not sent to [{target}]. Message of type [{}].",
    type_name::<&str>()
  );
  match future.try_await_result(five_seconds().duration()) {
    | Err(AskError::Failed(cause)) => assert_eq!(cause.to_string(), expected),
    | other => panic!("expected the illegal timeout to fail the ask, got {other:?}"),
  }
  probe.expect_no_message(TestTimeFactor::from_env().dilated(Duration::from_millis(100)));
  spec.terminate();
}

// AskSpec.scala L94
#[test]
fn include_target_information_in_ask_timeout() {
  let mut spec = FraktorSpec::new("AskSpecTargetInfo");
  let silent = spec.system_mut().actor_of_named(Props::empty(), "silent").expect("spawn silent");

  let future = silent.ask_with_timeout("noreply", half_second());

  let message =
    ask_timed_out_message(future.try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1))));
  assert!(message.contains("/user/silent"), "{message}");
  spec.terminate();
}

// AskSpec.scala L102
#[test]
fn include_timeout_information_in_ask_timeout() {
  let mut spec = FraktorSpec::new("AskSpecTimeoutInfo");
  let silent = spec.system_mut().actor_of(Props::empty());

  let future = silent.ask_with_timeout("noreply", half_second());

  let message =
    ask_timed_out_message(future.try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1))));
  assert!(message.contains(&half_second().duration().as_millis().to_string()), "{message}");
  spec.terminate();
}

// AskSpec.scala L111
#[test]
fn include_sender_information_in_ask_timeout() {
  let mut spec = FraktorSpec::new("AskSpecSenderInfo");
  let sender = spec.system_mut().actor_of(Props::empty());
  let silent = spec.system_mut().actor_of(Props::empty());

  let future = silent.ask_with_sender("noreply", half_second(), &sender);

  let message =
    ask_timed_out_message(future.try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1))));
  assert!(message.contains(&sender.to_string()), "{message}");
  spec.terminate();
}

// AskSpec.scala L117
#[test]
fn include_message_class_information_in_ask_timeout() {
  let mut spec = FraktorSpec::new("AskSpecMessageClass");
  let silent = spec.system_mut().actor_of(Props::empty());

  let future = silent.ask_with_timeout(17_i32, half_second());

  let message =
    ask_timed_out_message(future.try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1))));
  assert!(message.contains(&format!("[{}", type_name::<i32>())), "{message}");
  spec.terminate();
}

// AskSpec.scala L124
#[test]
fn work_for_actor_selection() {
  let mut spec = FraktorSpec::new("AskSpecSelection");
  let echo = spec.system_mut().actor_of_named(echo_actor_props(), "select-echo").expect("spawn echo");
  let selection = spec.system().actor_selection(&echo.path());

  let reply = selection
    .ask_with_timeout(Identify::new(()), five_seconds())
    .try_await_result(five_seconds().duration())
    .expect("identity");

  let identity = reply.downcast_ref::<ActorIdentity>().expect("an ActorIdentity");
  assert_eq!(identity.actor_ref(), Some(&echo));
  spec.terminate();
}

enum ReplySelectionMode {
  SenderPath,
  TempWildcard,
  TempParentRelative,
  MissingSibling,
  MissingGrandchild,
}

struct SelectionReplyActor {
  mode: ReplySelectionMode,
}

impl Actor for SelectionReplyActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let text = message.downcast_ref::<&'static str>().copied().unwrap_or_default();
    let sender_path = context.sender().path();
    let selection = match self.mode {
      | ReplySelectionMode::SenderPath => context.actor_selection(&sender_path),
      | ReplySelectionMode::TempWildcard => context.actor_selection_from_string("/temp/*"),
      | ReplySelectionMode::TempParentRelative => {
        let name = sender_path.name().to_string();
        let parent = sender_path.parent();
        context.actor_selection(&parent.with_child("..").with_child("temp").with_child(&name))
      },
      | ReplySelectionMode::MissingSibling => {
        let parent = sender_path.parent();
        context.actor_selection(&parent.with_child("missing"))
      },
      | ReplySelectionMode::MissingGrandchild => context.actor_selection(&sender_path.with_child("missing")),
    };
    selection.tell(text, context.self_ref());
    Ok(())
  }
}

fn selection_reply_props(mode: ReplySelectionMode) -> Props {
  Props::new(move || SelectionReplyActor {
    mode: match mode {
      | ReplySelectionMode::SenderPath => ReplySelectionMode::SenderPath,
      | ReplySelectionMode::TempWildcard => ReplySelectionMode::TempWildcard,
      | ReplySelectionMode::TempParentRelative => ReplySelectionMode::TempParentRelative,
      | ReplySelectionMode::MissingSibling => ReplySelectionMode::MissingSibling,
      | ReplySelectionMode::MissingGrandchild => ReplySelectionMode::MissingGrandchild,
    },
  })
}

fn expect_dead_letter(probe: &mut TestProbe) {
  let found = probe.fish_for_message(Duration::from_millis(200), |msg| msg.downcast_ref::<DeadLetter>().is_some());
  assert!(found.downcast_ref::<DeadLetter>().is_some(), "expected a DeadLetter");
}

// AskSpec.scala L138
#[test]
fn work_when_reply_uses_actor_selection() {
  let mut spec = FraktorSpec::new("AskSpecReplySelection");
  let mut dead_listener = TestProbe::new(spec.system_mut());
  let _ = spec.system().event_stream().subscribe(Some(dead_listener.ref_handle()), EventClass::of::<DeadLetter>());
  let echo = spec
    .system_mut()
    .actor_of_named(selection_reply_props(ReplySelectionMode::SenderPath), "select-echo2")
    .expect("spawn select-echo2");

  let future = echo.ask_with_timeout("hi", five_seconds());

  let reply = future
    .try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))
    .expect("reply via actor selection");
  assert_eq!(reply.downcast_ref::<&str>(), Some(&"hi"));
  dead_listener.expect_no_message(TestTimeFactor::from_env().dilated(Duration::from_millis(200)));
  spec.terminate();
}

// AskSpec.scala L153
#[test]
fn throw_ask_timeout_exception_on_using_wildcard() {
  let mut spec = FraktorSpec::new("AskSpecWildcard");
  let mut dead_listener = TestProbe::new(spec.system_mut());
  let _ = spec.system().event_stream().subscribe(Some(dead_listener.ref_handle()), EventClass::of::<DeadLetter>());
  let echo = spec
    .system_mut()
    .actor_of_named(selection_reply_props(ReplySelectionMode::TempWildcard), "select-echo3")
    .expect("spawn select-echo3");

  let future = echo.ask_with_timeout("hi", half_second());

  assert!(is_ask_timed_out(&future.try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))));
  expect_dead_letter(&mut dead_listener);
  spec.terminate();
}

// AskSpec.scala L169
#[test]
fn throw_ask_timeout_exception_on_using_parent_dots() {
  let mut spec = FraktorSpec::new("AskSpecParentDots");
  let mut dead_listener = TestProbe::new(spec.system_mut());
  let _ = spec.system().event_stream().subscribe(Some(dead_listener.ref_handle()), EventClass::of::<DeadLetter>());
  let echo = spec
    .system_mut()
    .actor_of_named(selection_reply_props(ReplySelectionMode::TempParentRelative), "select-echo4")
    .expect("spawn select-echo4");

  let future = echo.ask_with_timeout("hi", half_second());

  assert!(is_ask_timed_out(&future.try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))));
  expect_dead_letter(&mut dead_listener);
  spec.terminate();
}

// AskSpec.scala L190
#[test]
fn send_to_dead_letter_when_child_does_not_exist() {
  let mut spec = FraktorSpec::new("AskSpecMissingChild");
  let mut dead_listener = TestProbe::new(spec.system_mut());
  let _ = spec.system().event_stream().subscribe(Some(dead_listener.ref_handle()), EventClass::of::<DeadLetter>());
  let echo = spec
    .system_mut()
    .actor_of_named(selection_reply_props(ReplySelectionMode::MissingSibling), "select-echo5")
    .expect("spawn select-echo5");

  let future = echo.ask_with_timeout("hi", half_second());

  assert!(is_ask_timed_out(&future.try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))));
  expect_dead_letter(&mut dead_listener);
  spec.terminate();
}

// AskSpec.scala L209
#[test]
fn send_dead_letter_when_answering_to_grandchild() {
  let mut spec = FraktorSpec::new("AskSpecGrandchild");
  let mut dead_listener = TestProbe::new(spec.system_mut());
  let _ = spec.system().event_stream().subscribe(Some(dead_listener.ref_handle()), EventClass::of::<DeadLetter>());
  let echo = spec
    .system_mut()
    .actor_of_named(selection_reply_props(ReplySelectionMode::MissingGrandchild), "select-echo6")
    .expect("spawn select-echo6");

  let future = echo.ask_with_timeout("hi", half_second());

  assert!(is_ask_timed_out(&future.try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))));
  expect_dead_letter(&mut dead_listener);
  spec.terminate();
}

// AskSpec.scala L237
#[test]
fn allow_watching_the_promise_actor_and_send_terminated_when_completes() {
  let mut spec = FraktorSpec::new("AskSpecWatchPromise");
  let mut probe = TestProbe::new(spec.system_mut());
  let act = spec.system_mut().actor_of(report_sender_props(probe.ref_handle()));

  let future =
    act.ask_with_timeout("ask", Timeout::new(TestTimeFactor::from_env().dilated(Duration::from_millis(300))));
  let (promise_actor_ref, asked) = probe.expect_msg_type::<(ActorRef, String)>();
  assert_eq!(asked, "ask");

  let mut watcher = TestProbe::new(spec.system_mut());
  watcher.watch(&promise_actor_ref);
  promise_actor_ref.tell("complete", spec.system().dead_letters());

  let completed = future.try_await_result(five_seconds().duration()).expect("the promise actor completes the ask");
  assert_eq!(completed.downcast_ref::<&str>(), Some(&"complete"));
  let terminated = watcher.expect_msg_terminated_within(Duration::from_secs(1));
  assert_eq!(terminated.target(), &promise_actor_ref);
  spec.terminate();
}

// AskSpec.scala L258
#[test]
fn encode_target_name_in_temporary_actor_name() {
  let mut spec = FraktorSpec::new("AskSpecEncodeName");
  let mut probe = TestProbe::new(spec.system_mut());
  let act = spec.system_mut().actor_of_named(report_sender_props(probe.ref_handle()), "myName").expect("spawn myName");

  let _ask = act.ask_with_timeout("ask", Timeout::new(TestTimeFactor::from_env().dilated(Duration::from_millis(300))));
  let (promise_actor_ref, _) = probe.expect_msg_type::<(ActorRef, String)>();
  let name = promise_actor_ref.path().name().to_string();
  assert!(name.starts_with("myName"), "{name}");

  let selection = spec.system().actor_selection(&act.path());
  let _selection_ask =
    selection.ask_with_timeout("ask", Timeout::new(TestTimeFactor::from_env().dilated(Duration::from_millis(300))));
  let (promise_actor_ref_for_selection, _) = probe.expect_msg_type::<(ActorRef, String)>();
  let name = promise_actor_ref_for_selection.path().name().to_string();
  assert!(name.starts_with("_user_myName"), "{name}");
  spec.terminate();
}

/// Replies `"complete"` to the asker and tells `probe` who it was.
struct CompleteAndReport {
  probe: ActorRef,
}

impl Actor for CompleteAndReport {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    let sender = context.sender();
    sender.tell("complete", context.self_ref());
    self.probe.tell(sender, context.self_ref());
    Ok(())
  }
}

// AskSpec.scala L277
#[test]
fn proper_path_when_promise_actor_terminated() {
  let mut spec = FraktorSpec::new("AskSpecProperPath");
  let mut probe = TestProbe::new(spec.system_mut());
  let reporter = probe.ref_handle();
  let act = spec
    .system_mut()
    .actor_of_named(Props::new(move || CompleteAndReport { probe: reporter.clone() }), "pathPrefix")
    .expect("spawn pathPrefix");

  let future =
    act.ask_with_timeout("ask", Timeout::new(TestTimeFactor::from_env().dilated(Duration::from_millis(300))));
  let promise_actor_ref = probe.expect_msg_type::<ActorRef>();

  let completed = future.try_await_result(five_seconds().duration()).expect("the ask completes");
  assert_eq!(completed.downcast_ref::<&str>(), Some(&"complete"));
  let path = promise_actor_ref.path().to_string();
  assert!(path.contains("pathPrefix"), "{path}");
  spec.terminate();
}
