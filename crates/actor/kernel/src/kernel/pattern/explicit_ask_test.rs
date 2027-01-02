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

//! Unit tests for the explicit ask (`ask_with_reply_to`).

use alloc::boxed::Box;
use alloc::format;
use alloc::string::{String, ToString};
use alloc::vec::Vec;
use core::any::type_name;
use core::time::Duration;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Instant;

use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::configuration::SchedulerSettings;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::dead_letter::DeadLetter;
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::{Actor, ActorContext, Props, Status};
use crate::kernel::event::EventClass;
use crate::kernel::executor::ShardBoundary;
use crate::kernel::message::Message;
use crate::kernel::pattern::{AskError, AskFuture, NonPositiveAskTimeoutError};
use crate::kernel::routing::AskTimeoutError;
use crate::kernel::tests::{dilated, ChannelBoundary};
use crate::kernel::timing::timeout::Timeout;
use fraktor_actor_port::supervision::FailureCatcher;
use fraktor_actor_port::thread::{NoThread, ThreadSpawner};
use fraktor_actor_port::WakeSignal;

mod explicit_ask_mbt_test;

const POSITIVE: Duration = Duration::from_secs(5);

/// Original: `ExplicitAskTestActor.Message(text, replyTo)`.
struct Request {
  text: &'static str,
  reply_to: ActorRef,
}

/// Replies with the request's text to the address the request carries.
struct Echo(Arc<Mutex<usize>>);

impl Actor for Echo {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(request) = message.downcast_ref::<Request>() {
      *self.0.lock().unwrap() += 1;
      request.reply_to.tell(request.text, context.self_ref());
    };
    Ok(())
  }
}

/// Counts the requests it receives and never replies.
struct Silent(Arc<Mutex<usize>>);

impl Actor for Silent {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<Request>().is_some() {
      *self.0.lock().unwrap() += 1;
    };
    Ok(())
  }
}

struct StdThreadSpawner;

impl ThreadSpawner for StdThreadSpawner {
  fn spawn(&self, name: &str, body: Box<dyn FnOnce() + Send>) -> Result<(), NoThread> {
    thread::Builder::new()
      .name(String::from(name))
      .spawn(body)
      .map(|_| ())
      .map_err(|error| NoThread::new(Box::new(error)))
  }
}

struct ThreadedBoundary(ChannelBoundary);

impl ShardBoundary for ThreadedBoundary {
  fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> {
    self.0.failure_catcher()
  }

  fn exit_on_fatal_error(&self) {
    self.0.exit_on_fatal_error();
  }

  fn monotonic_time(&self) -> Option<Duration> {
    self.0.monotonic_time()
  }

  fn thread_spawner(&self) -> Option<Arc<dyn ThreadSpawner>> {
    Some(Arc::new(StdThreadSpawner))
  }

  fn wake_signal(&self) -> Option<Arc<dyn WakeSignal>> {
    self.0.wake_signal()
  }

  fn close(&self) {
    self.0.close();
  }
}

fn system() -> ActorSystem {
  let setup = ActorSystemSetup::empty().with_setup(SchedulerSettings::new(Duration::from_millis(10)));
  ActorSystem::with_setup("ExplicitAskSpec", Arc::new(ThreadedBoundary(ChannelBoundary::new())), setup)
}

fn wait_until_temp_unregistered(target: &ActorRef, path: &ActorPath) {
  let began = Instant::now();
  while target.actor_tree().and_then(|tree| tree.temp_actor(path.name())).is_some() {
    assert!(began.elapsed() < dilated(POSITIVE), "the temporary address {path} outlived its deadline");
    thread::sleep(dilated(Duration::from_millis(2)));
  }
}

fn echo(system: &mut ActorSystem) -> (ActorRef, Arc<Mutex<usize>>) {
  let received = Arc::new(Mutex::new(0));
  let props = {
    let received = received.clone();
    Props::new(move || Echo(received.clone()))
  };
  (system.actor_of(props), received)
}

fn silent(system: &mut ActorSystem) -> (ActorRef, Arc<Mutex<usize>>) {
  let received = Arc::new(Mutex::new(0));
  let props = {
    let received = received.clone();
    Props::new(move || Silent(received.clone()))
  };
  (system.actor_of(props), received)
}

#[test]
fn the_reply_to_the_address_in_the_question_completes_the_ask() {
  let mut system = system();
  let (target, received) = echo(&mut system);
  let future =
    target.ask_with_reply_to(|reply_to| Request { text: "hello", reply_to }, Timeout::new(dilated(POSITIVE)));
  system.run_until_idle();
  let reply = future.try_await_result(dilated(POSITIVE)).expect("the echo replies to the address in the request");
  assert_eq!(reply.downcast_ref::<&str>(), Some(&"hello"));
  assert_eq!(*received.lock().unwrap(), 1);
}

#[test]
fn a_selection_reply_to_the_address_in_the_question_completes_the_ask() {
  let mut system = system();
  let (target, _) = echo(&mut system);
  let selection = system.actor_selection(&target.path());
  let future =
    selection.ask_with_reply_to(|reply_to| Request { text: "hello", reply_to }, Timeout::new(dilated(POSITIVE)));
  system.run_until_idle();
  let reply = future.try_await_result(dilated(POSITIVE)).expect("the echo replies to the address in the request");
  assert_eq!(reply.downcast_ref::<&str>(), Some(&"hello"));
}

#[test]
fn the_factory_receives_a_temporary_address_and_not_the_recipient() {
  let mut system = system();
  let (target, _) = silent(&mut system);
  let seen = Arc::new(Mutex::new(None));
  let recorded = seen.clone();
  let _future = target.ask_with_reply_to(
    move |reply_to: ActorRef| {
      *recorded.lock().unwrap() = Some(reply_to.clone());
      Request { text: "hello", reply_to }
    },
    Timeout::new(dilated(POSITIVE)),
  );
  let reply_to = seen.lock().unwrap().clone().expect("the factory ran");
  assert_ne!(reply_to, system.dead_letters());
  assert_ne!(reply_to, target);
  assert!(reply_to.path().to_string_without_address().contains("/temp/"), "{}", reply_to.path());
}

#[test]
fn a_terminated_recipient_gets_the_question_built_for_dead_letters_and_fails_at_once() {
  let mut system = system();
  let (target, _) = silent(&mut system);
  system.stop(&target);
  system.run_until_idle();
  let seen = Arc::new(Mutex::new(None));
  let recorded = seen.clone();
  let future = target.ask_with_reply_to(
    move |reply_to: ActorRef| {
      *recorded.lock().unwrap() = Some(reply_to.clone());
      Request { text: "hello", reply_to }
    },
    Timeout::new(dilated(POSITIVE)),
  );
  assert_eq!(seen.lock().unwrap().clone(), Some(system.dead_letters()));
  let expected = AskTimeoutError::recipient_terminated(&target, type_name::<Request>(), None);
  match future.try_await_result(Duration::ZERO) {
    | Err(AskError::AskTimedOut(cause)) => assert_eq!(cause, expected),
    | other => panic!("unexpected result {other:?}"),
  }
}

#[test]
fn a_zero_timeout_builds_the_question_for_dead_letters_and_sends_nothing() {
  let mut system = system();
  let (target, received) = silent(&mut system);
  let seen = Arc::new(Mutex::new(None));
  let recorded = seen.clone();
  let future = target.ask_with_reply_to(
    move |reply_to: ActorRef| {
      *recorded.lock().unwrap() = Some(reply_to.clone());
      Request { text: "hello", reply_to }
    },
    Timeout::new(Duration::ZERO),
  );
  system.run_until_idle();
  assert_eq!(seen.lock().unwrap().clone(), Some(system.dead_letters()));
  assert_eq!(*received.lock().unwrap(), 0, "a zero timeout sends nothing");
  let expected = NonPositiveAskTimeoutError::new(&target, type_name::<Request>(), None);
  match future.try_await_result(Duration::ZERO) {
    | Err(AskError::Failed(cause)) => assert_eq!(cause.downcast_ref::<NonPositiveAskTimeoutError>(), Some(&expected)),
    | other => panic!("unexpected result {other:?}"),
  }
}

#[test]
fn the_deadline_failure_names_the_built_question_type() {
  let mut system = system();
  let (target, _) = silent(&mut system);
  let timeout = dilated(Duration::from_millis(50));
  let future = target.ask_with_reply_to(|reply_to| Request { text: "hello", reply_to }, Timeout::new(timeout));
  let expected = AskTimeoutError::timed_out(&target, timeout, type_name::<Request>(), None);
  match future.try_await_result(dilated(POSITIVE)) {
    | Err(AskError::AskTimedOut(cause)) => assert_eq!(cause, expected),
    | other => panic!("unexpected result {other:?}"),
  }
}

// `AskSupport.scala` L225-227, L283-285: an explicit ask from a sender names
// it in each failure, the deadline's renamed one included (L412-413).
#[test]
fn an_explicit_ask_from_a_sender_names_it_in_each_failure() {
  let mut system = system();
  let (target, _) = silent(&mut system);
  let (sender, _) = silent(&mut system);
  let (stopped, _) = silent(&mut system);
  system.stop(&stopped);
  system.run_until_idle();
  let timeout = dilated(Duration::from_millis(50));
  let request = |reply_to| Request { text: "hello", reply_to };

  let expired = target.ask_with_reply_to_and_sender(request, Timeout::new(timeout), &sender);
  let not_sent = target.ask_with_reply_to_and_sender(request, Timeout::new(Duration::ZERO), &sender);
  let terminated = stopped.ask_with_reply_to_and_sender(request, Timeout::new(timeout), &sender);

  let request_type = type_name::<Request>();
  match expired.try_await_result(dilated(POSITIVE)) {
    | Err(AskError::AskTimedOut(cause)) => {
      assert_eq!(cause, AskTimeoutError::timed_out(&target, timeout, request_type, Some(&sender)));
      assert!(cause.message().contains(&format!("Message of type [{request_type}] was sent by [{sender}].")));
    },
    | other => panic!("unexpected result {other:?}"),
  }
  let expected = NonPositiveAskTimeoutError::new(&target, request_type, Some(&sender));
  match not_sent.try_await_result(Duration::ZERO) {
    | Err(AskError::Failed(cause)) => assert_eq!(cause.downcast_ref::<NonPositiveAskTimeoutError>(), Some(&expected)),
    | other => panic!("unexpected result {other:?}"),
  }
  match terminated.try_await_result(Duration::ZERO) {
    | Err(AskError::AskTimedOut(cause)) => {
      assert_eq!(cause, AskTimeoutError::recipient_terminated(&stopped, request_type, Some(&sender)));
    },
    | other => panic!("unexpected result {other:?}"),
  }
}

#[test]
fn a_selection_explicit_ask_from_a_sender_names_it_in_each_failure() {
  let mut system = system();
  let (target, _) = silent(&mut system);
  let (sender, _) = silent(&mut system);
  let selection = system.actor_selection(&target.path());
  let timeout = dilated(Duration::from_millis(50));
  let request = |reply_to| Request { text: "hello", reply_to };

  let expired = selection.ask_with_reply_to_and_sender(request, Timeout::new(timeout), &sender);
  let not_sent = selection.ask_with_reply_to_and_sender(request, Timeout::new(Duration::ZERO), &sender);

  let request_type = type_name::<Request>();
  match expired.try_await_result(dilated(POSITIVE)) {
    | Err(AskError::AskTimedOut(cause)) => {
      assert_eq!(cause, AskTimeoutError::timed_out(&selection, timeout, request_type, Some(&sender)));
    },
    | other => panic!("unexpected result {other:?}"),
  }
  let expected = NonPositiveAskTimeoutError::new(&selection, request_type, Some(&sender));
  match not_sent.try_await_result(Duration::ZERO) {
    | Err(AskError::Failed(cause)) => assert_eq!(cause.downcast_ref::<NonPositiveAskTimeoutError>(), Some(&expected)),
    | other => panic!("unexpected result {other:?}"),
  }
}

#[test]
fn the_reply_to_an_explicit_ask_from_a_sender_still_completes_it() {
  let mut system = system();
  let (target, received) = echo(&mut system);
  let (sender, _) = silent(&mut system);

  let future = target.ask_with_reply_to_and_sender(
    |reply_to| Request { text: "hello", reply_to },
    Timeout::new(dilated(POSITIVE)),
    &sender,
  );
  system.run_until_idle();

  let reply = future.try_await_result(dilated(POSITIVE)).expect("the echo replies to the address in the question");
  assert_eq!(reply.downcast_ref::<&str>(), Some(&"hello"));
  assert_eq!(*received.lock().unwrap(), 1);
}

#[test]
fn a_status_failure_sent_to_the_address_fails_the_ask_with_its_cause() {
  let mut system = system();
  let (target, _) = silent(&mut system);
  let seen = Arc::new(Mutex::new(None));
  let recorded = seen.clone();
  let future = target.ask_with_reply_to(
    move |reply_to: ActorRef| {
      *recorded.lock().unwrap() = Some(reply_to.clone());
      Request { text: "hello", reply_to }
    },
    Timeout::new(dilated(POSITIVE)),
  );
  let reply_to = seen.lock().unwrap().clone().expect("the factory ran");
  reply_to.tell(Status::failure(AskTimeoutError::new("refused")), target);
  match future.try_await_result(dilated(POSITIVE)) {
    | Err(AskError::Failed(cause)) => {
      assert_eq!(cause.downcast_ref::<AskTimeoutError>(), Some(&AskTimeoutError::new("refused")));
    },
    | other => panic!("unexpected result {other:?}"),
  }
}

#[test]
fn a_reply_the_factory_sends_itself_completes_the_ask_and_the_question_is_still_sent() {
  let mut system = system();
  let (target, received) = echo(&mut system);
  let future = target.ask_with_reply_to(
    |reply_to: ActorRef| {
      reply_to.tell("from the factory", reply_to.clone());
      Request { text: "from the echo", reply_to }
    },
    Timeout::new(dilated(POSITIVE)),
  );
  assert!(future.is_completed(), "the reply sent from the factory completes the ask before the question is sent");
  system.run_until_idle();
  assert_eq!(*received.lock().unwrap(), 1, "the question is still sent");
  let reply = future.try_await_result(Duration::ZERO).expect("the ask completed");
  assert_eq!(reply.downcast_ref::<&str>(), Some(&"from the factory"));
}

#[test]
fn a_panicking_factory_sends_nothing_and_leaves_temporary_address_to_deadline() {
  let mut system = system();
  let (target, received) = silent(&mut system);
  let seen = Arc::new(Mutex::new(None));
  let recorded = seen.clone();
  let timeout = dilated(Duration::from_millis(50));
  let result = catch_unwind(AssertUnwindSafe(|| {
    target.ask_with_reply_to(
      move |reply_to: ActorRef| -> Request {
        *recorded.lock().unwrap() = Some(reply_to.path());
        panic!("the factory fails")
      },
      Timeout::new(timeout),
    )
  }));
  assert!(result.is_err(), "the factory's panic reaches the caller, as Pekko's messageFactory throws");
  system.run_until_idle();
  assert_eq!(*received.lock().unwrap(), 0);
  let path = seen.lock().unwrap().clone().expect("the factory ran");
  wait_until_temp_unregistered(&target, &path);
}

#[test]
fn a_panicking_factory_that_keeps_the_address_closes_it_at_deadline() {
  let mut system = system();
  let (target, received) = silent(&mut system);
  let selection = system.actor_selection(&target.path());
  let timeout = dilated(Duration::from_millis(50));
  for asked_through_selection in [false, true] {
    let kept = Arc::new(Mutex::new(None));
    let keeping = kept.clone();
    let factory = move |reply_to: ActorRef| -> Request {
      *keeping.lock().unwrap() = Some(reply_to);
      panic!("the factory fails")
    };
    let result = catch_unwind(AssertUnwindSafe(|| {
      if asked_through_selection {
        selection.ask_with_reply_to(factory, Timeout::new(timeout))
      } else {
        target.ask_with_reply_to(factory, Timeout::new(timeout))
      }
    }));
    assert!(result.is_err(), "the factory's panic reaches the caller");
    system.run_until_idle();
    let reply_to = kept.lock().unwrap().clone().expect("the factory kept the address");
    let path = reply_to.path();
    wait_until_temp_unregistered(&target, &path);
  }
  assert_eq!(*received.lock().unwrap(), 0);
}

#[test]
fn a_recipient_that_panics_on_the_question_closes_the_kept_address_at_deadline() {
  let mut system = system();
  let target = system.function_ref("panicking", |_: Option<&ActorRef>, _: Message| panic!("the recipient fails"));
  let kept = Arc::new(Mutex::new(None));
  let keeping = kept.clone();
  let timeout = dilated(Duration::from_millis(50));
  let result = catch_unwind(AssertUnwindSafe(|| {
    target.ask_with_reply_to(
      move |reply_to: ActorRef| {
        *keeping.lock().unwrap() = Some(reply_to.clone());
        Request { text: "hello", reply_to }
      },
      Timeout::new(timeout),
    )
  }));
  assert!(result.is_err(), "the recipient's panic reaches the caller through tell");
  system.run_until_idle();
  let reply_to = kept.lock().unwrap().clone().expect("the factory kept the address");
  let path = reply_to.path();
  wait_until_temp_unregistered(&system.dead_letters(), &path);
}

#[test]
fn a_question_built_after_the_deadline_times_out_unnamed() {
  let mut system = system();
  let (target, _) = silent(&mut system);
  let timeout = dilated(Duration::from_millis(50));
  let future = target.ask_with_reply_to(
    move |reply_to: ActorRef| {
      thread::sleep(timeout * 3);
      Request { text: "hello", reply_to }
    },
    Timeout::new(timeout),
  );
  let expected = AskTimeoutError::timed_out(&target, timeout, "unknown", None);
  match future.try_await_result(dilated(POSITIVE)) {
    | Err(AskError::AskTimedOut(cause)) => assert_eq!(cause, expected),
    | other => panic!("unexpected result {other:?}"),
  }
}

#[test]
fn a_pending_ask_keeps_its_temporary_address_registered_until_it_ends() {
  let mut system = system();
  let (target, _) = silent(&mut system);
  let seen = Arc::new(Mutex::new(None));
  let recorded = seen.clone();
  let future = target.ask_with_reply_to(
    move |reply_to: ActorRef| {
      *recorded.lock().unwrap() = Some(reply_to.path());
      Request { text: "hello", reply_to }
    },
    Timeout::new(dilated(POSITIVE)),
  );
  let path = seen.lock().unwrap().clone().expect("the factory ran");
  let registered = |path: &ActorPath| target.actor_tree().and_then(|tree| tree.temp_actor(path.name())).is_some();
  assert!(registered(&path), "a pending ask's address {path} is registered");
  let reply_to = system.dead_letters();
  if let Some(address) = target.actor_tree().and_then(|tree| tree.temp_actor(path.name())) {
    address.tell("done", reply_to);
  }
  assert!(future.is_completed());
  assert!(!registered(&path), "the address {path} is released once the ask ends");
}

#[test]
fn a_selection_through_a_terminated_system_does_not_call_the_factory() {
  let mut system = system();
  let (target, _) = silent(&mut system);
  let selection = system.actor_selection(&target.path());
  let terminated = system.terminate();
  system.run_until_idle();
  assert!(terminated.try_await_result(dilated(POSITIVE)).is_ok());
  let called = Arc::new(Mutex::new(false));
  let flag = called.clone();
  let future = selection.ask_with_reply_to(
    move |reply_to: ActorRef| {
      *flag.lock().unwrap() = true;
      Request { text: "hello", reply_to }
    },
    Timeout::new(dilated(POSITIVE)),
  );
  assert!(!*called.lock().unwrap(), "a refused deadline builds no question");
  assert!(matches!(future.try_await_result(Duration::ZERO), Err(AskError::Failed(_))));
}

/// What a typed reference makes of a question for its actor.
struct Envelope(Request);

/// Panics when it is dropped.
struct DropBomb;

impl Drop for DropBomb {
  fn drop(&mut self) {
    panic!("the envelope function cannot be dropped");
  }
}

// `AskSupport.scala:401-417` names the class of the question, which is what the recipient gets. An envelope takes the
// place of the question in the message only.
#[test]
fn an_enveloped_question_is_sent_in_its_envelope_and_named_by_its_own_type() {
  let mut system = system();
  let letters = Arc::new(Mutex::new(Vec::new()));
  let seen = letters.clone();
  let listener = system.function_ref("dead-letters", move |_: Option<&ActorRef>, message: Message| {
    if let Some(letter) = message.downcast_ref::<DeadLetter>() {
      let reply_to = letter.message().downcast_ref::<Envelope>().map(|Envelope(request)| request.reply_to.clone());
      seen.lock().unwrap().push((reply_to, letter.sender().clone()));
    }
  });
  assert!(system.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>()));
  let received = Arc::new(Mutex::new(Vec::new()));
  let asked = received.clone();
  let target = system.function_ref("target", move |sender: Option<&ActorRef>, message: Message| {
    let Envelope(request) = message.downcast_ref::<Envelope>().expect("the question comes in its envelope");
    asked.lock().unwrap().push((request.reply_to.clone(), sender.cloned()));
  });
  let (stopped, _) = silent(&mut system);
  system.stop(&stopped);
  system.run_until_idle();
  let ask = |recipient: &ActorRef, timeout| {
    let question = |reply_to| Request { text: "hello", reply_to };
    recipient.ask_with_reply_to_in_envelope(question, |request| Message::new(Envelope(request)), Timeout::new(timeout))
  };

  let timeout = dilated(Duration::from_millis(50));
  assert_times_out_with(&ask(&target, timeout), &target, timeout, type_name::<Request>());
  let (reply_to, sender) = received.lock().unwrap().pop().expect("the question is sent");
  assert_eq!(sender, Some(reply_to), "the question comes from the address that the reply goes to");

  match ask(&target, Duration::ZERO).try_await_result(Duration::ZERO) {
    | Err(AskError::Failed(cause)) => {
      let expected = NonPositiveAskTimeoutError::new(&target, type_name::<Request>(), None);
      assert_eq!(cause.downcast_ref::<NonPositiveAskTimeoutError>(), Some(&expected));
    },
    | other => panic!("unexpected result {other:?}"),
  }
  assert!(received.lock().unwrap().is_empty(), "a zero timeout sends nothing");

  // The recipient is looked at before the timeout.
  for timeout in [dilated(POSITIVE), Duration::ZERO] {
    match ask(&stopped, timeout).try_await_result(Duration::ZERO) {
      | Err(AskError::AskTimedOut(cause)) => {
        assert_eq!(cause, AskTimeoutError::recipient_terminated(&stopped, type_name::<Request>(), None));
      },
      | other => panic!("unexpected result {other:?}"),
    }
    system.run_until_idle();
    let dead_letters = system.dead_letters();
    assert_eq!(*letters.lock().unwrap(), [(Some(dead_letters.clone()), dead_letters)]);
    letters.lock().unwrap().clear();
  }
}

#[test]
fn a_panicking_factory_survives_the_panicking_drop_of_its_envelope_function() {
  let mut system = system();
  let (target, _) = silent(&mut system);
  let bomb = DropBomb;
  let envelope = move |request| {
    let _kept = &bomb;
    Message::new(Envelope(request))
  };
  let question = |_: ActorRef| -> Request { panic!("the factory fails") };
  let asked = catch_unwind(AssertUnwindSafe(|| {
    target.ask_with_reply_to_in_envelope(question, envelope, Timeout::new(dilated(Duration::from_millis(50))))
  }));
  let payload = asked.map(|_| ()).expect_err("the panic of the factory reaches the caller");
  assert_eq!(payload.downcast_ref::<&str>(), Some(&"the factory fails"));
}

/// Checks that `future` ends with the timeout of a question of type
/// `question_type`.
fn assert_times_out_with(future: &AskFuture, target: &ActorRef, timeout: Duration, question_type: &str) {
  let expected = AskTimeoutError::timed_out(target, timeout, question_type, None);
  match future.try_await_result(dilated(POSITIVE)) {
    | Err(AskError::AskTimedOut(cause)) => assert_eq!(cause, expected),
    | other => panic!("unexpected result {other:?}"),
  }
}

// `AskPattern.askClassic` starts the timeout, makes the question, names its
// class in the promise and sends it (`AskPattern.scala:178-183`).
#[test]
fn a_typed_question_gives_its_timeout_a_name_once_it_is_built() {
  let mut system = system();
  let (target, received) = silent(&mut system);
  let timeout = dilated(Duration::from_millis(50));
  let ask = |waits: Duration| {
    let build = |reply_to| {
      thread::sleep(waits);
      Request { text: "hello", reply_to }
    };
    target.ask_with_reply_to_via(Timeout::new(timeout), "Request", build, |request| {
      target.tell(request, target.no_sender());
    })
  };

  assert_times_out_with(&ask(Duration::ZERO), &target, timeout, "Request");
  assert_times_out_with(&ask(timeout * 3), &target, timeout, "unknown");
  system.run_until_idle();
  assert_eq!(*received.lock().unwrap(), 2, "a question that is late is sent too");
}

// Nothing ends the promise but its own timeout when the question cannot be made
// (`AskPattern.scala:178-183`, `AskSupport.scala:728-745`).
#[test]
fn a_typed_question_that_cannot_be_built_leaves_its_address_to_the_deadline() {
  let mut system = system();
  let (target, received) = silent(&mut system);
  let timeout = dilated(Duration::from_millis(50));
  let kept = Arc::new(Mutex::new(None));
  let keeping = kept.clone();
  let began = Instant::now();
  let result = catch_unwind(AssertUnwindSafe(|| {
    let build = move |reply_to: ActorRef| -> Request {
      *keeping.lock().unwrap() = Some(reply_to);
      panic!("the question cannot be built")
    };
    target.ask_with_reply_to_via(Timeout::new(timeout), "Request", build, |request| {
      target.tell(request, target.no_sender());
    })
  }));
  assert!(result.is_err(), "the panic reaches the caller");

  let path = kept.lock().unwrap().clone().expect("the address was given out").path();
  while target.actor_tree().and_then(|tree| tree.temp_actor(path.name())).is_some() {
    assert!(began.elapsed() < dilated(POSITIVE), "the address {path} outlives its timeout");
    thread::sleep(dilated(Duration::from_millis(1)));
  }

  assert!(began.elapsed() >= timeout, "the address {path} ended {:?} after the ask", began.elapsed());
  system.run_until_idle();
  assert_eq!(*received.lock().unwrap(), 0);
}

#[test]
fn a_typed_question_of_an_ask_that_fails_at_once_is_built_for_dead_letters_and_sent() {
  let mut system = system();
  let (target, _) = silent(&mut system);
  let dead_letters = system.dead_letters();
  let terminated = format!("Recipient[{dead_letters}] had already been terminated.");
  let not_positive = format!("Timeout length must be positive, question not sent to [{target}]");
  for (recipient, timeout, failure) in
    [(&dead_letters, dilated(POSITIVE), terminated), (&target, Duration::ZERO, not_positive)]
  {
    let sent = Mutex::new(None);
    let build = |reply_to| Request { text: "hello", reply_to };
    let future = recipient.ask_with_reply_to_via(Timeout::new(timeout), "Request", build, |request| {
      *sent.lock().unwrap() = Some(request);
    });

    let request = sent.lock().unwrap().take().expect("the question is sent although the ask has failed");
    assert_eq!(request.reply_to, dead_letters);
    let error = future.try_await_result(Duration::ZERO).expect_err("the ask failed at once");
    assert_eq!(error.to_string(), failure);
  }
}
