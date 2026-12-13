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

use alloc::format;
use core::any::type_name;
use core::time::Duration;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{Arc, Mutex};
use std::thread;

use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::{Actor, ActorContext, Props, Status};
use crate::kernel::message::Message;
use crate::kernel::pattern::{AskError, NonPositiveAskTimeoutError};
use crate::kernel::routing::AskTimeoutException;
use crate::kernel::tests::{dilated, ChannelBoundary};
use crate::kernel::timing::timeout::Timeout;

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

fn system() -> ActorSystem {
  ActorSystem::new("ExplicitAskSpec", Arc::new(ChannelBoundary::new()))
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
  let expected = AskTimeoutException::recipient_terminated(&target, type_name::<Request>(), None);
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
  let expected = AskTimeoutException::timed_out(&target, timeout, type_name::<Request>(), None);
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
      assert_eq!(cause, AskTimeoutException::timed_out(&target, timeout, request_type, Some(&sender)));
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
      assert_eq!(cause, AskTimeoutException::recipient_terminated(&stopped, request_type, Some(&sender)));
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
      assert_eq!(cause, AskTimeoutException::timed_out(&selection, timeout, request_type, Some(&sender)));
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
  reply_to.tell(Status::failure(AskTimeoutException::new("refused")), target.clone());
  match future.try_await_result(dilated(POSITIVE)) {
    | Err(AskError::Failed(cause)) => {
      assert_eq!(cause.downcast_ref::<AskTimeoutException>(), Some(&AskTimeoutException::new("refused")));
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
fn a_panicking_factory_sends_nothing_and_leaves_no_temporary_address() {
  let mut system = system();
  let (target, received) = silent(&mut system);
  let seen = Arc::new(Mutex::new(None));
  let recorded = seen.clone();
  let result = catch_unwind(AssertUnwindSafe(|| {
    target.ask_with_reply_to(
      move |reply_to: ActorRef| -> Request {
        *recorded.lock().unwrap() = Some(reply_to.path());
        panic!("the factory fails")
      },
      Timeout::new(dilated(POSITIVE)),
    )
  }));
  assert!(result.is_err(), "the factory's panic reaches the caller, as Pekko's messageFactory throws");
  system.run_until_idle();
  assert_eq!(*received.lock().unwrap(), 0);
  let path = seen.lock().unwrap().clone().expect("the factory ran");
  let registered = target.actor_tree().and_then(|tree| tree.temp_actor(path.name()));
  assert!(registered.is_none(), "the temporary address {path} stays registered");
}

#[test]
fn a_panicking_factory_that_keeps_the_address_still_closes_it() {
  let mut system = system();
  let (target, received) = silent(&mut system);
  let selection = system.actor_selection(&target.path());
  for asked_through_selection in [false, true] {
    let kept = Arc::new(Mutex::new(None));
    let keeping = kept.clone();
    let factory = move |reply_to: ActorRef| -> Request {
      *keeping.lock().unwrap() = Some(reply_to.clone());
      panic!("the factory fails")
    };
    let result = catch_unwind(AssertUnwindSafe(|| {
      if asked_through_selection {
        selection.ask_with_reply_to(factory, Timeout::new(dilated(POSITIVE)))
      } else {
        target.ask_with_reply_to(factory, Timeout::new(dilated(POSITIVE)))
      }
    }));
    assert!(result.is_err(), "the factory's panic reaches the caller");
    system.run_until_idle();
    let reply_to = kept.lock().unwrap().clone().expect("the factory kept the address");
    let path = reply_to.path();
    let registered = target.actor_tree().and_then(|tree| tree.temp_actor(path.name()));
    assert!(registered.is_none(), "the kept temporary address {path} stays registered");
  }
  assert_eq!(*received.lock().unwrap(), 0);
}

#[test]
fn a_recipient_that_panics_on_the_question_closes_the_kept_address() {
  let mut system = system();
  let target = system.function_ref("panicking", |_: Option<&ActorRef>, _: Message| panic!("the recipient fails"));
  let kept = Arc::new(Mutex::new(None));
  let keeping = kept.clone();
  let result = catch_unwind(AssertUnwindSafe(|| {
    target.ask_with_reply_to(
      move |reply_to: ActorRef| {
        *keeping.lock().unwrap() = Some(reply_to.clone());
        Request { text: "hello", reply_to }
      },
      Timeout::new(dilated(POSITIVE)),
    )
  }));
  assert!(result.is_err(), "the recipient's panic reaches the caller through tell");
  system.run_until_idle();
  let reply_to = kept.lock().unwrap().clone().expect("the factory kept the address");
  let path = reply_to.path();
  let registered = system.dead_letters().actor_tree().and_then(|tree| tree.temp_actor(path.name()));
  assert!(registered.is_none(), "the kept temporary address {path} stays registered");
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
  let expected = AskTimeoutException::timed_out(&target, timeout, "unknown", None);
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
  assert!(terminated.try_await_result(dilated(POSITIVE)).is_ok_and(|result| result.is_ok()));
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
