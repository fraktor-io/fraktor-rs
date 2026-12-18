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

//! A message to the reply address of an ask that has ended goes to dead
//! letters (#2030).
//!
//! Pekko's `PromiseActorRef.!` (`pattern/AskSupport.scala:615-630`) sends a
//! message that reaches a stopped address to `deadLetters` as a `DeadLetter`
//! naming the address, and one that finds the promise already complete to
//! `deadLetters` as it is. Either way one dead letter is published.

use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::{dead_letter::DeadLetter, Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::pattern::AskError;
use fraktor_actor_kernel::kernel::timing::timeout::Timeout;

/// Keeps the sender of the question, the ask's reply address.
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use std::thread;
struct KeepsAsker(Arc<Mutex<Option<ActorRef>>>);

impl Actor for KeepsAsker {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    *self.0.lock().unwrap() = Some(context.sender());
    Ok(())
  }
}

struct Fixture {
  system: ActorSystem,
  askee: ActorRef,
  address: ActorRef,
  dead: Arc<Mutex<Vec<DeadLetter>>>,
}

impl Fixture {
  fn new(name: &str) -> Self {
    let mut system = ActorSystem::new(name, Arc::new(ChannelBoundary::new()));
    let dead = Arc::new(Mutex::new(Vec::new()));
    let recorder = system.function_ref("deadRecorder", {
      let dead = dead.clone();
      move |_: Option<&ActorRef>, message: Message| {
        if let Some(letter) = message.downcast_ref::<DeadLetter>() {
          dead.lock().unwrap().push(letter.clone());
        }
      }
    });
    assert!(system.event_stream().subscribe(Some(recorder), EventClass::of::<DeadLetter>()));
    let kept = Arc::new(Mutex::new(None));
    let askee = system.actor_of(Props::new({
      let kept = kept.clone();
      move || KeepsAsker(kept.clone())
    }));
    system.run_until_idle();
    let future = askee.ask("question");
    system.run_until_idle();
    let address = kept.lock().unwrap().take().expect("the question reached the askee");
    drop(future);
    Self { system, askee, address, dead }
  }

  fn late_letters(&self) -> Vec<DeadLetter> {
    self
      .dead
      .lock()
      .unwrap()
      .iter()
      .filter(|letter| letter.message().downcast_ref::<&str>() == Some(&"late"))
      .cloned()
      .collect()
  }
}

#[test]
fn a_message_to_the_address_of_an_answered_ask_goes_to_dead_letters_once() {
  let mut fixture = Fixture::new("AskReplyAfterAnswer");
  fixture.address.tell("answer", fixture.askee.clone());
  fixture.system.run_until_idle();
  assert!(fixture.dead.lock().unwrap().is_empty(), "the answer itself completes the ask");

  fixture.address.tell("late", fixture.askee.clone());
  fixture.system.run_until_idle();

  let late = fixture.late_letters();
  assert_eq!(late.len(), 1, "one dead letter for the late message");
  assert_eq!(late[0].recipient(), &fixture.address, "the dead letter names the reply address");
  assert_eq!(late[0].sender(), &fixture.askee, "the dead letter keeps the sender");
}

#[test]
fn a_message_to_the_address_of_a_stopped_ask_goes_to_dead_letters_once() {
  let mut fixture = Fixture::new("AskReplyAfterStop");
  fixture.system.stop(&fixture.address);
  fixture.system.run_until_idle();

  fixture.address.tell("late", fixture.askee.clone());
  fixture.system.run_until_idle();

  let late = fixture.late_letters();
  assert_eq!(late.len(), 1, "one dead letter for the late message");
  assert_eq!(late[0].recipient(), &fixture.address, "the dead letter names the reply address");
}

#[test]
fn a_reply_past_deadline_before_timer_wins_and_does_not_go_to_dead_letters() {
  let mut system = ActorSystem::new("AskReplyPastDeadline", Arc::new(ChannelBoundary::new()));
  let dead = Arc::new(Mutex::new(Vec::<DeadLetter>::new()));
  let recorder = system.function_ref("deadRecorder", {
    let dead = dead.clone();
    move |_: Option<&ActorRef>, message: Message| {
      if let Some(letter) = message.downcast_ref::<DeadLetter>() {
        dead.lock().unwrap().push(letter.clone());
      }
    }
  });
  assert!(system.event_stream().subscribe(Some(recorder), EventClass::of::<DeadLetter>()));
  let kept = Arc::new(Mutex::new(None));
  let askee = system.actor_of(Props::new({
    let kept = kept.clone();
    move || KeepsAsker(kept.clone())
  }));
  system.run_until_idle();

  let future =
    askee.ask_with_timeout("question", Timeout::new(TestTimeFactor::from_env().dilated(Duration::from_millis(1))));
  system.run_until_idle();
  let address = kept.lock().unwrap().take().expect("the question reached the askee");
  thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(10)));

  address.tell("first-past-deadline", askee.clone());
  system.run_until_idle();
  let reply = future
    .try_await_result(TestTimeFactor::from_env().dilated(Duration::from_millis(50)))
    .expect("the reply arriving before the timeout timer executes wins");
  assert_eq!(reply.downcast_ref::<&str>(), Some(&"first-past-deadline"));
  assert!(
    dead.lock().unwrap().is_empty(),
    "a reply that completes a pending ask must not be published to dead letters"
  );

  address.tell("after-reply", askee.clone());
  system.run_until_idle();
  let letters = dead.lock().unwrap().clone();
  assert_eq!(letters.len(), 1, "a subsequent message after completion goes to dead letters once");
  assert_eq!(letters[0].message().downcast_ref::<&str>(), Some(&"after-reply"));
  assert_eq!(letters[0].recipient(), &address, "the dead letter names the reply address");
  assert_eq!(letters[0].sender(), &askee, "the dead letter keeps the sender");
}

#[test]
fn a_message_after_timeout_goes_to_dead_letters_once() {
  let mut system = ActorSystem::new("AskReplyAfterTimeout", Arc::new(ChannelBoundary::new()));
  let dead = Arc::new(Mutex::new(Vec::<DeadLetter>::new()));
  let recorder = system.function_ref("deadRecorder", {
    let dead = dead.clone();
    move |_: Option<&ActorRef>, message: Message| {
      if let Some(letter) = message.downcast_ref::<DeadLetter>() {
        dead.lock().unwrap().push(letter.clone());
      }
    }
  });
  assert!(system.event_stream().subscribe(Some(recorder), EventClass::of::<DeadLetter>()));
  let kept = Arc::new(Mutex::new(None));
  let askee = system.actor_of(Props::new({
    let kept = kept.clone();
    move || KeepsAsker(kept.clone())
  }));
  system.run_until_idle();

  let future =
    askee.ask_with_timeout("question", Timeout::new(TestTimeFactor::from_env().dilated(Duration::from_millis(1))));
  system.run_until_idle();
  let address = kept.lock().unwrap().take().expect("the question reached the askee");
  thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(10)));

  assert!(
    matches!(
      future.try_await_result(TestTimeFactor::from_env().dilated(Duration::from_millis(50))),
      Err(AskError::AskTimedOut(_))
    ),
    "looking after the deadline expires the ask"
  );
  assert!(dead.lock().unwrap().is_empty(), "timing out publishes no dead letter");

  address.tell("after-timeout", askee.clone());
  system.run_until_idle();
  let letters = dead.lock().unwrap().clone();
  assert_eq!(letters.len(), 1, "a message after timeout goes to dead letters once");
  assert_eq!(letters[0].message().downcast_ref::<&str>(), Some(&"after-timeout"));
  assert_eq!(letters[0].recipient(), &address, "the dead letter names the reply address");
  assert_eq!(letters[0].sender(), &askee, "the dead letter keeps the sender");
}
